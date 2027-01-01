use crate::core::batch::Batch;
use crate::core::bits;
use crate::core::buffer::BufferPool;
use crate::core::column::DataType;
use crate::core::ctx::Ctx;
use crate::core::error::ErrorSink;
use crate::core::id::SlotId;
use crate::core::time::DateTime;
use crate::expr::eval::truthy_rows;
use crate::format::json::scalar_text;
use crate::plan::compile::Plan;
use crate::topology::CompiledRoute;

use super::encode::{Placed, RouteTap};

/// What each of `taps` keeps of a route run: the rows bound for its destination that its filter matches, up to what it
/// still takes, each read from `batch` as the pipeline finished it. `write` writes a row's payload, as it is sent.
/// Each row also carries every `__` field the pipeline holds for it (`worker::capture::rows::internal_columns`), which
/// the payload leaves out: a capture is how a person sees what steered the row.
///
/// A filter's own exceptions are not the pipeline's, so they go to a sink of their own and mark no row: a row the
/// filter cannot decide on is not kept. Its memory is its own too, from a pool outside the memory budget: watching a
/// flow must not be what pushes a batch over it and changes how the batch is delivered.
pub(crate) fn copy_for_captures(
    plan: &Plan,
    route: &CompiledRoute,
    taps: &[RouteTap],
    batch: &Batch,
    rows: &Placed,
    write: impl Fn(usize, &mut Vec<u8>),
    now: DateTime,
) -> Vec<Vec<(Vec<crate::heartbeat::CaptureColumn>, crate::heartbeat::CapturedRow)>> {
    if taps.is_empty() {
        return Vec::new();
    }
    let finished = crate::worker::capture::rows::Finished::of(plan, &route.on_exception.tag_field);
    let mut doc = Vec::new();
    let mut errors = ErrorSink::new();
    let mut pool = BufferPool::new();
    taps.iter()
        .map(|tap| {
            let keep = tap.filter.as_ref().map(|f| {
                let mut ctx = Ctx::at(&mut pool, &mut errors, now);
                ctx.patterns = &f.patterns;
                crate::expr::eval::eval(&f.ir, batch, &mut ctx)
            });
            let taken = keep.as_ref().map(|mask| truthy_rows(mask, batch.rows()));
            let kept = |row: usize| match &taken {
                None => true,
                Some(taken) => bits::get_row(taken, row),
            };
            let mut copied = Vec::new();
            let mut bytes = 0;
            for (i, r) in rows.out.iter().enumerate() {
                if copied.len() >= tap.wanted || bytes >= tap.room {
                    break;
                }
                let row = rows.batch_row[i];
                if !rows.sets[r.set as usize].contains(&tap.dest) || !kept(row) {
                    continue;
                }
                doc.clear();
                write(row, &mut doc);
                let object = crate::worker::capture::rows::tapped_object(&doc);
                let doc_id = r.doc_id_for(tap.dest).map(str::to_string);
                let placement = tap.placement.and_then(|p| r.placements[p as usize].clone());
                let mut sent = finished.row(batch, row, object);
                crate::worker::capture::rows::place(
                    &mut sent,
                    [placement, doc_id, Some(route.id.clone()), Some(route.name.clone())],
                );
                bytes += sent.1.size();
                copied.push(sent);
            }
            if let Some(mask) = keep {
                mask.reclaim(&mut pool);
            }
            copied
        })
        .collect()
}

/// One row's text from a `Str`/`Bytes` slot or a variant, or `None` where null. Bytes read as their base64.
pub(crate) fn read_text(batch: &Batch, slot: SlotId, row: usize) -> Option<String> {
    let col = batch.peek(slot);
    match col.data_type() {
        DataType::Str | DataType::Bytes | DataType::Variant => scalar_text(col, row),
        _ => None,
    }
}

/// The strings in one row of a slot that is a list of `Str`, or `None` where that row's list is null.
pub(crate) fn read_texts(batch: &Batch, slot: SlotId, row: usize) -> Option<impl Iterator<Item = &str> + Clone> {
    let list = batch.peek(slot).list().ok()?;
    if !list.validity.is_valid(row) {
        return None;
    }
    let child = list.child.str().ok();
    let items = list.offsets[row] as usize..list.offsets[row + 1] as usize;
    Some(items.filter_map(move |item| child.filter(|c| c.validity.is_valid(item)).map(|c| c.get(item))))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::core::batch::Batch;

    use crate::core::buffer::BufferPool;
    use crate::core::column::{Column, DataType};

    use crate::core::id::SlotId;

    use crate::core::column::Scalar;

    /// A placement or document id slot may hold one value for the whole batch: its text is the value on every row, and
    /// what a row of that type would give where the value is not text.
    #[test]
    fn read_text_reads_a_constant_as_its_text_in_every_row() {
        let mut pool = BufferPool::new();
        let layout = [
            DataType::Bool,
            DataType::Str,
            DataType::Str,
            DataType::Bytes,
            DataType::I64,
        ];
        let mut batch = Batch::new(&layout, 2, 0);
        batch.put(
            SlotId::new(2),
            Column::constant(Scalar::Str("events".into()), 2),
            &mut pool,
        );
        batch.put(
            SlotId::new(3),
            Column::constant(Scalar::Bytes(b"raw".to_vec()), 2),
            &mut pool,
        );
        batch.put(SlotId::new(4), Column::constant(Scalar::I64(7), 2), &mut pool);
        for row in 0..2 {
            assert_eq!(read_text(&batch, SlotId::new(2), row).as_deref(), Some("events"));
            assert_eq!(
                read_text(&batch, SlotId::new(3), row).as_deref(),
                Some("cmF3"),
                "bytes read as their base64"
            );
            assert_eq!(read_text(&batch, SlotId::new(4), row), None, "a number is not text");
        }
        batch.reclaim(&mut pool);
    }
}
