//! The commit stage: which batches are outstanding, what each still owes, and what may be recorded as progress.
//!
//! The reader keeps a batch's books, on its one thread, from reports on one channel. A report sent before another is
//! read before it. The rules:
//!
//! 1. Each polled batch is tracked, and owes transform.
//! 2. Transform reports each delivery unit to the reader before handing it to egress. The batch then owes it.
//! 3. Egress reports each delivery unit acknowledged, on the same channel.
//! 4. A delivery unit with refused rows goes back to transform, which answers them and then reports that unit
//!    acknowledged. Where its destination is set to block, egress keeps the rows and reports the unit once the
//!    destination takes them.
//! 5. Transform reports when it has finished with the batch.
//! 6. A batch is done once it owes nothing. A done batch is handed to its source, which commits it by its own rules.
//!
//! Rules 2 to 5 are kept by transform and egress; this tracker counts what they report. It never sees rows: egress
//! keeps what may have to be sent again, and the source what the batch read, so a batch here is its id and what it
//! owes.

use std::collections::VecDeque;

use crate::io::BatchId;

/// A polled batch, until it is done and retired.
struct Tracked {
    id: BatchId,
    /// Delivery units handed to egress and not yet acknowledged.
    units: usize,
    /// Whether transform has finished with it.
    finished: bool,
    /// What the batch read from its source.
    bytes: usize,
}

impl Tracked {
    fn done(&self) -> bool {
        self.finished && self.units == 0
    }
}

/// What may be committed, and what is still owed.
#[derive(Default)]
pub struct CommitTracker {
    /// Oldest first.
    in_flight: VecDeque<Tracked>,
    /// Their bytes, summed.
    bytes: usize,
}

impl CommitTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Claim the next batch id, which no batch of any reader has had.
    pub(crate) fn next_id(&self) -> BatchId {
        crate::io::next_batch_id()
    }

    /// Rule 1: a polled batch, owing transform. `bytes` is what the batch read.
    pub(crate) fn track(&mut self, id: BatchId, bytes: usize) {
        self.bytes += bytes;
        self.in_flight.push_back(Tracked {
            id,
            units: 0,
            finished: false,
            bytes,
        });
    }

    /// Rule 2: `batch` owes one more delivery unit's acknowledgment. An unknown id changes nothing.
    pub(crate) fn unit(&mut self, batch: BatchId) {
        if let Some(t) = self.find(batch) {
            t.units += 1;
        }
    }

    /// Rules 3 and 4: one delivery unit of `batch` is acknowledged. An unknown id changes nothing.
    pub(crate) fn acknowledge(&mut self, batch: BatchId) {
        if let Some(t) = self.find(batch) {
            t.units = t.units.saturating_sub(1);
        }
    }

    /// Rule 5: transform has finished with `batch`. An unknown id changes nothing.
    pub(crate) fn finish(&mut self, batch: BatchId) {
        if let Some(t) = self.find(batch) {
            t.finished = true;
        }
    }

    fn find(&mut self, batch: BatchId) -> Option<&mut Tracked> {
        self.in_flight.iter_mut().find(|t| t.id == batch)
    }

    /// Rule 6: every done batch, oldest first, for its source to commit. A batch done early is handed back at once:
    /// what it must wait for is its source's rule.
    pub(crate) fn retire(&mut self) -> Vec<BatchId> {
        let mut done = Vec::new();
        let bytes = &mut self.bytes;
        self.in_flight.retain(|t| {
            if t.done() {
                *bytes -= t.bytes;
                done.push(t.id);
            }
            !t.done()
        });
        done
    }

    /// Outstanding batch ids, oldest first.
    pub fn outstanding(&self) -> impl Iterator<Item = BatchId> + '_ {
        self.in_flight.iter().map(|t| t.id)
    }

    pub fn depth(&self) -> usize {
        self.in_flight.len()
    }

    /// What the outstanding batches read from their source.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track_one(t: &mut CommitTracker) -> BatchId {
        let id = t.next_id();
        t.track(id, 0);
        id
    }

    /// Rule 1.
    #[test]
    fn a_polled_batch_owes_transform_until_transform_finishes_with_it() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t);
        assert!(t.retire().is_empty(), "not done on arrival");
        t.finish(id);
        assert_eq!(t.retire(), [id], "done once transform is");
    }

    /// Rule 2: a delivery unit reported before transform finishes is owed after it finishes.
    #[test]
    fn a_batch_owes_each_delivery_unit_transform_reports() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t);
        t.unit(id);
        t.unit(id);
        t.finish(id);
        t.acknowledge(id);
        assert!(t.retire().is_empty(), "one unit is still owed");
        t.acknowledge(id);
        assert_eq!(t.retire(), [id], "both units acknowledged");
    }

    /// Rules 3 and 4: an acknowledgment pays for one delivery unit, whoever sends it.
    #[test]
    fn each_acknowledgment_pays_for_one_unit() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t);
        t.unit(id);
        // A delivery unit a DLQ takes for refused rows, reported before the refused one is acknowledged.
        t.unit(id);
        t.acknowledge(id);
        t.finish(id);
        assert!(t.retire().is_empty(), "the DLQ's unit is still owed");
        t.acknowledge(id);
        assert_eq!(t.retire(), [id]);
    }

    /// Rule 5: delivery units all acknowledged do not make a batch done while transform may hand over more.
    #[test]
    fn a_batch_is_not_done_before_transform_finishes_with_it() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t);
        t.unit(id);
        t.acknowledge(id);
        assert!(t.retire().is_empty(), "transform has not finished");
        t.finish(id);
        assert_eq!(t.retire(), [id]);
    }

    /// Rule 6: a done batch is handed back at once, whatever was polled before it, and only once.
    #[test]
    fn a_done_batch_is_handed_back_whatever_was_polled_before_it() {
        let mut t = CommitTracker::new();
        let first = t.next_id();
        t.track(first, 100);
        let second = t.next_id();
        t.track(second, 200);
        t.finish(second);
        assert_eq!(t.retire(), [second], "the source decides what it waits for");
        assert_eq!((t.depth(), t.bytes()), (1, 100), "the first is still outstanding");
        assert!(t.retire().is_empty(), "handed back once");
        t.finish(first);
        assert_eq!(t.retire(), [first]);
        assert!(t.is_empty());
    }

    /// A report for a batch the tracker does not hold changes nothing.
    #[test]
    fn a_report_for_an_unknown_batch_changes_nothing() {
        let mut t = CommitTracker::new();
        let live = track_one(&mut t);
        t.unit(live);
        t.finish(live + 999);
        t.acknowledge(live + 999);
        t.finish(live);
        assert!(t.retire().is_empty(), "the live batch still owes its unit");
        t.acknowledge(live);
        assert_eq!(t.retire(), [live]);
    }

    /// Two readers hand batches to one transform thread, which tells them apart by id alone.
    #[test]
    fn two_trackers_never_mint_the_same_id() {
        let a = CommitTracker::new();
        let b = CommitTracker::new();
        let ids: Vec<BatchId> = (0..4).flat_map(|_| [a.next_id(), b.next_id()]).collect();
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), ids.len(), "{ids:?} repeats an id");
    }
}
