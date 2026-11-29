//! The commit stage: which batches are outstanding, what each still owes, and what may be recorded as progress.
//!
//! The reader keeps a batch's books, on its one thread, from reports on one channel. A report sent before another is
//! read before it. The rules:
//!
//! 1. Each polled batch is tracked, and owes transform.
//! 2. Transform reports each delivery unit to the reader before handing it to egress. The batch then owes it.
//! 3. Egress reports each delivery unit acknowledged, on the same channel.
//! 4. A delivery unit with refused rows goes back to transform, which answers them and then reports that unit
//!    acknowledged.
//! 5. Transform reports when it has finished with the batch.
//! 6. A batch is done once it owes nothing. A done batch is handed to its source, which commits it by its own rules.
//!
//! Rules 2 to 5 are kept by transform and egress; this tracker counts what they report. It never sees rows: egress
//! keeps what may have to be sent again, so a batch here is its offsets and what it owes.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::io::{BatchId, CommitMap, TopicPartition};

/// A polled batch, until it is done and retired.
struct Tracked {
    id: BatchId,
    tokens: CommitMap,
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
    /// Oldest first: `retire` walks a prefix of it.
    in_flight: VecDeque<Tracked>,
    /// Their bytes, summed.
    bytes: usize,
}

/// Ids are unique across the process rather than per tracker: a report carries only the id, and a transform thread
/// draining more than one reader has to tell whose batch it is.
fn next_batch_id() -> BatchId {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// One retirement: the merged watermark to commit and how many batches it covers.
pub(crate) struct Retired {
    pub(crate) tokens: CommitMap,
    pub(crate) batches: usize,
}

impl CommitTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Claim the next batch id. Increasing, never dense: `retire`'s prefix rule walks `in_flight` in push order.
    pub(crate) fn next_id(&self) -> BatchId {
        next_batch_id()
    }

    /// Rule 1: a polled batch, owing transform. Tracked at poll time and in poll order, which is what makes
    /// [`retire`](Self::retire)'s prefix a watermark. `bytes` is what the batch read.
    pub(crate) fn track(&mut self, id: BatchId, tokens: CommitMap, bytes: usize) {
        self.bytes += bytes;
        self.in_flight.push_back(Tracked {
            id,
            tokens,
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

    /// Rule 6: the longest run of done batches, from the oldest, merged into one watermark for the source to commit.
    /// Committing batch 7 asserts everything before it is done, so a batch done early waits for its elders.
    pub(crate) fn retire(&mut self) -> Option<Retired> {
        let mut tokens = CommitMap::new();
        let mut batches = 0usize;
        while let Some(front) = self.in_flight.front().filter(|t| t.done()) {
            for (tp, off) in &front.tokens {
                tokens
                    .entry(tp.clone())
                    .and_modify(|o| *o = (*o).max(*off))
                    .or_insert(*off);
            }
            self.bytes -= front.bytes;
            self.in_flight.pop_front();
            batches += 1;
        }
        (batches > 0).then_some(Retired { tokens, batches })
    }

    /// The source no longer owns `tp`: no batch polled before now may commit an offset there. Its new owner reads
    /// from the last committed offset, and may already be past these; one of them committed late would move it back.
    /// The batches stay, and commit their other partitions as before.
    pub(crate) fn forget(&mut self, tp: &TopicPartition) {
        for t in &mut self.in_flight {
            t.tokens.remove(tp);
        }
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

    fn tokens(partition: i32, offset: i64) -> CommitMap {
        let mut m = CommitMap::new();
        m.insert(TopicPartition::new("t".into(), partition), offset);
        m
    }

    fn track_one(t: &mut CommitTracker, offset: i64) -> BatchId {
        let id = t.next_id();
        t.track(id, tokens(0, offset), 0);
        id
    }

    /// Rule 1.
    #[test]
    fn a_polled_batch_owes_transform_until_transform_finishes_with_it() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t, 10);
        assert!(t.retire().is_none(), "not done on arrival");
        t.finish(id);
        assert_eq!(t.retire().expect("done once transform is").batches, 1);
    }

    /// Rule 2: a delivery unit reported before transform finishes is owed after it finishes.
    #[test]
    fn a_batch_owes_each_delivery_unit_transform_reports() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t, 10);
        t.unit(id);
        t.unit(id);
        t.finish(id);
        t.acknowledge(id);
        assert!(t.retire().is_none(), "one unit is still owed");
        t.acknowledge(id);
        assert_eq!(t.retire().expect("both units acknowledged").batches, 1);
    }

    /// Rules 3 and 4: an acknowledgment pays for one delivery unit, whoever sends it.
    #[test]
    fn each_acknowledgment_pays_for_one_unit() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t, 10);
        t.unit(id);
        // A delivery unit a DLQ takes for refused rows, reported before the refused one is acknowledged.
        t.unit(id);
        t.acknowledge(id);
        t.finish(id);
        assert!(t.retire().is_none(), "the DLQ's unit is still owed");
        t.acknowledge(id);
        assert!(t.retire().is_some());
    }

    /// Rule 5: delivery units all acknowledged do not make a batch done while transform may hand over more.
    #[test]
    fn a_batch_is_not_done_before_transform_finishes_with_it() {
        let mut t = CommitTracker::new();
        let id = track_one(&mut t, 10);
        t.unit(id);
        t.acknowledge(id);
        assert!(t.retire().is_none(), "transform has not finished");
        t.finish(id);
        assert!(t.retire().is_some());
    }

    /// Rule 6: a done batch waits for every batch polled before it, and the run commits as one watermark.
    #[test]
    fn a_done_batch_commits_only_behind_every_batch_polled_before_it() {
        let mut t = CommitTracker::new();
        let first = track_one(&mut t, 100);
        let second = track_one(&mut t, 200);
        t.finish(second);
        assert!(
            t.retire().is_none(),
            "offset 200 committed while 100 was still outstanding"
        );
        t.finish(first);
        let retired = t.retire().expect("both are done");
        assert_eq!(retired.batches, 2);
        assert_eq!(
            retired.tokens,
            tokens(0, 200),
            "the watermark is the newest offset of the run"
        );
        assert!(t.is_empty());
    }

    /// A report for a batch the tracker does not hold changes nothing.
    #[test]
    fn a_report_for_an_unknown_batch_changes_nothing() {
        let mut t = CommitTracker::new();
        let live = track_one(&mut t, 20);
        t.unit(live);
        t.finish(live + 999);
        t.acknowledge(live + 999);
        t.finish(live);
        assert!(t.retire().is_none(), "the live batch still owes its unit");
        t.acknowledge(live);
        assert!(t.retire().is_some());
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

    /// A partition the source lost commits nothing from the batches polled before, however they finish. Their other
    /// partitions still commit.
    #[test]
    fn a_forgotten_partition_commits_nothing_from_batches_already_polled() {
        let mut t = CommitTracker::new();
        let id = t.next_id();
        let mut both = tokens(0, 100);
        both.extend(tokens(1, 50));
        t.track(id, both, 0);
        t.forget(&TopicPartition::new("t".into(), 0));
        t.finish(id);
        assert_eq!(t.retire().expect("the batch still retires").tokens, tokens(1, 50));
    }

    /// Watermarks are per partition.
    #[test]
    fn each_partition_keeps_its_own_watermark() {
        let mut t = CommitTracker::new();
        let id = t.next_id();
        let mut m = tokens(0, 10);
        m.insert(TopicPartition::new("t".into(), 1), 99);
        t.track(id, m, 0);
        t.finish(id);
        let r = t.retire().expect("done");
        assert_eq!(r.tokens[&TopicPartition::new("t".into(), 0)], 10);
        assert_eq!(r.tokens[&TopicPartition::new("t".into(), 1)], 99);
    }
}
