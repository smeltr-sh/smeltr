//! The reads a source has handed out and not yet seen finished: each a partition of its own, numbering its records for
//! the records' own offsets. A read is finished once it is ended and every batch holding its records is done
//! ([`super::pending`]). Reads are taken in the order they were made, or each on its own. What each carries, a cursor,
//! a ledger's movement or a queue's message, becomes progress only once it is taken. Progress moves only past reads
//! that are delivered whole, so a failover repeats records and never loses one.

use std::sync::Arc;

use super::BatchId;
use super::pending::Pending;

/// One read, until it is taken.
struct Read<C> {
    partition: i32,
    topic: Arc<str>,
    /// Records handed out so far.
    handed: i64,
    carries: C,
}

/// Reads not yet taken, in the order they were opened, oldest first. The newest is the one being handed out, and the
/// methods on it hold only while it is open.
pub(crate) struct Reads<C> {
    pending: Pending<u64, Read<C>>,
    next_seq: u64,
    next_partition: i32,
    /// Whether a read is taken only once every read before it is.
    in_order: bool,
}

impl<C> Reads<C> {
    /// Reads are taken in the order they were made.
    pub(crate) fn in_order() -> Self {
        Reads {
            pending: Pending::default(),
            next_seq: 0,
            next_partition: 0,
            in_order: true,
        }
    }

    /// Each read is taken once it is finished, whatever the others do.
    pub(crate) fn each_on_its_own() -> Self {
        Reads {
            in_order: false,
            ..Reads::in_order()
        }
    }

    /// Opens a read whose records are handed out one at a time by [`hand_out`](Self::hand_out) until
    /// [`end`](Self::end), and returns its partition, which no other open read has.
    pub(crate) fn open(&mut self, topic: Arc<str>, carries: C) -> i32 {
        let partition = self.next_partition;
        self.next_partition = self.next_partition.wrapping_add(1);
        self.push(partition, topic, carries);
        partition
    }

    /// Opens a read of `handed` records handed out whole in `batch`, at offsets from 0, and returns its partition.
    pub(crate) fn open_whole(&mut self, batch: BatchId, topic: Arc<str>, handed: i64, carries: C) -> i32 {
        let partition = self.open(topic, carries);
        self.newest().handed = handed;
        self.pending.hold(batch, self.next_seq - 1);
        self.end();
        partition
    }

    /// Queues what a read of nothing carries: done at once, it is taken as soon as every read before it is done. It
    /// takes no partition, so the reads that hand out records are numbered without a gap.
    pub(crate) fn carry(&mut self, carries: C) {
        self.push(-1, Arc::from(""), carries);
        self.end();
    }

    fn push(&mut self, partition: i32, topic: Arc<str>, carries: C) {
        let read = Read {
            partition,
            topic,
            handed: 0,
            carries,
        };
        self.pending.open(self.next_seq, read);
        self.next_seq += 1;
    }

    fn newest(&mut self) -> &mut Read<C> {
        self.pending.get_mut(self.next_seq - 1).expect("a read is open")
    }

    /// Hands out the newest read's next record in `batch`: its offset, partition and topic.
    pub(crate) fn hand_out(&mut self, batch: BatchId) -> (i64, i32, Arc<str>) {
        let read = self.newest();
        read.handed += 1;
        let at = (read.handed - 1, read.partition, read.topic.clone());
        self.pending.hold(batch, self.next_seq - 1);
        at
    }

    /// Takes back the newest read's last record, so it is handed out again at the same offset. The batch it was handed
    /// out in still holds the read: that batch has records of its own, so the read only waits for it.
    pub(crate) fn hand_back(&mut self) {
        self.newest().handed -= 1;
    }

    /// How many records of the newest read are handed out.
    pub(crate) fn handed_out(&mut self) -> i64 {
        self.newest().handed
    }

    /// Ends the newest read: every record of it is handed out, so it is done once every batch holding them is.
    pub(crate) fn end(&mut self) {
        self.pending.end(self.next_seq - 1);
    }

    /// Removes the newest read, whatever holds it, and yields its topic and what it carried. It is never taken.
    pub(crate) fn remove_newest(&mut self) -> (Arc<str>, C) {
        let read = self.pending.remove(self.next_seq - 1).expect("a read is open");
        (read.topic, read.carries)
    }

    /// What the newest read carries, to change before it is taken.
    pub(crate) fn carries_mut(&mut self) -> &mut C {
        &mut self.newest().carries
    }

    /// The batches in `done` are done.
    pub(crate) fn commit(&mut self, done: &[BatchId]) {
        for &batch in done {
            self.pending.done(batch);
        }
    }

    /// How many done batches held part of a finished read that waits on an older one.
    pub(crate) fn waiting(&self) -> usize {
        self.pending.waiting().count()
    }

    /// Takes the reads that are finished, in order or each on its own, yielding what each carried, oldest first.
    pub(crate) fn take(&mut self) -> Vec<C> {
        let taken = if self.in_order {
            self.pending.take_in_order()
        } else {
            self.pending.take_each()
        };
        taken.into_iter().map(|(_, read)| read.carries).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed(reads: &mut Reads<&'static str>, batch: BatchId) -> Vec<&'static str> {
        reads.commit(&[batch]);
        reads.take()
    }

    #[test]
    fn a_read_is_taken_once_ended_and_every_batch_holding_its_records_is_done() {
        let mut reads = Reads::in_order();
        let partition = reads.open(Arc::from("a"), "A");
        assert_eq!(reads.hand_out(1), (0, partition, Arc::from("a")));
        assert_eq!(reads.hand_out(1).0, 1);
        reads.hand_back();
        assert_eq!(reads.handed_out(), 1);
        assert_eq!(reads.hand_out(2).0, 1);
        assert!(
            committed(&mut reads, 1).is_empty(),
            "batch 2 still holds a record of it"
        );
        reads.end();
        assert_eq!(committed(&mut reads, 2), ["A"]);
        reads.open(Arc::from("b"), "B");
        reads.hand_out(3);
        assert!(
            committed(&mut reads, 3).is_empty(),
            "not ended, so more may be handed out"
        );
        reads.end();
        assert_eq!(reads.take(), ["B"]);
    }

    #[test]
    fn reads_are_taken_in_the_order_they_were_made_whatever_order_their_batches_are_done_in() {
        let mut reads = Reads::in_order();
        let first = reads.open_whole(1, Arc::from("t"), 2, "first");
        let second = reads.open_whole(2, Arc::from("t"), 1, "second");
        reads.carry("none");
        let third = reads.open_whole(3, Arc::from("t"), 1, "third");
        assert_eq!(
            [first + 1, first + 2],
            [second, third],
            "a read of nothing takes no partition"
        );
        assert!(committed(&mut reads, 2).is_empty(), "the first still holds it back");
        assert_eq!(committed(&mut reads, 1), ["first", "second", "none"]);
        assert!(
            committed(&mut reads, 1).is_empty(),
            "a batch done twice takes nothing more"
        );
        assert_eq!(committed(&mut reads, 3), ["third"]);
    }

    #[test]
    fn each_on_its_own_a_read_is_taken_once_finished_whatever_the_reads_before_it_do() {
        let mut reads = Reads::each_on_its_own();
        let first = reads.open_whole(1, Arc::from("a"), 1, "first");
        let second = reads.open_whole(2, Arc::from("b"), 1, "second");
        assert_ne!(first, second, "each read is a partition of its own");
        assert_eq!(committed(&mut reads, 2), ["second"]);
        assert_eq!(committed(&mut reads, 1), ["first"]);
    }

    #[test]
    fn a_read_removed_is_never_taken() {
        let mut reads = Reads::each_on_its_own();
        reads.open(Arc::from("a/b"), "given up");
        reads.hand_out(1);
        assert_eq!(reads.remove_newest(), (Arc::from("a/b"), "given up"));
        assert!(committed(&mut reads, 1).is_empty());
    }
}
