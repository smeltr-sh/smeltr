//! What a source read and has not yet seen done, in pieces: a request, an object, a page, one partition's share of a
//! batch. A piece is finished once it is ended and every batch holding part of it is done. The rules:
//!
//! 1. A batch holds each piece it has records of.
//! 2. A piece is ended once every record of it is handed out.
//! 3. A piece is finished once it is ended and no batch holds it.
//! 4. In order: a piece is taken once it and every piece opened before it are finished.
//! 5. Each on its own: a piece is taken once it is finished.
//!
//! A piece taken goes back to its source with what it carries, which the source commits. A source that has nothing to
//! commit keeps none of this, and its `commit` does nothing.

use std::collections::{BTreeMap, HashMap};

use super::BatchId;

/// One piece, until it is taken.
struct Piece<C> {
    /// Batches holding part of it.
    batches: usize,
    ended: bool,
    carries: C,
    /// The done batches that held part of it.
    done_by: Vec<BatchId>,
}

impl<C> Piece<C> {
    fn finished(&self) -> bool {
        self.ended && self.batches == 0
    }
}

/// Pieces by key, which orders them: a source opens them in increasing key order.
pub struct Pending<K, C> {
    pieces: BTreeMap<K, Piece<C>>,
    /// The pieces each batch holds, in the order it read them.
    held: HashMap<BatchId, Vec<K>>,
    /// Pieces that may have finished since [`take_each`](Self::take_each) last looked.
    maybe: Vec<K>,
    /// Each done batch that held a piece finished and not yet taken, with how many such pieces it held.
    waiting: HashMap<BatchId, usize>,
}

impl<K, C> Default for Pending<K, C> {
    fn default() -> Self {
        Pending {
            pieces: BTreeMap::new(),
            held: HashMap::new(),
            maybe: Vec::new(),
            waiting: HashMap::new(),
        }
    }
}

impl<K: Ord + Copy, C> Pending<K, C> {
    /// Opens `key`, held by nothing and not yet ended, carrying `carries`. A key already open keeps what it carries.
    pub fn open(&mut self, key: K, carries: C) {
        self.pieces.entry(key).or_insert(Piece {
            batches: 0,
            ended: false,
            carries,
            done_by: Vec::new(),
        });
    }

    pub fn is_open(&self, key: K) -> bool {
        self.pieces.contains_key(&key)
    }

    /// What `key` carries, while it is open.
    pub fn get_mut(&mut self, key: K) -> Option<&mut C> {
        self.pieces.get_mut(&key).map(|p| &mut p.carries)
    }

    /// The oldest open piece's key and what it carries.
    pub fn oldest(&self) -> Option<(K, &C)> {
        self.pieces.first_key_value().map(|(&key, p)| (key, &p.carries))
    }

    /// What each open piece carries, oldest first.
    pub fn carried(&self) -> impl Iterator<Item = &C> {
        self.pieces.values().map(|p| &p.carries)
    }

    /// Rule 1: `batch` holds `key`, once however many of its records it has. A batch lists its pieces in the order it
    /// read them. A key not open is left alone. Returns whether `key` is open.
    pub fn hold(&mut self, batch: BatchId, key: K) -> bool {
        let Some(piece) = self.pieces.get_mut(&key) else {
            return false;
        };
        let keys = self.held.entry(batch).or_default();
        if keys.last() != Some(&key) && (piece.batches == 0 || !keys.contains(&key)) {
            // A record read again: the piece waits for this batch too.
            if piece.finished() {
                count(&mut self.waiting, &piece.done_by, false);
            }
            piece.batches += 1;
            keys.push(key);
        }
        true
    }

    /// Rule 2: every record of `key` is handed out. A key not open, or already ended, is left alone.
    pub fn end(&mut self, key: K) {
        if let Some(piece) = self.pieces.get_mut(&key)
            && !piece.ended
        {
            piece.ended = true;
            self.finishes(key);
        }
    }

    /// Rule 3: `batch` is done, so it holds nothing. A batch that holds nothing changes nothing.
    pub fn done(&mut self, batch: BatchId) {
        for key in self.held.remove(&batch).unwrap_or_default() {
            if let Some(piece) = self.pieces.get_mut(&key) {
                piece.batches -= 1;
                piece.done_by.push(batch);
                self.finishes(key);
            }
        }
    }

    /// Counts the batches `key` waits on, once it is finished.
    fn finishes(&mut self, key: K) {
        let piece = &self.pieces[&key];
        if piece.finished() {
            count(&mut self.waiting, &piece.done_by, true);
            self.maybe.push(key);
        }
    }

    /// Removes `key`, whatever holds it, and yields what it carried. A piece removed before it is taken is never
    /// committed.
    pub fn remove(&mut self, key: K) -> Option<C> {
        let piece = self.pieces.remove(&key)?;
        if piece.finished() {
            count(&mut self.waiting, &piece.done_by, false);
        }
        Some(piece.carries)
    }

    /// Removes every piece `batch` has, whatever else has it, so none is ever committed. Returns their keys.
    pub fn give_up(&mut self, batch: BatchId) -> Vec<K> {
        let keys = self.held.remove(&batch).unwrap_or_default();
        for &key in &keys {
            self.remove(key);
        }
        keys
    }

    /// Rule 4: the finished pieces opened before any that is not, oldest first.
    pub fn take_in_order(&mut self) -> Vec<(K, C)> {
        let mut taken = Vec::new();
        while let Some((&key, piece)) = self.pieces.first_key_value()
            && piece.finished()
        {
            taken.extend(self.remove(key).map(|c| (key, c)));
        }
        self.maybe.clear();
        taken
    }

    /// Rule 5: every finished piece.
    pub fn take_each(&mut self) -> Vec<(K, C)> {
        let mut taken = Vec::new();
        for key in std::mem::take(&mut self.maybe) {
            if self.pieces.get(&key).is_some_and(Piece::finished) {
                taken.extend(self.remove(key).map(|c| (key, c)));
            }
        }
        taken
    }

    /// Each done batch that held a piece finished and not yet taken: in order, such a piece waits on one opened before
    /// it. A reader counts these batches as outstanding, so a piece that never finishes stops reading rather than
    /// letting them grow.
    pub fn waiting(&self) -> impl Iterator<Item = BatchId> + '_ {
        self.waiting.keys().copied()
    }

    /// Whether a piece is open.
    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }
}

/// Counts each of `batches` as waiting on one more finished piece, or on one fewer.
fn count(waiting: &mut HashMap<BatchId, usize>, batches: &[BatchId], more: bool) {
    for &batch in batches {
        let pieces = waiting.entry(batch).or_default();
        if more {
            *pieces += 1;
        } else {
            *pieces -= 1;
            if *pieces == 0 {
                waiting.remove(&batch);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiting<K: Ord + Copy, C>(p: &Pending<K, C>) -> Vec<BatchId> {
        let mut batches: Vec<_> = p.waiting().collect();
        batches.sort_unstable();
        batches
    }

    /// Rule 1: a batch holds a piece once, however many of its records it has, and the piece waits for it.
    #[test]
    fn a_batch_holds_each_piece_it_has_records_of_once() {
        let mut p = Pending::default();
        p.open(1, "a");
        p.hold(7, 1);
        p.hold(7, 1);
        p.hold(8, 1);
        p.end(1);
        p.done(7);
        assert!(p.take_each().is_empty(), "batch 8 still holds it");
        p.done(8);
        assert_eq!(p.take_each(), [(1, "a")]);
    }

    /// Rule 2: a piece every batch holding it is done with is not finished until it is ended.
    #[test]
    fn a_piece_not_ended_is_not_finished() {
        let mut p = Pending::default();
        p.open(1, "a");
        p.hold(7, 1);
        p.done(7);
        assert!(p.take_each().is_empty(), "more of it may be handed out");
        p.end(1);
        assert_eq!(p.take_each(), [(1, "a")]);
    }

    /// Rule 3: a piece ended while a batch holds it is finished once that batch is done.
    #[test]
    fn a_piece_ended_is_finished_once_no_batch_holds_it() {
        let mut p = Pending::default();
        p.open(1, "a");
        p.hold(7, 1);
        p.end(1);
        assert!(p.take_each().is_empty());
        p.done(7);
        assert_eq!(p.take_each(), [(1, "a")]);
        assert!(p.is_empty());
    }

    /// Rule 4: in order, a finished piece waits for every piece opened before it.
    #[test]
    fn in_order_a_piece_waits_for_every_piece_before_it() {
        let mut p = Pending::default();
        for key in [1, 2, 3] {
            p.open(key, key);
            p.hold(key * 10, key);
            p.end(key);
        }
        p.done(20);
        p.done(30);
        assert!(p.take_in_order().is_empty(), "the first holds the others back");
        p.done(10);
        assert_eq!(p.take_in_order(), [(1, 1), (2, 2), (3, 3)]);
    }

    /// Rule 1: a batch holds a piece once, even if it takes other pieces' records between that piece's.
    #[test]
    fn a_batch_that_goes_back_to_a_piece_holds_it_once() {
        let mut pending: Pending<u64, ()> = Pending::default();
        pending.open(1, ());
        pending.open(2, ());
        for key in [1, 2, 1] {
            pending.hold(7, key);
        }
        assert_eq!(pending.pieces[&1].batches, 1);
        pending.end(1);
        pending.end(2);
        pending.done(7);
        assert_eq!(pending.take_each(), [(1, ()), (2, ())]);
    }

    /// Rule 5: each on its own, a finished piece is taken whatever is open before it.
    #[test]
    fn each_on_its_own_a_finished_piece_is_taken_at_once() {
        let mut p = Pending::default();
        for key in [1, 2] {
            p.open(key, key);
            p.hold(key * 10, key);
            p.end(key);
        }
        p.done(20);
        assert_eq!(p.take_each(), [(2, 2)]);
        p.done(10);
        assert_eq!(p.take_each(), [(1, 1)]);
    }

    /// A piece read again by a later batch, after it finished, waits for that batch too.
    #[test]
    fn a_piece_read_again_waits_for_the_batch_that_read_it_again() {
        let mut p = Pending::default();
        p.open(1, "a");
        p.open(2, "b");
        p.hold(20, 2);
        p.end(2);
        p.done(20);
        assert_eq!(waiting(&p), [20]);
        p.open(2, "b again");
        p.hold(30, 2);
        p.end(2);
        assert!(waiting(&p).is_empty(), "2 is no longer finished");
        p.end(1);
        assert_eq!(p.take_in_order(), [(1, "a")]);
        p.done(30);
        assert_eq!(p.take_in_order(), [(2, "b")]);
    }

    /// A piece with no records, held by no batch, is finished as soon as it is ended.
    #[test]
    fn a_piece_no_batch_holds_is_finished_when_ended() {
        let mut p = Pending::default();
        p.open(1, "nothing read");
        p.end(1);
        assert_eq!(p.take_in_order(), [(1, "nothing read")]);
    }

    /// In order, a finished piece behind an unfinished one waits, and so do the done batches that held it, each counted
    /// once however many such pieces it held. They wait until the pieces are taken. A piece not yet finished keeps no
    /// batch waiting.
    #[test]
    fn done_batches_of_finished_pieces_not_yet_taken_are_waiting() {
        let mut p = Pending::default();
        for key in [1, 2, 3, 4] {
            p.open(key, key);
        }
        p.hold(10, 1);
        p.hold(20, 2);
        p.hold(20, 3);
        p.hold(30, 3);
        p.hold(40, 4);
        for key in [1, 2, 3] {
            p.end(key);
        }
        p.done(20);
        p.done(30);
        p.done(40);
        assert!(p.take_in_order().is_empty());
        assert_eq!(waiting(&p), [20, 30], "4 is not ended, so batch 40 waits on nothing");
        p.remove(3);
        assert_eq!(waiting(&p), [20]);
        p.done(10);
        assert_eq!(p.take_in_order(), [(1, 1), (2, 2)]);
        assert!(waiting(&p).is_empty());
    }

    /// A piece removed is never taken, and a batch that held it changes nothing once done.
    #[test]
    fn a_removed_piece_is_never_taken() {
        let mut p = Pending::default();
        p.open(1, "a");
        p.hold(7, 1);
        p.end(1);
        assert_eq!(p.remove(1), Some("a"));
        p.done(7);
        assert!(p.take_each().is_empty());
        assert!(p.take_in_order().is_empty());
        assert!(p.is_empty());
    }

    /// Giving up a batch removes what it has, though another batch has it too, and leaves the rest.
    #[test]
    fn a_batch_given_up_takes_its_pieces_with_it() {
        let mut p = Pending::default();
        for key in [1, 2] {
            p.open(key, ());
        }
        assert!(p.hold(7, 1) && p.hold(8, 1) && p.hold(8, 2));
        p.end(1);
        p.end(2);
        assert_eq!(p.give_up(7), [1]);
        assert!(!p.hold(9, 1), "it is no longer open");
        p.done(8);
        assert_eq!(p.take_each(), [(2, ())]);
        assert!(p.give_up(8).is_empty());
    }
}
