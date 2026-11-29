//! What a source read and has not yet seen done, in pieces: a request, an object, a page, one partition's share of a
//! batch. A piece is finished once it is ended and every batch holding part of it is done. The rules:
//!
//! 1. A batch holds each piece it has records of.
//! 2. A piece is ended once every record of it is handed out.
//! 3. A piece is finished once it is ended and no batch holds it.
//! 4. In order: a piece is taken once it and every piece opened before it are finished.
//! 5. Each on its own: a piece is taken once it is finished.
//!
//! A piece taken goes back to its source, which commits what it carries. A source that has nothing to commit keeps
//! none of this, and its `commit` does nothing.

use std::collections::{BTreeMap, HashMap};

use super::BatchId;

/// One piece, until it is taken.
struct Piece<C> {
    /// Batches holding part of it and not yet done.
    batches: usize,
    /// What it carries, once it is ended.
    carries: Option<C>,
}

impl<C> Piece<C> {
    fn finished(&self) -> bool {
        self.carries.is_some() && self.batches == 0
    }
}

/// Pieces by key, which orders them: a source opens them in increasing key order.
pub struct Pending<K, C> {
    pieces: BTreeMap<K, Piece<C>>,
    /// The pieces each batch holds, in the order it read them.
    held: HashMap<BatchId, Vec<K>>,
    /// Pieces that may have finished since [`take_each`](Self::take_each) last looked.
    maybe: Vec<K>,
    /// Pieces finished and not yet taken.
    waiting: usize,
}

impl<K, C> Default for Pending<K, C> {
    fn default() -> Self {
        Pending {
            pieces: BTreeMap::new(),
            held: HashMap::new(),
            maybe: Vec::new(),
            waiting: 0,
        }
    }
}

impl<K: Ord + Copy, C> Pending<K, C> {
    /// Opens `key`, held by nothing and not yet ended.
    pub fn open(&mut self, key: K) {
        self.pieces.entry(key).or_insert(Piece {
            batches: 0,
            carries: None,
        });
    }

    /// Rule 1: `batch` holds `key`, once however many of its records it has. A batch lists its pieces in the order it
    /// read them. A key not open is left alone.
    pub fn hold(&mut self, batch: BatchId, key: K) {
        let keys = self.held.entry(batch).or_default();
        if keys.last() == Some(&key) {
            return;
        }
        if let Some(piece) = self.pieces.get_mut(&key) {
            if piece.finished() {
                self.waiting -= 1;
            }
            piece.batches += 1;
            keys.push(key);
        }
    }

    /// Rule 2: every record of `key` is handed out, and it carries `carries` once taken. A key not open is opened.
    pub fn end(&mut self, key: K, carries: C) {
        self.open(key);
        let piece = self.pieces.get_mut(&key).expect("opened");
        let was = piece.finished();
        piece.carries = Some(carries);
        if piece.finished() && !was {
            self.waiting += 1;
            self.maybe.push(key);
        }
    }

    /// Rule 3: `batch` is done, so it holds nothing. A batch that holds nothing changes nothing.
    pub fn done(&mut self, batch: BatchId) {
        for key in self.held.remove(&batch).unwrap_or_default() {
            if let Some(piece) = self.pieces.get_mut(&key) {
                piece.batches -= 1;
                if piece.finished() {
                    self.waiting += 1;
                    self.maybe.push(key);
                }
            }
        }
    }

    /// Rule 4: the finished pieces opened before any that is not, oldest first.
    pub fn take_in_order(&mut self) -> Vec<(K, C)> {
        let mut taken = Vec::new();
        while let Some(entry) = self.pieces.first_entry() {
            if !entry.get().finished() {
                break;
            }
            let (key, piece) = entry.remove_entry();
            self.waiting -= 1;
            taken.extend(piece.carries.map(|c| (key, c)));
        }
        self.maybe.clear();
        taken
    }

    /// Rule 5: every finished piece.
    pub fn take_each(&mut self) -> Vec<(K, C)> {
        let mut taken = Vec::new();
        for key in std::mem::take(&mut self.maybe) {
            if self.pieces.get(&key).is_some_and(Piece::finished) {
                let piece = self.pieces.remove(&key).expect("there");
                self.waiting -= 1;
                taken.extend(piece.carries.map(|c| (key, c)));
            }
        }
        taken
    }

    /// Forgets `key`, whatever holds it: what it read is never committed.
    pub fn forget(&mut self, key: K) {
        if self.pieces.remove(&key).is_some_and(|p| p.finished()) {
            self.waiting -= 1;
        }
    }

    /// How many pieces are finished and not yet taken: in order, each waits on a piece opened before it. A reader
    /// counts them as outstanding, so a piece that never finishes stops reading rather than letting these grow.
    pub fn waiting(&self) -> usize {
        self.waiting
    }

    /// Whether a piece is open.
    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rule 1: a batch holds a piece once, however many of its records it has, and the piece waits for it.
    #[test]
    fn a_batch_holds_each_piece_it_has_records_of_once() {
        let mut p = Pending::default();
        p.open(1);
        p.hold(7, 1);
        p.hold(7, 1);
        p.hold(8, 1);
        p.end(1, "a");
        p.done(7);
        assert!(p.take_each().is_empty(), "batch 8 still holds it");
        p.done(8);
        assert_eq!(p.take_each(), [(1, "a")]);
    }

    /// Rule 2: a piece every batch holding it is done with is not finished until it is ended.
    #[test]
    fn a_piece_not_ended_is_not_finished() {
        let mut p = Pending::default();
        p.open(1);
        p.hold(7, 1);
        p.done(7);
        assert!(p.take_each().is_empty(), "more of it may be handed out");
        p.end(1, "a");
        assert_eq!(p.take_each(), [(1, "a")]);
    }

    /// Rule 3: a piece ended while a batch holds it is finished once that batch is done.
    #[test]
    fn a_piece_ended_is_finished_once_no_batch_holds_it() {
        let mut p = Pending::default();
        p.open(1);
        p.hold(7, 1);
        p.end(1, "a");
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
            p.open(key);
            p.hold(key * 10, key);
            p.end(key, key);
        }
        p.done(20);
        p.done(30);
        assert!(p.take_in_order().is_empty(), "the first holds the others back");
        p.done(10);
        assert_eq!(p.take_in_order(), [(1, 1), (2, 2), (3, 3)]);
    }

    /// Rule 5: each on its own, a finished piece is taken whatever is open before it.
    #[test]
    fn each_on_its_own_a_finished_piece_is_taken_at_once() {
        let mut p = Pending::default();
        for key in [1, 2] {
            p.open(key);
            p.hold(key * 10, key);
            p.end(key, key);
        }
        p.done(20);
        assert_eq!(p.take_each(), [(2, 2)]);
        p.done(10);
        assert_eq!(p.take_each(), [(1, 1)]);
    }

    /// A piece with no records, held by no batch, is finished as soon as it is ended.
    #[test]
    fn a_piece_no_batch_holds_is_finished_when_ended() {
        let mut p = Pending::default();
        p.end(1, "nothing read");
        assert_eq!(p.take_in_order(), [(1, "nothing read")]);
    }

    /// In order, the finished pieces behind an unfinished one wait, and are counted until they are taken.
    #[test]
    fn finished_pieces_not_yet_taken_are_counted_as_waiting() {
        let mut p = Pending::default();
        for key in [1, 2, 3] {
            p.open(key);
            p.hold(key * 10, key);
            p.end(key, key);
        }
        p.done(20);
        p.done(30);
        assert!(p.take_in_order().is_empty());
        assert_eq!(p.waiting(), 2, "two wait on the first");
        p.forget(3);
        assert_eq!(p.waiting(), 1);
        p.done(10);
        assert_eq!(p.take_in_order(), [(1, 1), (2, 2)]);
        assert_eq!(p.waiting(), 0);
    }

    /// A forgotten piece is never taken, and a batch that held it changes nothing once done.
    #[test]
    fn a_forgotten_piece_is_never_taken() {
        let mut p = Pending::default();
        p.open(1);
        p.hold(7, 1);
        p.end(1, "a");
        p.forget(1);
        p.done(7);
        assert!(p.take_each().is_empty());
        assert!(p.take_in_order().is_empty());
        assert!(p.is_empty());
    }
}
