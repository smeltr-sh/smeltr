//! The room a source whose batches transform threads fill (`io::Fill`) has for one more batch. Its reader keeps the
//! books; the gate is the part of them a transform thread asks before it fills, so a fill never waits on the reader.
//!
//! Rules:
//! 1. A batch counts against the gate from the take that claims it until its reader retires it.
//! 2. A take is refused while the batches counted, and the done batches the source holds behind an earlier one, are
//!    over the reader's depth ([`over_depth`]).
//! 3. A take whose fill read nothing is given back at once.
//! 4. A retire gives its batches and their bytes back, and wakes the lane.
//! 5. Once its deployment stops and its source holds nothing more to hand over, every take is refused.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::TRACKED_BYTES;
use super::handoff::Wake;

/// Whether `depth` outstanding batches that read `bytes` stop a source from reading another: past `max_in_flight` of
/// them, and past `budget` in what they read or in what tracking them costs ([`TRACKED_BYTES`]). The one rule for a
/// reader that polls and for a gate that transform threads take from.
pub(crate) fn over_depth(depth: usize, bytes: usize, max_in_flight: usize, budget: usize) -> bool {
    depth > max_in_flight && (bytes >= budget || depth * TRACKED_BYTES >= budget)
}

pub struct Gate {
    /// Batches taken and not retired (rule 1).
    batches: AtomicUsize,
    /// What they read.
    bytes: AtomicUsize,
    /// Done batches the source holds behind an earlier one (`io::Source::waiting`), as its reader last read it.
    waiting: AtomicUsize,
    /// Its deployment is stopping (rule 5).
    closed: AtomicBool,
    max_in_flight: usize,
    byte_budget: usize,
    /// What a retire wakes: the lane, for the transform threads serving it.
    wake: Wake,
}

impl Gate {
    pub(crate) fn new(max_in_flight: usize, byte_budget: usize, wake: Wake) -> Gate {
        Gate {
            batches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            max_in_flight,
            byte_budget,
            wake,
        }
    }

    /// Claims room for one batch (rules 1 and 2). Answers whether it got it. Each concurrent taker counts the takes
    /// before it, so together they never pass the depth.
    pub(crate) fn take(&self) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        let before = self.batches.fetch_add(1, Ordering::AcqRel);
        let depth = before + self.waiting.load(Ordering::Acquire);
        if over_depth(
            depth,
            self.bytes.load(Ordering::Acquire),
            self.max_in_flight,
            self.byte_budget,
        ) {
            self.batches.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// The batch a take claimed read `bytes`.
    pub(crate) fn filled(&self, bytes: usize) {
        self.bytes.fetch_add(bytes, Ordering::AcqRel);
    }

    /// The fill read nothing (rule 3).
    pub(crate) fn give_back(&self) {
        self.batches.fetch_sub(1, Ordering::AcqRel);
    }

    /// The reader retired `batches` that read `bytes` (rule 4).
    pub(crate) fn retire(&self, batches: usize, bytes: usize) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.batches.fetch_sub(batches, Ordering::AcqRel);
        self.wake.wake();
    }

    /// Batches taken and not retired. A batch a transform thread is filling and has not yet told the reader of counts.
    pub(crate) fn taken(&self) -> usize {
        self.batches.load(Ordering::Acquire)
    }

    /// Refuses every take from now on (rule 5).
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// What the source now holds of done batches behind an earlier one.
    pub(crate) fn set_waiting(&self, waiting: usize) {
        self.waiting.store(waiting, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::handoff::Ready;
    use std::sync::Arc;
    use std::time::Duration;

    fn gate(max_in_flight: usize, budget: usize) -> (Gate, Arc<Ready>) {
        let ready = Arc::new(Ready::new());
        let gate = Gate::new(max_in_flight, budget, ready.lane());
        // A new lane starts in the queue.
        assert!(ready.next(Duration::ZERO).is_some());
        (gate, ready)
    }

    /// Rules 1 and 2: takes pass the depth by one batch, as a reader polls one more past it, and no further.
    #[test]
    fn takes_stop_once_the_batches_pass_the_depth() {
        let (g, _) = gate(2, 0);
        assert!(g.take() && g.take() && g.take());
        assert!(!g.take());
        assert_eq!(g.batches.load(Ordering::Acquire), 3, "a refused take counts nothing");
    }

    /// Rule 2: past the depth, batches that read little still take while they hold under the byte budget.
    #[test]
    fn under_the_byte_budget_takes_read_on_past_the_depth() {
        let (g, _) = gate(1, 1 << 20);
        for _ in 0..10 {
            assert!(g.take());
            g.filled(10);
        }
        g.filled(1 << 20);
        assert!(!g.take(), "the bytes they read are over the budget");
    }

    /// Rule 2: done batches the source holds count as outstanding.
    #[test]
    fn what_the_source_holds_counts_against_the_gate() {
        let (g, _) = gate(2, 0);
        g.set_waiting(3);
        assert!(!g.take());
        g.set_waiting(0);
        assert!(g.take());
    }

    /// Rule 3: a fill that read nothing leaves the gate as it was.
    #[test]
    fn an_empty_fill_gives_its_room_back() {
        let (g, _) = gate(0, 0);
        assert!(g.take());
        assert!(!g.take());
        g.give_back();
        assert!(g.take());
    }

    /// Rule 4: a retire frees room and wakes the lane.
    #[test]
    fn a_retire_gives_room_back_and_wakes_the_lane() {
        let (g, ready) = gate(0, 0);
        assert!(g.take());
        g.filled(100);
        assert!(!g.take());
        assert_eq!(ready.next(Duration::ZERO), None);
        g.retire(1, 100);
        assert!(ready.next(Duration::ZERO).is_some(), "the lane is woken");
        assert!(g.take());
    }

    /// Rule 5: a closed gate refuses, however much room it has.
    #[test]
    fn a_closed_gate_refuses_every_take() {
        let (g, _) = gate(10, 0);
        g.close();
        assert!(!g.take());
    }

    /// Concurrent takers never pass the depth together.
    #[test]
    fn concurrent_takes_never_pass_the_depth() {
        let (g, _) = gate(7, 0);
        let g = Arc::new(g);
        let taken: usize = (0..16)
            .map(|_| {
                let g = g.clone();
                std::thread::spawn(move || (0..100).filter(|_| g.take()).count())
            })
            .map(|t| t.join().expect("a taker"))
            .sum();
        assert_eq!(taken, 8);
    }
}
