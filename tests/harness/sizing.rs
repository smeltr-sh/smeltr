//! A delivery queue that notes the room asked of it, so a test can size a queue to the delivery units it will hold.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use smeltr::io::{BatchCompletion, BatchId, Dispatched, HeldRefusal, IoError, OwnedRecord, Rejection};
use smeltr::memory_bank::{MemoryBank, MemoryGrant, TooLarge};
use smeltr::runtime::DeliveryQueue;

/// Notes the bytes of each room asked of it, and sends to `dest`, which holds nothing.
pub struct Sizing<D> {
    dest: D,
    asked: Arc<Mutex<Vec<usize>>>,
}

impl<D: DeliveryQueue> Sizing<D> {
    /// Notes into `asked`.
    pub fn new(dest: D, asked: Arc<Mutex<Vec<usize>>>) -> Self {
        Sizing { dest, asked }
    }
}

impl<D: DeliveryQueue> DeliveryQueue for Sizing<D> {
    fn try_take(&self, bytes: usize) -> Result<Option<MemoryGrant>, TooLarge> {
        self.asked.lock().unwrap().push(bytes);
        MemoryBank::new(bytes).open(0).try_take(bytes)
    }

    fn send(
        &mut self,
        batch: BatchId,
        rows: Vec<OwnedRecord>,
        room: MemoryGrant,
    ) -> Result<(Dispatched, Vec<Rejection>), IoError> {
        self.dest.send(batch, rows, room)
    }

    fn poll_completions(&mut self) -> Result<Vec<BatchCompletion>, IoError> {
        self.dest.poll_completions()
    }

    fn take_held(&mut self) -> Vec<HeldRefusal> {
        self.dest.take_held()
    }

    fn flush(&mut self) -> Result<(), IoError> {
        self.dest.flush()
    }

    fn stall_after(&self) -> Duration {
        self.dest.stall_after()
    }
}
