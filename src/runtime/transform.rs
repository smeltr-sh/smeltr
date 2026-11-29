use std::collections::{HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use crate::core::bits;
use crate::core::buffer::{self, BufferPool, MemoryBudget};
use crate::core::ctx::Ctx;
use crate::core::error::{ErrorSink, ExceptionKind};
use crate::core::id::{ById, DestId, Id};
use crate::core::time::DateTime;
use crate::io::parquet::{Chunk, Columns};
use crate::io::{
    BatchId, Dispatched, HeldRefusal, IoError, OwnedRecord, Rejection, RejectionKind, SalvageTarget, SourceRecord,
};
use crate::memory_bank::{MemoryGrant, TooLarge};
use crate::metrics::MetricsHandle;
use crate::plan::config::{Answer, Payload};
use crate::runtime::commit::WaitsOn;
use crate::runtime::handoff::{BlockCause, Ready, Report, Taken};
use crate::topology::{CompiledTopology, route_masks};

use super::encode::{
    Arrived, Columnar, Egress, Encoded, Ingest, OutputFilter, RouteFilter, RouteTap, Senders, run_and_encode,
};
use super::refusals::{RefusalRing, report_rejections};
use super::{
    Attempt, DROPPED_EXCEPTION, DROPPED_REJECTED, DROPPED_UNMATCHED, DROPPED_UNPROCESSABLE, DestinationTarget, HandOff,
    Lane, Outcomes, Output, PANICKED, ParkedTake, Processed, Refused, RouteRows, Salvage, Transform, Turn,
    UNMATCHED_MESSAGE, Waiting, block_reason, dest_name, failed_block_reason, idle_capped_pool, slices, undeliverable,
    unmatched_block_reason, unprocessable_block_reason,
};
use crate::io::DecodedBatch;
use crate::plan::exec::PlanMetrics;
use crate::plan::fields::SOURCE_BYTES;

impl Transform {
    /// One thread of the transform pool, draining `lanes`. `start_at` staggers where each thread begins its scan, so
    /// they do not all contend on the same lane.
    pub fn new(
        lanes: Vec<Arc<Lane>>,
        ready: Arc<Ready>,
        start_at: usize,
        topology: Arc<CompiledTopology>,
        destinations: Vec<DestinationTarget>,
        memory: MemoryBudget,
        metrics: MetricsHandle,
    ) -> Transform {
        Transform {
            next_lane: if lanes.is_empty() { 0 } else { start_at % lanes.len() },
            lanes,
            ready,
            salvage: Vec::new(),
            metrics,
            plan_metrics: HashMap::new(),
            columnar: Columnar::of(&topology),
            topology,
            destinations,
            pool: idle_capped_pool(&memory, 1),
            memory,
            captures: None,
            capture_filters: HashMap::new(),
            refusals: Arc::new(RefusalRing::default()),
            streams: None,
            slice_bytes: crate::startup_config::slice_bytes(),
            fault: None,
        }
    }

    /// Account what this thread's Parsers produce and what its sources receive unmatched to `streams`, which the
    /// deployment's report drains. Attached like `captures`, since only a deployment has a leader to report to.
    pub fn with_streams(mut self, streams: Arc<crate::runtime::streams::Streams>) -> Transform {
        self.streams = Some(streams);
        self
    }

    /// Watch `captures` for sessions naming any of this thread's lanes. Attached rather than taken by `new`, since
    /// only a deployment ever has one: a capture is invited by the leader.
    pub fn with_captures(mut self, captures: Arc<crate::worker::capture::session::Captures>) -> Transform {
        self.captures = Some(captures);
        self
    }

    /// Share `refusals` with the rest of this deployment, in place of the private ring `new` gave it -- see
    /// [`Reader::with_refusals`].
    pub(crate) fn with_refusals(mut self, refusals: Arc<RefusalRing>) -> Transform {
        self.refusals = refusals;
        self
    }

    /// One of `threads` transform threads sharing the budget: its pool keeps idle at most its share of half of it.
    pub(crate) fn with_threads(mut self, threads: usize) -> Transform {
        self.pool = idle_capped_pool(&self.memory, threads);
        self
    }
}

impl Transform {
    /// The next batch to run and the lane it came from: a parked batch before anything queued, since its offsets are
    /// older. A lane whose parked batch waits on a full queue is passed over whole, and its reader is told once the
    /// wait has become a stall. Scans every lane once, then waits up to `pop_timeout` for any of them to have work,
    /// or for a queue to free room.
    fn take_next(&mut self, pop_timeout: Duration) -> Option<Turn> {
        // Read before the scan: a batch that arrives while it runs must not be waited past.
        let seen = self.ready.seen();
        for _ in 0..self.lanes.len() {
            let i = self.next_lane;
            self.next_lane = (self.next_lane + 1) % self.lanes.len();
            let destinations = &self.destinations;
            let take_room = |dest: DestId, bytes: usize| match destinations.iter().find(|d| d.id == dest) {
                Some(d) => d.destination.try_take(bytes),
                None => Ok(Some(MemoryGrant::nothing())),
            };
            match self.lanes[i].take_parked(take_room) {
                ParkedTake::Batch(u, room) => {
                    return Some(Turn {
                        lane: i,
                        batch: u.batch,
                        records: u.records,
                        unprocessable: u.unprocessable,
                        waiting_since: u.waiting.map(|w| w.since),
                        processed: u.processed,
                        room,
                    });
                }
                ParkedTake::Waiting(w) => {
                    if !w.hold_reported && w.since.elapsed() >= w.stall_after {
                        self.lanes[i].note_hold_reported(w.dest, w.since);
                        self.lanes[i].reports.send(Report::Block(
                            BlockCause::Waiting,
                            undeliverable(&format!(
                                "destination {} has had no room for {:?}",
                                dest_name(&self.destinations, w.dest),
                                w.stall_after
                            )),
                        ));
                    }
                    continue;
                }
                ParkedTake::Held => {
                    if let (Some(captures), Some(name)) = (&self.captures, &self.lanes[i].source_name)
                        && captures.watching(name)
                    {
                        self.lanes[i].show_held(captures, name);
                    }
                    continue;
                }
                ParkedTake::Nothing => {}
            }
            // No wait per lane: another may already have work, and the wait below covers all of them at once.
            if let Taken::Batch(b) = self.lanes[i].batches.pop(Duration::ZERO) {
                return Some(Turn {
                    lane: i,
                    batch: b.batch,
                    records: b.records,
                    unprocessable: false,
                    waiting_since: None,
                    processed: None,
                    room: None,
                });
            }
        }
        self.ready.wait_past(seen, pop_timeout);
        None
    }

    /// One turn: take a batch -- an undelivered one, or the next off some lane's queue -- run it, hand the rows on,
    /// and report to the lane it came from.
    pub fn step(&mut self, pop_timeout: Duration) -> Result<usize, IoError> {
        let Some(mut turn) = self.take_next(pop_timeout) else {
            // An idle turn is what collects completions.
            self.collect()?;
            return Ok(0);
        };
        if turn.unprocessable {
            // Back for room or after a failed hand-over: no pipeline runs it again.
            return self.divert_unprocessable(turn);
        }
        let (lane, batch) = (self.lanes[turn.lane].clone(), turn.batch);
        let reports = lane.reports.clone();
        let source_label = lane.source_id.to_string();
        // Opened once there is a batch, so an idle turn's wait is not timed as a transform.
        let _span = tracing::trace_span!(
            target: "pipelines",
            "a transform",
            subject = lane.source_name.as_deref().unwrap_or(&source_label),
            batch
        )
        .entered();

        let row_count = turn.records.len();
        let processed = match turn.processed.take() {
            // Its pipelines ran clean already; the rows waited only for room.
            Some(processed) => processed,
            None => {
                let process_start = std::time::Instant::now();
                let mut out = Output::default();
                let outcome = catch_unwind(AssertUnwindSafe(|| self.process_batch(&lane, &turn.records, &mut out)));
                self.metrics.incr_seconds(
                    "smeltr_tick_process_seconds_total",
                    &[("source", source_label.as_str())],
                    process_start.elapsed().as_secs_f64(),
                );
                self.metrics
                    .incr("smeltr_tick_batches_total", &[("source", source_label.as_str())], 1);
                if let Some(limit) = self.memory.limit() {
                    self.metrics
                        .gauge("smeltr_memory_peak_bytes", &[], self.memory.peak() as f64);
                    self.metrics.gauge("smeltr_memory_budget_bytes", &[], limit as f64);
                }
                match outcome {
                    Ok(Ok(())) => {
                        tracing::trace!(
                            name: "transformed", target: "pipelines",
                            rows = row_count,
                            out = out.rows.values().map(Vec::len).sum::<usize>(),
                            destinations = out.rows.len(),
                            "a batch ran through its routes and pipelines"
                        );
                        Processed {
                            dests: lane.destinations.clone(),
                            rows: out.rows,
                            outcomes: out.outcomes,
                        }
                    }
                    // Only a new config clears it: the same rows meet the same routes and pipelines, and block the
                    // same way.
                    Ok(Err(held)) => {
                        tracing::trace!(
                            name: "held", target: "pipelines",
                            rows = row_count,
                            "a pipeline blocked a batch, so it is held until a new config is deployed"
                        );
                        lane.park_held(
                            batch,
                            turn.records,
                            std::mem::take(&mut out.blocking),
                            self.captures.as_ref(),
                        );
                        reports.send(Report::Block(BlockCause::Held, held.message.clone()));
                        return Err(held);
                    }
                    Err(panic) => {
                        // The same records meet the same pipelines, so a second attempt would panic the same way.
                        // What the routes produced before the panic goes with `out`. The panic itself is logged by the
                        // hook; this is what became of the batch.
                        self.metrics
                            .incr("smeltr_batches_poisoned_total", &[("source", source_label.as_str())], 1);
                        let panic = crate::logs::panic_text(&*panic);
                        tracing::error!(
                            name: "batch_poisoned", target: "pipelines",
                            subject = lane.source_name.as_deref().unwrap_or(&source_label),
                            rows = row_count,
                            %panic,
                            "a batch made the pipelines panic, so it is answered as unprocessable rather than tried again"
                        );
                        let turn = Turn {
                            waiting_since: None,
                            ..turn
                        };
                        return self.divert_unprocessable(turn);
                    }
                }
            }
        };
        let t = std::time::Instant::now();
        let routed_nowhere = processed.dests.is_empty();
        let mut outcomes = match self.hand_off(turn, processed) {
            Err(e) => {
                reports.send(Report::Block(BlockCause::Waiting, undeliverable(&e)));
                return Err(e);
            }
            // Parked, not blocked: the reader learns of a wait only once it has become a stall.
            Ok(HandOff::Parked) => {
                tracing::trace!(
                    name: "parked", target: "pipelines",
                    "a destination has no room, so the batch waits for it"
                );
                self.metrics.incr(
                    "smeltr_batches_waiting_for_room_total",
                    &[("source", source_label.as_str())],
                    1,
                );
                return Ok(0);
            }
            Ok(HandOff::Delivered(outcomes)) => outcomes,
        };
        if routed_nowhere {
            reports.send(Report::Acked {
                batch,
                by: WaitsOn::Transform,
            });
        }
        if let (Some(streams), Some(name)) = (&self.streams, &lane.source_name) {
            streams.saw_senders(name, std::mem::take(&mut outcomes.senders));
        }
        self.count_outcomes(&source_label, outcomes);
        self.metrics.incr_seconds(
            "smeltr_tick_flush_seconds_total",
            &[("source", source_label.as_str())],
            t.elapsed().as_secs_f64(),
        );
        reports.send(Report::Release);
        self.collect()?;
        Ok(row_count)
    }

    /// Collect completions, holding the source if a destination cannot be asked: the rows are its own, but the worker
    /// cannot learn they were delivered and must stop reading until it can.
    pub fn collect(&mut self) -> Result<(), IoError> {
        if let Err(e) = self.collect_completions() {
            // Every lane this thread serves: the destination it could not ask is one they all deliver through.
            for lane in &self.lanes {
                lane.reports.send(Report::Block(BlockCause::Waiting, undeliverable(&e)));
            }
            return Err(e);
        }
        Ok(())
    }

    /// Hand each of `processed.dests` its rows of this batch without waiting for the acknowledgment: once, in one
    /// call, the turn having ended clean. A routed batch asks every destination its lane reaches, including ones it
    /// has nothing for: `track` put all of them on the batch's waiting list at poll time, and one handed nothing
    /// completes at once. An unprocessable one asks only where its answer sends it: the reader has stopped waiting on
    /// the rest.
    fn hand_off(&mut self, turn: Turn, processed: Processed) -> Result<HandOff, IoError> {
        let Turn {
            lane,
            batch: id,
            records,
            unprocessable,
            waiting_since,
            processed: _,
            mut room,
        } = turn;
        let Processed {
            dests,
            mut rows,
            outcomes,
        } = processed;
        for (at, &dest_id) in dests.iter().enumerate() {
            let Some(i) = self.destinations.iter().position(|d| d.id == dest_id) else {
                // `deploy` gives every thread a handle for every destination, so this is a transform built by hand with
                // a short list. Parked like any other failed hand-over: the batch is tracked, and dropping it here
                // would leave its reader waiting forever.
                self.lanes[lane].park_retry(id, records, unprocessable);
                return Err(IoError::transient(format!(
                    "destination {dest_id} is reachable from this source but this thread has no handle for it"
                )));
            };
            let mut these = rows.remove(&dest_id).unwrap_or_default();
            let stall_after = self.destinations[i].destination.stall_after();
            // The room the batch waited on was taken on its first destination, for these rows or, when they go in
            // parts, for the first part.
            let mut taken = room.take().filter(|_| at == 0);
            // The rows past the part handed over now, where they go in parts.
            let mut rest: Vec<OwnedRecord> = Vec::new();
            loop {
                let bytes = crate::io::held_bytes(&these);
                // A batch with nothing for a destination is still handed over, so that it completes there.
                let room = match taken.take_if(|r| r.bytes == bytes) {
                    Some(r) => Ok(Some(r.grant)),
                    None if these.is_empty() => Ok(Some(MemoryGrant::nothing())),
                    None => self.destinations[i].destination.try_take(bytes),
                };
                let grant = match room {
                    Ok(Some(grant)) => grant,
                    // Room is taken before `send`, so rows with no room wait for it without the pipelines running
                    // again. Every pool thread is woken when room frees, so a batch that ran its pipelines again on
                    // each wake would run them once per thread. An unprocessable batch keeps no rows: its answer is
                    // made again cheaply.
                    Ok(None) => {
                        these.append(&mut rest);
                        // The room this part needs, not the rest's too: that could be more than the destination ever
                        // holds, and the wait would end at once.
                        let waiting = Waiting {
                            dest: dest_id,
                            bytes,
                            since: waiting_since.unwrap_or_else(std::time::Instant::now),
                            stall_after,
                            hold_reported: false,
                        };
                        rows.insert(dest_id, these);
                        let processed = (!unprocessable).then(|| Processed {
                            dests: dests[at..].to_vec(),
                            rows,
                            outcomes,
                        });
                        self.lanes[lane].park_waiting(id, records, waiting, unprocessable, processed);
                        return Ok(HandOff::Parked);
                    }
                    // More than the destination could ever hold at once: handed over in parts that fit, each
                    // waiting for room like any delivery unit. A row too large on its own meets the `Unprocessable`
                    // answer, alone.
                    Err(too_large) => {
                        self.lanes[lane].owed.in_parts(id, dest_id);
                        let fits = fitting(&these, too_large.most);
                        let mut tail = these.split_off(fits.max(1));
                        tail.append(&mut rest);
                        rest = tail;
                        if fits == 0 {
                            let row = these.pop().expect("a delivery unit too large holds a row");
                            self.answer_too_large(lane, id, dest_id, row, too_large);
                            these = std::mem::take(&mut rest);
                            if these.is_empty() {
                                break;
                            }
                        }
                        continue;
                    }
                };
                let count = these.len() as u64;
                match self.destinations[i].destination.send(id, these, grant) {
                    Ok((dispatched, refused)) => self.handed(lane, id, dest_id, dispatched, refused),
                    Err(e) => {
                        let dest_label = dest_id.to_string();
                        self.metrics.incr(
                            "smeltr_rows_send_failed_total",
                            &[("destination", dest_label.as_str())],
                            count,
                        );
                        // Only this batch is run again: the batches already handed over are egress's to re-send. A
                        // destination earlier in this loop may already hold this one, so the re-run duplicates there,
                        // as at-least-once delivery allows.
                        self.lanes[lane].park_retry(id, records, unprocessable);
                        return Err(e);
                    }
                }
                if rest.is_empty() {
                    break;
                }
                these = std::mem::take(&mut rest);
            }
            // Every part is handed over: the destination is done with the batch once they are.
            if self.lanes[lane].owed.handed_parts(id, dest_id) {
                self.acked(lane, id, dest_id);
            }
        }
        Ok(HandOff::Delivered(outcomes))
    }

    /// `dest` took its delivery unit of `batch`. In flight, it is owed until its completion. Refusals it answered with
    /// at once are a delivery unit of their own, answered now by its answer to `Refused`; a destination that finished
    /// inside `send` answers for all of them there, and nothing will report it later.
    fn handed(&mut self, lane: usize, batch: BatchId, dest: DestId, dispatched: Dispatched, refused: Vec<Rejection>) {
        // Recorded before anything can report it: `collect_completions` has only the batch id to go on.
        if dispatched == Dispatched::InFlight {
            self.owe(lane, batch, dest);
        } else {
            let dest_label = dest.to_string();
            self.metrics
                .incr("smeltr_flushes_total", &[("destination", dest_label.as_str())], 1);
        }
        if dispatched == Dispatched::Complete || !refused.is_empty() {
            self.owe(lane, batch, dest);
            self.answer_refusals(lane, batch, dest, refused);
        }
    }

    /// Ask every destination what it has finished with, answer for what each refused, and tell the reader.
    pub(crate) fn collect_completions(&mut self) -> Result<(), IoError> {
        for s in std::mem::take(&mut self.salvage) {
            if let Some(s) = self.offer_salvage(s) {
                self.salvage.push(s);
            }
        }
        for i in 0..self.destinations.len() {
            let dest = self.destinations[i].id;
            for held in self.destinations[i].destination.take_held() {
                self.note_held(dest, held);
            }
            for c in self.destinations[i].destination.poll_completions()? {
                // Egress sends undelivered records again and reports the batch once they are delivered; this is never
                // handed them.
                debug_assert!(
                    c.undelivered.is_none(),
                    "batch {} reached the runtime with rows undelivered",
                    c.batch
                );
                // A completion names only its batch, so the lane is the one where `dest` owes something of it.
                let Some(lane) = self.owing(c.batch, dest) else {
                    // Unreachable: nothing else takes an entry out. Dropping the report would leave the batch
                    // outstanding forever, so say so rather than lose it silently.
                    tracing::error!(
                        name: "completion_unclaimed", target: "pipelines",
                        subject = %dest,
                        batch = c.batch,
                        "a destination completed a batch this thread never dispatched, so its reader will wait for it"
                    );
                    continue;
                };
                self.answer_refusals(lane, c.batch, dest, c.rejections);
            }
        }
        Ok(())
    }

    /// `dest` took one more delivery unit of `batch`. Recorded before anything can report it: a completion carries only
    /// the batch id.
    fn owe(&self, lane: usize, batch: BatchId, dest: DestId) {
        self.lanes[lane].owed.owe(batch, dest);
    }

    /// The lane `dest` still owes something of `batch` on.
    fn owing(&self, batch: BatchId, dest: DestId) -> Option<usize> {
        self.lanes.iter().position(|l| l.owed.owes(batch, dest))
    }

    /// One of `dest`'s delivery units of `batch` is answered for. The last tells the reader `dest` is done with the
    /// batch.
    fn settle(&self, lane: usize, batch: BatchId, dest: DestId) {
        if self.lanes[lane].owed.settle(batch, dest) {
            self.acked(lane, batch, dest);
        }
    }

    /// Tell the reader `dest` is done with `batch`.
    fn acked(&self, lane: usize, batch: BatchId, dest: DestId) {
        self.lanes[lane].reports.send(Report::Acked {
            batch,
            by: WaitsOn::Destination(dest),
        });
    }

    /// `dest` refused rows of `batch` and keeps them to send again, since it is set to block: the source blocks until
    /// they are delivered. Counted each time, as each is a refusal.
    fn note_held(&mut self, dest: DestId, held: HeldRefusal) {
        let Some(lane) = self.owing(held.batch, dest) else {
            return;
        };
        let Some(first) = held.rejections.first() else {
            return;
        };
        let name = dest_name(&self.destinations, dest);
        let why = block_reason(&name, &first.reason);
        let rows: Vec<(usize, String)> = held.rejections.into_iter().map(|r| (r.doc, r.reason)).collect();
        report_rejections(
            &self.metrics,
            &self.refusals,
            self.lanes[lane].source_id,
            dest,
            &name,
            &rows,
        );
        self.lanes[lane].reports.send(Report::Block(BlockCause::Refused, why));
    }

    /// One of `dest`'s delivery units of `batch` came back with `rejections`: its answer to `Refused` answers for those
    /// it refused, its group's `Unprocessable` answer for those too large for it, and then the delivery unit is
    /// settled. A DLQ answers for rows it was sent in salvage the same way, so DLQs
    /// chain.
    fn answer_refusals(&mut self, lane: usize, batch: BatchId, dest: DestId, rejections: Vec<Rejection>) {
        let (too_large, rejections): (Vec<_>, Vec<_>) =
            rejections.into_iter().partition(|r| r.kind == RejectionKind::TooLarge);
        if !too_large.is_empty() {
            // Answered apart, as a delivery unit of their own, so the refused rows still settle this one.
            self.owe(lane, batch, dest);
            let answer = self.topology.on_exception.answer(&ExceptionKind::Unprocessable).clone();
            self.answer_undelivered(lane, batch, dest, too_large, answer, Answering::TooLarge);
        }
        if rejections.is_empty() {
            self.settle(lane, batch, dest);
            return;
        }
        let rows: Vec<(usize, String)> = rejections.iter().map(|r| (r.doc, r.reason.clone())).collect();
        let name = dest_name(&self.destinations, dest);
        report_rejections(
            &self.metrics,
            &self.refusals,
            self.lanes[lane].source_id,
            dest,
            &name,
            &rows,
        );
        let answer = self
            .destinations
            .iter()
            .find(|d| d.id == dest)
            .map_or(Answer::Block, |d| d.on_reject.clone());
        self.answer_undelivered(lane, batch, dest, rejections, answer, Answering::Refused);
    }

    /// A row of `batch` for `dest` that is larger alone than `dest` could ever hold: answered as `Unprocessable` is,
    /// as one delivery unit of its own.
    fn answer_too_large(&mut self, lane: usize, batch: BatchId, dest: DestId, row: OwnedRecord, why: TooLarge) {
        let name = dest_name(&self.destinations, dest);
        tracing::error!(
            name: "record_too_large", target: "pipelines",
            subject = %self.lanes[lane].source_id,
            destination = name,
            %why,
            "a record is larger than its destination can hold, so it meets the Unprocessable answer rather than waiting forever"
        );
        self.owe(lane, batch, dest);
        let answer = self.topology.on_exception.answer(&ExceptionKind::Unprocessable).clone();
        let rejection = Rejection {
            doc: 0,
            reason: format!("destination {name} cannot hold it: {why}"),
            kind: crate::io::RejectionKind::TooLarge,
            record: Some(row),
        };
        self.answer_undelivered(lane, batch, dest, vec![rejection], answer, Answering::TooLarge);
    }

    /// Answer `own`, rows of one of `dest`'s delivery units of `batch` that were not delivered, as `answer` says, and
    /// settle the delivery unit once they are answered for.
    fn answer_undelivered(
        &mut self,
        lane: usize,
        batch: BatchId,
        dest: DestId,
        own: Vec<Rejection>,
        answer: Answer,
        why: Answering,
    ) {
        let reports = self.lanes[lane].reports.clone();
        match answer {
            Answer::Drop => {
                let source_label = self.lanes[lane].source_id.to_string();
                let reason = match why {
                    Answering::Refused => DROPPED_REJECTED,
                    Answering::TooLarge => DROPPED_UNPROCESSABLE,
                };
                self.metrics.incr(
                    "smeltr_rows_dropped_total",
                    &[("source", source_label.as_str()), ("reason", reason)],
                    own.iter().map(Rejection::rows).sum(),
                );
                // A row a DLQ drops had been refused once already: it is lost, not just refused.
                let lost = own
                    .iter()
                    .filter(|r| r.record.as_ref().is_some_and(|rec| rec.salvaged))
                    .map(Rejection::rows)
                    .sum();
                self.note_lost(dest, lost);
                self.settle(lane, batch, dest);
            }
            Answer::Deliver(dlqs) => {
                let mut rows = Vec::with_capacity(own.len());
                for r in own {
                    // Without its record -- a transport that keeps none -- the row has nothing to send.
                    match r.record {
                        // It may wait on a full DLQ long after its batch is done, so it holds none of the batch.
                        Some(mut rec) => {
                            let riders = std::mem::take(&mut rec.riders);
                            let value = rec.value.clone();
                            rows.push(OwnedRecord {
                                columns: rec.columns.as_ref().map(Columns::alone),
                                ..rec
                            });
                            // Riders go on as themselves, each with the value they shared.
                            for rider in riders {
                                rows.push(OwnedRecord {
                                    value: value.clone(),
                                    columns: rider.columns.as_ref().map(Columns::alone),
                                    ..rider
                                });
                            }
                        }
                        None => {
                            for &dlq in &dlqs {
                                self.note_lost(dlq, 1);
                            }
                        }
                    }
                }
                let s = Salvage {
                    lane,
                    batch,
                    dest,
                    rows,
                    left: dlqs,
                };
                if let Some(s) = self.offer_salvage(s) {
                    self.salvage.push(s);
                }
            }
            // A destination that holds its own refusals reports them held, not done. One that does not cannot send them
            // again, so the delivery unit is never settled and the source stays blocked until a redeploy. Load refuses
            // ignore and tag: no destination is left to carry the row.
            Answer::Block | Answer::Ignore | Answer::Tag => {
                reports.send(match why {
                    Answering::Refused => Report::Block(
                        BlockCause::Refused,
                        block_reason(&dest_name(&self.destinations, dest), &own[0].reason),
                    ),
                    Answering::TooLarge => {
                        Report::Block(BlockCause::Held, unprocessable_block_reason(own.len(), &own[0].reason))
                    }
                });
            }
        }
    }

    /// Hand `s`'s rows to each DLQ still left, and settle the refusing destination's delivery unit once every one has
    /// them. Each DLQ that takes them is reported owed first, on the same channel, so the reader never sees the batch
    /// done while a DLQ still has them. A DLQ answers for what it refuses with its own policy, so DLQs chain. Answers
    /// what is left to try, if a DLQ's queue had no room.
    fn offer_salvage(&mut self, mut s: Salvage) -> Option<Salvage> {
        let reports = self.lanes[s.lane].reports.clone();
        let mut still = Vec::new();
        for dlq in std::mem::take(&mut s.left) {
            let payload = self.topology.payload(dlq);
            // Each row as this DLQ is to be sent it; a row a rule already sent here is not sent again.
            let mut rows: Vec<OwnedRecord> = Vec::new();
            // A source record's bytes, by address, to the row that carries them: its rows share one copy.
            let mut carriers: HashMap<*const u8, usize> = HashMap::new();
            for r in &s.rows {
                let Some(out) = r.salvage_for(dlq, &payload) else {
                    continue;
                };
                let at = out.value.as_ptr();
                let mut row = OwnedRecord::from(&out);
                // A DLQ further down may write the form the row was sent in, which only its own value holds.
                if r.unfit.is_none() && !row.kept.iter().any(|(p, _)| *p == r.payload) {
                    row.kept.push((r.payload.clone(), r.value.as_slice().into()));
                }
                // A DLQ that writes source bytes gets each source record once; its other rows ride along.
                if matches!(payload, Payload::Bytes { .. }) && !row.value.is_empty() {
                    if let Some(&carrier) = carriers.get(&at) {
                        row.value = Vec::new();
                        rows[carrier].riders.push(row);
                        continue;
                    }
                    carriers.insert(at, rows.len());
                }
                rows.push(row);
            }
            if rows.is_empty() {
                continue;
            }
            let bytes = crate::io::held_bytes(&rows);
            let offered: u64 = rows.iter().map(OwnedRecord::rows).sum();
            // No handle for a DLQ is a transform built by hand with a short list; a deployed one holds every
            // destination its source reaches, DLQs included.
            let Some(slot) = self.destinations.iter().position(|d| d.id == dlq) else {
                self.note_lost(dlq, offered);
                continue;
            };
            let handle = &mut self.destinations[slot].destination;
            let grant = match handle.try_take(bytes) {
                Ok(Some(grant)) => grant,
                Ok(None) => {
                    still.push(dlq);
                    continue;
                }
                // Refused rows larger together than the DLQ could ever hold: they would wait for room forever.
                Err(too_large) => {
                    tracing::error!(
                        name: "salvage_too_large", target: "pipelines",
                        subject = %dlq,
                        %too_large,
                        "refused records are larger than their dead-letter destination can hold, so they are lost"
                    );
                    self.note_lost(dlq, offered);
                    continue;
                }
            };
            match handle.send(s.batch, rows, grant) {
                Ok((dispatched, refused)) => {
                    reports.send(Report::Owes {
                        batch: s.batch,
                        dest: dlq,
                    });
                    let refused_rows: u64 = refused.iter().map(Rejection::rows).sum();
                    self.note_salvaged(dlq, offered - refused_rows);
                    self.handed(s.lane, s.batch, dlq, dispatched, refused);
                }
                Err(_) => still.push(dlq),
            }
        }
        if still.is_empty() {
            self.settle(s.lane, s.batch, s.dest);
            return None;
        }
        s.left = still;
        Some(s)
    }

    /// Route `records`, run every matched pipeline, and put each route's rows in `out`. The records run in slices of
    /// about `slice_bytes` each, one after another, so a step's columns stay in cache for the next. An `IoError` here
    /// is a block only a new config clears -- an exception answered with block -- and names it. Nothing is handed over.
    ///
    /// A memory refusal is resolved here rather than reported: the range that refused is halved and re-run, down to a
    /// single record, and only a record that will not fit alone leaves the pipeline. Backing off would retry the same
    /// allocation forever; diverting the batch would punish a whole poll for one oversized record.
    fn process_batch(&mut self, lane: &Lane, records: &[SourceRecord], out: &mut Output) -> Result<(), IoError> {
        // A handle of its own, so `self` stays free to be borrowed mutably below.
        let topology = Arc::clone(&self.topology);
        let id_fields = &topology.id_fields;

        // Each split strictly shrinks its range, so this reaches single records at worst. Later ranges pushed first, so
        // delivery follows source order.
        let mut pending: Vec<Attempt> = slices(records, self.slice_bytes)
            .into_iter()
            .rev()
            .map(|(start, end)| Attempt {
                start,
                end,
                resume_from: 0,
                now: None,
            })
            .collect();
        // Every record counts its stream key once, whichever routes take it.
        if let (Some(streams), Some(name), Some(field)) = (&self.streams, &lane.source_name, lane.meta.stream_field())
            && streams.counts_stream(name, field)
        {
            out.outcomes
                .senders
                .count_rows(field, records.iter().map(|r| lane.meta.stream_key(r)).enumerate());
        }
        let mut diverted = 0usize;
        let mut refusal = None;
        while let Some(mut attempt) = pending.pop() {
            attempt.now.get_or_insert_with(DateTime::now);
            let Refused { resume_from, over } = match self.run_attempt(lane, records, &attempt, id_fields, out)? {
                None => continue,
                Some(refused) => refused,
            };
            if attempt.end - attempt.start <= 1 {
                self.divert_over_budget(lane, attempt.start, &records[attempt.start..attempt.end], &over, out)?;
                diverted += records[attempt.start..attempt.end].len();
                refusal.get_or_insert(over);
                continue;
            }
            self.metrics.incr(
                "smeltr_memory_splits_total",
                &[("source", lane.source_id.to_string().as_str())],
                1,
            );
            let mid = attempt.start + (attempt.end - attempt.start) / 2;
            pending.push(Attempt {
                start: mid,
                end: attempt.end,
                resume_from,
                now: attempt.now,
            });
            pending.push(Attempt {
                start: attempt.start,
                end: mid,
                resume_from,
                now: attempt.now,
            });
        }
        if let Some(over) = refusal {
            tracing::error!(
                name: "records_over_budget", target: "pipelines",
                subject = %lane.source_id,
                records = diverted,
                over = %over,
                "records do not fit the memory budget on their own, so they are diverted rather than retried forever"
            );
        }
        if let Some(fault) = self.fault {
            fault();
        }
        Ok(())
    }

    /// One range of records through routing and every route it still owes, or the refusal that stopped it.
    ///
    /// A route allocates everything inside `run_and_encode` and puts nothing in `out` until that returns, so a
    /// refusal there has produced nothing for that route. Routes before it have their rows in `out` for the whole
    /// range; `resume_from` keeps the retry from producing them twice.
    fn run_attempt(
        &mut self,
        lane: &Lane,
        records: &[SourceRecord],
        attempt: &Attempt,
        id_fields: &[(DestId, String)],
        out: &mut Output,
    ) -> Result<Option<Refused>, IoError> {
        let held_idle = self.pool.holds_idle();
        let empty = self.pool.empty_like();
        let mut pool = std::mem::replace(&mut self.pool, empty);
        match self.run_attempt_in(&mut pool, lane, records, attempt, id_fields, out) {
            // A refusal drops the pool instead: what it holds is charged, and the retry needs the room. When idle
            // buffers took part, the same range runs once more without them, as `BufferPool::fresh` asks again.
            Ok(Some(refused)) if held_idle => {
                drop(pool);
                let again = Attempt {
                    resume_from: refused.resume_from,
                    ..*attempt
                };
                self.run_attempt(lane, records, &again, id_fields, out)
            }
            Ok(Some(refused)) => Ok(Some(refused)),
            result => {
                pool.trim();
                self.pool = pool;
                result
            }
        }
    }

    /// `run_attempt`, allocating from `pool`.
    fn run_attempt_in(
        &mut self,
        pool: &mut BufferPool,
        lane: &Lane,
        records: &[SourceRecord],
        attempt: &Attempt,
        id_fields: &[(DestId, String)],
        out: &mut Output,
    ) -> Result<Option<Refused>, IoError> {
        let slice = &records[attempt.start..attempt.end];
        let mut errors = ErrorSink::new();
        let began = std::time::Instant::now();

        // Routing, every route's pipeline and every delivery rule read the same `now()`, the one a split carries over.
        let now = attempt.now.unwrap_or_else(DateTime::now);
        let routed = buffer::catch_over_budget(|| {
            let mut decoded = lane.meta.decode(
                slice,
                None::<&[&str]>,
                lane.writers.as_ref(),
                lane.source_name.as_deref(),
                pool,
            );
            let masks = {
                let mut ctx = Ctx::at(pool, &mut errors, now);
                route_masks(&self.topology.routes, lane.source_id, &mut decoded.batch, &mut ctx)
            };
            (decoded, masks)
        });
        let (mut decoded, masks) = match routed {
            Ok(routed) => routed,
            Err(over) => {
                return Ok(Some(self.abandon(lane, began, attempt.resume_from, over)));
            }
        };

        // A capture sees what this batch is about to be run over: after decode, before any pipeline, so what it
        // keeps is the record as it arrived. A worker nobody is debugging answers `watching` from one atomic load
        // and takes no lock. A full session drops rather than blocking, so watching a flow can never slow it.
        if let (Some(captures), Some(name)) = (&self.captures, &lane.source_name)
            && captures.watching(name)
        {
            captures.tap(name, slice, &lane.meta, &decoded);
        }
        let ran = 'routes: {
            let rows = decoded.rows();
            // Which rows a route took: the union of every mask, since routing leaves `SLOT_LIVE` as it came. Over every
            // route, including the ones a resumed attempt skips -- those matched on the attempt that was refused.
            let mut taken = vec![0u64; bits::words_for(rows)];
            for (_, mask) in &masks {
                bits::or_assign(&mut taken, mask.bool().expect("a route mask is Bool").values, rows);
            }

            tracing::trace!(
                name: "routing", target: "pipelines",
                records = rows,
                routes = masks.len(),
                taken = bits::popcount(&taken),
                "routing decided which routes take which records"
            );

            // Before any pipeline runs: the retry meets the same rows and the same routes, so running them now is work
            // the block throws away on every attempt until a redeploy.
            if *self.topology.on_exception.answer(&ExceptionKind::Unmatched) == Answer::Block {
                let unmatched = rows - bits::popcount(&taken);
                if unmatched > 0 {
                    self.key_unmatched(lane, slice, &decoded, &taken);
                    for (_, mask) in masks {
                        mask.reclaim(pool);
                    }
                    out.blocking = (decoded.payloads_of((0..rows).filter(|&i| !bits::get_row(&taken, i))))
                        .map(|p| (attempt.start + p, UNMATCHED_MESSAGE.to_string()))
                        .collect();
                    let msg = unmatched_block_reason(unmatched);
                    break 'routes Err(IoError::transient(msg));
                }
            }

            // Every mask reaches `reclaim`, including the ones this attempt skips and the ones a refusal leaves behind:
            // `Column`'s `Drop` asserts against a column dropped still holding buffers.
            let mut masks = masks.into_iter().peekable();
            // Each record and source bytes destination it was written to, over every route of the batch: a record's bytes
            // go once.
            let mut delivered: HashSet<(usize, DestId)> = HashSet::new();
            let fields = self.topology.text_fields();
            let kept = self.topology.kept_bytes(&lane.meta);
            let at_destinations = self.captures.as_ref().map_or_else(Vec::new, |c| c.at_destinations());
            self.capture_filters.retain(|(session, admission, _), _| {
                at_destinations
                    .iter()
                    .any(|at| at.session == *session && at.admission == *admission)
            });
            while let Some((route_idx, mask)) = masks.next() {
                if route_idx < attempt.resume_from {
                    mask.reclaim(pool);
                    continue;
                }
                let pipeline_id = self.topology.routes[route_idx].pipeline;
                let plan = self
                    .topology
                    .plan_for(lane.source_id, pipeline_id)
                    .expect("compile_topology validated every route's pipeline id");
                let plan_metrics = (self.plan_metrics.entry((lane.source_id, pipeline_id)))
                    .or_insert_with(|| PlanMetrics::of(plan, &self.metrics));
                let taps = Self::route_taps(
                    &mut self.capture_filters,
                    self.captures.as_deref(),
                    &self.destinations,
                    &at_destinations,
                    &self.topology,
                    route_idx,
                );
                // The one batch this interval describes for the leader (`runtime::streams::Streams::due`): its Parsers
                // tally what they produce, which every other batch skips. A batch the route took no row of is not it.
                let taken_by_route = mask.bool().expect("a route mask is Bool").values;
                let matched = bits::popcount(taken_by_route) as u64;
                let mut took = Vec::with_capacity(matched as usize);
                bits::for_each_set(taken_by_route, rows, |i| took.push(i));
                let matched_bytes: u64 = (decoded.payloads_of(took.into_iter()))
                    .map(|p| slice[p].read_size() as u64)
                    .sum();
                let took_rows = matched > 0;
                let observed = match (&self.streams, &lane.source_name) {
                    (Some(streams), Some(name)) if took_rows && streams.due(route_idx) => Some((streams, name)),
                    _ => None,
                };
                let mut tally = observed.map(|_| crate::core::tally::FieldTally::new());
                let counted = match (&self.streams, &lane.source_name) {
                    (Some(streams), Some(name)) if took_rows => streams.sender_fields(name, plan),
                    _ => Vec::new(),
                };
                // `place_unmatched` reads `decoded` after the last route, when there are rows it delivers.
                let unmatched_read = bits::popcount(&taken) < rows
                    && !self
                        .topology
                        .on_exception
                        .answer(&ExceptionKind::Unmatched)
                        .targets()
                        .is_empty();
                let last = masks.peek().is_none() && !unmatched_read;
                let docs = buffer::catch_over_budget(|| {
                    run_and_encode(
                        plan,
                        Ingest {
                            meta: &lane.meta,
                            decoded: &mut decoded,
                            last,
                            kept: &kept,
                            now,
                            tally: tally.as_mut(),
                            senders: (!counted.is_empty()).then_some(Senders {
                                tally: &mut out.outcomes.senders,
                                fields: &counted,
                                first: attempt.start,
                            }),
                        },
                        mask,
                        pool,
                        &mut errors,
                        plan_metrics,
                        Egress {
                            route: &self.topology.routes[route_idx],
                            id_fields,
                            dlq_of: &self.topology.dlq_of,
                            columns: Some(self.columnar.route(Some(route_idx as u32), &self.topology, &fields)),
                            taps: &taps,
                        },
                    )
                });
                let mut docs = match docs {
                    Ok(docs) => docs,
                    Err(over) => {
                        // The range is run again, split; one of those runs tallies in its place.
                        if let Some((streams, _)) = observed {
                            streams.not_run(route_idx);
                        }
                        for (_, unrun) in masks {
                            unrun.reclaim(pool);
                        }
                        break 'routes Ok(Some(self.abandon(lane, began, route_idx, over)));
                    }
                };
                if let (Some((streams, name)), Some(tally)) = (observed, &tally) {
                    streams.saw_parse(name, &self.topology.routes[route_idx].id, plan, tally);
                }
                if let Some(blocked) = &mut docs.blocking {
                    for (_, unrun) in masks {
                        unrun.reclaim(pool);
                    }
                    out.blocking = std::mem::take(&mut blocked.records)
                        .into_iter()
                        .map(|(i, why)| (attempt.start + i, why))
                        .collect();
                    let msg = failed_block_reason(blocked);
                    break 'routes Err(IoError::transient(msg));
                }
                out.outcomes.routes.insert(
                    route_idx,
                    RouteRows {
                        matched,
                        matched_bytes,
                        out: docs.rows.len() as u64,
                    },
                );
                let (dropped, no_rule, no_rule_dropped) = (docs.dropped, docs.no_rule, docs.no_rule_dropped);
                tracing::trace!(
                    name: "route_ran", target: "pipelines",
                    route = %self.topology.routes[route_idx].id,
                    route_name = %self.topology.routes[route_idx].name,
                    rows = docs.rows.len(),
                    dropped,
                    no_rule,
                    no_rule_dropped,
                    "a route ran its pipeline over the records it took"
                );
                if let Some(captures) = &self.captures {
                    for (tap, rows) in taps.iter().zip(std::mem::take(&mut docs.captured)) {
                        captures.offer_sent(&at_destinations[tap.at], rows);
                    }
                }
                let arrived = Arrived {
                    meta: &lane.meta,
                    records: slice,
                    decoded: Some(&decoded),
                };
                self.place_rows(out, docs, route_idx, &arrived, &mut delivered);
                out.outcomes.drop_rows(DROPPED_EXCEPTION, dropped);
                out.outcomes.no_rule += no_rule;
                out.outcomes.drop_rows(DROPPED_UNMATCHED, no_rule_dropped);
            }
            // Past the loop, so a refusal above returns first and the retry that resumes it places these instead: once.
            self.place_unmatched(lane, slice, &decoded, &taken, out);
            // Every payload decodes into at least one record: one that does not decode is one record that says why.
            out.outcomes.decoded_beyond += (decoded.rows() - slice.len()) as u64;
            Ok(None)
        };
        decoded.batch.reclaim(pool);
        ran
    }

    /// What route `route_idx` copies for each capture in `at`: those at a destination of this thread's the route
    /// delivers to, each with its filter compiled against the route's output. A filter runs on each route delivering
    /// there that it compiles on, since those routes may give the destination rows of different shapes; one that
    /// compiles on none of them ends its capture, saying why for each. `filters` keeps what each route makes of it.
    fn route_taps(
        filters: &mut HashMap<(String, u64, usize), RouteFilter>,
        captures: Option<&crate::worker::capture::session::Captures>,
        destinations: &[DestinationTarget],
        at: &[crate::worker::capture::rows::AtDestination],
        topology: &CompiledTopology,
        route_idx: usize,
    ) -> Vec<RouteTap> {
        if at.is_empty() {
            return Vec::new();
        }
        let mut taps = Vec::new();
        for (i, at) in at.iter().enumerate() {
            let Some(target) = destinations.iter().find(|t| t.name == at.destination) else {
                continue;
            };
            if !topology.routes[route_idx].delivers_to(target.id) {
                continue;
            }
            let key = |idx: usize| (at.session.clone(), at.admission, idx);
            if !filters.contains_key(&key(route_idx)) {
                let (mut errors, mut compiles) = (Vec::new(), false);
                let compiled: Vec<_> = match &at.filter {
                    None => topology.delivering(target.id).map(|(idx, _)| (idx, Ok(None))).collect(),
                    Some(src) => (topology.capture_filters(target.id, src).into_iter())
                        .map(|(idx, c)| {
                            (
                                idx,
                                c.map(|(ir, patterns)| Some(Arc::new(OutputFilter { ir, patterns }))),
                            )
                        })
                        .collect(),
                };
                for (idx, compiled) in compiled {
                    let filter = compiled.map_or_else(
                        |e| {
                            errors.push(format!("on route {}: {e}", topology.routes[idx].name));
                            RouteFilter::Skips
                        },
                        RouteFilter::Keeps,
                    );
                    compiles |= matches!(filter, RouteFilter::Keeps(_));
                    filters.insert(key(idx), filter);
                }
                if let (false, Some(captures)) = (compiles, captures) {
                    captures.fail_at(at, errors.join("; "));
                }
            }
            let RouteFilter::Keeps(filter) = &filters[&key(route_idx)] else {
                continue;
            };
            taps.push(RouteTap {
                at: i,
                dest: target.id,
                placement: target.placement,
                filter: filter.clone(),
                wanted: at.wanted,
                room: at.room,
            });
        }
        taps
    }

    /// The stream each row of `slice` that `taken` leaves out was filed under, to the leader. On every batch, dropped,
    /// delivered or blocked: a stream nothing routes is what these rows are, and the leader learns of it from here or
    /// not at all. A blocked batch is held until a new config, so its rows are keyed once.
    fn key_unmatched(&self, lane: &Lane, slice: &[SourceRecord], decoded: &DecodedBatch, taken: &[u64]) {
        if let (Some(streams), Some(name)) = (&self.streams, &lane.source_name) {
            let keys = (0..decoded.rows())
                .filter(|&i| !bits::get_row(taken, i))
                .map(|i| lane.meta.stream_key(&slice[decoded.payload[i] as usize]));
            streams.saw_unmatched(name, keys);
        }
    }

    /// The rows of `slice` that `taken` leaves out, answered as `Unmatched` is: put in `out` for every destination it
    /// delivers to, or dropped (design doc, Exception taxonomy). Counted either way, because a source silently matching
    /// nothing is what this exists to make visible. Block never gets here: `run_attempt` stops the batch before any
    /// pipeline runs.
    fn place_unmatched(
        &self,
        lane: &Lane,
        slice: &[SourceRecord],
        decoded: &DecodedBatch,
        taken: &[u64],
        out: &mut Output,
    ) {
        let unmatched = (decoded.rows() - bits::popcount(taken)) as u64;
        if unmatched == 0 {
            return;
        }
        out.outcomes.unmatched += unmatched;
        self.key_unmatched(lane, slice, decoded, taken);
        let targets = self.topology.on_exception.answer(&ExceptionKind::Unmatched).targets();
        if targets.is_empty() {
            out.outcomes.drop_rows(DROPPED_UNMATCHED, unmatched);
            return;
        }
        let left: Vec<usize> = (0..decoded.rows()).filter(|i| !bits::get_row(taken, *i)).collect();
        let arrived = Arrived {
            meta: &lane.meta,
            records: slice,
            decoded: Some(decoded),
        };
        self.place_delivered(out, targets, &arrived, &left, lane, DROPPED_UNMATCHED);
    }

    /// Put every row in `docs`, which route `route` made, in `out`, once for each destination its set names, in that
    /// destination's form, and keeping the forms of the DLQs down its chain. `slice` is what the rows were made from: a
    /// destination that writes their bytes is sent each record's once, which `delivered` tracks across routes.
    fn place_rows(
        &self,
        out: &mut Output,
        docs: Encoded,
        route: usize,
        arrived: &Arrived,
        delivered: &mut HashSet<(usize, DestId)>,
    ) {
        // Destination id -> position in `destinations`, so the per-row loop visits only the destinations a row goes
        // to. `id == index` is not assumed: the caller may hold any subset, in any order. Ids are allocated densely at
        // load, so a vector indexed by id is small.
        let width = self.destinations.iter().map(|t| t.id.index() + 1).max().unwrap_or(0);
        let mut slot_of: ById<DestId, Option<usize>> = (0..width).map(|_| None).collect();
        for (idx, t) in self.destinations.iter().enumerate() {
            slot_of[t.id] = Some(idx);
        }
        // What each destination writes, and the forms a row keeps for the DLQs down its chain, by position in
        // `destinations`.
        let payload_at: Vec<Payload> = self.destinations.iter().map(|t| self.topology.payload(t.id)).collect();
        let kept_at: Vec<Vec<Payload>> = self.destinations.iter().map(|t| self.kept(t.id)).collect();
        // Each record's bytes once, shared by every row and destination that keeps them: a record unrolled into many
        // rows would otherwise copy its whole source once for each.
        let mut source_bytes_of: HashMap<(usize, &str), Option<Arc<[u8]>>> = HashMap::new();
        let fields = &self.topology.text_fields();
        fn text_of<'t>(fields: &[String], texts: &'t [Option<String>], field: &str) -> Option<&'t str> {
            let at = fields.iter().position(|f| f == field)?;
            texts.get(at)?.as_deref()
        }

        let Encoded { rows, sets, .. } = docs;
        for mut row in rows {
            let dests = &sets[row.set as usize];
            debug_assert!(
                !dests.is_empty(),
                "a row no rule took met Unmatched before it was placed"
            );
            for (i, &dest) in dests.iter().enumerate() {
                // A row naming a destination this worker does not hold goes nowhere, and is not counted as Unmatched
                // either.
                let Some(slot) = slot_of.get(dest).copied().flatten() else {
                    continue;
                };
                let target = &self.destinations[slot];
                let origin = row.origin as usize;
                let payload = &payload_at[slot];
                if matches!(payload, Payload::Bytes { .. })
                    && !delivered.insert((arrived.payload_of(origin), target.id))
                {
                    continue;
                }
                let doc_id = row.doc_id_for(target.id).map(str::to_string);
                // Where a refusal of this row goes, worked out while the row's identities are still here: a refusal
                // comes back with the acknowledgment, after the columns are gone. Every DLQ down the chain, since a
                // DLQ that refuses sends it on to its own; one a rule already sent the row to has it, and is left out.
                let chain = self.topology.dlq_of.get(&target.id);
                let salvage_to: Option<Vec<SalvageTarget>> = chain.map(|chain| {
                    chain
                        .iter()
                        .map(|&dlq| SalvageTarget {
                            dlq,
                            doc_id: row.doc_id_for(dlq).map(str::to_string),
                            reached: dests.contains(&dlq),
                        })
                        .collect()
                });
                let mut field_bytes = |field| {
                    source_bytes_of
                        .entry((origin, field))
                        .or_insert_with(|| arrived.bytes(origin, field).map(Into::into))
                        .clone()
                };
                let kept: Vec<(Payload, Arc<[u8]>)> = kept_at[slot]
                    .iter()
                    .filter_map(|p| {
                        let form = match p {
                            Payload::Record => row.bytes.as_slice().into(),
                            Payload::Text { field } => text_of(fields, &row.texts, field)?.as_bytes().into(),
                            Payload::Bytes { field } => field_bytes(&**field)?,
                            Payload::Otlp { .. } | Payload::RemoteWrite | Payload::Avro => {
                                row.fields_as(p)?.as_ref().ok()?.as_slice().into()
                            }
                        };
                        Some((p.clone(), form))
                    })
                    .collect();
                let (value, unfit) = match payload {
                    // The last destination takes the payload; only a row bound for several is copied.
                    Payload::Record if i + 1 == dests.len() => (std::mem::take(&mut row.bytes), None),
                    Payload::Record => (row.bytes.clone(), None),
                    Payload::Text { field } => match text_of(fields, &row.texts, field) {
                        Some(text) => (text.as_bytes().to_vec(), None),
                        None => (Vec::new(), Some(crate::io::no_form(payload))),
                    },
                    Payload::Bytes { field } => match field_bytes(&**field) {
                        Some(bytes) => (bytes.to_vec(), None),
                        None => (Vec::new(), Some(crate::io::no_form(payload))),
                    },
                    Payload::Otlp { .. } | Payload::RemoteWrite | Payload::Avro => match row.fields_as(payload) {
                        Some(Ok(bytes)) => (bytes.clone(), None),
                        Some(Err(why)) => (Vec::new(), Some(why.clone())),
                        None => (Vec::new(), Some(crate::io::no_form(payload))),
                    },
                };
                out.push(
                    target.id,
                    OwnedRecord {
                        value,
                        payload: payload.clone(),
                        unfit,
                        placement: target.placement.and_then(|p| row.placements[p as usize].clone()),
                        doc_id,
                        key: None,
                        salvaged: false,
                        salvage_to,
                        kept,
                        route: Some(route as u32),
                        columns: row.columns.clone(),
                        riders: Vec::new(),
                    },
                );
            }
        }
    }

    /// Record what an abandoned attempt cost: the difference between "short of memory, coping" and "spending the tick
    /// redoing itself".
    fn abandon(&self, lane: &Lane, began: std::time::Instant, resume_from: usize, over: buffer::OverBudget) -> Refused {
        self.metrics.incr_seconds(
            "smeltr_memory_abandoned_seconds_total",
            &[("source", lane.source_id.to_string().as_str())],
            began.elapsed().as_secs_f64(),
        );
        Refused { resume_from, over }
    }

    /// One record the budget refuses on its own. Nothing is left to split, so it leaves the pipeline alone, counted
    /// under its own name because it is the signal that data has left, and is answered as `Unprocessable` is.
    /// Delivered, its rows go in `out` with the rest of the turn's, so they leave with this batch and
    /// its commit waits for them like any other row's. Blocked, the whole batch is held until the config changes.
    /// `start` is where `records` begin in the batch.
    fn divert_over_budget(
        &mut self,
        lane: &Lane,
        start: usize,
        records: &[SourceRecord],
        over: &buffer::OverBudget,
        out: &mut Output,
    ) -> Result<(), IoError> {
        match self.topology.on_exception.answer(&ExceptionKind::Unprocessable).clone() {
            Answer::Deliver(targets) => {
                out.outcomes.over_budget += records.len() as u64;
                self.place_arrived(out, &targets, records, lane);
                Ok(())
            }
            Answer::Drop => {
                out.outcomes.over_budget += records.len() as u64;
                out.outcomes.drop_rows(DROPPED_UNPROCESSABLE, records.len() as u64);
                Ok(())
            }
            // Load refuses ignore and tag: no record is left to carry on.
            Answer::Block | Answer::Ignore | Answer::Tag => {
                let why = format!("over the memory budget: {over}");
                out.blocking = (start..start + records.len()).map(|i| (i, why.clone())).collect();
                Err(IoError::transient(unprocessable_block_reason(records.len(), &why)))
            }
        }
    }

    /// A batch a pipeline panicked on, answered as `Unprocessable` is: held, dropped, or sent where it names, each
    /// record as it arrived. Delivered, it is handed over like a routed batch -- parked for room, re-run on a failed
    /// hand-over -- to every destination it names, and its commit waits for each, and for every DLQ one of them sends a
    /// refusal to. A turn already unprocessable was parked here before: the reader already waits on these alone.
    fn divert_unprocessable(&mut self, mut turn: Turn) -> Result<usize, IoError> {
        let again = turn.unprocessable;
        let (lane, batch) = (self.lanes[turn.lane].clone(), turn.batch);
        let source_label = lane.source_id.to_string();
        let rows = turn.records.len();
        match self.topology.on_exception.answer(&ExceptionKind::Unprocessable).clone() {
            // Load refuses ignore and tag: no record is left to carry on.
            Answer::Block | Answer::Ignore | Answer::Tag => {
                // Which record panicked is not known, so every one of them is shown.
                let blocking = (0..rows).map(|i| (i, PANICKED.to_string())).collect();
                lane.park_held(batch, turn.records, blocking, self.captures.as_ref());
                lane.reports.send(Report::Block(
                    BlockCause::Held,
                    unprocessable_block_reason(rows, PANICKED),
                ));
                return Ok(0);
            }
            Answer::Drop => {
                self.metrics.incr(
                    "smeltr_rows_dropped_total",
                    &[("source", source_label.as_str()), ("reason", DROPPED_UNPROCESSABLE)],
                    rows as u64,
                );
                lane.reports.send(Report::Abandoned {
                    batch,
                    waits_on: Vec::new(),
                });
            }
            Answer::Deliver(targets) => {
                let mut to = targets.clone();
                to.sort_unstable();
                to.dedup();
                // Before the first hand-over: from here the batch waits on these alone. An acknowledgment from one of
                // them that comes first is kept either way, and a DLQ a refusal reaches is reported owed as it is
                // handed the row. Once only: narrowed again, the list would forget a DLQ a refusal of the first
                // attempt's rows added.
                if !again {
                    lane.reports.send(Report::Abandoned {
                        batch,
                        waits_on: to.clone(),
                    });
                }
                let mut out = Output::default();
                self.place_arrived(&mut out, &targets, &turn.records, &lane);
                turn.unprocessable = true;
                let processed = Processed {
                    dests: to.clone(),
                    rows: out.rows,
                    outcomes: out.outcomes,
                };
                let outcomes = match self.hand_off(turn, processed) {
                    Err(e) => {
                        lane.reports.send(Report::Block(BlockCause::Waiting, undeliverable(&e)));
                        return Err(e);
                    }
                    Ok(HandOff::Parked) => {
                        self.metrics.incr(
                            "smeltr_batches_waiting_for_room_total",
                            &[("source", source_label.as_str())],
                            1,
                        );
                        return Ok(0);
                    }
                    Ok(HandOff::Delivered(outcomes)) => outcomes,
                };
                // Labeled with where it went, not just where it came from: the leader draws this edge from the metric
                // alone, so joining it back to whatever the config currently names would let a redeploy re-attribute a
                // batch to a destination it never reached.
                for dest in &to {
                    let dest_label = dest.to_string();
                    self.metrics.incr(
                        "smeltr_batches_dlq_total",
                        &[("source", source_label.as_str()), ("destination", dest_label.as_str())],
                        1,
                    );
                }
                self.count_outcomes(&source_label, outcomes);
            }
        }
        // Nothing of this batch is left here: a source blocked by an earlier failed hand-over of it may resume.
        lane.reports.send(Report::Release);
        self.collect()?;
        Ok(rows)
    }

    /// Puts `records`, a batch no pipeline finished, in `out` for `targets` as they arrived. They are decoded here only
    /// for a form that reads the decoded record, within the memory budget like the rest of transform's work: a range
    /// the budget refuses is halved and decoded again, and a record it refuses alone has only its `__source.bytes`.
    fn place_arrived(&mut self, out: &mut Output, targets: &[DestId], records: &[SourceRecord], lane: &Lane) {
        let decodes = |p: &Payload| !matches!(p, Payload::Bytes { field } if **field == *SOURCE_BYTES);
        let read = targets
            .iter()
            .any(|&to| decodes(&self.topology.payload(to)) || self.kept(to).iter().any(decodes));
        if read {
            // Drops this thread's idle buffers: they stay charged to the budget the decode asks from, though nothing
            // uses them, and could make it refuse.
            self.pool = self.pool.empty_like();
        }
        self.place_range(out, targets, records, lane, read);
    }

    /// `place_arrived` for `records`, one range of a batch: decoded under the memory budget when `read` says a form
    /// needs it. A range the budget refuses is halved and each half placed in order; a record it refuses alone has
    /// only its `__source.bytes`.
    fn place_range(&self, out: &mut Output, targets: &[DestId], records: &[SourceRecord], lane: &Lane, read: bool) {
        let mut pool = BufferPool::with_budget(self.memory.clone());
        let decoded = read.then(|| {
            buffer::catch_over_budget(|| {
                lane.meta.decode(
                    records,
                    None::<&[&str]>,
                    lane.writers.as_ref(),
                    lane.source_name.as_deref(),
                    &mut pool,
                )
            })
        });
        let decoded = match decoded {
            Some(Err(_)) if records.len() > 1 => {
                drop(pool);
                let (first, second) = records.split_at(records.len() / 2);
                self.place_range(out, targets, first, lane, read);
                self.place_range(out, targets, second, lane, read);
                return;
            }
            Some(Ok(decoded)) => Some(decoded),
            Some(Err(_)) | None => None,
        };
        let rows: Vec<usize> = (0..decoded.as_ref().map_or(records.len(), DecodedBatch::rows)).collect();
        let arrived = Arrived {
            meta: &lane.meta,
            records,
            decoded: decoded.as_ref(),
        };
        self.place_delivered(out, targets, &arrived, &rows, lane, DROPPED_UNPROCESSABLE);
        if let Some(decoded) = decoded {
            decoded.batch.reclaim(&mut pool);
        }
    }

    /// Puts `rows` of `arrived` in `out` for each of `targets`, each in that destination's form (`Arrived::form`): rows
    /// no route or pipeline answered for, unmatched or unprocessable. They count as sent at hand-off, like any row; a
    /// destination that refuses one answers as it does for any row.
    ///
    /// No handle for a target is a transform built by hand with a short list; `destinations_reachable_from` gives a
    /// deployed one every destination its source can write to. Its rows are counted dropped under `dropped`.
    fn place_delivered(
        &self,
        out: &mut Output,
        targets: &[DestId],
        arrived: &Arrived,
        rows: &[usize],
        lane: &Lane,
        dropped: &'static str,
    ) {
        let text = arrived.decoded.map(|decoded| decoded.raw(&lane.meta));
        // The record no pipeline ran on, `{_raw: str}`, as columns: cut once, for every target that reads them. Only a
        // payload source's record has that type; a typed record gets no columns, so a Parquet target refuses it.
        let mut raw: Option<Arc<Chunk>> = None;
        let raw_record = lane.meta.raw_record();
        for &to in targets {
            if !self.destinations.iter().any(|d| d.id == to) {
                out.outcomes.drop_rows(dropped, rows.len() as u64);
                continue;
            }
            let payload = self.topology.payload(to);
            let kept = self.kept(to);
            let fields = self.topology.text_fields();
            let columns = self.columnar.route(None, &self.topology, &fields);
            let chunk = match (columns.reads(&[to], &self.topology.dlq_of).columns, columns.schema) {
                (true, Some(schema)) if raw_record => text.as_ref().map(|text| {
                    raw.get_or_insert_with(|| Arc::new(Chunk::raw(schema, rows.iter().map(|&row| text[row]))))
                        .clone()
                }),
                _ => None,
            };
            for (i, &row) in rows.iter().enumerate() {
                let (value, unfit) = match arrived.form(&payload, row, columns.avro.map(|a| &**a)) {
                    Ok(value) => (value, None),
                    Err(why) => (Vec::new(), Some(why)),
                };
                out.push(
                    to,
                    OwnedRecord {
                        value,
                        payload: payload.clone(),
                        unfit,
                        kept: kept
                            .iter()
                            .filter_map(|p| {
                                Some((p.clone(), arrived.form(p, row, columns.avro.map(|a| &**a)).ok()?.into()))
                            })
                            .collect(),
                        columns: chunk.clone().map(|chunk| Columns { chunk, row: i as u32 }),
                        ..OwnedRecord::default()
                    },
                );
            }
        }
    }

    /// The forms a row bound for `dest` keeps for the DLQs down its chain.
    fn kept(&self, dest: DestId) -> Vec<Payload> {
        self.topology
            .kept(dest, self.topology.dlq_of.get(&dest).into_iter().flatten())
    }

    /// Rows handed to `dlq` in salvage and taken. Counted at once: they are handed over under their own delivery unit,
    /// which nothing will run again.
    fn note_salvaged(&self, dlq: DestId, saved: u64) {
        if saved == 0 {
            return;
        }
        let label = dlq.to_string();
        self.metrics
            .incr("smeltr_rows_salvaged_total", &[("destination", label.as_str())], saved);
    }

    /// Rows `dest` refused with nowhere left to send them.
    fn note_lost(&self, dest: DestId, rows: u64) {
        let label = dest.to_string();
        self.metrics
            .incr("smeltr_rows_lost_total", &[("destination", label.as_str())], rows);
    }

    /// Count `o` for the batch just handed off.
    fn count_outcomes(&self, source_label: &str, o: Outcomes) {
        self.metrics.incr(
            "smeltr_rows_polled_total",
            &[("source", source_label)],
            o.decoded_beyond,
        );
        // One count of what met `Unmatched`, by why: no route took the row, or no condition of its route did.
        for (cause, n) in [("route", o.unmatched), ("rule", o.no_rule)] {
            self.metrics.incr(
                "smeltr_rows_unmatched_total",
                &[("source", source_label), ("cause", cause)],
                n,
            );
        }
        self.metrics.incr(
            "smeltr_rows_dlq_over_budget_total",
            &[("source", source_label)],
            o.over_budget,
        );
        for (reason, n) in o.dropped {
            self.metrics.incr(
                "smeltr_rows_dropped_total",
                &[("source", source_label), ("reason", reason)],
                n,
            );
        }
        // A route is labeled by its own id, not its position, so reordering the list does not move its history
        // (`RouteConfig::id`); its pipeline is labeled too, so a pipeline's rows are the sum of its routes'.
        let route_labels = |idx: usize| {
            let route = &self.topology.routes[idx];
            [("route", route.id.clone()), ("pipeline", route.pipeline.to_string())]
        };
        for (idx, taken) in o.routes {
            let [route, pipeline] = route_labels(idx);
            let labels = [("source", source_label), (route.0, &route.1), (pipeline.0, &pipeline.1)];
            self.metrics.incr("smeltr_route_matched_total", &labels, taken.matched);
            self.metrics
                .incr("smeltr_route_matched_bytes_total", &labels, taken.matched_bytes);
            self.metrics.incr("smeltr_route_out_total", &labels, taken.out);
        }
        for ((dest, route), sent) in o.sent {
            let dest_label = dest.to_string();
            let mut labels = vec![("source", source_label.to_string()), ("destination", dest_label)];
            labels.extend(route.map(|idx| route_labels(idx as usize)).into_iter().flatten());
            let labels: Vec<(&'static str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.metrics.incr("smeltr_rows_sent_total", &labels, sent.rows);
            self.metrics.incr("smeltr_bytes_sent_total", &labels, sent.bytes);
        }
    }
}

/// What rows of a delivery unit that were not delivered are answered for.
#[derive(Clone, Copy)]
enum Answering {
    /// The destination refused them: its `Refused` answer takes them.
    Refused,
    /// A row larger alone than its destination could ever hold: the group's `Unprocessable` answer takes it.
    TooLarge,
}

/// How many of `rows`, from the first, hold no more than `most` bytes together.
fn fitting(rows: &[OwnedRecord], most: usize) -> usize {
    let mut held = 0usize;
    rows.iter()
        .take_while(|r| {
            held = held.saturating_add(crate::io::held_bytes(std::slice::from_ref(*r)));
            held <= most
        })
        .count()
}
