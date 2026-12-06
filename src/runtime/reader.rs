use std::sync::Arc;
use std::time::Duration;

use crate::core::id::SourceId;
use crate::heartbeat::MAX_TEXT_LEN;
use crate::io::{IoError, Source, SourceRecord};
use crate::metrics::MetricsHandle;
use crate::runtime::commit::CommitTracker;
use crate::runtime::handoff::{Acks, BlockCause, Handed, Handoff, Report};

use super::gate::Gate;
use super::refusals::{RefusalRing, truncate};
use super::{MEMBERSHIP_AFTER, Polled, Reader};

impl Reader {
    /// The reader for one source, which polls it, tracks each batch and commits what is done.
    pub fn new(source_id: SourceId, source: Box<dyn Source>, max_in_flight: usize, metrics: MetricsHandle) -> Reader {
        // Started at 0, so a source that has read nothing yet reads idle rather than unreported.
        let source_label = source_id.to_string();
        metrics.start("smeltr_rows_polled_total", &[("source", source_label.as_str())]);
        metrics.start("smeltr_bytes_polled_total", &[("source", source_label.as_str())]);
        // Before the first message is finished too: the leader judges this source's lag in messages once it sees it.
        if source.counts_messages() {
            metrics.start(
                "smeltr_source_messages_finished_total",
                &[("source", source_label.as_str())],
            );
        }
        Reader {
            source_id,
            max_in_flight,
            byte_budget: 0,
            metrics,
            source,
            commits: CommitTracker::new(),
            blocked: false,
            reported_in_flight: 0,
            block_reason: None,
            block_cause: None,
            commit_failing: false,
            poll_failing: None,
            pending: None,
            membership_after: MEMBERSHIP_AFTER,
            full_since: None,
            losing: Default::default(),
            dropped_unsaid: 0,
            unreachable: Default::default(),
            subject: source_label,
            refusals: Arc::new(RefusalRing::default()),
            wants_headers: Box::new(|| false),
            gate: None,
        }
    }

    /// Transform threads fill this source's batches, each after taking room at `gate`: the reader polls nothing, and
    /// gives the gate back the room of each batch it retires.
    pub(crate) fn with_gate(mut self, gate: Arc<Gate>) -> Reader {
        self.gate = Some(gate);
        self
    }

    /// Its deployment is stopping: the source takes nothing more from outside. Answers whether it still holds what it
    /// took and must hand over (`Source::stop_taking`); transform threads fill from it until it holds nothing.
    pub(crate) fn stop_taking(&mut self) -> bool {
        let holds = self.source.stop_taking();
        if let Some(gate) = self.gate.as_ref().filter(|_| !holds) {
            gate.close();
        }
        holds
    }

    /// Share `refusals` with the rest of this deployment, in place of the private ring `new` gave it -- one
    /// destination's history in one place, however many readers and transform threads dispatch to it.
    pub(crate) fn with_refusals(mut self, refusals: Arc<RefusalRing>) -> Reader {
        self.refusals = refusals;
        self
    }

    /// The id the author gave the source, for this reader's lines and the source's own.
    pub(crate) fn named(mut self, name: &str) -> Reader {
        self.subject = name.to_string();
        self.source.named(name);
        self
    }

    /// Read on past `max_in_flight` batches while the outstanding ones hold under `bytes`.
    pub(crate) fn with_byte_budget(mut self, bytes: usize) -> Reader {
        self.byte_budget = bytes;
        self
    }

    /// Whether the outstanding batches stop the reader ([`super::gate::over_depth`]). The done batches whose reads the
    /// source still holds, waiting to commit behind an earlier one, count as outstanding. Otherwise, behind a batch
    /// that never finishes, what the source holds would grow without bound.
    pub fn over_depth(&self) -> bool {
        let depth = self.commits.depth() + self.source.waiting();
        super::gate::over_depth(depth, self.commits.bytes(), self.max_in_flight, self.byte_budget)
    }

    /// Have the source copy its records' headers while `wants` answers true: something reads them, or a capture
    /// is taking its records.
    pub(crate) fn with_headers(mut self, wants: impl Fn() -> bool + Send + 'static) -> Reader {
        self.wants_headers = Box::new(wants);
        self
    }

    /// This reader's block as a heartbeat fact, while it is blocked. `None` once it resumes: a fact that stops is a
    /// fact that clears, the same as [`Reader::enter_block`]'s gauge.
    pub(crate) fn blocked_fact(&self) -> Option<crate::heartbeat::MetricSampleDto> {
        let reason = self.block_reason.clone()?;
        let cause = self.block_cause.unwrap_or(BlockCause::Held);
        Some(crate::heartbeat::MetricSampleDto {
            metric: "smeltr_source_blocked_reason".to_string(),
            labels: vec![
                ("source".to_string(), self.source_id.to_string()),
                ("cause".to_string(), cause.name().to_string()),
            ],
            value: crate::heartbeat::MetricValueDto::text(&reason),
        })
    }

    /// This reader's source's most recent client-connectivity error as a heartbeat fact (E4), read fresh from the
    /// source every call -- unlike `block_reason`, nothing on `Reader` remembers it, since the source kind is
    /// already the thing keeping it (`Source::connection_error`). `None` once a fetch or an assignment proves the
    /// source reachable again, the same as `blocked_fact` clearing once a block ends.
    pub(crate) fn connection_error_fact(&mut self) -> Option<crate::heartbeat::MetricSampleDto> {
        let reason = match self.source.connection_error() {
            Some(reason) => reason,
            None => {
                if self.unreachable.clear() {
                    tracing::info!(name: "source_reachable", target: "pipelines", subject = %self.subject, "source error cleared");
                }
                return None;
            }
        };
        // One line for every source kind that knows its client's health, said once per change and on the interval.
        if let Some(error) = self.unreachable.fail_due(reason.clone()) {
            tracing::warn!(name: "source_unreachable", target: "pipelines", subject = %self.subject, error, "source error");
        }
        Some(crate::heartbeat::MetricSampleDto {
            metric: "smeltr_source_connection_error".to_string(),
            labels: vec![("source".to_string(), self.source_id.to_string())],
            value: crate::heartbeat::MetricValueDto::text(&reason),
        })
    }
}

impl Reader {
    /// Write `smeltr_source_in_flight` if the outstanding count moved since it was last written. Called on every
    /// step, and once more when the reader stops, so the series a redeployed reader inherits under the same thread
    /// label says what its predecessor left behind.
    pub(crate) fn report_in_flight(&mut self) {
        if self.commits.depth() != self.reported_in_flight {
            self.reported_in_flight = self.commits.depth();
            let source_label = self.source_id.to_string();
            self.metrics.gauge(
                "smeltr_source_in_flight",
                &[("source", source_label.as_str())],
                self.reported_in_flight as f64,
            );
        }
    }

    /// One turn of ingest: apply what transform reported, commit what that completes, and poll -- or, past the depth
    /// limit, wait up to `timeout` for an acknowledgment instead.
    #[tracing::instrument(
        level = "trace",
        target = "pipelines",
        name = "a source read",
        skip_all,
        fields(subject = %self.subject)
    )]
    pub fn step(
        &mut self,
        batches: &Handoff,
        acks: &Acks,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Polled, IoError> {
        let source_label = self.source_id.to_string();
        // Every step, ahead of anything that can return early: a blocked or backpressured reader stops polling, which
        // is exactly when lag is worth watching grow (E6). The source measures on its own cadence, off this thread,
        // so most calls answer empty and this costs one iteration over an already-small `Vec`.
        for sample in self.source.lag() {
            let partition_label = sample.partition.partition.to_string();
            self.metrics.gauge(
                "smeltr_source_lag",
                &[
                    ("source", source_label.as_str()),
                    ("topic", sample.partition.topic.as_ref()),
                    ("partition", partition_label.as_str()),
                ],
                sample.lag as f64,
            );
        }
        // Ahead of the early returns too: a full or blocked reader is when a sender is let go or refused.
        let dropped = self.source.take_dropped();
        if dropped > 0 {
            self.metrics.incr(
                "smeltr_source_dropped_total",
                &[("source", source_label.as_str())],
                dropped,
            );
            self.dropped_unsaid += dropped;
            if self.losing.fail_due("dropping".to_string()).is_some() {
                tracing::warn!(
                    name: "source_dropped", target: "pipelines",
                    subject = %source_label,
                    dropped = self.dropped_unsaid,
                    "a source dropped records that arrived while it had no room for them"
                );
                self.dropped_unsaid = 0;
            }
        } else if self.losing.clear() {
            tracing::info!(name: "source_dropping_ended", target: "pipelines", subject = %source_label, dropped = self.dropped_unsaid, "a source has room for records again");
            self.dropped_unsaid = 0;
        }
        for (reason, refused) in self.source.take_refused() {
            self.metrics.incr(
                "smeltr_source_refused_total",
                &[("source", source_label.as_str()), ("reason", reason)],
                refused,
            );
        }
        let full = self.source.take_full();
        if full > 0 {
            self.metrics
                .incr("smeltr_source_full_total", &[("source", source_label.as_str())], full);
        }
        // What waits for transform on this lane: the queue, and the batch it refused last.
        let pending = self.pending.iter().flat_map(|b| &b.records).map(SourceRecord::size);
        self.metrics.gauge(
            "smeltr_source_lane_bytes",
            &[("source", source_label.as_str())],
            (batches.bytes() + pending.sum::<usize>()) as f64,
        );
        if let Some(held) = self.source.held_bytes() {
            self.metrics.gauge(
                "smeltr_source_held_bytes",
                &[("source", source_label.as_str())],
                held as f64,
            );
        }
        let finished = self.source.take_finished();
        if finished > 0 {
            self.metrics.incr(
                "smeltr_source_messages_finished_total",
                &[("source", source_label.as_str())],
                finished,
            );
        }
        // On every step, not only an empty poll: a busy source never polls empty, and acknowledged batches stay
        // outstanding until something retires them.
        self.apply(acks.drain());
        self.retire_and_commit()?;
        // Before the wait below, so a reader parked at its depth reports the depth it is parked at.
        self.report_in_flight();
        if self.gate.is_some() {
            return self.serve(acks, timeout);
        }
        if self.over_depth() {
            self.apply(acks.wait(timeout));
            self.retire_and_commit()?;
            if self.over_depth() {
                return self.full();
            }
        }
        // What the queue refused last time goes first: it is already the oldest thing the watermark waits on.
        if let Some(batch) = self.pending.take() {
            return match batches.push(batch, timeout) {
                Ok(()) => {
                    self.full_since = None;
                    Ok(Polled::Handed)
                }
                Err(unsent) => {
                    self.pending = Some(unsent.batch);
                    self.full()
                }
            };
        }
        self.full_since = None;
        let t = std::time::Instant::now();
        self.source.keep_headers((self.wants_headers)());
        // Claimed before the poll: the source keeps what this batch read under it.
        let id = self.commits.next_id();
        let records = match self.source.poll_batch(id, max_rows, max_bytes, timeout) {
            Ok(records) => {
                self.poll_landed();
                records
            }
            Err(e) => {
                self.poll_failed(&e);
                return Err(e);
            }
        };
        self.metrics.incr_seconds(
            "smeltr_tick_poll_seconds_total",
            &[("source", source_label.as_str())],
            t.elapsed().as_secs_f64(),
        );
        if records.is_empty() {
            self.metrics
                .incr("smeltr_tick_idle_polls_total", &[("source", source_label.as_str())], 1);
            // A blocked source polls empty because it is blocked, so this is the turn that has to notice there is
            // nothing left to wait for.
            self.release_if_idle();
            tracing::trace!(name: "polled", target: "pipelines", rows = 0, "a source polled and found nothing new");
            return Ok(Polled::Idle);
        }
        let bytes = records.iter().map(|r| r.read_size()).sum();
        tracing::trace!(
            name: "polled", target: "pipelines",
            batch = id,
            rows = records.len(),
            bytes,
            "a source polled a batch"
        );
        self.commits.track(id, bytes);
        self.metrics.incr(
            "smeltr_rows_polled_total",
            &[("source", source_label.as_str())],
            records.len() as u64,
        );
        self.metrics.incr(
            "smeltr_bytes_polled_total",
            &[("source", source_label.as_str())],
            bytes as u64,
        );
        // A full queue is transform running behind: keep the batch, which the tracker already counts as outstanding.
        match batches.push(Handed { batch: id, records }, timeout) {
            Ok(()) => Ok(Polled::Handed),
            Err(unsent) => {
                tracing::trace!(
                    name: "queue_full", target: "pipelines",
                    batch = id,
                    "the transform's queue is full, so the batch waits in the reader"
                );
                self.pending = Some(unsent.batch);
                Ok(Polled::Full)
            }
        }
    }

    /// The turn of a reader whose source transform threads fill: serve the source (`Source::serve`), then wait up to
    /// `timeout` for a report and act on it.
    fn serve(&mut self, acks: &Acks, timeout: Duration) -> Result<Polled, IoError> {
        self.source.keep_headers((self.wants_headers)());
        match self.source.serve() {
            Ok(()) => self.poll_landed(),
            Err(e) => {
                self.poll_failed(&e);
                return Err(e);
            }
        }
        self.apply(acks.wait(timeout));
        self.retire_and_commit()?;
        Ok(Polled::Idle)
    }

    /// Hand every done batch back to its source, which commits what they read by its own rule.
    ///
    /// A refused commit is reported, never propagated: propagating it reaches the destination-block path, which answers
    /// for the wrong side of the worker, and the batches are already gone from the tracker. Safe because a source that
    /// can refuse commits in order, so its next commit covers what this one would have; a dead broker surfaces through
    /// `poll_batch`.
    pub fn retire_and_commit(&mut self) -> Result<(), IoError> {
        let before = self.commits.bytes();
        let done = self.commits.retire();
        if let Some(gate) = &self.gate {
            gate.retire(done.len(), before - self.commits.bytes());
        }
        let result = self.commit(&done);
        if let Some(gate) = &self.gate {
            gate.set_waiting(self.source.waiting());
        }
        result
    }

    fn commit(&mut self, done: &[crate::io::BatchId]) -> Result<(), IoError> {
        if done.is_empty() {
            return Ok(());
        }
        let source_label = self.source_id.to_string();
        tracing::trace!(
            name: "committing", target: "pipelines",
            source = %self.subject,
            batches = done.len(),
            "every destination is done with these batches, so the source commits them"
        );
        if let Err(e) = self.source.commit(done) {
            self.metrics
                .incr("smeltr_commits_dropped_total", &[("source", source_label.as_str())], 1);
            if !self.commit_failing {
                self.commit_failing = true;
                tracing::warn!(
                    name: "commit_dropped", target: "pipelines",
                    subject = %self.source_id,
                    error = %e,
                    "could not commit offsets, so the commit is dropped and reading continues. These records are \
                     already delivered; whatever reads these partitions next resumes from the last commit that \
                     landed, so they are redelivered rather than lost. If this persists the source itself is \
                     unreachable and its polls will say so."
                );
            }
            return Ok(());
        }
        if self.commit_failing {
            self.commit_failing = false;
            tracing::info!(
                name: "commit_resumed", target: "pipelines",
                subject = %self.source_id,
                "a source is committing offsets again"
            );
        }
        self.metrics
            .incr("smeltr_commits_total", &[("source", source_label.as_str())], 1);
        self.release_if_idle();
        Ok(())
    }

    /// Count a failed poll and log it, again every [`crate::logs::RELOG_EVERY`] while polls keep failing, so its
    /// warning stands as long as the failure does. The caller backs off and polls again.
    fn poll_failed(&mut self, e: &IoError) {
        let source_label = self.source_id.to_string();
        self.metrics.incr(
            "smeltr_source_poll_failures_total",
            &[("source", source_label.as_str())],
            1,
        );
        if self
            .poll_failing
            .is_none_or(|at| at.elapsed() >= crate::logs::RELOG_EVERY)
        {
            self.poll_failing = Some(std::time::Instant::now());
            tracing::warn!(
                name: "source_poll_failed", target: "pipelines",
                subject = %self.source_id,
                error = %e,
                "a source could not be read, and is read again after a wait"
            );
        }
    }

    /// A poll succeeded: say so once if polls had been failing.
    fn poll_landed(&mut self) {
        if self.poll_failing.take().is_some() {
            tracing::info!(
                name: "source_poll_recovered", target: "pipelines",
                subject = %self.source_id,
                "a source is being read again"
            );
        }
    }

    /// Nothing it read is outstanding: no batch is tracked, and no transform thread holds a fill it has not reported.
    pub(crate) fn drained(&self) -> bool {
        self.commits.is_empty() && self.gate.as_ref().is_none_or(|gate| gate.taken() == 0)
    }

    /// Resume a blocked source once nothing is outstanding. Every batch transform still holds was tracked when polled,
    /// so an empty tracker means nothing is left to re-send.
    fn release_if_idle(&mut self) {
        if self.blocked && self.commits.is_empty() {
            self.leave_block();
        }
    }

    /// The reader can take no more work this turn, and has already waited for room. Past `membership_after` of this it
    /// keeps its source's membership: a source that stops being polled holds up its group's rebalances, and is evicted
    /// once its poll interval runs out.
    fn full(&mut self) -> Result<Polled, IoError> {
        let since = *self.full_since.get_or_insert_with(std::time::Instant::now);
        if since.elapsed() >= self.membership_after {
            self.source.keep_membership(Duration::ZERO)?;
        }
        Ok(Polled::Full)
    }

    /// Act on what transform and egress reported.
    pub fn apply(&mut self, reports: Vec<Report>) {
        for r in reports {
            match r {
                Report::Filled { batch, rows, bytes } => self.filled(batch, rows, bytes),
                // The wake was the point: the reader serves its source on every turn.
                Report::Serve => {}
                Report::Unit { batch } => self.commits.unit(batch),
                Report::Acked { batch } => self.commits.acknowledge(batch),
                Report::Finished { batch } => self.commits.finish(batch),
                Report::Block(cause, why) => self.enter_block(cause, &why),
                // Transform having nothing left is necessary, not sufficient: only the tracker knows what is
                // outstanding.
                Report::Release => self.release_if_idle(),
            }
        }
    }

    /// A transform thread filled `batch` from the source: tracked and counted as a poll of it is.
    fn filled(&mut self, batch: crate::io::BatchId, rows: usize, bytes: usize) {
        self.commits.track(batch, bytes);
        let source_label = self.source_id.to_string();
        self.metrics.incr(
            "smeltr_rows_polled_total",
            &[("source", source_label.as_str())],
            rows as u64,
        );
        self.metrics.incr(
            "smeltr_bytes_polled_total",
            &[("source", source_label.as_str())],
            bytes as u64,
        );
    }

    /// Block the source and say so, once per transition. `why` names the cause and the fix, and is kept as
    /// [`Reader::block_reason`] on every call -- not only the first -- since a source can stay blocked past the
    /// condition that first blocked it.
    fn enter_block(&mut self, cause: BlockCause, why: &str) {
        // A lesser cause does not replace a greater one: the greater outlasts it, and is reported only once.
        if self.block_cause.is_some_and(|c| c > cause) {
            return;
        }
        let source_label = self.source_id.to_string();
        self.metrics
            .gauge("smeltr_source_blocked", &[("source", source_label.as_str())], 1.0);
        self.block_reason = Some(truncate(why, MAX_TEXT_LEN));
        self.block_cause = Some(cause);
        if !self.blocked {
            self.blocked = true;
            if let Err(e) = self.source.block() {
                tracing::warn!(
                    name: "source_block_failed", target: "pipelines",
                    subject = %self.source_id,
                    error = %e,
                    "a source could not be blocked"
                );
            }
            tracing::warn!(
                name: "source_blocked", target: "pipelines",
                subject = %self.source_id,
                why,
                "a source is blocked: no offsets are being committed and nothing is being consumed on this thread, \
                 so lag will build until this clears"
            );
        }
    }

    fn leave_block(&mut self) {
        let source_label = self.source_id.to_string();
        self.metrics
            .gauge("smeltr_source_blocked", &[("source", source_label.as_str())], 0.0);
        self.block_reason = None;
        self.block_cause = None;
        if self.blocked {
            self.blocked = false;
            if let Err(e) = self.source.release() {
                tracing::warn!(
                    name: "source_release_failed", target: "pipelines",
                    subject = %self.source_id,
                    error = %e,
                    "a source could not be resumed"
                );
            }
            tracing::info!(
                name: "source_resumed", target: "pipelines",
                subject = %self.source_id,
                "a source resumed: the destination is accepting records again"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;
    use std::time::Duration;

    use crate::core::id::SourceId;
    use crate::heartbeat::MAX_TEXT_LEN;
    use crate::io::{BatchId, IoError, Source, SourceRecord};
    use crate::metrics::MetricsHandle;
    use crate::runtime::handoff::{BlockCause, Handoff, Report};

    use crate::runtime::*;

    /// A source that never has anything: enough of `Source` to build a bare `Reader`.
    struct NullSource;
    impl Source for NullSource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
    }

    fn bare_reader(metrics: MetricsHandle) -> Reader {
        Reader::new(SourceId::new(7), Box::new(NullSource), MAX_IN_FLIGHT, metrics)
    }

    /// A test source that reads nothing and holds what `.0` done batches read, each waiting on an earlier one.
    struct WaitingSource(usize);
    impl Source for WaitingSource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
        fn waiting(&self) -> usize {
            self.0
        }
    }

    /// What a source still holds of done batches counts as outstanding: a batch that never finishes stops the reader
    /// once the batches behind it pass the reader's depth, though the tracker holds none of them.
    #[test]
    fn what_a_source_holds_of_done_batches_counts_toward_the_readers_depth() {
        let metrics = || MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7");
        let reader =
            |waiting| Reader::new(SourceId::new(7), Box::new(WaitingSource(waiting)), 2, metrics()).with_byte_budget(0);
        assert!(!reader(2).over_depth(), "at its depth");
        assert!(reader(3).over_depth(), "past its depth");
    }

    /// A source whose `connection_error` is fixed at construction (E4), to exercise `Reader::connection_error_fact`
    /// without a real Kafka client -- the client-specific mechanics (`error()`, recovery) are `io::kafka`'s own
    /// tests; this one is only about the fact reaching a `Reader`, then a heartbeat, unchanged.
    struct FlakySource {
        error: Option<String>,
    }
    impl Source for FlakySource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
        fn connection_error(&self) -> Option<String> {
            self.error.clone()
        }
    }

    /// A reader reports its row count from the start, so a source that has read nothing yet reads idle.
    #[test]
    fn a_new_reader_reports_its_rows_polled_at_zero() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let _reader = bare_reader(MetricsHandle::new(registry.clone(), "reader-7"));
        let read = registry.take_delta(&mut crate::metrics::Cursor::default());
        let polled = read
            .iter()
            .find(|s| s.key.name == "smeltr_rows_polled_total")
            .expect("rows_polled reported");
        assert!(polled.key.labels.contains(&("source", "7".to_string())));
        assert!(matches!(polled.value, crate::metrics::MetricValue::Counter(0)));
    }

    /// A block reason rides every heartbeat once a source stays blocked, so it is bounded.
    #[test]
    fn a_holds_reason_is_truncated_like_any_other_heartbeat_fact() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = bare_reader(MetricsHandle::new(registry, "reader-7"));
        reader.apply(vec![Report::Block(BlockCause::Held, "x".repeat(MAX_TEXT_LEN + 50))]);
        assert_eq!(reader.block_reason.as_ref().unwrap().chars().count(), MAX_TEXT_LEN + 1);
    }

    /// A held source stays held through a late refusal or a destination's wait: each clears sooner than the hold,
    /// and the reader hears only when the whole block lifts.
    #[test]
    fn a_lesser_cause_does_not_replace_a_held_readers_cause() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = bare_reader(MetricsHandle::new(registry, "reader-7"));
        reader.apply(vec![Report::Block(BlockCause::Held, "matched no route".into())]);
        reader.apply(vec![Report::Block(
            BlockCause::Refused,
            "destination 3 refused a record".into(),
        )]);
        reader.apply(vec![Report::Block(
            BlockCause::Waiting,
            "destination 3 is unreachable".into(),
        )]);
        assert_eq!(reader.block_cause, Some(BlockCause::Held));
        assert_eq!(reader.block_reason.as_deref(), Some("matched no route"));
    }

    /// `enter_block` keeps the specific reason a destination gave, not a boilerplate line true of any destination:
    /// ordinary text a `HeartbeatRequest` already carries and round-trips, and clears once the source resumes.
    #[test]
    fn a_held_readers_reason_reaches_a_heartbeat_request() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = bare_reader(MetricsHandle::new(registry, "reader-7"));
        assert!(reader.blocked_fact().is_none(), "not blocked yet");

        let why = "destination 3 refused a record: mapper_parsing_exception: failed to parse field [x]".to_string();
        reader.apply(vec![Report::Block(BlockCause::Refused, why.clone())]);
        assert_eq!(reader.block_reason.as_deref(), Some(why.as_str()));

        let fact = reader.blocked_fact().expect("blocked");
        assert!(
            fact.labels.contains(&("cause".to_string(), "refused".to_string())),
            "what clears it travels with why: {:?}",
            fact.labels
        );
        let heartbeat = crate::heartbeat::HeartbeatRequest {
            single_worker: Vec::new(),
            progress: Vec::new(),
            streams: None,
            streams_window: None,
            stopping: false,
            authority_fingerprints: Vec::new(),
            takes_authority: true,
            logs: Vec::new(),
            boot_id: 0,
            group_id: "prod".to_string(),
            secret_versions: Vec::new(),
            supervising: None,
            resources: None,
            worker_id: "w1".to_string(),
            stop_after_unreachable_secs: None,
            commit: None,
            smeltr_version: String::new(),
            release: None,
            authority_expires_millis: None,
            threads: vec![crate::heartbeat::ThreadHeartbeat {
                thread_id: "reader-7".to_string(),
                group_id: "g".to_string(),
                kind: Some(crate::heartbeat::ThreadKind::Reader),
                partitions_owned: vec![],
                metrics: vec![fact],
            }],
            accepts: Vec::new(),
            took: None,
        };

        let json = serde_json::to_string(&heartbeat).unwrap();
        assert!(json.contains("mapper_parsing_exception"), "{json}");
        let back: crate::heartbeat::HeartbeatRequest = serde_json::from_str(&json).unwrap();
        assert!(matches!(
            &back.threads[0].metrics[0].value,
            crate::heartbeat::MetricValueDto::Text(t) if t.contains("mapper_parsing_exception")
        ));

        reader.apply(vec![Report::Release]);
        assert!(reader.blocked_fact().is_none(), "cleared once the source resumed");
    }

    /// A source whose error a test changes between calls.
    struct ToggledSource {
        error: Arc<std::sync::Mutex<Option<String>>>,
    }
    impl Source for ToggledSource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
        fn connection_error(&self) -> Option<String> {
            self.error.lock().expect("a test's lock").clone()
        }
    }

    /// A source error logs one line, "source error", with the source's own reason in `error`. When it clears, a
    /// second line, "source error cleared", is logged.
    #[test]
    fn a_source_error_logs_the_sources_reason_and_when_it_clears() {
        let error = Arc::new(std::sync::Mutex::new(Some("Connection refused".to_string())));
        let mut reader = Reader::new(
            SourceId::new(7),
            Box::new(ToggledSource { error: error.clone() }),
            MAX_IN_FLIGHT,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7"),
        );
        let events = crate::logs::handed(|| {
            reader.connection_error_fact();
            *error.lock().expect("a test's lock") = None;
            reader.connection_error_fact();
        });
        let said: Vec<(&str, &str)> = events
            .iter()
            .filter(|e| e.r#type.starts_with("source_"))
            .map(|e| (e.r#type.as_ref(), e.message.as_str()))
            .collect();
        assert_eq!(
            said,
            vec![
                ("source_unreachable", "source error"),
                ("source_reachable", "source error cleared")
            ]
        );
        assert!(events.iter().any(|e| {
            e.fields
                .iter()
                .any(|(name, value)| name == "error" && *value == crate::logs::Value::Str("Connection refused".into()))
        }));
    }

    /// A source's own connectivity error (E4) reaches a heartbeat fact under its own metric name, distinct from
    /// `blocked_fact`: a source can be unreachable without any destination ever having refused it.
    #[test]
    fn a_sources_connection_error_reaches_a_heartbeat_fact() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut healthy = Reader::new(
            SourceId::new(7),
            Box::new(FlakySource { error: None }),
            MAX_IN_FLIGHT,
            MetricsHandle::new(registry.clone(), "reader-7"),
        );
        assert!(
            healthy.connection_error_fact().is_none(),
            "a healthy source reports nothing"
        );

        let reason = "kafka-nowhere.invalid:9092/bootstrap: Failed to resolve".to_string();
        let mut unreachable = Reader::new(
            SourceId::new(7),
            Box::new(FlakySource {
                error: Some(reason.clone()),
            }),
            MAX_IN_FLIGHT,
            MetricsHandle::new(registry, "reader-7"),
        );
        let fact = unreachable
            .connection_error_fact()
            .expect("unreachable source reports a fact");
        assert_eq!(fact.metric, "smeltr_source_connection_error");
        assert_eq!(fact.labels, vec![("source".to_string(), "7".to_string())]);
        assert!(matches!(
            &fact.value,
            crate::heartbeat::MetricValueDto::Text(t) if t == &reason
        ));

        let mut rambling = Reader::new(
            SourceId::new(7),
            Box::new(FlakySource {
                error: Some("x".repeat(10 * MAX_TEXT_LEN)),
            }),
            MAX_IN_FLIGHT,
            MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7"),
        );
        assert!(
            matches!(
                rambling.connection_error_fact().map(|f| f.value),
                Some(crate::heartbeat::MetricValueDto::Text(t)) if t.chars().count() <= MAX_TEXT_LEN + 1
            ),
            "a source's error rode the heartbeat whole"
        );
    }

    /// A source that cannot be read, until it can.
    struct DownSource {
        down: bool,
    }
    impl Source for DownSource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            if self.down {
                return Err(IoError::transient("broker unreachable"));
            }
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
    }

    /// Every failed poll counts, and one that succeeds ends the failure, so the next is logged at once.
    #[test]
    fn a_failed_poll_is_counted_and_a_landed_one_ends_it() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = Reader::new(
            SourceId::new(7),
            Box::new(DownSource { down: true }),
            MAX_IN_FLIGHT,
            MetricsHandle::new(registry.clone(), "reader-7"),
        );
        let (_reports, acks) =
            crate::runtime::handoff::reports(SourceId::new(0), Arc::new(crate::runtime::handoff::Ready::new()).lane());
        let batches = Handoff::new();
        let step = |reader: &mut Reader| reader.step(&batches, &acks, 10, 1 << 20, Duration::ZERO);
        assert!(step(&mut reader).is_err());
        assert!(step(&mut reader).is_err());
        assert!(
            reader.poll_failing.is_some(),
            "a failing source is remembered as failing"
        );
        let failures = |registry: &crate::metrics::Metrics| {
            registry
                .snapshot()
                .into_iter()
                .find(|s| s.key.name == "smeltr_source_poll_failures_total")
                .map(|s| match s.value {
                    crate::metrics::MetricValue::Counter(n) => n,
                    other => panic!("a counter, not {other:?}"),
                })
        };
        assert_eq!(failures(&registry), Some(2));

        reader.source = Box::new(DownSource { down: false });
        assert!(step(&mut reader).is_ok());
        assert!(reader.poll_failing.is_none(), "a landed poll ends the failure");
        assert_eq!(failures(&registry), Some(2));
    }

    /// The lane's gauge counts what its queue holds and the batch the queue refused, which waits on the reader.
    #[test]
    fn a_lane_reports_its_queue_and_the_batch_it_refused() {
        let record = |offset: i64| SourceRecord {
            chunk: crate::io::RecordChunk::of_bytes(b"{\"a\":1}"),
            row: 0,
            offset,
            partition: 0,
            topic: Arc::from("orders"),
            headers: None,
        };
        let size = record(0).size();
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = Reader::new(
            SourceId::new(7),
            Box::new(crate::fake::FakeSource::new((0..3).map(record))),
            MAX_IN_FLIGHT,
            MetricsHandle::new(registry.clone(), "reader-7"),
        );
        let lane = |registry: &crate::metrics::Metrics| {
            registry
                .snapshot()
                .into_iter()
                .find(|s| s.key.name == "smeltr_source_lane_bytes")
                .map(|s| match s.value {
                    crate::metrics::MetricValue::Gauge(g) => g as usize,
                    other => panic!("a gauge, not {other:?}"),
                })
        };
        let (_reports, acks) =
            crate::runtime::handoff::reports(SourceId::new(0), Arc::new(crate::runtime::handoff::Ready::new()).lane());
        // Room for one batch: the second is refused and kept.
        let batches = Handoff::watched(Arc::new(crate::runtime::handoff::Ready::new()).lane(), size);
        let step = |reader: &mut Reader| reader.step(&batches, &acks, 1, 1 << 20, Duration::ZERO).unwrap();
        step(&mut reader);
        assert_eq!(
            lane(&registry),
            Some(0),
            "written before the first batch is handed over"
        );
        assert!(matches!(step(&mut reader), Polled::Full));
        step(&mut reader);
        assert_eq!(lane(&registry), Some(2 * size));
        let crate::runtime::handoff::Taken::Batch(_) = batches.pop(Duration::ZERO) else {
            panic!("the first batch is queued")
        };
        step(&mut reader);
        assert_eq!(lane(&registry), Some(size), "the queue gave up one batch");
    }

    /// A source that finishes three messages on every step, and reads nothing.
    struct FinishingSource;
    impl Source for FinishingSource {
        fn poll_batch(
            &mut self,
            _batch: BatchId,
            _: usize,
            _: usize,
            _: Duration,
        ) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
        fn counts_messages(&self) -> bool {
            true
        }
        fn take_finished(&mut self) -> u64 {
            3
        }
    }

    #[test]
    fn messages_finished_are_counted_for_the_source() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let mut reader = Reader::new(
            SourceId::new(7),
            Box::new(FinishingSource),
            MAX_IN_FLIGHT,
            MetricsHandle::new(registry.clone(), "reader-7"),
        );
        let finished = |registry: &crate::metrics::Metrics| {
            registry
                .snapshot()
                .into_iter()
                .find(|s| s.key.name == "smeltr_source_messages_finished_total")
                .expect("counted")
        };
        assert!(
            matches!(finished(&registry).value, crate::metrics::MetricValue::Counter(0)),
            "reported before the first message is finished"
        );
        let (_reports, acks) =
            crate::runtime::handoff::reports(SourceId::new(0), Arc::new(crate::runtime::handoff::Ready::new()).lane());
        let batches = Handoff::new();
        for _ in 0..2 {
            reader.step(&batches, &acks, 10, 1 << 20, Duration::ZERO).unwrap();
        }
        let finished = finished(&registry);
        assert!(matches!(finished.value, crate::metrics::MetricValue::Counter(6)));
        assert!(finished.key.labels.iter().any(|(k, v)| &**k == "source" && &**v == "7"));
    }

    /// A filled batch is tracked and counted as a polled one is, and retiring it gives its room back at the gate.
    #[test]
    fn a_filled_batch_is_tracked_and_its_retire_gives_its_room_back() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let gate = Arc::new(Gate::new(0, 0, Arc::new(crate::runtime::handoff::Ready::new()).lane()));
        let mut reader = bare_reader(MetricsHandle::new(registry.clone(), "reader-7")).with_gate(gate.clone());
        assert!(gate.take());
        gate.filled(10);
        reader.apply(vec![Report::Filled {
            batch: 1,
            rows: 2,
            bytes: 10,
        }]);
        assert_eq!((reader.commits.depth(), reader.commits.bytes()), (1, 10));
        let polled = registry
            .snapshot()
            .into_iter()
            .find(|s| s.key.name == "smeltr_rows_polled_total")
            .expect("rows polled");
        assert!(matches!(polled.value, crate::metrics::MetricValue::Counter(2)));
        assert!(!gate.take(), "the batch holds the gate's only room");

        reader.apply(vec![Report::Finished { batch: 1 }]);
        reader.retire_and_commit().unwrap();
        assert!(reader.commits.is_empty());
        assert!(gate.take(), "the retire gave the room back");
    }

    /// Once its deployment stops, no transform thread fills from the source.
    #[test]
    fn a_stopping_reader_closes_its_gate() {
        let gate = Arc::new(Gate::new(10, 0, Arc::new(crate::runtime::handoff::Ready::new()).lane()));
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7");
        let mut reader = bare_reader(metrics).with_gate(gate.clone());
        assert!(!reader.stop_taking(), "the source holds nothing to hand over");
        assert!(!gate.take());
    }

    struct HandingSource(Arc<std::sync::atomic::AtomicBool>);
    impl Source for HandingSource {
        fn poll_batch(&mut self, _: BatchId, _: usize, _: usize, _: Duration) -> Result<Vec<SourceRecord>, IoError> {
            Ok(Vec::new())
        }
        fn commit(&mut self, _: &[BatchId]) -> Result<(), IoError> {
            Ok(())
        }
        fn stop_taking(&mut self) -> bool {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// A reader is not drained while a transform thread holds a fill it has not reported, though the source holds nothing.
    #[test]
    fn a_fill_not_yet_reported_keeps_a_reader_from_being_drained() {
        let gate = Arc::new(Gate::new(10, 0, Arc::new(crate::runtime::handoff::Ready::new()).lane()));
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7");
        let mut reader = bare_reader(metrics).with_gate(gate.clone());
        assert!(reader.drained());
        assert!(gate.take(), "a transform thread takes the source's last records");
        assert!(!reader.stop_taking(), "the source holds nothing more");
        assert!(!reader.drained(), "the fill is still to be reported");
        gate.give_back();
        assert!(reader.drained());
    }

    /// A stopping source that still holds what it took is filled from until it holds nothing.
    #[test]
    fn a_stopping_reader_keeps_its_gate_open_while_its_source_hands_over() {
        let gate = Arc::new(Gate::new(10, 0, Arc::new(crate::runtime::handoff::Ready::new()).lane()));
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "reader-7");
        let holds = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let source = Box::new(HandingSource(holds.clone()));
        let mut reader = Reader::new(SourceId::new(7), source, 10, metrics).with_gate(gate.clone());
        assert!(reader.stop_taking(), "the source still holds records");
        assert!(gate.take(), "a transform thread fills what it holds");
        gate.give_back();
        holds.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(!reader.stop_taking());
        assert!(!gate.take(), "nothing left to fill");
    }
}
