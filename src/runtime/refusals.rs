use crate::core::time::millis;
use crate::sync::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};

use crate::core::id::{DestId, SourceId};
use crate::heartbeat::MAX_TEXT_LEN;
use crate::metrics::MetricsHandle;

/// Refusals kept per destination, oldest dropped first. Twenty is enough to show a pattern (a destination's detail
/// page, design doc, Control plane) without paying for a destination that refuses continuously.
const REFUSAL_RING_CAP: usize = 20;

/// Cut `s` to at most `max` characters -- characters, not bytes, since this is log text a human reads -- and
/// mark that it was cut.
pub(crate) fn truncate(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        None => s.to_string(),
        Some((cut, _)) => format!("{}…", &s[..cut]),
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(millis)
        .unwrap_or(0)
}

/// One destination's refusal, kept as it worded it -- an operator's diagnosis, not smeltr's paraphrase.
#[derive(Debug, Clone, PartialEq)]
struct Refusal {
    /// Milliseconds since the epoch, matching every other timestamp this process reports.
    at_millis: i64,
    message: String,
}

/// The most recent refusals every destination gave, across every reader and transform thread that met one.
///
/// Shared (`Arc`) across a deployment: a destination is one thing regardless of how many threads dispatch to it, and
/// its recent history belongs in one place rather than fragmented per thread (design doc, Control plane: "an egress
/// thread ... reports its destination").
///
/// One entry per call to [`RefusalRing::record`], not per row: `smeltr_rows_rejected_total` already counts volume, so a
/// call refusing a hundred thousand rows at once costs this ring exactly one push, and every entry is truncated to
/// [`MAX_TEXT_LEN`]. Both bounds exist because this is meant to ride every heartbeat.
#[derive(Default)]
pub(crate) struct RefusalRing {
    by_dest: Mutex<HashMap<DestId, VecDeque<Refusal>>>,
    /// When each destination's refusals were last logged: once per [`crate::logs::RELOG_EVERY`] while they go on,
    /// since every batch a blocking destination sends again is refused again.
    said: Mutex<HashMap<DestId, crate::logs::Repeat>>,
}

impl RefusalRing {
    /// Record one refusal event for `dest`, worded as `exemplar` -- the one row a caller with many to choose from
    /// picked to stand for the call. Oldest dropped past [`REFUSAL_RING_CAP`].
    fn record(&self, dest: DestId, exemplar: &str) {
        let entry = Refusal {
            at_millis: now_millis(),
            message: truncate(exemplar, MAX_TEXT_LEN),
        };
        let mut by_dest = self.by_dest.lock();
        let ring = by_dest.entry(dest).or_default();
        ring.push_back(entry);
        while ring.len() > REFUSAL_RING_CAP {
            ring.pop_front();
        }
    }

    /// Whether `dest`'s refusals are due their line now.
    fn due(&self, dest: DestId) -> bool {
        let mut said = self.said.lock();
        said.entry(dest).or_default().due()
    }

    /// `dest`'s refusals, oldest first. Empty for a destination that has refused nothing.
    fn snapshot(&self, dest: DestId) -> Vec<Refusal> {
        self.by_dest
            .lock()
            .get(&dest)
            .map(|ring| ring.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// `dest`'s refusals as heartbeat facts, ready to append to that destination's egress thread report.
    pub(crate) fn heartbeat_facts(&self, dest: DestId) -> Vec<crate::heartbeat::MetricSampleDto> {
        self.snapshot(dest)
            .into_iter()
            .map(|r| crate::heartbeat::MetricSampleDto {
                metric: "smeltr_destination_last_refusal".to_string(),
                labels: vec![
                    ("destination".to_string(), dest.to_string()),
                    ("at_millis".to_string(), r.at_millis.to_string()),
                ],
                value: crate::heartbeat::MetricValueDto::text(&r.message),
            })
            .collect()
    }
}

/// Account for rows `dest` refused for good: one log for the call, one count, and one exemplar kept in
/// `ring`. Free: it needs the registry and the ring, not the thread.
pub(crate) fn report_rejections(
    metrics: &MetricsHandle,
    ring: &RefusalRing,
    source: SourceId,
    dest: DestId,
    dest_name: &str,
    rows: &[(usize, String)],
) {
    if rows.is_empty() {
        return;
    }
    // One event for the call. Not one per row -- a row index is this batch's own numbering of a batch the line
    // never names -- and not one per distinct reason either: a reason is not a bounded set. `io::elastic` builds
    // one per refused document, so a wholly refused batch has about as many reasons as rows, and keying on them
    // would be the per-element flood wearing a different name.
    //
    // `reasons` is what says whether this is one cause or thousands; `reason` is an example, which is all
    // `RefusalRing` below keeps for the same reason.
    if ring.due(dest) {
        let reasons: HashSet<&str> = rows.iter().map(|(_, reason)| reason.as_str()).collect();
        tracing::warn!(
            name: "rows_rejected", target: "pipelines",
            subject = dest_name,
            rows = rows.len(),
            reasons = reasons.len(),
            reason = %rows[0].1,
            "a destination rejected rows it will reject again as sent, and its Refused answer decides what happens to them"
        );
    }
    ring.record(dest, &rows[0].1);
    let (source_label, dest_label) = (source.to_string(), dest.to_string());
    metrics.incr(
        "smeltr_rows_rejected_total",
        &[("source", source_label.as_str()), ("destination", dest_label.as_str())],
        rows.len() as u64,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::core::id::{DestId, SourceId};

    use crate::heartbeat::MAX_TEXT_LEN;

    use crate::metrics::MetricsHandle;

    #[test]
    fn the_refusal_ring_drops_the_oldest_entry_past_its_cap() {
        let ring = RefusalRing::default();
        for i in 0..REFUSAL_RING_CAP + 5 {
            ring.record(DestId::new(1), &format!("refusal {i}"));
        }
        let kept = ring.snapshot(DestId::new(1));
        assert_eq!(kept.len(), REFUSAL_RING_CAP, "capped, not one entry per call");
        assert_eq!(
            kept.first().unwrap().message,
            "refusal 5",
            "the oldest five were dropped"
        );
        assert_eq!(
            kept.last().unwrap().message,
            format!("refusal {}", REFUSAL_RING_CAP + 4)
        );
    }

    #[test]
    fn the_refusal_ring_truncates_an_overlong_message() {
        let ring = RefusalRing::default();
        ring.record(DestId::new(1), &"x".repeat(MAX_TEXT_LEN + 50));
        let kept = ring.snapshot(DestId::new(1));
        assert_eq!(
            kept[0].message.chars().count(),
            MAX_TEXT_LEN + 1,
            "the cap plus the mark that it was cut"
        );
        assert!(kept[0].message.ends_with('…'), "{}", kept[0].message);
    }

    #[test]
    fn a_destination_with_no_refusals_has_an_empty_ring() {
        let ring = RefusalRing::default();
        assert!(ring.snapshot(DestId::new(9)).is_empty());
        assert!(ring.heartbeat_facts(DestId::new(9)).is_empty());
    }

    /// A batch can refuse thousands of rows at once for the same underlying cause; `smeltr_rows_rejected_total` already
    /// counts every one of them, so the ring keeps one exemplar per call instead of paying for each row.
    #[test]
    fn report_rejections_keeps_one_ring_entry_per_call_however_many_rows() {
        let registry = Arc::new(crate::metrics::Metrics::new());
        let metrics = MetricsHandle::new(registry, "t0");
        let ring = RefusalRing::default();
        let rows: Vec<(usize, String)> = (0..500).map(|i| (i, "same cause every time".to_string())).collect();

        report_rejections(&metrics, &ring, SourceId::new(0), DestId::new(2), "d", &rows);

        let kept = ring.snapshot(DestId::new(2));
        assert_eq!(kept.len(), 1, "one call, one exemplar");
        assert_eq!(kept[0].message, "same cause every time");
    }
}
