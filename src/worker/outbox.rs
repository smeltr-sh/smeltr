//! The capture reports a worker owes the leader, numbered in each session's stream.
//!
//! ```mermaid
//! flowchart LR
//!   runtime[runtime: a report per tick] -->|owe| waiting[a session's reports, oldest first]
//!   waiting -->|next: one per session| sending[being sent]
//!   sending -->|answered| gone[let go]
//!   sending -->|not answered| waiting
//! ```
//!
//! 1. A report is numbered when it is owed: one more than the number last given in its session's stream, from 1.
//! 2. A report owed while the newest waiting report of its session, in the same stream, has not been sent joins that
//!    one and takes its number.
//! 3. A session's reports go one at a time, in number order. One the leader did not answer goes back ahead of the
//!    rest of its session, as it was, and no later report joins it: the leader may have taken it, and takes each
//!    number once.
//! 4. Past [`CAPTURES_WAITING`] reports, the oldest session with a report that is not final loses every report that
//!    is not final; its final report, which says why its worker stopped, stays. Only when every waiting report is
//!    final does the oldest go. The rows the dropped reports carried are not in the sample.

use std::collections::{HashMap, HashSet};

use crate::heartbeat::{CaptureReport, Stream};

/// How many capture uploads may be in flight. Each is allowed a budget far past a heartbeat's, so one that spends
/// it must not be what a session behind it waits on.
const CAPTURE_UPLOADS_AT_ONCE: usize = 4;

/// How many reports may wait for a leader that is not taking them. Each is bounded by the ceilings the leader set when
/// it invited its capture, so this bounds the memory a worker spends holding them.
pub(crate) const CAPTURES_WAITING: usize = 32;

#[derive(Default)]
pub(crate) struct Outbox {
    pub(super) waiting: Vec<Owed>,
    /// The number each session's stream gave its newest report.
    numbered: HashMap<String, (Stream, u64)>,
    /// The sessions with a report being sent.
    sending: HashSet<String>,
}

pub(super) struct Owed {
    pub(super) report: CaptureReport,
    /// Whether it has been sent, so the leader may have taken it.
    sent: bool,
}

impl Outbox {
    /// Owes the leader `report`, numbered (rules 1 and 2), and drops what is past the bound (rule 4).
    pub(crate) fn owe(&mut self, mut report: CaptureReport) {
        let newest = self
            .waiting
            .iter_mut()
            .rev()
            .find(|o| o.report.session == report.session);
        if let Some(newest) = newest.filter(|o| !o.sent && o.report.stream == report.stream) {
            newest.report.join(report);
            return;
        }
        let numbered = self
            .numbered
            .entry(report.session.clone())
            .or_insert((report.stream, 0));
        if numbered.0 != report.stream {
            *numbered = (report.stream, 0);
        }
        numbered.1 += 1;
        report.seq = Some(numbered.1);
        self.waiting.push(Owed { report, sent: false });
        self.trim();
    }

    /// The reports to send now: the oldest waiting report of each session with none being sent, oldest first, at most
    /// [`CAPTURE_UPLOADS_AT_ONCE`] (rule 3).
    pub(crate) fn next(&mut self) -> Vec<CaptureReport> {
        let mut out = Vec::new();
        let mut at = 0;
        while at < self.waiting.len() && out.len() < CAPTURE_UPLOADS_AT_ONCE {
            if self.sending.contains(&self.waiting[at].report.session) {
                at += 1;
                continue;
            }
            let owed = self.waiting.remove(at);
            self.sending.insert(owed.report.session.clone());
            out.push(owed.report);
        }
        out
    }

    /// Whether a report of `session` waits or is being sent.
    pub(crate) fn holds(&self, session: &str) -> bool {
        self.sending.contains(session) || self.waiting.iter().any(|o| o.report.session == session)
    }

    /// The leader answered `report`.
    pub(crate) fn answered(&mut self, report: &CaptureReport) {
        self.sending.remove(&report.session);
        if report.finished.is_some() {
            self.numbered.remove(&report.session);
        }
    }

    /// The leader did not answer `report`: it goes back ahead of the rest of its session, marked sent (rule 3).
    pub(crate) fn unanswered(&mut self, report: CaptureReport) {
        self.sending.remove(&report.session);
        let at = (self.waiting.iter())
            .position(|o| o.report.session == report.session)
            .unwrap_or(0);
        self.waiting.insert(at, Owed { report, sent: true });
        self.trim();
    }

    /// Keeps only the reports the leader still wants: every final, which says why its worker stopped, and any report
    /// of a session in `listed`.
    pub(crate) fn keep_listed(&mut self, listed: &HashSet<String>) {
        self.waiting
            .retain(|o| o.report.finished.is_some() || listed.contains(&o.report.session));
        let held: HashSet<&String> = self.waiting.iter().map(|o| &o.report.session).collect();
        self.numbered
            .retain(|session, _| listed.contains(session) || held.contains(session) || self.sending.contains(session));
    }

    /// Rule 4.
    fn trim(&mut self) {
        let mut dropped = 0;
        while self.waiting.len() > CAPTURES_WAITING {
            let before = self.waiting.len();
            match self.waiting.iter().position(|o| o.report.finished.is_none()) {
                Some(at) => {
                    let oldest = self.waiting[at].report.session.clone();
                    (self.waiting).retain(|o| o.report.session != oldest || o.report.finished.is_some());
                }
                None => drop(self.waiting.remove(0)),
            }
            dropped += before - self.waiting.len();
        }
        if dropped > 0 {
            tracing::warn!(
                name: "dropped", target: "captures",
                dropped,
                waiting = CAPTURES_WAITING,
                "more capture reports are waiting for the leader than this worker will hold, so the oldest are dropped"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heartbeat::{CaptureBatch, CaptureColumn, CaptureEnd, CapturedRow};

    fn report(session: &str, boot_id: u64, raws: &[&str], finished: Option<CaptureEnd>) -> CaptureReport {
        CaptureReport {
            session: session.to_string(),
            worker_id: "w1".to_string(),
            batches: vec![CaptureBatch {
                columns: vec![CaptureColumn {
                    name: "_raw".to_string(),
                    ty: "str".to_string(),
                }],
                rows: (raws.iter())
                    .map(|raw| CapturedRow {
                        values: vec![serde_json::json!(raw)],
                        ..Default::default()
                    })
                    .collect(),
            }],
            stream: Stream { boot_id, admission: 0 },
            seq: None,
            finished,
            sql: None,
            avro: Vec::new(),
        }
    }

    fn raws(report: &CaptureReport) -> Vec<String> {
        (report.batches.iter())
            .flat_map(|b| b.rows.iter().map(|r| r.values[0].as_str().unwrap().to_string()))
            .collect()
    }

    /// Rule 1: each stream numbers its reports from 1, and a new stream starts over from 1.
    #[test]
    fn a_report_is_numbered_in_its_stream() {
        let mut outbox = Outbox::default();
        outbox.owe(report("s1", 1, &["a"], None));
        let first = outbox.next().remove(0);
        outbox.answered(&first);
        outbox.owe(report("s1", 1, &["b"], None));
        outbox.owe(report("s2", 1, &["x"], None));
        outbox.owe(report("s1", 2, &["c"], None));
        let numbers: Vec<_> = outbox
            .waiting
            .iter()
            .map(|o| (o.report.session.as_str(), o.report.seq))
            .collect();
        assert_eq!(first.seq, Some(1));
        assert_eq!(numbers, [("s1", Some(2)), ("s2", Some(1)), ("s1", Some(1))]);
    }

    /// Rule 2: a report joins its session's newest one not yet sent, under that number.
    #[test]
    fn a_report_joins_the_one_waiting() {
        let mut outbox = Outbox::default();
        outbox.owe(report("s1", 1, &["a"], None));
        outbox.owe(report("s1", 1, &["b"], Some(CaptureEnd::Matches)));
        let sent = outbox.next();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            (sent[0].seq, raws(&sent[0])),
            (Some(1), vec!["a".to_string(), "b".to_string()])
        );
        assert_eq!(sent[0].finished, Some(CaptureEnd::Matches));
    }

    /// Rule 3: one report of a session at a time; one not answered goes back first, as it was, and nothing joins it.
    #[test]
    fn a_report_not_answered_goes_again_as_it_was() {
        let mut outbox = Outbox::default();
        outbox.owe(report("s1", 1, &["a"], None));
        let sent = outbox.next().remove(0);
        outbox.owe(report("s1", 1, &["b"], None));
        assert!(outbox.next().is_empty(), "s1 has a report being sent");

        outbox.unanswered(sent);
        outbox.owe(report("s1", 1, &["c"], None));
        let again = outbox.next().remove(0);
        assert_eq!((again.seq, raws(&again)), (Some(1), vec!["a".to_string()]));
        outbox.answered(&again);
        let next = outbox.next().remove(0);
        assert_eq!(
            (next.seq, raws(&next)),
            (Some(2), vec!["b".to_string(), "c".to_string()])
        );
    }

    /// Rule 3: sessions go side by side, oldest first.
    #[test]
    fn sessions_go_side_by_side() {
        let mut outbox = Outbox::default();
        for session in ["s1", "s2", "s3", "s4", "s5"] {
            outbox.owe(report(session, 1, &["a"], None));
        }
        let sent: Vec<String> = outbox.next().into_iter().map(|r| r.session).collect();
        assert_eq!(sent, ["s1", "s2", "s3", "s4"]);
    }

    /// Rule 4: past the bound, the oldest session's reports that are not final go, all of them, and its final stays.
    #[test]
    fn past_the_bound_the_oldest_session_loses_its_progress() {
        let mut outbox = Outbox::default();
        outbox.owe(report("old", 1, &["a"], None));
        outbox.next();
        outbox.unanswered(report("old", 1, &["a"], None));
        outbox.owe(report("done", 1, &["z"], Some(CaptureEnd::Matches)));
        outbox.owe(report("old", 1, &["b"], None));
        outbox.owe(report("old", 2, &["c"], Some(CaptureEnd::Deadline)));
        for n in 0..CAPTURES_WAITING - 3 {
            outbox.owe(report(&format!("s{n}"), 1, &["x"], None));
        }
        let left = |outbox: &Outbox, session: &str| {
            (outbox.waiting.iter())
                .filter(|o| o.report.session == session)
                .map(|o| raws(&o.report))
                .collect::<Vec<_>>()
        };
        assert_eq!(left(&outbox, "old"), [["c"]], "its progress went, its final stayed");
        assert_eq!(left(&outbox, "done"), [["z"]]);
        assert_eq!(outbox.waiting.len(), CAPTURES_WAITING - 1);
    }

    /// Rule 4: when every report waiting is final, the oldest goes.
    #[test]
    fn past_the_bound_with_only_finals_the_oldest_goes() {
        let mut outbox = Outbox::default();
        for n in 0..CAPTURES_WAITING + 1 {
            outbox.owe(report(&format!("s{n}"), 1, &["x"], Some(CaptureEnd::Matches)));
        }
        assert_eq!(outbox.waiting.len(), CAPTURES_WAITING);
        assert_eq!(outbox.waiting[0].report.session, "s1");
    }

    /// One report per session: a session with a report waiting or being sent is held.
    #[test]
    fn a_session_with_a_report_out_is_held() {
        let mut outbox = Outbox::default();
        outbox.owe(report("s1", 1, &["a"], None));
        assert!(outbox.holds("s1"));
        let sent = outbox.next().remove(0);
        assert!(outbox.holds("s1"), "being sent");
        outbox.answered(&sent);
        assert!(!outbox.holds("s1"));
    }

    /// A session the leader no longer lists keeps only its final report.
    #[test]
    fn an_unlisted_session_keeps_only_its_final() {
        let mut outbox = Outbox::default();
        outbox.owe(report("s1", 1, &["a"], None));
        outbox.owe(report("s2", 1, &["b"], Some(CaptureEnd::Matches)));
        outbox.keep_listed(&HashSet::new());
        let left: Vec<&str> = outbox.waiting.iter().map(|o| o.report.session.as_str()).collect();
        assert_eq!(left, ["s2"]);
    }
}
