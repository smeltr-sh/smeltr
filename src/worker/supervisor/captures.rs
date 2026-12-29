//! The captures the leader asks of this worker: served here while no runtime runs, handed to the runtime while one does,
//! and their reports sent to the leader.

use super::{IDLE_POLL, backoff, child, serve_capture};
use crate::heartbeat::HeartbeatClient;
use crate::io::secrets::HeldSecrets;
use crate::memory_bank::MemoryBank;
use crate::metrics::{Metrics, Subjects};
use crate::sync::Mutex;
use crate::worker::capture::session::Captures;
use crate::worker::memory::BASELINE_BYTES;
use crate::worker::outbox::Outbox;
use std::collections::HashSet;
use std::sync::Arc;

/// The capture sessions of this worker, whichever of its processes serves them. A thread that takes several of its locks
/// takes `invitations` first.
pub(super) struct CaptureSessions {
    worker_id: String,
    /// What the leader lists, and the invitations waiting for the deployer. With a runtime running, the runtime
    /// decides -- it is what knows which sources it reads, and a second consumer opened here against one would be
    /// two on one source -- except for a session this process still holds, which stays here.
    invitations: Mutex<Invitations>,
    /// The captures this process serves itself. The process's, not a deployment's: a capture in flight when a redeploy
    /// lands is one somebody is still watching, and losing it would be losing their records rather than restarting
    /// their session.
    serving: Arc<Captures>,
    /// Capture reports waiting for the leader.
    outbox: Mutex<Outbox>,
}

/// What the leader's last answer listed, and what of it waits for the deployer. One lock, so the deployer reads a
/// queue and a listing from the same answer. The heartbeat lets go of sessions under it, the upload thread marks an
/// answer under it, and the deployer decides under it whether to serve an invitation. An invitation this process
/// serves itself is admitted under it too, so it is never served after the answer that let its session go or after
/// the leader has this worker's answer to it. One forwarded to a runtime is written after the lock is released, and
/// the runtime admits it on its own thread, so it can be served after either; the next listing that leaves its
/// session out ends it there.
#[derive(Default)]
struct Invitations {
    /// Every capture session the leader's last answer listed for this worker.
    listed: HashSet<String>,
    /// Invitations waiting for the deployer to route. Each passed [`Invitations::wants`] when it was queued. An
    /// answer marked since can fail it, so the deployer asks again before it serves one.
    queued: Vec<crate::heartbeat::CaptureInvitation>,
    /// Listed sessions the leader already has this worker's final report for. The leader lists a session until
    /// it has that report, so an answer that crossed the acknowledgment still lists it; this keeps that answer from
    /// serving it again. Every one is in `listed`.
    answered: HashSet<String>,
    /// Set when `listed` moves, and cleared on the deployer's next turn, which tells the running runtime or finds
    /// none running. A runtime started later holds nothing a listing could let go of.
    changed: bool,
}

impl Invitations {
    /// Whether the leader wants `session` served by this worker: listed, and not yet answered.
    fn wants(&self, session: &str) -> bool {
        self.listed.contains(session) && !self.answered.contains(session)
    }
}

impl CaptureSessions {
    /// Charged to the `memory` a runtime would otherwise be sized to, which is idle while none runs.
    pub(super) fn new(worker_id: String, memory: usize) -> CaptureSessions {
        let serving = Captures::default();
        serving.charge_to(&MemoryBank::new(memory.saturating_sub(2 * BASELINE_BYTES)), 0);
        CaptureSessions {
            worker_id,
            invitations: Default::default(),
            serving: Arc::new(serving),
            outbox: Default::default(),
        }
    }

    /// Say which sources the running runtime reads, none where none runs. This process opens no capture against one.
    pub(super) fn set_deployed(&self, sources: Vec<String>) {
        self.serving.set_deployed(&Arc::new(Subjects {
            sources,
            ..Default::default()
        }));
    }

    /// Follow the leader's list of captures, which is whole on every answer: let go of every session this process
    /// holds still filling that it leaves out, drop the progress reports the leader would throw away, and keep the
    /// deployer's queue to what the leader still wants. On the heartbeat thread, so a queued invitation for a
    /// session the leader wants nothing more of is purged even while a start or a stop holds the deployer for
    /// minutes. Called after `hand_back`, so a finished session's final is owed before anything is let go.
    /// One queued invitation per session: the leader repeats each on every beat until the capture is over or this
    /// worker has answered, and each copy carries the credentials its source names.
    ///
    /// An invitation this build cannot read is answered at once with a failed report, so the capture shows this worker
    /// as unable to take part rather than waiting on it until its deadline.
    pub(super) fn follow(&self, invited: Vec<crate::heartbeat::Invited>) {
        let listed: HashSet<String> = invited.iter().map(|i| i.session().to_string()).collect();
        // Held from the let-go to the queue: the deployer decides under this lock, and admits under it when it
        // serves an invitation itself, so this process never admits a session after the answer that let it go.
        let mut held = self.invitations.lock();
        self.serving.drop_unlisted(&listed);
        let mut outbox = self.outbox.lock();
        outbox.keep_listed(&listed);

        let inv = &mut *held;
        if inv.listed != listed {
            inv.listed = listed;
            inv.changed = true;
        }
        inv.answered.retain(|s| inv.listed.contains(s));
        let queued = std::mem::take(&mut inv.queued);
        inv.queued = queued.into_iter().filter(|i| inv.wants(&i.session)).collect();
        let mut unreadable = Vec::new();
        for invitation in invited {
            match invitation {
                crate::heartbeat::Invited::Readable(invitation) => {
                    if inv.wants(&invitation.session) && !inv.queued.iter().any(|q| q.session == invitation.session) {
                        inv.queued.push(*invitation);
                    }
                }
                crate::heartbeat::Invited::Unreadable { session } if inv.wants(&session) && !outbox.holds(&session) => {
                    tracing::warn!(name: "unreadable", target: "captures", %session, "a capture invitation could not be read, so the capture is answered as not served");
                    unreadable.push(crate::heartbeat::CaptureReport {
                        session,
                        worker_id: self.worker_id.clone(),
                        // Not the parser's own words: they can quote a value from the entry, and an entry carries
                        // its source's credentials.
                        finished: Some(crate::heartbeat::CaptureEnd::Failed(format!(
                            "this worker's build ({}) cannot read this capture; a newer build can",
                            crate::version::RELEASE.unwrap_or(crate::version::VERSION)
                        ))),
                        ..Default::default()
                    });
                }
                crate::heartbeat::Invited::Unreadable { .. } => {}
            }
        }
        drop((held, outbox));
        // Owed again on each beat that finds none waiting or being sent, until the leader has it.
        self.owe(unreadable);
    }

    /// Hand each waiting invitation to the runtime, or serve it here when none is running. A worker with nothing
    /// deployed still answers a capture -- that is what lets an operator read a source before anything runs
    /// against it. A running runtime is first told every session the leader lists, when that has changed. A
    /// session this process still holds stays here, and one the leader no longer wants from this worker is not
    /// served. Each is decided under the invitations lock. One served here is admitted under it; one forwarded is
    /// written after it is released, so it can reach the runtime after the leader let its session go, and the next
    /// listing that leaves the session out ends it there.
    ///
    /// `true` is a control pipe that would not take a frame: `send_within`'s own obligation is that its caller
    /// owes the tree a kill, since the writer may be stuck on that frame until the pipe closes. Every other
    /// caller reaches `kill_tree` by dropping the handle or stopping on its own deadline; this one has no handle
    /// to drop, so it says so and leaves ending the runtime to the deploy loop.
    pub(super) fn route(
        &self,
        mut running: Option<&mut child::RuntimeHandle>,
        registry: &Arc<Metrics>,
        secrets: &Mutex<HeldSecrets>,
    ) -> bool {
        let (waiting, listing) = {
            let mut held = self.invitations.lock();
            let waiting = std::mem::take(&mut held.queued);
            let listing = std::mem::take(&mut held.changed).then(|| {
                let mut sessions: Vec<String> = held.listed.iter().cloned().collect();
                sessions.sort();
                sessions
            });
            (waiting, listing)
        };
        let mut wedged = false;
        // First, so the runtime lets go of what the leader dropped before it is handed anything new, and a pipe that
        // refused this is handed nothing.
        if let (Some(handle), Some(sessions)) = (running.as_deref_mut(), listing)
            && let Err(e) = handle.listed(sessions)
        {
            tracing::warn!(
                name: "listing_not_forwarded", target: "captures",
                error = %e,
                "could not tell the runtime which captures the leader still lists, so it is being ended"
            );
            wedged = true;
        }
        let mut requeue = Vec::new();
        for invitation in waiting {
            // Once one frame has gone unanswered, the deployment it was meant for is on its way out, but this
            // worker still reports its sources deployed until the deploy loop ends it -- serving the rest of the
            // batch now, the way a worker with nothing running would, would mark them covered by a source
            // nothing is reading. Left queued for the round after that deployment is gone.
            if wedged {
                requeue.push(invitation);
                continue;
            }
            let session = invitation.session.clone();
            // Decided under the lock the heartbeat lets go under and the upload thread marks an answer under. Held
            // while this process admits, so what it serves itself is never served after either. A forward is
            // written after it is released and admitted on the runtime's own thread, so it can land after either;
            // the next listing that leaves its session out ends it there.
            let held = self.invitations.lock();
            if !held.wants(&session) {
                continue;
            }
            match running.as_deref_mut() {
                Some(handle) => {
                    // Still held here: begun before the runtime started and still filling on a source it does not
                    // read, or finished and waiting for its report to be sent. The leader lists it until it has
                    // that report, and forwarding it would start a second driver under this worker's id.
                    let here = self.serving.holds(&session);
                    drop(held);
                    if here {
                        continue;
                    }
                    let _about = invitation.span().entered();
                    if let Err(e) = handle.capture(invitation) {
                        tracing::warn!(
                            name: "not_forwarded", target: "captures",
                            error = %e,
                            "could not hand a capture to the runtime, so it is not being served"
                        );
                        wedged = true;
                    }
                }
                None => {
                    let secrets = secrets.lock().clone();
                    serve_capture(&self.serving, invitation, registry, &secrets);
                }
            }
        }
        if !requeue.is_empty() {
            let mut held = self.invitations.lock();
            let inv = &mut *held;
            for invitation in requeue {
                if inv.wants(&invitation.session) && !inv.queued.iter().any(|q| q.session == invitation.session) {
                    inv.queued.push(invitation);
                }
            }
        }
        wedged
    }

    /// Hand the leader whatever captures a runtime finished. They arrive on the runtime's pipe and leave on the
    /// heartbeat's connection, so this is the one place they cross.
    pub(super) fn drain(&self, inbox: &child::RuntimeInbox) {
        // The runtime counted these delivered when it wrote them to this process, so from here the outbox is what
        // is holding them: a leader briefly unreachable costs a round trip rather than the records.
        let finished = std::mem::take(&mut *inbox.captured.lock());
        self.owe(finished);
    }

    /// Move each session's next report into the outbox. A finished session stays admitted until the upload thread
    /// confirms the leader has its final report -- released early, a leader still short of it repeats the invitation,
    /// finds the session gone, and admits a second driver for what the outbox is already carrying. Once confirmed,
    /// [`CaptureSessions::answered`] keeps an answer that crossed the confirmation from doing the same.
    pub(super) fn hand_back(&self) {
        // Only the reports go to the outbox, which holds at most `CAPTURES_WAITING` of them, uncharged.
        self.owe(self.serving.reports(&self.worker_id));
    }

    /// Leave capture reports for the upload thread (`Outbox::owe`).
    fn owe(&self, reports: Vec<crate::heartbeat::CaptureReport>) {
        let mut outbox = self.outbox.lock();
        for report in reports {
            outbox.owe(report);
        }
    }

    /// Hand the leader the capture reports this worker owes, on a schedule of its own.
    ///
    /// A capture is allowed an upload budget three orders of magnitude past a heartbeat interval, because it may
    /// legally carry that much. Spending it on the heartbeat's thread would make a healthy worker read as silent
    /// after three intervals, and spending it on the deployer's would hold up a redeploy behind an upload.
    pub(super) fn upload_forever(&self, client: &Mutex<Arc<HeartbeatClient>>) -> ! {
        // Consecutive batches this pass has answered with a failure. A leader rejecting every upload -- a
        // revoked credential, a proxy in the way -- is not a slow endpoint this bound waits out; it is grown the
        // way a redeploy's own retry is, so a rejection this fast does not spend every batch's worth of thread
        // spawns and requests on the interval a slow upload alone would justify.
        let mut failures: u32 = 0;
        loop {
            let batch = self.outbox.lock().next();
            if batch.is_empty() {
                failures = 0;
                std::thread::sleep(IDLE_POLL);
                continue;
            }
            // An upload is allowed minutes, and a capture that finished behind a slow one has a deadline of its
            // own that the leader is already counting down -- so this batch's uploads run at once rather than
            // one after another.
            // Cloned out once for the whole batch: an upload runs for minutes, and holding the lock across one
            // would be the heartbeat waiting behind a capture -- the stall the separate schedules rule out.
            let client = client.lock().clone();
            let failed = std::thread::scope(|scope| {
                let mut running = Vec::new();
                let mut failed = Vec::new();
                for report in batch {
                    let client = client.clone();
                    // Shared with the thread, so a spawn that fails still has the report to give back.
                    let report = std::sync::Arc::new(report);
                    let sent = report.clone();
                    // Fallible: at this host's thread limit a panicking spawn would take this schedule with it,
                    // and a worker whose only uploader has gone keeps every capture it ever finishes.
                    let started = std::thread::Builder::new()
                        .name("smeltr-capture-put".to_string())
                        .spawn_scoped(scope, move || client.report_capture(&sent));
                    match started {
                        Ok(handle) => running.push((report, handle)),
                        Err(e) => {
                            tracing::warn!(
                                name: "upload_not_started", target: "captures",
                                session = %report.session,
                                error = %e,
                                "could not start an upload, so this capture is offered again"
                            );
                            failed.push(report);
                        }
                    }
                }
                for (report, handle) in running {
                    match handle.join() {
                        Ok(Ok(())) => self.answered_report(&report),
                        Ok(Err(e)) => {
                            tracing::warn!(
                                name: "handback_failed", target: "captures",
                                session = %report.session,
                                error = %e,
                                "could not hand a capture report back, so it is offered again"
                            );
                            failed.push(report);
                        }
                        Err(_) => failed.push(report),
                    }
                }
                failed
            });
            if failed.is_empty() {
                failures = 0;
                continue;
            }
            {
                let mut outbox = self.outbox.lock();
                for report in failed {
                    // The thread that shared it has ended, so this is the only holder left.
                    outbox.unanswered(std::sync::Arc::unwrap_or_clone(report));
                }
            }
            failures = failures.saturating_add(1);
            std::thread::sleep(backoff(failures));
        }
    }

    /// The leader has `report`. A final report means it has this worker's answer for its session: the session is the
    /// leader's now. A report of a session still filling leaves it open, since removing it would stop a cold capture's
    /// own poll loop, which reads `open()` to decide whether to keep going.
    fn answered_report(&self, report: &crate::heartbeat::CaptureReport) {
        self.outbox.lock().answered(report);
        if report.finished.is_some() {
            self.answered(&report.session);
        }
    }

    /// The leader has this worker's final report for `session`. This process forgets it, and the deployer decides
    /// to serve it nowhere after this while an answer that crossed the acknowledgment still lists it. A copy a
    /// runtime admitted before then keeps filling until an answer leaves the session out: that answer moves the
    /// listing, and the deployer's next turn tells the runtime.
    fn answered(&self, session: &str) {
        let mut held = self.invitations.lock();
        if held.listed.contains(session) {
            held.answered.insert(session.to_string());
        }
        self.serving.sent(session);
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::recorded_until;
    use super::*;
    use crate::worker::outbox::CAPTURES_WAITING;
    use crate::worker::tests::{capture_invitation, dead_pipe_runtime, invited, recording_runtime, temp_dir};

    fn sessions() -> CaptureSessions {
        CaptureSessions::new("w1".to_string(), 4 << 30)
    }

    /// Routes as a worker that holds no credential does.
    fn route(captures: &CaptureSessions, running: Option<&mut child::RuntimeHandle>) -> bool {
        captures.route(running, &Arc::new(Metrics::new()), &Mutex::default())
    }

    /// A capture leaves the heartbeat's thread and the deployer's thread the moment it is finished with, because
    /// uploading one is allowed to take far longer than either schedule may pause for. Both paths put it in the
    /// same place, and neither reaches the leader itself.
    #[test]
    fn a_finished_capture_leaves_the_schedules_that_produced_it() {
        let captures = sessions();
        let report = |session: &str| crate::heartbeat::CaptureReport {
            session: session.to_string(),
            worker_id: "w1".to_string(),
            finished: Some(crate::heartbeat::CaptureEnd::Bytes),
            ..Default::default()
        };

        // What a runtime finished, arriving on its pipe.
        let inbox = child::RuntimeInbox::default();
        inbox.captured.lock().push(report("from-runtime"));
        captures.drain(&inbox);
        assert!(
            inbox.captured.lock().is_empty(),
            "the runtime's inbox still holds a capture nothing is going to offer again"
        );

        // And what the supervisor served cold itself.
        captures.owe(vec![report("from-supervisor")]);

        let waiting: Vec<String> = captures
            .outbox
            .lock()
            .waiting
            .iter()
            .map(|o| o.session.clone())
            .collect();
        assert_eq!(waiting, vec!["from-runtime", "from-supervisor"], "oldest first");
    }

    /// A session stays admitted until the leader has its report, not until this worker merely queues it for
    /// upload. Released as soon as it was handed to the outbox, a leader that repeats an unanswered invitation
    /// while the report is still waiting to go out found the session gone and admitted a second driver for what
    /// the outbox was already carrying.
    #[test]
    fn a_session_stays_admitted_until_its_report_is_actually_sent() {
        let captures = sessions();
        let invitation = crate::heartbeat::CaptureInvitation {
            raw: false,
            original: false,
            session: "s1".to_string(),
            group: "g".to_string(),
            destination: None,
            source: Some(crate::config_file::SourceDto {
                folder: None,
                id: "orders".to_string(),
                kind: crate::config_file::SourceKindDto::Kafka(crate::config_file::KafkaSourceDto {
                    unknown: Default::default(),
                    schema_registry: None,
                    read: Default::default(),
                    brokers: "b1:9092".to_string(),
                    topics: vec!["orders".to_string()],
                    group_id: "production-group".to_string(),
                    tls: Default::default(),
                    start: Default::default(),
                    stop: None,
                    encoding: Default::default(),
                    props: Default::default(),
                }),
            }),
            filter: None,
            start: None,
            max_matches: 1,
            max_bytes: 1,
            // Already past, so the session is done the instant `finished()` first asks it whether it is open.
            deadline_secs: 0,
            secrets: vec![],
        };

        let admitted = captures.serving.admit(std::slice::from_ref(&invitation));
        assert_eq!(admitted.len(), 1, "the first invitation for a session was not admitted");

        // The heartbeat's own path: `finished()` sees the deadline has already passed and hands the report to
        // the outbox, with nothing from the leader yet acknowledging it.
        captures.hand_back();
        assert_eq!(
            captures.outbox.lock().waiting.len(),
            1,
            "a finished session was not offered to the outbox"
        );

        // The leader has not answered, so the same invitation arrives again.
        let readmitted = captures.serving.admit(std::slice::from_ref(&invitation));
        assert!(
            readmitted.is_empty(),
            "a session already queued for upload was admitted again, opening a second driver for it"
        );
    }

    /// The leader offers an unanswered invitation on every beat, and the deployer may be minutes from draining the
    /// queue. One session is one queued invitation however many times it arrives.
    #[test]
    fn an_invitation_repeated_while_the_deployer_is_busy_is_queued_once() {
        let captures = sessions();

        for _ in 0..50 {
            captures.follow(vec![invited("s1")]);
        }
        captures.follow(vec![invited("s1"), invited("s2")]);

        let held = captures.invitations.lock();
        let sessions: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
        assert_eq!(sessions, vec!["s1", "s2"], "a repeated invitation was queued again");
    }

    /// The leader lists every capture it still wants on every answer, and wants nothing more of a session it leaves
    /// out: one still filling here is let go, its progress reports go with it, and its invitation leaves the queue.
    /// A finished one stays until its report is sent.
    #[test]
    fn a_capture_the_leader_no_longer_lists_is_let_go_and_unqueued() {
        let captures = sessions();
        captures.serving.admit(&[
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 60,
                ..capture_invitation("s1")
            },
            // Already past its deadline, so it is finished the first time it is asked whether it is open.
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 0,
                ..capture_invitation("s3")
            },
        ]);
        let report = |session: &str, finished: Option<crate::heartbeat::CaptureEnd>| crate::heartbeat::CaptureReport {
            session: session.to_string(),
            worker_id: "w1".to_string(),
            finished,
            ..Default::default()
        };
        captures.owe(vec![
            report("s1", None),
            report("s3", Some(crate::heartbeat::CaptureEnd::Deadline)),
            report("s2", None),
        ]);
        captures.follow(vec![invited("s1"), invited("s2")]);
        {
            let mut held = captures.invitations.lock();
            let queued: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
            assert_eq!(queued, vec!["s1", "s2"]);
            // As the deployer's turn leaves it, so each answer below must set it on its own.
            held.changed = false;
        }

        captures.follow(vec![invited("s2")]);

        assert!(
            !captures.serving.holds("s1"),
            "an unlisted session still filling was kept"
        );
        assert!(
            captures.serving.holds("s3"),
            "a finished session was let go before its report was sent"
        );
        {
            let mut held = captures.invitations.lock();
            let queued: Vec<&str> = held.queued.iter().map(|i| i.session.as_str()).collect();
            assert_eq!(queued, vec!["s2"], "an unlisted session's invitation stayed queued");
            assert_eq!(held.listed, HashSet::from(["s2".to_string()]));
            assert!(held.changed, "a runtime would not be told the list moved");
            held.changed = false;
        }
        let owed: Vec<String> = captures
            .outbox
            .lock()
            .waiting
            .iter()
            .map(|o| o.session.clone())
            .collect();
        assert_eq!(
            owed,
            vec!["s3", "s2"],
            "a progress report for an unlisted session was kept, or a final was dropped"
        );

        captures.follow(vec![]);
        let held = captures.invitations.lock();
        assert!(held.queued.is_empty(), "an empty list left an invitation queued");
        assert!(held.listed.is_empty());
        assert!(held.changed, "a runtime would not be told the list emptied");
    }

    /// An invitation this build cannot read is answered once with a failed report, never queued, and not answered
    /// again once the leader has the answer.
    #[test]
    fn an_invitation_this_build_cannot_read_is_answered_as_failed() {
        let captures = sessions();
        let unreadable = || crate::heartbeat::Invited::Unreadable {
            session: "s2".to_string(),
        };
        for _ in 0..3 {
            captures.follow(vec![invited("s1"), unreadable()]);
        }
        let queued: Vec<String> = captures
            .invitations
            .lock()
            .queued
            .iter()
            .map(|i| i.session.clone())
            .collect();
        assert_eq!(queued, vec!["s1"]);
        let owed = captures.outbox.lock().waiting.clone();
        assert_eq!(
            owed.len(),
            1,
            "one report per session however often it is listed: {owed:?}"
        );
        assert_eq!(owed[0].session, "s2");
        assert!(
            matches!(&owed[0].finished, Some(crate::heartbeat::CaptureEnd::Failed(why)) if why.contains("cannot read"))
        );

        captures.outbox.lock().waiting.clear();
        captures.answered("s2");
        captures.follow(vec![unreadable()]);
        assert!(
            captures.outbox.lock().waiting.is_empty(),
            "answered again after the leader had it"
        );
    }

    /// A capture is one more caller `send_within` leaves the same obligation to as `stop`: a control pipe the
    /// runtime is not reading from is a runtime this worker owes a kill, not one whose invitation is dropped with
    /// a warning while the deploy loop goes on believing it is still there.
    #[test]
    fn a_capture_the_control_pipe_will_not_take_reports_the_runtime_rather_than_only_warning() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let captures = sessions();
        *captures.invitations.lock() = Invitations {
            listed: ["s1".to_string()].into(),
            queued: vec![capture_invitation("s1")],
            ..Default::default()
        };

        let wedged = route(&captures, Some(&mut handle));
        assert!(
            wedged,
            "a control pipe that will not take a frame was only logged, not reported as a runtime that is gone"
        );
    }

    /// The rest of a batch behind a wedged frame is left queued rather than served the way a worker with nothing
    /// running serves one: this worker still reports its deployment's sources deployed until the deploy loop
    /// ends it, and serving one now would mark it covered by a source nothing is reading any more.
    #[test]
    fn invitations_behind_a_wedged_frame_are_left_for_the_next_round() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let captures = sessions();
        captures.set_deployed(vec!["orders".to_string()]);
        *captures.invitations.lock() = Invitations {
            listed: ["s1".to_string(), "s2".to_string()].into(),
            queued: vec![capture_invitation("s1"), capture_invitation("s2")],
            ..Default::default()
        };

        let wedged = route(&captures, Some(&mut handle));
        assert!(wedged, "the first invitation's failed send was not reported");

        let queued: Vec<String> = captures
            .invitations
            .lock()
            .queued
            .iter()
            .map(|i| i.session.clone())
            .collect();
        assert_eq!(
            queued,
            vec!["s2"],
            "the invitation behind the wedged frame was not left for the round that ends the runtime"
        );
    }

    /// A running runtime hears the leader's list ahead of any capture it covers, and hears an empty one too: that is
    /// the list that lets go of everything.
    #[test]
    fn the_runtime_is_told_which_captures_the_leader_still_lists() {
        let dir = temp_dir("runtime-listing");
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("frames");
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = recording_runtime(&file, &inbox);
        let captures = sessions();

        captures.follow(vec![invited("s1")]);
        assert!(!route(&captures, Some(&mut handle)));
        let listing = r#"{"kind":"listed","sessions":["s1"]}"#;
        recorded_until(&file, |lines| {
            lines.iter().position(|l| l == listing).is_some_and(|at| {
                lines[at + 1..]
                    .iter()
                    .any(|l| l.contains(r#""kind":"capture""#) && l.contains(r#""session":"s1""#))
            })
        });

        captures.follow(vec![]);
        assert!(!route(&captures, Some(&mut handle)));
        recorded_until(&file, |lines| {
            lines.iter().any(|l| l == r#"{"kind":"listed","sessions":[]}"#)
        });
    }

    /// A listing is one more frame `send_within` leaves its caller owing the tree a kill for.
    #[test]
    fn a_listing_the_control_pipe_will_not_take_reports_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let captures = sessions();
        *captures.invitations.lock() = Invitations {
            changed: true,
            ..Default::default()
        };

        assert!(
            route(&captures, Some(&mut handle)),
            "a control pipe that would not take a listing was not reported as a runtime that is gone"
        );
    }

    /// The deployer can take an invitation off the queue just before the answer that leaves its session out. By
    /// the time it routes, that answer has let the session go, and admitting it would start a fresh one the leader
    /// wants nothing of.
    #[test]
    fn an_invitation_taken_before_the_answer_that_let_it_go_is_not_served() {
        let captures = sessions();
        // The deployer's copy of the queue, and the listing as the heartbeat left it after.
        *captures.invitations.lock() = Invitations {
            queued: vec![capture_invitation("s1")],
            ..Default::default()
        };

        assert!(!route(&captures, None));
        assert!(
            !captures.serving.holds("s1"),
            "a session the leader let go of was admitted again"
        );
    }

    /// The leader lists a session until it has this worker's final report, so an answer can cross the
    /// acknowledgment and list it once more, and an invitation queued before the acknowledgment can be routed
    /// after it. Neither serves the session again: not here, and not in a runtime.
    #[test]
    fn a_session_the_leader_has_the_answer_to_is_served_nowhere_again() {
        let captures = sessions();
        captures.follow(vec![invited("s1")]);
        captures.answered("s1");

        assert!(!route(&captures, None));
        assert!(
            !captures.serving.holds("s1"),
            "an invitation queued before the acknowledgment was served after it"
        );

        captures.follow(vec![invited("s1")]);
        assert!(
            captures.invitations.lock().queued.is_empty(),
            "an answer that crossed the acknowledgment queued the session again"
        );

        captures.follow(vec![]);
        assert!(
            captures.invitations.lock().answered.is_empty(),
            "an answered session was remembered past the last answer that listed it"
        );
    }

    /// With a runtime running, a session the leader has this worker's answer to is not forwarded either: the
    /// runtime would admit it fresh.
    #[test]
    #[cfg(unix)]
    fn a_session_the_leader_has_the_answer_to_is_not_forwarded_to_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let captures = sessions();
        *captures.invitations.lock() = Invitations {
            listed: ["s1".to_string()].into(),
            queued: vec![capture_invitation("s1")],
            answered: ["s1".to_string()].into(),
            changed: false,
        };

        assert!(
            !route(&captures, Some(&mut handle)),
            "a session the leader has the answer to was forwarded to the runtime"
        );
    }

    /// A leader that stops taking captures must not grow this worker without bound, and what it keeps when it has
    /// to choose is the newest.
    #[test]
    fn an_outbox_the_leader_is_not_draining_keeps_the_newest() {
        let captures = sessions();
        for i in 0..CAPTURES_WAITING + 4 {
            captures.owe(vec![crate::heartbeat::CaptureReport {
                session: format!("s{i}"),
                worker_id: "w1".to_string(),
                finished: Some(crate::heartbeat::CaptureEnd::Bytes),
                ..Default::default()
            }]);
        }
        let outbox = captures.outbox.lock();
        assert_eq!(
            outbox.waiting.len(),
            CAPTURES_WAITING,
            "the outbox grew past what it may hold"
        );
        assert_eq!(
            outbox.waiting[0].session, "s4",
            "it dropped the newest rather than the oldest"
        );
    }

    /// The supervisor's own captures are charged to the memory a runtime would otherwise be sized to, less the baseline
    /// the supervisor and a runtime each hold. With nothing above those two baselines a capture holds no row; a
    /// mebibyte more holds one.
    #[test]
    fn the_supervisors_captures_are_charged_to_the_workers_memory() {
        let row = || {
            vec![(
                vec![crate::heartbeat::CaptureColumn {
                    name: "n".to_string(),
                    ty: "i64".to_string(),
                }],
                crate::heartbeat::CapturedRow {
                    values: vec![serde_json::json!(1)],
                    ..Default::default()
                },
            )]
        };
        let held = |memory: usize| {
            let captures = CaptureSessions::new("w1".to_string(), memory).serving;
            captures.admit(&[crate::worker::capture::tests::at_destination("s1", "es", 10)]);
            let at = captures.at_destinations().remove(0);
            captures.offer_sent(&at, row());
            let report = captures.reports("w1").into_iter().next();
            report.map_or(0, |r| r.batches.iter().map(|b| b.rows.len()).sum::<usize>())
        };
        assert_eq!(held(2 * BASELINE_BYTES), 0, "no memory past the baselines holds no row");
        assert_eq!(held(2 * BASELINE_BYTES + (1 << 20)), 1, "a MiB past them holds one");
    }

    /// A session this process began before the runtime started stays here, still filling or finished and waiting
    /// for its report to be sent. Forwarded, it would get a second driver under this worker's id.
    #[test]
    fn a_session_this_process_holds_is_not_forwarded_to_the_runtime() {
        let inbox = Arc::new(child::RuntimeInbox::default());
        let mut handle = dead_pipe_runtime(&inbox);

        let captures = sessions();
        let admitted = captures.serving.admit(&[
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 60,
                ..capture_invitation("s1")
            },
            // Already past its deadline, so it is finished the first time it is asked whether it is open.
            crate::heartbeat::CaptureInvitation {
                deadline_secs: 0,
                ..capture_invitation("s2")
            },
        ]);
        assert!(
            !captures.serving.open(&admitted[1]) && captures.serving.holds("s2"),
            "s2 is finished and still held"
        );
        *captures.invitations.lock() = Invitations {
            listed: ["s1".to_string(), "s2".to_string()].into(),
            queued: vec![capture_invitation("s1"), capture_invitation("s2")],
            ..Default::default()
        };

        assert!(
            !route(&captures, Some(&mut handle)),
            "a session this process holds, filling or finished, was forwarded to the runtime"
        );
        assert!(
            captures.invitations.lock().queued.is_empty(),
            "a session this process holds was queued again"
        );
    }
}
