//! The warning catalog (design doc, Control plane): a fixed set of named conditions, each about one object, each
//! derived fresh from `Registry::snapshot()`, the worker roster, and which groups the fleet runs, on every call.
//! There is no warning table -- [`catalog`] is the whole mechanism, [`derive`] the fleet's part of it,
//! and a condition absent from its result is not true, not closed or acknowledged.
//!
//! A warning needs a start time this module cannot read off any one heartbeat: nothing on the wire says how long a
//! fact has held. [`crate::leader::registry::Registry::observe_facts`] is the leader's only memory of that -- when
//! each currently-true fact was first seen -- and it is not itself a warning: no severity, no sentence, nothing to
//! acknowledge, and an entry is forgotten the instant its fact is.

use crate::config_file::SHARED_DIR;
use crate::core::time::millis;
use crate::runtime::handoff::BlockCause;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use serde::Serialize;

use super::certificates::newest_chain;
use super::{
    AppState, SOURCE_LAG_METRIC, acme, blocking, deployed_configs, enrollment_codes, git, marks, run_store, tls, tree,
};
use crate::core::time::now_millis;
use crate::heartbeat::{MetricSampleDto, MetricValueDto, ThreadKind};
use crate::leader::access::{Access, Level};
use crate::leader::alerts::{self, Channel};
use crate::leader::deploy_checks::{FailingTest, Findings, PipelineNames};
use crate::leader::marks::{Mark, Marks, Was};
use crate::leader::registry::{FactKey, ThreadHealth, WorkerStatus};
use crate::leader::senders::Sender;
use crate::leader::series::{DRIFT_WINDOW, FactSpan, LoggedType, RegistryStore, SubjectPoints, Tier};
use crate::leader::store::StoreError;
use crate::leader::store::StoredSettings;
use crate::leader::store::{ApiKeyRecord, AuthSource, KeyStanding, Unopenable, WorkerCredentialRecord};
use crate::leader::throughput;

/// *Failed*: the thing is not doing its job. *Warning*: it is working and something is off. (design doc, Control
/// plane). *Info*: a fact worth knowing that asks nothing of anyone. The views that judge health leave it out
/// ([`warnings_snapshot`]), so none of them counts one as trouble.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Severity {
    Failed,
    Warning,
    Info,
}

/// The kind of object a warning's subject is (design doc, Control plane: "this source, this destination, this
/// worker, this group"). A fleet or group view rolls warnings up by subject; that rollup is a query the caller runs,
/// not a fifth
/// kind of warning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SubjectKind {
    Source,
    Destination,
    Worker,
    Group,
    /// This leader itself. The one subject nothing reports on, because it is what the reports arrive at.
    Leader,
    /// An outstanding enrollment code, by its id.
    EnrollmentCode,
    /// A pipeline, by the id its author gave it.
    Pipeline,
    /// A leader-stored secret, by name.
    Secret,
    /// A certificate in the leader's list, by name.
    Certificate,
    /// A key account's key, by its id.
    ApiKey,
}

/// The catalog, one row per condition: its wire name, its label and its section.
macro_rules! conditions {
    ($($(#[$doc:meta])* $variant:ident => $name:literal, $label:literal, $section:ident;)*) => {
        /// Which catalog entry raised this warning. The catalog is fixed (design doc, Control plane), so a reader can
        /// switch on it and a new entry is a compile error rather than a blank label.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, serde::Deserialize)]
        pub(crate) enum Condition {
            $($(#[$doc])* #[serde(rename = $name)] $variant,)*
        }

        impl Condition {
            /// The whole catalog, so the page's copy of it can be checked against this one. The reader that switches on
            /// a condition is in another language, where a missing entry is a blank label rather than a compile error.
            pub(crate) const ALL: &'static [Condition] = &[$(Condition::$variant),*];

            /// What a person reads for it: the page's own label (`conditionLabel`), for what is sent where the page is not.
            pub(crate) fn label(self) -> &'static str {
                match self {
                    $(Condition::$variant => $label,)*
                }
            }

            /// What this is called on the wire.
            pub(crate) fn name(self) -> &'static str {
                match self {
                    $(Condition::$variant => $name,)*
                }
            }

            /// The section it is listed under.
            pub(crate) fn section(self) -> Section {
                match self {
                    $(Condition::$variant => Section::$section,)*
                }
            }
        }
    };
}

conditions! {
    WorkerSilent => "workerSilent", "Worker silent", Workers;
    WorkerNeverHeartbeated => "workerNeverHeartbeated", "Never heartbeated", Workers;
    SourceBlocked => "sourceBlocked", "Source blocked", SourcesAndDestinations;
    SourceRefused => "sourceRefused", "Blocked by destination refusals", SourcesAndDestinations;
    SourceWaiting => "sourceWaiting", "Waiting on destination", SourcesAndDestinations;
    SourceUnreachable => "sourceUnreachable", "Source error", SourcesAndDestinations;
    DestinationRefusing => "destinationRefusing", "Refusing writes", SourcesAndDestinations;
    DestinationUnreachable => "destinationUnreachable", "Destination unreachable", SourcesAndDestinations;
    LagClimbing => "lagClimbing", "Lag climbing", SourcesAndDestinations;
    DestinationMemoryBound => "destinationMemoryBound", "Held back by memory", SourcesAndDestinations;
    SourceRowsBelow => "sourceRowsBelow", "Rows below normal", SourcesAndDestinations;
    SourceRowsAbove => "sourceRowsAbove", "Rows above normal", SourcesAndDestinations;
    SendersBelow => "sendersBelow", "Senders below normal", SourcesAndDestinations;
    GroupNotDeployed => "groupNotDeployed", "Worker group not deployed", Deploys;
    WorkerNotDeployingItsTarget => "workerNotDeployingItsTarget", "Not deploying its target", Deploys;
    WorkerOnAnotherBuild => "workerOnAnotherBuild", "On another build", Deploys;
    WorkerOnAnotherRelease => "workerOnAnotherRelease", "On another release", Deploys;
    WorkerMemoryHigh => "workerMemoryHigh", "Memory near its limit", Workers;
    WorkerCpuHigh => "workerCpuHigh", "CPU near its limit", Workers;
    AuthorityExpiring => "authorityExpiring", "Authority expiring", CertificatesAndSecrets;
    AuthorityAging => "authorityAging", "Authority running out", CertificatesAndSecrets;
    CertificateExpiring => "certificateExpiring", "Certificate expiring", CertificatesAndSecrets;
    EnrollmentCodeNamesOutgoingAuthority => "enrollmentCodeNamesOutgoingAuthority", "Enrollment code names the outgoing authority", CertificatesAndSecrets;
    WorkerLoggedWarnings => "workerLoggedWarnings", "Logged a warning", Workers;
    DeployHeld => "deployHeld", "Deploy held", Deploys;
    RemoteNotFollowed => "remoteNotFollowed", "Remote not followed", Deploys;
    NewerRelease => "newerRelease", "Newer release", Leader;
    DeployDoesNotLoad => "deployDoesNotLoad", "Deployed config does not load", Deploys;
    DeployFailsTests => "deployFailsTests", "Test failing", Pipelines;
    DeployBreaksSchemas => "deployBreaksSchemas", "Rows do not fit a schema", Pipelines;
    DeclaredFieldFailing => "declaredFieldFailing", "Field not its declared type", Pipelines;
    DeclaredFieldGone => "declaredFieldGone", "Field no longer arriving", Pipelines;
    StreamUnrouted => "streamUnrouted", "Stream unrouted", SourcesAndDestinations;
    SecretsKeyUnusable => "secretsKeyUnusable", "Secrets encryption key unusable", CertificatesAndSecrets;
    SecretNeedsValue => "secretNeedsValue", "Secret or certificate needs a new value", CertificatesAndSecrets;
    AcmeRenewalFailing => "acmeRenewalFailing", "ACME renewal failing", CertificatesAndSecrets;
    LeaderCertificateRunningOut => "leaderCertificateRunningOut", "Leader certificate running out", CertificatesAndSecrets;
    IssuedCertificateNotRenewed => "issuedCertificateNotRenewed", "Certificate not renewed", CertificatesAndSecrets;
    ApiKeyExpiring => "apiKeyExpiring", "API key expiring", CertificatesAndSecrets;
    /// An alert channel did not take the last send (`leader::alerts`).
    AlertChannelFailing => "alertChannelFailing", "Alert channel failing", Leader;
}

impl Condition {
    /// The kind of map object an issue of this condition is about, when it is about one. An end-to-end test's is about
    /// its area instead ([`logged_issue`]).
    fn object(self) -> Option<SubjectKind> {
        match self {
            Condition::SourceBlocked
            | Condition::SourceRefused
            | Condition::SourceWaiting
            | Condition::SourceUnreachable
            | Condition::LagClimbing
            | Condition::SourceRowsBelow
            | Condition::SourceRowsAbove
            | Condition::SendersBelow
            | Condition::StreamUnrouted => Some(SubjectKind::Source),
            Condition::DestinationRefusing | Condition::DestinationUnreachable | Condition::DestinationMemoryBound => {
                Some(SubjectKind::Destination)
            }
            Condition::DeployFailsTests
            | Condition::DeployBreaksSchemas
            | Condition::DeclaredFieldFailing
            | Condition::DeclaredFieldGone => Some(SubjectKind::Pipeline),
            _ => None,
        }
    }
}

/// A heading the catalog's entries are listed under where a person picks among them, such as the issues an alert
/// channel takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Section {
    Workers,
    SourcesAndDestinations,
    Deploys,
    Pipelines,
    CertificatesAndSecrets,
    Leader,
}

impl Section {
    /// Every section, in the order they are listed.
    pub(crate) const ALL: &'static [Section] = &[
        Section::Workers,
        Section::SourcesAndDestinations,
        Section::Deploys,
        Section::Pipelines,
        Section::CertificatesAndSecrets,
        Section::Leader,
    ];
}

/// Where an operator manages what this leader serves and the authority it signs under, as a message names it. One
/// name in every message, so a renamed page is renamed everywhere.
const LEADER_CERTIFICATE_TAB: &str = "Admin → System → Leader certificate";

/// Where certificates are kept and replaced, as a message names it.
const CERTIFICATE_LIST: &str = "Admin → Certificates";

/// How long before an authority expires this starts saying so. Long enough to copy a new one to every worker at
/// a normal pace, which is the work it is warning about.
const AUTHORITY_NOTICE: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The last part of an authority's life, after which replacing it is work worth starting.
///
/// Proportional, because how long is long enough is proportional: a rotation waits for every worker to come round,
/// and a fleet that heartbeats every few seconds is done in minutes while one behind a weekly maintenance window
/// is not. A tenth of a decade is a year, which is the pace this is for.
const AUTHORITY_LAST_PART: f64 = 0.1;

/// How long before a certificate or a key good from `not_before_millis` to `not_after_millis` runs out it is said to be
/// running out: the last part of its life. The GUI marks a certificate by the same rule (`time.ts`).
fn notice_millis(not_before_millis: i64, not_after_millis: i64) -> i64 {
    ((not_after_millis - not_before_millis) as f64 * AUTHORITY_LAST_PART) as i64
}

/// What a message says of a certificate, an authority or a key with `remaining_millis` left.
fn expiry(remaining_millis: i64) -> String {
    match remaining_millis / (24 * 60 * 60 * 1000) {
        _ if remaining_millis <= 0 => "has expired".to_string(),
        0 => "expires in less than a day".to_string(),
        1 => "expires in 1 day".to_string(),
        days => format!("expires in {days} days"),
    }
}

/// A named condition about one object: what the design calls a warning. [`catalog`] recomputes the
/// whole list on every call; nothing here is stored, and there is nothing to acknowledge.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Warning {
    /// The catalog entry. Its name is what a reader scans; the message says what to do about it.
    pub(crate) condition: Condition,
    pub(crate) subject_kind: SubjectKind,
    /// Unique only within `group` (design doc, Control plane: "a group is the addressing unit") -- a worker's own id
    /// is the
    /// exception, since credentials are issued fleet-wide.
    pub(crate) subject_id: String,
    /// What a reader calls the subject, where that is not `subject_id`. Set on a pipeline, and on a key
    /// as its account's name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) subject_name: Option<String>,
    /// Which group this is about. `None` when there is none to report: an enrolled worker that has never
    /// heartbeated has never said which group it belongs to.
    pub(crate) group: Option<String>,
    pub(crate) severity: Severity,
    /// Epoch milliseconds since this warning's condition began. `None` when that cannot be known: an enrolled
    /// worker that has never heartbeated may have just enrolled, or have been quiet since before the leader's last
    /// restart -- the registry cannot tell the two apart (design doc, Control plane).
    pub(crate) since_millis: Option<i64>,
    /// Names the object and the fix. Stands alone -- a reader sees this sentence with no other context.
    pub(crate) message: String,
    /// The class of the log line a [`Condition::WorkerLoggedWarnings`] is about, when the line has one. One worker
    /// raises that condition once per class and type, so condition and subject alone do not name one warning; with
    /// these they do. `None` on every other condition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) class: Option<String>,
    /// The type of that log line. `None` on every other condition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) r#type: Option<String>,
    /// The area whose bundle declares the subject: `shared`, or the group. Set only on a pipeline, which the page
    /// links to its editor, and only where the deployed commit says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) area: Option<String>,
    /// When the senders a [`Condition::SendersBelow`] names went below normal together. A source's senders that go
    /// below on a later reading are another warning, so condition and subject alone do not name one; with this they
    /// do. `None` on every other condition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) crossed_millis: Option<i64>,
    /// An editor answered this [`Condition::SourceRowsBelow`] was normal (`marks::Marks::answers`), so the level
    /// it reads is being learned, and it ends once it is. False on every other condition.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) said_normal: bool,
}

impl Warning {
    /// This, with [`Warning::said_normal`] as `said`.
    fn said_normal(mut self, said: bool) -> Self {
        self.said_normal = said;
        self
    }

    /// A warning with no `area`, `class` or `type`. A condition that has them sets them on what this returns.
    fn new(
        condition: Condition,
        subject_kind: SubjectKind,
        subject_id: String,
        group: Option<String>,
        severity: Severity,
        since_millis: Option<i64>,
        message: String,
    ) -> Warning {
        Warning {
            condition,
            subject_kind,
            subject_id,
            subject_name: None,
            group,
            severity,
            since_millis,
            message,
            class: None,
            r#type: None,
            area: None,
            crossed_millis: None,
            said_normal: false,
        }
    }

    /// Whether `access` may see this warning: viewer in the group it names. One that names no group is about the
    /// leader itself -- its authority, its licence, its remote, a worker not yet placed in a group -- which only an
    /// administrator can act on.
    pub(crate) fn visible_to(&self, access: &Access) -> bool {
        match &self.group {
            Some(group) => access.allows(group, Level::Viewer),
            None => access.is_administrator(),
        }
    }
}

/// `warnings` in the text format Prometheus scrapes (`metrics::exposition`): for each, `smeltr_warning` at 1, and
/// `smeltr_warning_start_time_seconds` where its start is known, labeled by its condition, severity and subject. A
/// warning that clears leaves the scrape, which is what tells an alert manager it resolved.
pub(crate) fn as_metrics(warnings: &[Warning]) -> String {
    use crate::metrics::{MetricKey, MetricSample, MetricValue};
    /// The name serde gives `value`, as the API names it.
    fn named(value: impl Serialize) -> String {
        serde_json::to_value(value)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default()
    }
    let samples = warnings.iter().flat_map(|w| {
        let labels = vec![
            ("condition", named(w.condition)),
            ("severity", named(w.severity)),
            ("subject_kind", named(w.subject_kind)),
            ("subject", w.subject_id.clone()),
            ("group", w.group.clone().unwrap_or_default()),
            ("class", w.class.clone().unwrap_or_default()),
            ("type", w.r#type.clone().unwrap_or_default()),
        ];
        let started = w.since_millis.map(|ms| MetricSample {
            key: MetricKey {
                name: "smeltr_warning_start_time_seconds",
                labels: labels.clone(),
            },
            value: MetricValue::Gauge(ms as f64 / 1000.0),
        });
        std::iter::once(MetricSample {
            key: MetricKey {
                name: "smeltr_warning",
                labels,
            },
            value: MetricValue::Gauge(1.0),
        })
        .chain(started)
    });
    crate::metrics::exposition::render(samples)
}

/// What a fact on the clock is: an issue, by its condition, or a part of one that is no issue of its own and dates
/// its issue's warning: one sender's reading below normal, or one failing test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Fact {
    Issue(Condition),
    SenderRowsBelow,
    TestFailing,
}

impl From<Condition> for Fact {
    fn from(condition: Condition) -> Fact {
        Fact::Issue(condition)
    }
}

impl Fact {
    /// What the store keeps it under: an issue by its condition's name.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Fact::Issue(condition) => condition.name(),
            Fact::SenderRowsBelow => "sender_rows_below",
            Fact::TestFailing => "deploy_fails_tests",
        }
    }

    /// The fact the store keeps under `name`, if this build has one.
    pub(crate) fn from_name(name: &str) -> Option<Fact> {
        if let Some(part) = [Fact::SenderRowsBelow, Fact::TestFailing]
            .into_iter()
            .find(|f| f.name() == name)
        {
            return Some(part);
        }
        Condition::ALL
            .iter()
            .copied()
            .find(|c| c.name() == name)
            .map(Fact::Issue)
    }
}

/// An issue as its log line names it (`Registry::observe_facts`): the condition by the name `GET /api/warnings`
/// gives it, and the fact's subject taken apart the way this module packed it.
pub(crate) struct LoggedIssue<'a> {
    pub(crate) issue: &'a str,
    pub(crate) group: Option<&'a str>,
    pub(crate) subject: &'a str,
    /// The commit a worker is not deploying, for that one issue.
    pub(crate) commit: Option<&'a str>,
    /// The kind of map object `subject` is, when it is one.
    kind: Option<SubjectKind>,
}

impl LoggedIssue<'_> {
    /// The span its began and cleared lines are said in, which lends them what names the issue. A subject that is a
    /// source, a destination or a pipeline goes under the field of its kind, the field every line about that object
    /// carries, so the issue shows among that object's logs. A pipeline goes by its name in `pipelines`, where
    /// `pipelines` has one, with its id beside it, since two pipelines may share a name.
    pub(crate) fn span(&self, pipelines: &PipelineNames) -> tracing::Span {
        let named = |kind| (self.kind == kind).then_some(self.subject);
        let pipeline = named(Some(SubjectKind::Pipeline));
        tracing::trace_span!(
            target: "status", "an issue",
            issue = self.issue,
            group = self.group,
            commit = self.commit,
            source = named(Some(SubjectKind::Source)),
            destination = named(Some(SubjectKind::Destination)),
            pipeline = pipeline.and_then(|id| Some(pipelines.find(self.group, id)?.1)),
            pipeline_id = pipeline,
            subject = named(None),
        )
    }
}

/// A fact for each issue in `issues` that no fact in `clocked` already is, keyed by its condition's name: what lets
/// the one clock (`Registry::observe_facts`) log every issue's start and end, not only those that time themselves.
pub(crate) fn issue_facts(issues: &[Warning], clocked: &HashSet<FactKey>) -> HashSet<FactKey> {
    let timed: HashSet<(&str, Option<&str>, &str)> = clocked
        .iter()
        .filter_map(FactKey::logged)
        .map(|it| (it.issue, it.group, it.subject))
        .collect();
    // A subject that spans groups, such as a worker or a group itself, is keyed without one, so its fact times the
    // issue whatever group the warning names.
    let is_timed = |w: &Warning| {
        let (issue, subject) = (w.condition.name(), w.subject_id.as_str());
        timed.contains(&(issue, w.group.as_deref(), subject)) || timed.contains(&(issue, None, subject))
    };
    issues.iter().filter(|w| !is_timed(w)).map(issue_key).collect()
}

/// The fact of `w`'s condition about its subject, in its group. A group-not-deployed fact is keyed by the worker
/// alone, the key the clock stores its start under.
fn issue_key(w: &Warning) -> FactKey {
    let subject = match &w.group {
        Some(group) if w.condition != Condition::GroupNotDeployed => scoped_subject(group, &w.subject_id),
        _ => w.subject_id.clone(),
    };
    FactKey::new(w.condition, subject)
}

/// The issues whose start is when the clock first saw their fact.
const DATED_BY_CLOCK: &[Condition] = &[
    Condition::SourceBlocked,
    Condition::SourceRefused,
    Condition::SourceWaiting,
    Condition::SourceUnreachable,
    Condition::DestinationRefusing,
    Condition::DestinationUnreachable,
    Condition::GroupNotDeployed,
];

/// Dates each issue the clock dates by its fact's start in `starts` (`Registry::observe_facts`).
pub(crate) fn date_by_clock(issues: &mut [Warning], starts: &HashMap<FactKey, i64>) {
    for w in issues.iter_mut().filter(|w| DATED_BY_CLOCK.contains(&w.condition)) {
        w.since_millis = starts.get(&issue_key(w)).copied();
    }
}

/// What an issue's log line says of the fact of `condition` about `subject`.
pub(crate) fn logged_issue(condition: Condition, subject: &str) -> LoggedIssue<'_> {
    let pair = serde_json::from_str::<(&str, &str)>(subject).ok();
    let (group, subject, commit) = match (condition, pair) {
        (Condition::WorkerNotDeployingItsTarget, Some((worker, commit))) => (None, worker, Some(commit)),
        (_, Some((group, object))) => (Some(group), object, None),
        (_, None) => (None, subject, None),
    };
    LoggedIssue {
        issue: condition.name(),
        group,
        subject,
        commit,
        kind: match condition {
            Condition::DeployFailsTests if subject == group.unwrap_or(SHARED_DIR) => None,
            _ => condition.object(),
        },
    }
}

/// A source blocked on `cause`: its condition and its severity. Each cause is its own condition, so a source whose
/// block changes cause is dated from the change.
fn block_condition(cause: BlockCause) -> (Condition, Severity) {
    match cause {
        BlockCause::Held => (Condition::SourceBlocked, Severity::Failed),
        BlockCause::Refused => (Condition::SourceRefused, Severity::Failed),
        // It clears on its own, and the destination it waits on has a warning of its own.
        BlockCause::Waiting => (Condition::SourceWaiting, Severity::Warning),
    }
}

/// The wire name `Reader::blocked_fact` gives a blocked source's reason.
const SOURCE_BLOCKED_REASON: &str = "smeltr_source_blocked_reason";
/// The wire name `Reader::connection_error_fact` gives a source's most recent client-connectivity error (E4).
const SOURCE_CONNECTION_ERROR: &str = "smeltr_source_connection_error";
/// The wire name `RefusalRing::heartbeat_facts` gives one refusal, worded as the destination gave it.
const DESTINATION_LAST_REFUSAL: &str = "smeltr_destination_last_refusal";
/// The wire name `runtime::egress::note_stall`/`clear_stall` give a destination's own connectivity: a gauge, 1.0 while
/// it is accepting writes and 0.0 from the moment a send fails until one next succeeds -- the destination-side mirror
/// of `SOURCE_CONNECTION_ERROR` (E4), though this one carries no reason text, only whether.
const DESTINATION_HEALTHY: &str = "smeltr_destination_healthy";
/// Messages a queue-backed source has finished, which is what drains its lag.
const MESSAGES_FINISHED: &str = "smeltr_source_messages_finished_total";
/// The wire name `runtime::egress::note_kept` gauges a destination's refused rows with, kept to send again.
const DESTINATION_HELD_ROWS: &str = "smeltr_destination_held_rows";
/// A fact last evidenced longer ago than this no longer counts as current: long enough that one delayed heartbeat --
/// `HeartbeatClient::send` already retries a failed one once -- does not flap a warning, short enough that a real
/// outage is caught within a few intervals.
const STALE_AFTER_INTERVALS: u32 = 3;

/// How old a worker's last heartbeat may be before what it said stops counting as current. Shared with
/// `stats::queue_fills`, which marks a quiet worker's queue stale for the same reason a warning stops being
/// evidenced: nobody has said it is still true.
pub(super) fn stale_after_ms(heartbeat_interval: Duration) -> i64 {
    millis(heartbeat_interval * STALE_AFTER_INTERVALS)
}

/// Whether `thread`'s row is current. The registry keeps a thread's last row after the thread is gone, so a row that
/// no heartbeat has refreshed in the last `stale_after` milliseconds says nothing about now.
fn is_current(thread: &ThreadHealth, stale_after: i64) -> bool {
    thread.last_seen_millis_ago as i64 <= stale_after
}

/// What [`lag_climbing`] reads lag at: each [`throughput::BUCKET`]'s highest reading. Lag rises between a source's
/// commits and falls when one lands, so single readings swing with that cycle; a bucket's peak holds still unless the
/// backlog itself grows.
const LAG_TIER: Tier = throughput::BUCKET;

/// Rising peaks in a row [`lag_climbing`] requires: a whole [`throughput::WINDOW`] of them, the width a source
/// reading above normal is judged over, so a climb is judged over the same span.
const LAG_CLIMB_PEAKS: usize = (throughput::WINDOW.as_millis() / LAG_TIER.bucket_ms() as u128) as usize;

/// How far behind a climbing partition must be before [`lag_climbing`] raises, in time rather than records: a
/// thousand records is days of a quiet source and a millisecond of a busy one.
const LAG_WARN_BEHIND: Duration = Duration::from_secs(60);

/// How far back [`recent_logs`] reads a worker's logs for something to look at. Arbitrary, like
/// [`STALE_AFTER_INTERVALS`]'s window: long enough that a poll landing between two heartbeats still catches
/// a warning logged just before it, short enough that a warning clears soon after the worker stops logging it.
const WORKER_LOG_WINDOW: Duration = crate::logs::WARNING_FADES_AFTER;

pub(super) fn label<'a>(labels: &'a [(String, String)], key: &str) -> Option<&'a str> {
    labels.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
}

/// Workers whose copy of the leader's authority runs out soon, or already has.
///
/// About the copy each worker holds rather than the file on the leader, because that is what its verification
/// uses: one given an authority long ago is the one that goes quiet while the leader looks healthy. Expiry is
/// worth saying early -- replacing an authority means reaching every worker, which is the slowest thing an
/// operator has to do here.
///
/// It goes quiet unevenly, which is why this is a warning rather than something to notice later: rustls does not
/// read a root's expiry at all and OpenSSL does, so a worker keeps heartbeating while its `git fetch` stops, and
/// the fleet reports healthy having quietly stopped taking configuration.
fn authority_expiring(snapshot: &[ThreadHealth], credentials: &[WorkerCredentialRecord], now_ms: i64) -> Vec<Warning> {
    // A revoked worker keeps its last snapshot in the registry and can never heartbeat again, so nothing it could
    // be told to do would clear this. Telling an operator to go and update a worker they decommissioned is a
    // warning that stays on the page forever.
    let revoked: HashSet<&str> = credentials
        .iter()
        .filter(|c| c.revoked)
        .map(|c| c.worker_id.as_str())
        .collect();

    let notice = millis(AUTHORITY_NOTICE);
    // The freshest row of each worker, not the soonest expiry it ever reported. The registry never evicts, so a
    // thread a deployment removed keeps its last row forever, with the authority the worker held before it was
    // given a new one. Taking the soonest expiry lets that retired row outvote every live one, and the warning it
    // raises can never be cleared by the worker it names. A worker whose freshest row names no expiry says nothing
    // about the authority it holds.
    let soonest: BTreeMap<&str, (i64, Option<String>)> = freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(worker_id, _)| !revoked.contains(worker_id))
        .filter_map(|(worker_id, t)| {
            let group = Some(t.report.group_id.clone()).filter(|g| !g.is_empty());
            t.authority_expires_millis.map(|expires| (worker_id, (expires, group)))
        })
        .collect();

    soonest
        .into_iter()
        .filter(|(_, (expires, _))| *expires - now_ms <= notice)
        .map(|(worker_id, (expires, group))| {
            let expired = expires <= now_ms;
            Warning::new(
                Condition::AuthorityExpiring,
                SubjectKind::Worker,
                worker_id.to_string(),
                group,
                if expired { Severity::Failed } else { Severity::Warning },
                // Exactly when the condition began, for once: an expiry is a date, not something first noticed.
                Some(expires - notice),
                if expired {
                    format!(
                        "worker {worker_id} holds a certificate authority that has expired; it can no longer fetch \
                         configuration from the leader. Copy the leader's current ca.pem to it"
                    )
                } else {
                    format!(
                        "worker {worker_id} holds a certificate authority that {}; copy the leader's current ca.pem \
                         to it before then",
                        expiry(expires - now_ms)
                    )
                },
            )
        })
        .collect()
}

/// Which side of a connector's TLS a certificate sits on. The two run out differently, so they are said differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Half {
    /// The chain this worker presents. Out of date, the connector fails at the handshake.
    Presented,
    /// An authority a far end is verified against. Out of date, a far end chaining only to it cannot be checked;
    /// one chaining to another root the connector still trusts is unaffected.
    Trusted,
}

/// One certificate a deployed connector's TLS carries, and the window it is good for.
///
/// The leader reads these off the commit the fleet runs, with the chain a presented certificate's list entry holds
/// now: a bundle nobody deploys cannot stop anything working. A group mid-rollout runs more than one commit at
/// once, and each carries its own answer -- a worker on one never has another commit's roots in its trust store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeployedCertificate {
    pub(crate) group: String,
    /// The commit this certificate was read off. Two commits are never one trust store: a worker still on the
    /// older one has only its own roots to verify against.
    pub(crate) commit: String,
    /// The connector whose TLS carries it.
    pub(crate) subject_kind: SubjectKind,
    pub(crate) subject_id: String,
    pub(crate) half: Half,
    pub(crate) not_before_millis: i64,
    pub(crate) not_after_millis: i64,
}

/// A deployed connector's certificates running out, in time to replace them.
///
/// A date rather than something observed, like the two authority entries: the leader reads it off the bundle, so
/// the warning knows exactly when it began and needs nothing remembered. Notice is a tenth of that certificate's
/// own life.
///
/// One warning per connector per half, because a connector holds more than one certificate and they do not fail
/// together. A presented chain is only as good as its soonest part. A trust store holds several roots on purpose --
/// during a far end's own rollover the outgoing one expires sooner and matters to nobody -- so trust runs out when
/// the last of them does, not the first.
pub(crate) fn certificate_expiring(deployed: &[DeployedCertificate], now_ms: i64) -> Vec<Warning> {
    // Commit is part of the key: two commits are two separate trust stores, one per worker generation, and merging
    // them would let a fresh root on one hide an exhausted one on the other. Kind is part of it because a source
    // and a destination may share an id.
    let mut decisive: HashMap<(&str, &str, SubjectKind, &str, Half), &DeployedCertificate> = HashMap::new();
    for certificate in deployed {
        let key = (
            certificate.group.as_str(),
            certificate.commit.as_str(),
            certificate.subject_kind,
            certificate.subject_id.as_str(),
            certificate.half,
        );
        let held = decisive.entry(key).or_insert(certificate);
        let decides = match certificate.half {
            Half::Presented => certificate.not_after_millis < held.not_after_millis,
            // A trust store's roots are alternatives, not a chain -- any one of them currently valid is enough to
            // verify a far end. A pre-staged rollover root, not valid yet, must never outrank one already good:
            // outranking it here is what reported a connector failed while its current root still worked.
            Half::Trusted => {
                let held_valid = now_ms >= held.not_before_millis;
                let candidate_valid = now_ms >= certificate.not_before_millis;
                match (candidate_valid, held_valid) {
                    (true, false) => true,
                    (false, true) => false,
                    _ => certificate.not_after_millis > held.not_after_millis,
                }
            }
        };
        if decides {
            *held = certificate;
        }
    }

    // A presented chain is only as good as its soonest-expiring member for a countdown, but for validity it is
    // only as good as its latest-starting one: every member has to hold right now, unlike a trust store's roots,
    // which are alternatives. `decisive` above tracks the first; this tracks the second, since the two can name
    // different members of the same chain.
    let mut presented_starts: HashMap<(&str, &str, SubjectKind, &str), i64> = HashMap::new();
    for certificate in deployed.iter().filter(|c| c.half == Half::Presented) {
        let key = (
            certificate.group.as_str(),
            certificate.commit.as_str(),
            certificate.subject_kind,
            certificate.subject_id.as_str(),
        );
        let start = presented_starts.entry(key).or_insert(certificate.not_before_millis);
        *start = (*start).max(certificate.not_before_millis);
    }

    let mut out: Vec<Warning> = decisive
        .into_values()
        .filter_map(|certificate| {
            let notice = notice_millis(certificate.not_before_millis, certificate.not_after_millis);
            let remaining = certificate.not_after_millis - now_ms;
            // Not yet valid is a current failure, not a countdown, so it is reported whatever the notice window
            // says about a `not_after` still years off: a TLS peer rejects it today regardless of when it expires.
            let not_yet_valid = match certificate.half {
                // The decisive member's own start is not enough: a chain's soonest-expiring member can be valid
                // today while a differently-chosen intermediate is not, and path validation rejects the chain
                // either way.
                Half::Presented => {
                    let key = (
                        certificate.group.as_str(),
                        certificate.commit.as_str(),
                        certificate.subject_kind,
                        certificate.subject_id.as_str(),
                    );
                    presented_starts.get(&key).is_some_and(|&start| now_ms < start)
                }
                Half::Trusted => now_ms < certificate.not_before_millis,
            };
            if !not_yet_valid && remaining > notice {
                return None;
            }
            let expired = remaining <= 0;
            let when = expiry(remaining);
            let what = match certificate.subject_kind {
                SubjectKind::Source => "source",
                _ => "destination",
            };
            let id = &certificate.subject_id;
            Some(Warning::new(
                Condition::CertificateExpiring,
                certificate.subject_kind,
                id.clone(),
                Some(certificate.group.clone()),
                if not_yet_valid || expired {
                    Severity::Failed
                } else {
                    Severity::Warning
                },
                // Clamped to the certificate's own start: one shorter-lived than the notice window would otherwise
                // read as having warned before it existed.
                Some(certificate.not_after_millis - notice),
                match (certificate.half, not_yet_valid, expired) {
                    (Half::Presented, true, _) => format!(
                        "{what} {id:?} uses a certificate that is not valid yet, so it fails at the handshake \
                         until it is. Check its start date in {CERTIFICATE_LIST}"
                    ),
                    (Half::Presented, _, true) => format!(
                        "{what} {id:?} uses a certificate that has expired, so it fails at the handshake. \
                         Replace it in {CERTIFICATE_LIST}"
                    ),
                    (Half::Presented, false, false) => format!(
                        "{what} {id:?} uses a certificate that {when}; replace it in \
                         {CERTIFICATE_LIST} before then"
                    ),
                    (Half::Trusted, true, _) => format!(
                        "the authority {what} {id:?} trusts is not valid yet, so nothing can be verified against it \
                         until it is. Check its start date in the {what}'s authorities"
                    ),
                    (Half::Trusted, _, true) => format!(
                        "every authority {what} {id:?} trusts has expired, so nothing can be verified against any \
                         of them. Add their replacements to the {what}'s authorities"
                    ),
                    (Half::Trusted, false, false) => format!(
                        "the last authority {what} {id:?} trusts {when}, and the {what} stops \
                         verifying then. Add its replacement to the {what}'s authorities"
                    ),
                },
            ))
        })
        .collect();
    // Deterministic: a map's order is not, and a poll that reordered its own answer reads as the fleet changing.
    out.sort_by(|a, b| (&a.group, &a.subject_id, &a.message).cmp(&(&b.group, &b.subject_id, &b.message)));
    // An ordinary rollout has both commits still carrying the same certificate for a connector neither is
    // changing, and each commit's own decisive entry says the same thing about it -- keeping the two apart above
    // is what a differing pair needs, but an identical pair is one fact, not two.
    out.dedup();
    out
}

/// This leader's own authority running out, in time to do something about it.
///
/// Where this leader is with replacing its authority, for a warning that has to name a remedy an operator can
/// carry out.
#[derive(Debug)]
pub(crate) enum Rotating {
    /// None open. Starting one is the remedy.
    None,
    /// One open and able to finish. The answer is already coming.
    UnderWay,
    /// One open that cannot finish, and why. Starting another is refused until it is abandoned.
    Stuck(String),
    /// This leader could not read whether one is open, and why not. Not "none open": starting one is refused on
    /// the same fault, so offering it sends an operator to a page that turns them away.
    Unreadable(String),
}

/// About the root this leader signs under, which is the one that stops working: the file may hold an outgoing root
/// beside it that expires sooner and matters to nobody. Separate from [`authority_expiring`], which is about the
/// copy a worker holds -- a worker left behind by a replacement this warning is what prompts.
///
/// Silent while a rotation is under way, because the answer is already coming and a warning nobody can clear is
/// one an operator learns to ignore. A rotation that cannot finish is not an answer coming, so it says so -- and
/// says what to do about it, since starting another is refused while this one is open.
pub(crate) fn authority_aging(
    signing: Option<&crate::leader::tls::Described>,
    rotating: &Rotating,
    now_ms: i64,
) -> Vec<Warning> {
    let Some(authority) = signing.filter(|_| !matches!(rotating, Rotating::UnderWay)) else {
        return Vec::new();
    };
    let notice = notice_millis(authority.not_before_millis, authority.not_after_millis);
    let remaining = authority.not_after_millis - now_ms;
    if remaining > notice {
        return Vec::new();
    }
    let expired = remaining <= 0;
    let when = expiry(remaining);
    vec![Warning::new(
        Condition::AuthorityAging,
        SubjectKind::Leader,
        authority.fingerprint.clone(),
        None,
        if expired { Severity::Failed } else { Severity::Warning },
        // A date, not something first noticed, like the other authority entry.
        Some(authority.not_after_millis - notice),
        // The remedy an operator can actually carry out. Starting a rotation is refused while one is open, so
        // naming that would send them to a page that turns them away.
        match (expired, rotating) {
            (_, Rotating::Stuck(why) | Rotating::Unreadable(why)) => format!(
                "this leader's certificate authority {when} and the rotation meant to replace it cannot finish: {why} \
                 Put that right, or abandon the rotation in {LEADER_CERTIFICATE_TAB} and start another"
            ),
            (true, _) => format!(
                "this leader's certificate authority has expired, and no worker given it can verify this leader any \
                 more. Rotate it in {LEADER_CERTIFICATE_TAB}"
            ),
            (false, _) => format!(
                "this leader's certificate authority {when}. Rotate it in {LEADER_CERTIFICATE_TAB}: \
                 every worker has to take the new one before this leader signs under it"
            ),
        },
    )]
}

/// The certificate this leader serves, as its warnings read it.
pub(crate) struct Serving {
    pub(crate) certificate: crate::leader::tls::Described,
    pub(crate) source: crate::leader::acme::Source,
    /// The entry in the certificate list it is a copy of, for an uploaded one.
    pub(crate) entry: Option<String>,
    /// What the last order left, for one ACME renews.
    pub(crate) acme: crate::leader::acme::State,
}

/// The certificate this leader serves running out. One ACME renews is said once a renewal is due and the last try
/// failed, which is two thirds of the way through its life rather than the last tenth: the leader has been trying,
/// and the operator has most of a third to put it right. Any other is said in its last tenth, by [`notice_millis`],
/// and so is an ACME one ACME has stopped trying to renew.
pub(crate) fn leader_certificate(serving: &Serving, now_ms: i64) -> Vec<Warning> {
    let certificate = &serving.certificate;
    let remaining = certificate.not_after_millis - now_ms;
    let expired = remaining <= 0;
    let when = expiry(remaining);
    let acme = &serving.acme;
    let failing = match (
        acme.last_error.as_deref(),
        acme.renew_after_millis,
        acme.last_attempt_millis,
    ) {
        // Tried since it fell due: an error from before then, such as a Renew now that failed early, is not a
        // renewal failing.
        (Some(error), Some(due), Some(tried)) if tried >= due => Some((error, due)),
        _ => None,
    };
    let (condition, since_millis, message) = match (serving.source, failing) {
        (crate::leader::acme::Source::Acme, Some((error, due))) => {
            let error = one_line(error);
            // The error last, so a long one clipped costs nothing and nothing after it reads as the authority's.
            let message = if expired {
                format!(
                    "this leader could not renew its certificate, and the certificate has expired. Check the ACME \
                     settings in {LEADER_CERTIFICATE_TAB}. Last error: {error}"
                )
            } else {
                format!(
                    "this leader could not renew its certificate. It tries again every hour, and the certificate \
                     {when}. Check the ACME settings in {LEADER_CERTIFICATE_TAB}. Last error: {error}"
                )
            };
            (Condition::AcmeRenewalFailing, due, message)
        }
        (source, _) => {
            // An ACME certificate reaches its last tenth unrenewed and without a failure only where ACME stopped
            // trying: turned off, or its names no longer orderable.
            let notice = notice_millis(certificate.not_before_millis, certificate.not_after_millis);
            if remaining > notice {
                return Vec::new();
            }
            let message = match (source, &serving.entry) {
                (crate::leader::acme::Source::Acme, _) => format!(
                    "this leader's certificate {when}, and ACME is not renewing it. Check the ACME settings in {LEADER_CERTIFICATE_TAB}"
                ),
                (crate::leader::acme::Source::Upload, Some(entry)) => format!(
                    "this leader's certificate {entry:?} {when}. Replace it in {CERTIFICATE_LIST}, and the leader \
                     serves the new version"
                ),
                // The leader renews its own every hour, and a start issues one, so reaching here means renewing failed.
                _ => format!(
                    "this leader's certificate {when}, and renewing it failed. It tries again every hour. Status → Logs \
                     says why"
                ),
            };
            (
                Condition::LeaderCertificateRunningOut,
                certificate.not_after_millis - notice,
                message,
            )
        }
    };
    vec![Warning::new(
        condition,
        SubjectKind::Leader,
        certificate
            .names
            .first()
            .cloned()
            .unwrap_or_else(|| certificate.subject.clone()),
        None,
        if expired { Severity::Failed } else { Severity::Warning },
        Some(since_millis),
        message,
    )]
}

/// An authority's error as the end of a row: its first line, without a full stop, as no row ends in one, and short
/// enough to leave the row readable.
fn one_line(error: &str) -> String {
    const LONGEST: usize = 200;
    let line = error.lines().next().unwrap_or_default().trim().trim_end_matches('.');
    match line.char_indices().nth(LONGEST) {
        // At the last word that fits, so a clipped error does not end mid-word.
        Some((cut, _)) => format!(
            "{}…",
            line[..cut].rsplit_once(' ').map_or(&line[..cut], |(kept, _)| kept)
        ),
        None => line.to_string(),
    }
}

/// The outstanding enrollment codes that name a root this rotation is about to retire.
///
/// An enrollment code carries its root's fingerprint inside the value an operator pastes, so it cannot be re-pointed to
/// the incoming one: the only remedy is to spend it before the cutover, or mint another after. Said while the rotation
/// is open because that is the whole window in which either is possible -- the cutover withdraws these enrollment
/// codes, and afterward there is nothing left to warn about.
///
/// Only the enrollment codes a cutover is about to strand, which is what [`enrollment_codes::Standing::UntilCutover`]
/// means and the only state with a remedy. One naming a root already left behind brings nobody in now, and telling an
/// operator it has until the cutover to spend it would be a window that does not exist; the Enrollment codes page says
/// that one is replaced, off the same answer.
pub(crate) fn enrollment_code_names_outgoing_authority(
    codes: &[crate::leader::store::UsableEnrollmentCode],
    presenting: &crate::leader::enrollment_codes::Presenting,
) -> Vec<Warning> {
    use crate::leader::enrollment_codes::Standing;
    codes
        .iter()
        .filter(|code| presenting.standing_of(&code.fingerprint) == Standing::UntilCutover)
        .map(|code| {
            Warning::new(
                Condition::EnrollmentCodeNamesOutgoingAuthority,
                SubjectKind::EnrollmentCode,
                code.id.clone(),
                (!code.group_id.is_empty()).then(|| code.group_id.clone()),
                Severity::Warning,
                // The rotation's own start, which the Leader certificate tab already shows against the rotation itself.
                // Repeating it on every enrollment code it dooms would be one date said many times and acted on once.
                None,
                "this enrollment code names the certificate authority this leader is rotating away from, so it is \
                 withdrawn when the rotation finishes and brings nobody in after that. Spend it before then, or mint \
                 another once the rotation is over -- minting is refused while one is open."
                    .to_string(),
            )
        })
        .collect()
}

/// A series subject key (`registry::subject_key`'s output, opaque everywhere else) decoded back into labels, for a
/// message that has to name what the key only encodes.
fn subject_labels(subject_key: &str) -> Option<Vec<(String, String)>> {
    serde_json::from_str(subject_key).ok()
}

/// A fact-clock subject naming both the group and the object within it, so two groups' facts about equally-named
/// objects (design doc, Control plane: "a group is the addressing unit") are tracked -- and timed -- independently.
/// Opaque:
/// built here, compared only as a [`FactKey`], never decoded.
fn scoped_subject(group: &str, object_id: &str) -> String {
    serde_json::to_string(&(group, object_id)).unwrap_or_else(|_| format!("{group}\u{0}{object_id}"))
}

/// [`scoped_subject`] for one sender of a source.
fn sender_subject(group: &str, source: &str, sender: &Sender) -> String {
    scoped_subject(
        group,
        &serde_json::to_string(&(source, &sender.field, &sender.value)).unwrap_or_default(),
    )
}

/// The source and the sender a [`sender_subject`] names.
fn sender_of(subject: &str) -> Option<(String, String, Sender)> {
    let (group, object): (String, String) = serde_json::from_str(subject).ok()?;
    let (source, field, value): (String, String, String) = serde_json::from_str(&object).ok()?;
    Some((group, source, Sender { field, value }))
}

/// Every source currently blocked, keyed by (group, source id, cause), with the reason its reader gave -- already a
/// complete sentence naming the fix (`runtime::block_reason`, `runtime::undeliverable`). A source id is unique only within its group plus `shared/`, never globally, so the group is part of the
/// key: two groups running a source of the same id are two different facts, and a `shared/` source blocked in one
/// group is not blocked in another that also runs it. A source that spans workers can be blocked on a different
/// cause on each, and each cause is its own fact, since each is cleared its own way. When more than one worker
/// gives the same cause, the lexicographically first `(worker, thread)` gives the reason: an arbitrary but
/// deterministic tie-break, since the registry gives no other order to prefer.
fn blocked_sources(snapshot: &[ThreadHealth], stale_after: i64) -> HashMap<(String, String, BlockCause), String> {
    let mut out = HashMap::new();
    for (group, source_id, m, reason) in source_texts(snapshot, stale_after, SOURCE_BLOCKED_REASON) {
        // A reader that names no cause, or one this build does not know, is blocked as it always was reported.
        let cause = label(&m.labels, "cause")
            .and_then(BlockCause::named)
            .unwrap_or(BlockCause::Held);
        out.entry((group.to_string(), source_id.to_string(), cause))
            .or_insert_with(|| reason.clone());
    }
    out
}

/// Returns each current thread's text fact `metric` about a source, as the thread's group, the source id, the sample
/// and its text, in `(worker, thread)` order. When several threads show the fact, the first is an arbitrary but
/// deterministic pick.
fn source_texts<'a>(
    snapshot: &'a [ThreadHealth],
    stale_after: i64,
    metric: &'a str,
) -> impl Iterator<Item = (&'a str, &'a str, &'a MetricSampleDto, &'a String)> {
    let mut threads: Vec<&ThreadHealth> = snapshot.iter().filter(|t| is_current(t, stale_after)).collect();
    threads.sort_by(|a, b| (&a.worker_id, &a.report.thread_id).cmp(&(&b.worker_id, &b.report.thread_id)));
    threads.into_iter().flat_map(move |t| {
        t.report.metrics.iter().filter_map(move |m| match &m.value {
            MetricValueDto::Text(text) if m.metric == metric => {
                Some((t.report.group_id.as_str(), label(&m.labels, "source")?, m, text))
            }
            _ => None,
        })
    })
}

/// The workers of `expected`, in `group`, holding rows a capture of `source` or at `destination` is shown before any
/// other: a reader whose block keeps records, or an egress thread that keeps rows its destination refused, by a report
/// no older than `within`. A capture waits for each to report before its total ends it.
///
/// The registry keeps a thread's last report after the thread is gone, so an older one says nothing of now.
///
/// A source blocked on a destination holds nothing a capture of the source sees: its rows wait at the destination.
pub fn holding_for_capture(
    snapshot: &[ThreadHealth],
    group: &str,
    expected: &HashSet<String>,
    within: Duration,
    source: Option<&str>,
    destination: Option<&str>,
) -> HashSet<String> {
    let holds = |m: &MetricSampleDto| match (&m.value, source, destination) {
        (MetricValueDto::Text(_), Some(source), _) if m.metric == SOURCE_BLOCKED_REASON => {
            label(&m.labels, "source") == Some(source)
                && label(&m.labels, "cause")
                    .and_then(BlockCause::named)
                    .is_none_or(|c| c == BlockCause::Held)
        }
        (MetricValueDto::Gauge(rows), _, Some(destination)) if m.metric == DESTINATION_HELD_ROWS => {
            label(&m.labels, "destination") == Some(destination) && *rows > 0.0
        }
        _ => false,
    };
    snapshot
        .iter()
        .filter(|t| t.report.group_id == group && expected.contains(&t.worker_id))
        .filter(|t| Duration::from_millis(t.last_seen_millis_ago) <= within)
        .filter(|t| t.report.metrics.iter().any(holds))
        .map(|t| t.worker_id.clone())
        .collect()
}

/// Every source that currently reports why it cannot read (E4), keyed by (group, source id),
/// with the error text as the source kind worded it. Same shape as [`blocked_sources`], including the group-scoped key
/// and the tie-break: this is a present-or-absent fact, not a history, so a source that has recovered since simply
/// stops reporting it.
fn failing_sources(snapshot: &[ThreadHealth], stale_after: i64) -> HashMap<(String, String), String> {
    let mut out = HashMap::new();
    for (group, source_id, _, reason) in source_texts(snapshot, stale_after, SOURCE_CONNECTION_ERROR) {
        out.entry((group.to_string(), source_id.to_string()))
            .or_insert_with(|| reason.clone());
    }
    out
}

/// Every destination whose freshest report says it cannot currently be sent to at all -- `DESTINATION_HEALTHY` read
/// 0 last -- keyed by (group, destination id). Distinct from [`refusing_destinations`]: that is the destination
/// examining a record and rejecting it, this is failing to reach it in the first place. Unlike the present-or-absent
/// text facts above, this gauge is reported every heartbeat whether healthy or not, so the set is built from its
/// value rather than its mere presence -- a destination that has recovered reports 1.0 and simply leaves the set.
///
/// Threads past `stale_after` are excluded, the same bound [`running_deployments`] applies: the registry never
/// evicts a thread's row, so a worker that redeploys without this destination, moves groups, or simply stops --
/// distinct from `worker_silent`, which is about the *worker* -- leaves its last-reported 0.0 behind forever.
/// Without this, that frozen row would keep raising the warning and keep its fact-clock entry alive past the last
/// heartbeat that could possibly still mean it.
///
/// `report.kind` must still say `Egress`: unlike the text facts above, this gauge lives in the metrics registry,
/// and `worker::report::thread_reports` carries a registry's owed samples forward under their last thread id even once
/// that id is no longer running (`RuntimeReport::followed_by`) -- with no kind, since nothing running claims it.
/// Such a leftover arrives timestamped by a perfectly current heartbeat, so staleness alone would not catch it.
fn unreachable_destinations(snapshot: &[ThreadHealth], heartbeat_interval: Duration) -> HashSet<(String, String)> {
    let stale_after = stale_after_ms(heartbeat_interval);
    let mut out = HashSet::new();
    for t in snapshot {
        if !is_current(t, stale_after) || t.report.kind != Some(ThreadKind::Egress) {
            continue;
        }
        for m in &t.report.metrics {
            if m.metric != DESTINATION_HEALTHY {
                continue;
            }
            let (Some(dest_id), MetricValueDto::Gauge(healthy)) = (label(&m.labels, "destination"), &m.value) else {
                continue;
            };
            if *healthy == 0.0 {
                out.insert((t.report.group_id.clone(), dest_id.to_string()));
            }
        }
    }
    out
}

/// Every destination currently refusing writes, keyed by (group, destination id), with how the cluster worded its
/// freshest refusal -- freshest across every thread of that group that reported one, since a destination's egress
/// thread differs per worker. Group-scoped for the same reason [`blocked_sources`] is: a destination id is unique only
/// within its group plus `shared/`. A refusal older than [`stale_after_ms`] is history: `RefusalRing` keeps up to
/// twenty of them forever, so only a recent one still means "refusing now" rather than "refused once".
fn refusing_destinations(
    snapshot: &[ThreadHealth],
    now_ms: i64,
    heartbeat_interval: Duration,
) -> HashMap<(String, String), String> {
    let stale_after = stale_after_ms(heartbeat_interval);
    let mut freshest: HashMap<(String, String), (i64, String)> = HashMap::new();

    for t in snapshot
        .iter()
        .filter(|t| is_current(t, stale_after) && t.report.kind.is_some())
    {
        for m in &t.report.metrics {
            let (Some(dest_id), Some(at_millis)) = (label(&m.labels, "destination"), refused_at(m)) else {
                continue;
            };
            if now_ms - at_millis > stale_after {
                continue;
            }
            let MetricValueDto::Text(message) = &m.value else {
                continue;
            };
            let key = (t.report.group_id.clone(), dest_id.to_string());
            freshest
                .entry(key)
                .and_modify(|(best_at, best_message)| {
                    if at_millis > *best_at {
                        *best_at = at_millis;
                        *best_message = message.clone();
                    }
                })
                .or_insert((at_millis, message.clone()));
        }
    }
    freshest.into_iter().map(|(key, (_, message))| (key, message)).collect()
}

/// Returns when the refusal that `m` reports happened, or None when `m` reports no refusal.
fn refused_at(m: &MetricSampleDto) -> Option<i64> {
    if m.metric != DESTINATION_LAST_REFUSAL {
        return None;
    }
    label(&m.labels, "at_millis")?.parse().ok()
}

/// Counts the workers in `group` that have a current thread with a sample `shows` holds for. Over every sample about
/// an object, the count is the workers that run the object, the denominator [`spread_clause`] reads. Over a fact's own
/// samples, the count is the workers the fact is true for. A row with no thread kind runs nothing: it holds registry samples under a thread id that
/// no thread runs (see `unreachable_destinations`).
fn workers_showing(
    snapshot: &[ThreadHealth],
    group: &str,
    stale_after: i64,
    shows: impl Fn(&MetricSampleDto) -> bool,
) -> usize {
    snapshot
        .iter()
        .filter(|t| t.report.group_id == group && is_current(t, stale_after) && t.report.kind.is_some())
        .filter(|t| t.report.metrics.iter().any(&shows))
        .map(|t| t.worker_id.as_str())
        .collect::<HashSet<_>>()
        .len()
}

/// How widespread a source or destination fact is within its group (design brief, part C): every worker running the
/// object currently shows it, or only some do -- the pattern that says whether the cause is shared (the broker, the
/// destination) or sits on particular hosts.
fn spread_clause(reporting: usize, running: usize) -> String {
    let running = running.max(reporting).max(1);
    let (noun, verb) = if running == 1 {
        ("worker", "shows")
    } else {
        ("workers", "show")
    };
    if reporting >= running {
        format!("all {running} {noun} in this group {verb} it")
    } else {
        format!(
            "{reporting} of {running} {noun} in this group {verb} it, which points at those hosts rather than \
             something group-wide"
        )
    }
}

/// Every worker heartbeating for a group the deployed commit holds no subtree for, keyed by worker id, with the group
/// that worker's freshest row reports.
fn groups_not_deployed(snapshot: &[ThreadHealth], deployed_groups: &HashSet<String>) -> HashMap<String, String> {
    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| !deployed_groups.contains(&t.report.group_id))
        .map(|(worker_id, t)| (worker_id.to_string(), t.report.group_id.clone()))
        .collect()
}

/// Every `(group, commit)` a worker is actually running right now, for [`deployed_certificates`].
///
/// A thread a heartbeat no longer reports keeps its row -- `record_heartbeat` has no sweep for one -- so a worker
/// that moved to a different group leaves its old group's row behind, its `commit` still refreshed by every later
/// heartbeat but its `group_id` frozen at the last one that thread actually ran under. Left in, that row would
/// invent a deployment nobody runs. Excluded the same way `worker_silent` excludes a row nothing recent backs: it
/// stops being fed a fresh `last_seen` the moment its thread drops out of a heartbeat, so it goes stale within a
/// few intervals like any other worker that stopped reporting -- and a revoked worker's is never current at all.
pub(crate) fn running_deployments(
    snapshot: &[ThreadHealth],
    credentials: &[WorkerCredentialRecord],
    heartbeat_interval: Duration,
) -> HashSet<(String, String)> {
    let revoked: HashSet<&str> = credentials
        .iter()
        .filter(|c| c.revoked)
        .map(|c| c.worker_id.as_str())
        .collect();
    let stale_after = stale_after_ms(heartbeat_interval);
    snapshot
        .iter()
        .filter(|t| !revoked.contains(t.worker_id.as_str()) && is_current(t, stale_after))
        .filter_map(|t| t.commit.clone().map(|commit| (t.report.group_id.clone(), commit)))
        .collect()
}

/// The facts [`deploy_checked`] times. While the deployed commit's tests are still running, every failing-test fact
/// the clock holds is kept as it is: whether it still holds is not known yet, and forgetting it would restart its
/// clock once the run lands -- after every deploy and every restart.
pub(crate) fn deploy_facts(checks: &Findings, registry: &crate::leader::registry::Registry) -> Vec<FactKey> {
    let mut out: Vec<FactKey> = checks.not_loading.iter().map(|n| does_not_load_key(&n.group)).collect();
    out.extend(checks.failing.iter().map(|t| fails_tests_key(&t.scope, &t.id)));
    out.extend(
        checks
            .schemas
            .iter()
            .map(|(group, f)| breaks_schemas_key(group, &f.pipeline)),
    );
    if checks.tests_pending() {
        out.extend(registry.facts_of(Fact::TestFailing));
    }
    out
}

/// Keyed by group alone, so a fix that does not fix it carries on the same clock.
fn does_not_load_key(group: &str) -> FactKey {
    FactKey::new(Condition::DeployDoesNotLoad, group)
}

/// Keyed by pipeline alone, so a deploy that leaves it breaking a schema carries on the same clock.
fn breaks_schemas_key(group: &str, pipeline: &str) -> FactKey {
    FactKey::new(Condition::DeployBreaksSchemas, scoped_subject(group, pipeline))
}

/// Keyed by test alone, so a deploy that leaves it failing carries on the same clock. A pipeline's warning is dated
/// from its first failing test.
fn fails_tests_key(scope: &str, test: &str) -> FactKey {
    FactKey::new(Fact::TestFailing, scoped_subject(scope, test))
}

/// The fact of each worker not running the commit its supervisor named, read from that worker's freshest row. It
/// holds from the first beat that names the commit, so its warning is dated from when the deployment started, and is
/// raised only once the deployment started [`NOT_DEPLOYING_AFTER_MS`] ago.
///
/// The registry keeps the last row for every thread id a worker has ever reported, and a deployment that removes
/// a thread leaves its row behind saying whatever was true when it stopped reporting. Reading every row would let
/// one of those keep this fact alive after the worker itself had caught up, so only the newest speaks.
pub(crate) fn not_deploying_facts(snapshot: &[ThreadHealth]) -> impl Iterator<Item = FactKey> + '_ {
    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| t.stopped_at_millis.is_none())
        .filter_map(|(worker_id, t)| {
            let supervising = t.supervising.as_ref()?;
            let desired = supervising.desired_commit.as_deref()?;
            not_running_as_found(t.commit.as_deref(), desired, supervising.failure.as_deref())
                .then(|| not_deploying_key(worker_id, desired))
        })
}

/// Whether a worker is not running `desired` as it found it: on another commit, or on it but refusing to restart
/// it, which a new version of a certificate it presents asks for. A worker refusing keeps running the old version
/// until it expires, so it is as stuck as one that never deployed.
fn not_running_as_found(running: Option<&str>, desired: &str, failure: Option<&str>) -> bool {
    running != Some(desired) || failure.is_some()
}

/// The clock this warning ages against, which is a worker's wait for one particular commit rather than its wait
/// in general. Keyed by worker alone, a target the worker has since been pointed away from would hand its start
/// time to the next one, and a replacement commit would be a failure the instant it was found -- with none of the
/// startup it is entitled to.
pub(crate) fn not_deploying_key(worker_id: &str, desired: &str) -> FactKey {
    FactKey::new(
        Condition::WorkerNotDeployingItsTarget,
        scoped_subject(worker_id, desired),
    )
}

/// One row per worker: the one from its most recent heartbeat. Every thread of a worker reports in the same
/// request, so the smallest age is that request, and rows older than it belong to threads that have gone.
fn freshest_per_worker(snapshot: &[ThreadHealth]) -> BTreeMap<&str, &ThreadHealth> {
    let mut newest: BTreeMap<&str, &ThreadHealth> = BTreeMap::new();
    for t in snapshot {
        newest
            .entry(t.worker_id.as_str())
            .and_modify(|held| {
                if t.last_seen_millis_ago < held.last_seen_millis_ago {
                    *held = t;
                }
            })
            .or_insert(t);
    }
    newest
}

/// Every worker whose last heartbeat names a build the leader's is not compatible with (`version::compatible`). The
/// leader hands such a worker no deployment (`git_http`), so it keeps running whatever it had until one of the two
/// is upgraded or rolled back.
fn workers_on_another_build(
    snapshot: &[ThreadHealth],
    leader_commit: &str,
    leader_release: Option<&str>,
) -> Vec<Warning> {
    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| t.stopped_at_millis.is_none())
        .filter(|(_, t)| {
            !crate::version::compatible(
                leader_commit,
                leader_release,
                crate::version::commit_of(&t.smeltr_version),
                t.release.as_deref(),
            )
        })
        .map(|(worker_id, t)| Warning::new(Condition::WorkerOnAnotherBuild, SubjectKind::Worker, worker_id.to_string(), Some(t.report.group_id.clone()), Severity::Warning, None, format!(
                "worker {worker_id} is on {}, and this leader on {}. It keeps running what it has and takes nothing \
                 new until both are on one major release, or on one commit",
                crate::leader::build_name(crate::version::commit_of(&t.smeltr_version), t.release.as_deref()),
                crate::leader::build_name(leader_commit, leader_release),
            )))
        .collect()
}

/// Every worker on another release than the leader's that it is still compatible with: it takes deployments, and is
/// one upgrade from matching. Info, since nothing is wrong; [`workers_on_another_build`] covers the pairs that are not
/// compatible.
fn workers_on_another_release(
    snapshot: &[ThreadHealth],
    leader_commit: &str,
    leader_release: Option<&str>,
) -> Vec<Warning> {
    let Some(leader_release) = leader_release else {
        return Vec::new();
    };
    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| t.stopped_at_millis.is_none())
        .filter_map(|(worker_id, t)| {
            let release = t.release.as_deref().filter(|r| *r != leader_release)?;
            let commit = crate::version::commit_of(&t.smeltr_version);
            crate::version::compatible(leader_commit, Some(leader_release), commit, Some(release)).then(|| {
                Warning::new(
                    Condition::WorkerOnAnotherRelease,
                    SubjectKind::Worker,
                    worker_id.to_string(),
                    Some(t.report.group_id.clone()),
                    Severity::Info,
                    None,
                    format!("worker {worker_id} is on {release}, and this leader on {leader_release}"),
                )
            })
        })
        .collect()
}

/// The share of its memory limit, in percent, at which a worker is raised. Far enough below the limit that there is
/// time to act before the kernel kills it, and above what a worker steadily holding its buffers sits at.
const MEMORY_HIGH_PERCENT: u64 = 90;

/// Every worker whose last heartbeat reports resident memory at or above [`MEMORY_HIGH_PERCENT`] of its limit. One
/// that reported no limit has nothing to measure against, and one that has stopped or gone silent is reporting a
/// reading too old to act on -- [`worker_silent`] says what is wrong with that one.
fn workers_memory_high(snapshot: &[ThreadHealth], heartbeat_interval: Duration) -> Vec<Warning> {
    let stale_after = stale_after_ms(heartbeat_interval);
    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| t.stopped_at_millis.is_none() && is_current(t, stale_after))
        .filter_map(|(worker_id, t)| {
            let resources = t.resources?;
            let limit = resources.memory_limit_bytes.filter(|l| *l > 0)?;
            let used = resources.memory_used_bytes;
            // Widened, so a limit near u64::MAX cannot overflow the comparison.
            (u128::from(used) * 100 >= u128::from(limit) * u128::from(MEMORY_HIGH_PERCENT)).then(|| Warning::new(Condition::WorkerMemoryHigh, SubjectKind::Worker, worker_id.to_string(), Some(t.report.group_id.clone()), Severity::Warning, None, format!(
                    "worker {worker_id} is using {}% of its memory ({} of {}); give it more memory or run less on it \
                     before it runs out",
                    u128::from(used) * 100 / u128::from(limit),
                    humanize_bytes(used),
                    humanize_bytes(limit),
                )))
        })
        .collect()
}

/// A byte count in the largest binary unit that keeps it at one or more, to one decimal place.
fn humanize_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// A worker the registry has heard from before, but not recently, and that did not say it was stopping.
/// Leader-side by construction: a worker that has gone silent cannot be the one saying so. What it said before it
/// went is the one thing read here: a stop it announced is a stop, not a failure.
fn worker_silent(
    snapshot: &[ThreadHealth],
    credentials: &[WorkerCredentialRecord],
    now_ms: i64,
    heartbeat_interval: Duration,
) -> Vec<Warning> {
    let revoked: HashSet<&str> = credentials
        .iter()
        .filter(|c| c.revoked)
        .map(|c| c.worker_id.as_str())
        .collect();

    freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(worker_id, t)| {
            WorkerStatus::of(
                revoked.contains(worker_id),
                Some(t),
                heartbeat_interval * STALE_AFTER_INTERVALS,
            ) == WorkerStatus::Silent
        })
        .map(|(worker_id, t)| {
            let ago = t.last_seen_millis_ago;
            Warning::new(
                Condition::WorkerSilent,
                SubjectKind::Worker,
                worker_id.to_string(),
                Some(t.report.group_id.clone()),
                Severity::Failed,
                Some(now_ms - ago as i64),
                format!(
                    "worker {worker_id} has stopped sending heartbeats; check the process is running and can reach the \
                 leader"
                ),
            )
        })
        .collect()
}

/// A credential that has never produced a thread in the registry. The registry rebuilds from nothing on every
/// leader restart, so this also matches a worker that was heartbeating before the last one -- indistinguishable by
/// design (design doc, Control plane), which is why it carries no start time.
fn enrolled_never_heartbeating(snapshot: &[ThreadHealth], credentials: &[WorkerCredentialRecord]) -> Vec<Warning> {
    let known: HashSet<&str> = snapshot.iter().map(|t| t.worker_id.as_str()).collect();
    credentials
        .iter()
        .filter(|c| !c.revoked && !known.contains(c.worker_id.as_str()))
        .map(|c| Warning::new(Condition::WorkerNeverHeartbeated, SubjectKind::Worker, c.worker_id.clone(),
// Never heartbeated, so it has never said which group it belongs to.
None, Severity::Warning, None, format!(
                "worker {} enrolled but has never sent a heartbeat; check it was started with this leader's URL and \
                 credential",
                c.worker_id
            )))
        .collect()
}

/// A source blocked, under the condition its cause names: records held until the config changes, rows a destination
/// refused, or a destination it waits on. The message is the reader's own reason, unchanged: it already names the fix
/// (`Reader::blocked_fact`). It says nothing of how many workers show it: records or a destination block a source,
/// never a host, and only a worker holding the records can block on them.
fn source_blocked(snapshot: &[ThreadHealth], stale_after: i64) -> Vec<Warning> {
    blocked_sources(snapshot, stale_after)
        .into_iter()
        .map(|((group, source_id, cause), reason)| {
            let (condition, severity) = block_condition(cause);
            Warning::new(
                condition,
                SubjectKind::Source,
                source_id,
                Some(group),
                severity,
                None,
                reason,
            )
        })
        .collect()
}

/// A source that cannot read (E4), with its own reason quoted: distinct from `SourceBlocked`, which is a downstream
/// destination refusing. `Failed`, not `Warning`: a source that cannot be read is not delivering data at all, the same
/// standing `SourceBlocked` gets. The warning quotes the reason as the source worded it, because only the source knows
/// whether it could not reach what it reads from or failed after reaching it.
fn source_errors(snapshot: &[ThreadHealth], stale_after: i64) -> Vec<Warning> {
    failing_sources(snapshot, stale_after)
        .into_iter()
        .map(|((group, source_id), reason)| {
            let about = |m: &MetricSampleDto| label(&m.labels, "source") == Some(source_id.as_str());
            let reporting = workers_showing(snapshot, &group, stale_after, |m| {
                m.metric == SOURCE_CONNECTION_ERROR && about(m)
            });
            let running = workers_showing(snapshot, &group, stale_after, about);
            Warning::new(
                Condition::SourceUnreachable,
                SubjectKind::Source,
                source_id.clone(),
                Some(group),
                Severity::Failed,
                None,
                format!(
                    "source {source_id} fails: {reason}; {}",
                    spread_clause(reporting, running)
                ),
            )
        })
        .collect()
}

/// A destination whose most recent refusal is still fresh -- refusing now, not merely refused at some point in its
/// kept history (`RefusalRing`).
fn destination_refusing(snapshot: &[ThreadHealth], now_ms: i64, heartbeat_interval: Duration) -> Vec<Warning> {
    let stale_after = stale_after_ms(heartbeat_interval);
    refusing_destinations(snapshot, now_ms, heartbeat_interval)
        .into_iter()
        .map(|((group, dest_id), cluster_message)| {
            let about = |m: &MetricSampleDto| label(&m.labels, "destination") == Some(dest_id.as_str());
            // A refusal stays in the ring after the refusing stops, so only a fresh refusal counts, as in
            // [`refusing_destinations`].
            let reporting = workers_showing(snapshot, &group, stale_after, |m| {
                about(m) && refused_at(m).is_some_and(|at| now_ms - at <= stale_after)
            });
            let running = workers_showing(snapshot, &group, stale_after, about);
            Warning::new(
                Condition::DestinationRefusing,
                SubjectKind::Destination,
                dest_id.clone(),
                Some(group),
                Severity::Failed,
                None,
                format!(
                    "destination {dest_id} is refusing records: {cluster_message}; fix the destination's schema or \
                     the pipeline that shapes the record; {}",
                    spread_clause(reporting, running)
                ),
            )
        })
        .collect()
}

/// A destination no worker running it can currently reach at all: distinct from [`destination_refusing`], which is
/// the destination examining a record and rejecting it -- this is failing the connection before any record is sent,
/// `egress`'s own mirror of `SourceUnreachable`. `Failed`, the same standing `DestinationRefusing` gets: a
/// destination nothing can reach is not receiving anything.
///
/// Quotes no reason of its own: `DESTINATION_HEALTHY` is a bare gauge, not a text fact like
/// `SOURCE_CONNECTION_ERROR` -- `runtime::egress::note_stall` sees the specific error but only logs it, and
/// [`fold_logged_details`] tells the latest of those on this warning.
fn destination_unreachable(snapshot: &[ThreadHealth], heartbeat_interval: Duration) -> Vec<Warning> {
    let stale_after = stale_after_ms(heartbeat_interval);
    unreachable_destinations(snapshot, heartbeat_interval)
        .into_iter()
        .map(|(group, dest_id)| {
            let about = |m: &MetricSampleDto| label(&m.labels, "destination") == Some(dest_id.as_str());
            let unhealthy = |m: &MetricSampleDto| {
                about(m) && m.metric == DESTINATION_HEALTHY && matches!(m.value, MetricValueDto::Gauge(v) if v == 0.0)
            };
            let reporting = workers_showing(snapshot, &group, stale_after, unhealthy);
            let running = workers_showing(snapshot, &group, stale_after, about);
            Warning::new(
                Condition::DestinationUnreachable,
                SubjectKind::Destination,
                dest_id.clone(),
                Some(group),
                Severity::Failed,
                None,
                format!(
                    "destination {dest_id} cannot be set up or reached: check its settings and credentials, and that its \
                     service is up and reachable from the worker; {}",
                    spread_clause(reporting, running)
                ),
            )
        })
        .collect()
}

/// A worker heartbeating for a group the deployed commit holds no subtree for. The worker itself is fine -- it is running the
/// empty deployment a commit with no subtree for its group always means (`leader::tree::load_group_at`) -- so this
/// is the silence that condition leaves: nothing else says the group was never approved.
fn group_not_deployed(snapshot: &[ThreadHealth], deployed_groups: &HashSet<String>) -> Vec<Warning> {
    groups_not_deployed(snapshot, deployed_groups)
        .into_iter()
        .map(|(worker_id, group_id)| {
            Warning::new(
                Condition::GroupNotDeployed,
                SubjectKind::Worker,
                worker_id,
                Some(group_id.clone()),
                Severity::Warning,
                None,
                format!(
                    "worker is heartbeating for group {group_id:?}, but the deployed configuration does not include it; \
                     deploy a change adding groups/{group_id}/system.json or move the worker to an existing group"
                ),
            )
        })
        .collect()
}

/// The longest run of strictly rising values at the end of `points` (oldest first): its length, and the bucket it
/// starts at. A flat or falling last step is a run of one -- just the last point, nothing before it agrees with.
fn trailing_climb(points: &[(i64, f64)]) -> (usize, i64) {
    let mut start = points.len() - 1;
    while start > 0 && points[start].1 > points[start - 1].1 {
        start -= 1;
    }
    (points.len() - start, points[start].0)
}

/// How long a reading must hold before [`destinations_memory_bound`] or [`workers_cpu_high`] says so: long enough that
/// a burst is not the reason.
const SUSTAINED_FOR: Duration = Duration::from_secs(5 * 60);

/// How far a paced destination's link stood below its share of the pool, as a share of it (`Pacing::headroom`),
/// averaged over time, as egress reports it.
const PACE_HEADROOM_METRIC: &str = "smeltr_destination_pace_headroom_ratio";

/// The mean headroom, as a share of the pool's share (`PACE_HEADROOM_METRIC`), under which a destination
/// counts as running at its share.
const MEMORY_BOUND_HEADROOM: f64 = 0.1;

/// The ten-second buckets of [`SUSTAINED_FOR`] a reading may be missing from and still be judged sustained. A
/// destination that stops delivering keeps its last reading, so one that stalled must not be called bound, and a
/// worker that stopped or went silent adds no buckets, so it is judged no more.
const SUSTAINED_GAP_BUCKETS: usize = 3;

/// The share of its CPU limit at which a worker is reported, held for [`SUSTAINED_FOR`]: a worker that has spent that
/// long there has no room left for a burst.
const CPU_HIGH: f64 = 0.9;

/// The counter of how much of its CPU limit each worker uses (`worker::report::record_resource_metrics`).
const CPU_USAGE_METRIC: &str = "smeltr_worker_cpu_usage_ratio_total";

/// The counter of the wall time that CPU use was measured over. A heartbeat carries both counters' increases for the
/// same span, so a bucket's two increases cover the same time, however late the heartbeat came.
const CPU_MEASURED_METRIC: &str = "smeltr_worker_cpu_measured_seconds_total";

/// Each series of `metric` over the last [`SUSTAINED_FOR`] before `now_ms`, in ten-second buckets, with its labels. A
/// store that cannot answer reads as no series, so nothing is called sustained.
fn sustained_series(store: &RegistryStore, metric: &str, now_ms: i64) -> Vec<(Vec<(String, String)>, SubjectPoints)> {
    (store.series_since(metric, Tier::TenSeconds, now_ms - millis(SUSTAINED_FOR)))
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(key, points)| Some((subject_labels(&key)?, points)))
        .collect()
}

/// Returns whether at most [`SUSTAINED_GAP_BUCKETS`] of the ten-second buckets of [`SUSTAINED_FOR`] are missing from
/// `points`: a reading that has not lasted the whole span is not sustained.
fn sustained(points: &[(i64, f64)]) -> bool {
    let buckets = (millis(SUSTAINED_FOR) / Tier::TenSeconds.bucket_ms()) as usize;
    !points.is_empty() && points.len() + SUSTAINED_GAP_BUCKETS >= buckets
}

/// Every (group, destination) whose link measured near enough its share of the pool, on the mean of the last
/// [`SUSTAINED_FOR`], to leave less than [`MEMORY_BOUND_HEADROOM`] of it
/// (`runtime::egress::pacing::Pacing::headroom`): its workers' memory, more likely than its link, is what bounds it. A
/// model cannot measure past the memory it has, so it cannot be sure, and the sentence says so. An Info: nothing is
/// wrong. Only buckets the destination delivered in are read, and it must have delivered in nearly all of them, so a
/// destination that stalled or stopped reporting is not called bound.
fn destinations_memory_bound(store: Option<&RegistryStore>, now_ms: i64) -> Vec<Warning> {
    let Some(store) = store else { return Vec::new() };
    let mut delivered: HashMap<(String, String), HashSet<i64>> = HashMap::new();
    for (labels, points) in sustained_series(store, super::BYTES_DELIVERED_METRIC, now_ms) {
        if let (Some(group), Some(destination)) = (label(&labels, "group"), label(&labels, "destination")) {
            delivered
                .entry((group.to_string(), destination.to_string()))
                .or_default()
                .extend(points.iter().filter(|(_, bytes)| *bytes > 0.0).map(|(at, _)| *at));
        }
    }
    sustained_series(store, PACE_HEADROOM_METRIC, now_ms)
        .into_iter()
        .filter_map(|(labels, points)| {
            let (group, destination) = (label(&labels, "group")?, label(&labels, "destination")?);
            let moving = delivered.get(&(group.to_string(), destination.to_string()))?;
            let read: Vec<(i64, f64)> = points.into_iter().filter(|(at, _)| moving.contains(at)).collect();
            let headroom = read.iter().map(|(_, headroom)| headroom).sum::<f64>() / read.len() as f64;
            if !sustained(&read) || headroom >= MEMORY_BOUND_HEADROOM {
                return None;
            }
            Some(Warning::new(Condition::DestinationMemoryBound, SubjectKind::Destination, destination.to_string(), Some(group.to_string()), Severity::Info, read.first().map(|(at, _)| *at), format!(
                    "destination {destination} in worker group {group:?} has run for {} minutes with its buffer as large as \
                     its workers' memory allows; if it should move faster, give its workers more memory",
                    SUSTAINED_FOR.as_secs() / 60
                )))
        })
        .collect()
}

/// Returns every worker whose mean use of its CPU limit over the last [`SUSTAINED_FOR`] is at least [`CPU_HIGH`]. Such
/// a worker's work needs more CPU than it has: more workers in its group to share it, or more CPU for this one.
fn workers_cpu_high(store: Option<&RegistryStore>, now_ms: i64) -> Vec<Warning> {
    let Some(store) = store else { return Vec::new() };
    let measured: HashMap<_, _> = sustained_series(store, CPU_MEASURED_METRIC, now_ms)
        .into_iter()
        .collect();
    let total = |points: &SubjectPoints| points.iter().map(|(_, value)| value).sum::<f64>();
    sustained_series(store, CPU_USAGE_METRIC, now_ms)
        .into_iter()
        .filter_map(|(labels, points)| {
            let over = measured.get(&labels).filter(|over| sustained(over))?;
            let (group, worker_id) = (label(&labels, "group")?, label(&labels, "worker")?);
            let share = total(&points) / total(over);
            (share >= CPU_HIGH).then(|| Warning::new(Condition::WorkerCpuHigh, SubjectKind::Worker, worker_id.to_string(), Some(group.to_string()), Severity::Warning, points.first().map(|(at, _)| *at), format!(
                    "worker {worker_id} has used {:.0}% of its CPU for {} minutes; add workers to worker group {group:?} \
                     or give it more CPU",
                    share * 100.0,
                    SUSTAINED_FOR.as_secs() / 60
                )))
        })
        .collect()
}

/// A span of time in the largest whole unit that reads naturally.
fn humanize_secs(secs: u64) -> String {
    match secs {
        ..120 => format!("{secs} seconds"),
        120..7_200 => format!("{} minutes", secs / 60),
        7_200..172_800 => format!("{} hours", secs / 3_600),
        _ => format!("{} days", secs / 86_400),
    }
}

/// `metric`, a count each source reports, per ten-second bucket from `since_ms`, keyed by (group, source). A store
/// that cannot answer reads as nothing counted, which leaves a climbing partition to warn rather than go quiet.
fn per_source(store: &RegistryStore, metric: &str, since_ms: i64) -> HashMap<(String, String), Vec<(i64, f64)>> {
    let mut out: HashMap<(String, String), Vec<(i64, f64)>> = HashMap::new();
    for (key, points) in store
        .series_since(metric, Tier::TenSeconds, since_ms)
        .unwrap_or_default()
    {
        let Some(labels) = subject_labels(&key) else { continue };
        if let (Some(group), Some(source)) = (label(&labels, "group"), label(&labels, "source")) {
            out.entry((group.to_string(), source.to_string()))
                .or_default()
                .extend(points);
        }
    }
    out
}

/// Every source reading outside its normal (`throughput`) that nothing else explains. A source held by a destination,
/// one that cannot reach what it reads, and one whose worker has gone silent each read less than usual, and each
/// already has a warning that names the cause. A source no current worker runs is not judged: what it read is
/// history.
fn outside_normal<'a>(
    readings: &'a [throughput::Reading],
    snapshot: &[ThreadHealth],
    heartbeat_interval: Duration,
) -> Vec<(&'a throughput::Reading, throughput::Outside)> {
    let stale_after = stale_after_ms(heartbeat_interval);
    let blocked: HashSet<(String, String)> = blocked_sources(snapshot, stale_after)
        .into_keys()
        .map(|(group, id, _)| (group, id))
        .chain(failing_sources(snapshot, stale_after).into_keys())
        .collect();
    readings
        .iter()
        .filter(|r| !blocked.contains(&(r.group.clone(), r.source.clone())))
        .filter(|r| {
            let running: Vec<&ThreadHealth> = snapshot
                .iter()
                .filter(|t| t.report.group_id == r.group)
                .filter(|t| {
                    t.report
                        .metrics
                        .iter()
                        .any(|m| label(&m.labels, "source") == Some(&r.source))
                })
                .collect();
            !running.is_empty() && running.iter().all(|t| is_current(t, stale_after))
        })
        .filter_map(|r| r.outside.map(|side| (r, side)))
        .collect()
}

fn outside_key(reading: &throughput::Reading, side: throughput::Outside) -> FactKey {
    if let Some(sender) = &reading.sender {
        return FactKey::new(
            Fact::SenderRowsBelow,
            sender_subject(&reading.group, &reading.source, sender),
        );
    }
    let fact = match side {
        throughput::Outside::Below => Condition::SourceRowsBelow,
        throughput::Outside::Above => Condition::SourceRowsAbove,
    };
    FactKey::new(fact, scoped_subject(&reading.group, &reading.source))
}

/// The facts [`outside_normal_warnings`] times.
pub(crate) fn outside_normal_facts(
    readings: &[throughput::Reading],
    snapshot: &[ThreadHealth],
    heartbeat_interval: Duration,
) -> Vec<FactKey> {
    outside_normal(readings, snapshot, heartbeat_interval)
        .into_iter()
        .map(|(r, side)| outside_key(r, side))
        .collect()
}

/// Why each below-normal fact [`outside_normal_facts`] gives began, as (entry, subject, reason) for the fact clock to
/// keep (`RegistryStore::keep_reasons`).
pub(crate) fn below_reasons(
    readings: &[throughput::Reading],
    snapshot: &[ThreadHealth],
    heartbeat_interval: Duration,
) -> Vec<(String, String, String)> {
    outside_normal(readings, snapshot, heartbeat_interval)
        .into_iter()
        .filter_map(|(r, side)| {
            let reason = serde_json::to_string(&r.reason()?).ok()?;
            let (entry, subject) = outside_key(r, side).into_parts();
            Some((entry, subject, reason))
        })
        .collect()
}

/// A source reading fewer rows than it normally does at this time of day, or more: it is reading, and how much is
/// off. Fewer is a warning, or info once an editor answered what it was (`marks`). More is info.
pub(crate) fn outside_normal_warnings(
    readings: &[throughput::Reading],
    snapshot: &[ThreadHealth],
    starts: &HashMap<FactKey, i64>,
    marks: &Marks,
    heartbeat_interval: Duration,
) -> Vec<Warning> {
    outside_normal(readings, snapshot, heartbeat_interval)
        .into_iter()
        .filter(|(r, _)| r.sender.is_none())
        .map(|(r, side)| {
            let condition = match side {
                throughput::Outside::Below => Condition::SourceRowsBelow,
                throughput::Outside::Above => Condition::SourceRowsAbove,
            };
            let since_millis = starts.get(&outside_key(r, side)).copied();
            let answer = marks
                .answer(throughput::Subject::source(&r.group, &r.source), since_millis)
                .filter(|_| side == throughput::Outside::Below);
            let said_normal = answer.is_some_and(|a| a.was == Was::Normal);
            let severity = match answer {
                Some(_) => Severity::Info,
                None => SOURCE_SPANS
                    .iter()
                    .find(|(c, _)| *c == condition)
                    .map_or(Severity::Warning, |(_, severity)| *severity),
            };
            Warning::new(
                condition,
                SubjectKind::Source,
                r.source.clone(),
                Some(r.group.clone()),
                severity,
                since_millis,
                format!(
                    "source {}: {}{}",
                    r.source,
                    match (r.shown(), r.gap.filter(throughput::Gap::below)) {
                        (Some(shown), _) if side == throughput::Outside::Above || shown.under() => {
                            against(shown, side)
                        }
                        (_, Some(gap)) => format!(
                            "no rows for {}, longest normal quiet spell {}",
                            humanize_secs((gap.silence_ms / 1000) as u64),
                            humanize_secs((gap.longest_ms / 1000) as u64)
                        ),
                        (Some(shown), None) => against(shown, side),
                        // Held while no width judges it (`throughput`).
                        (None, None) => "below normal, and cannot be judged now; Reset history ends it".to_string(),
                    },
                    answer.map(|a| format!("; {}", answered(a))).unwrap_or_default(),
                ),
            )
            .said_normal(said_normal)
        })
        .collect()
}

/// What an editor answered a warning was, and who, as its message says it.
fn answered(answer: &Mark) -> String {
    let was = match answer.was {
        Was::Normal => "Normal",
        Was::Outage => "Outage",
    };
    format!("marked {was} by {}", answer.by)
}

/// Senders reading fewer rows than they normally do. The senders of a source that went below on one reading are one
/// warning, and it names how many of the source's senders are below, and which of them came back since. It ends once
/// every one is back, and it is info once an editor answered what each one still below was. `back` gives the senders of a
/// source whose warning began at a time and have since ended it.
pub(crate) fn senders_below_warnings(
    readings: &[throughput::Reading],
    snapshot: &[ThreadHealth],
    starts: &HashMap<FactKey, i64>,
    marks: &Marks,
    heartbeat_interval: Duration,
    back: impl Fn(&str, &str, i64) -> Vec<Sender>,
) -> Vec<Warning> {
    // Each crossing's senders, by (group, source, when they went below).
    let mut crossings: BTreeMap<(&str, &str, i64), Vec<&Sender>> = BTreeMap::new();
    for (r, _) in outside_normal(readings, snapshot, heartbeat_interval) {
        let (Some(sender), Some(&since)) = (&r.sender, starts.get(&outside_key(r, throughput::Outside::Below))) else {
            continue;
        };
        crossings.entry((&r.group, &r.source, since)).or_default().push(sender);
    }
    let judged = |group: &str, source: &str| {
        readings
            .iter()
            .filter(|r| r.sender.is_some() && r.group == group && r.source == source)
            .count()
    };
    crossings
        .into_iter()
        .map(|((group, source, since), below)| {
            let answers: Vec<(&Sender, &Mark)> = below
                .iter()
                .filter_map(|&s| {
                    Some((
                        s,
                        marks.answer(throughput::Subject::new(group, source, Some(s)), Some(since))?,
                    ))
                })
                .collect();
            let severity = match answers.len() == below.len() {
                true => Severity::Info,
                false => Severity::Warning,
            };
            let mut message = format!(
                "source {source}: {} of {} senders below normal, {}",
                below.len(),
                judged(group, source),
                named(&below)
            );
            let back = back(group, source, since);
            if !back.is_empty() {
                let back: Vec<&Sender> = back.iter().collect();
                message += &format!("; {} {} back", named(&back), if back.len() == 1 { "is" } else { "are" });
            }
            for (sender, answer) in answers {
                message += &format!("; {} {} {}", sender.field, sender.value, answered(answer));
            }
            Warning {
                crossed_millis: Some(since),
                said_normal: false,
                ..Warning::new(
                    Condition::SendersBelow,
                    SubjectKind::Source,
                    source.to_string(),
                    Some(group.to_string()),
                    severity,
                    Some(since),
                    message,
                )
            }
        })
        .collect()
}

/// `senders` as a person reads them: each field once, then its values, `devname fw-01 and fw-07, action deny`.
fn named(senders: &[&Sender]) -> String {
    let mut by_field: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for s in senders {
        by_field.entry(&s.field).or_default().push(&s.value);
    }
    by_field
        .into_iter()
        .map(|(field, mut values)| {
            values.sort_unstable();
            let last = values.pop().unwrap_or_default();
            match values.is_empty() {
                true => format!("{field} {last}"),
                false => format!("{field} {} and {last}", values.join(", ")),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The senders of `group`'s `source` whose below-normal warning began at `since_ms` and has ended, from the fact
/// clock's history.
pub(crate) fn senders_back(store: &RegistryStore, group: &str, source: &str, since_ms: i64) -> Vec<Sender> {
    store
        .facts_started(Fact::SenderRowsBelow.name(), since_ms)
        .unwrap_or_else(|e| {
            tracing::warn!(name: "warned_unreadable", target: "status", error = %e, group, source, "could not read which senders came back, so a warning about them names none");
            Vec::new()
        })
        .iter()
        .filter_map(|subject| sender_of(subject))
        .filter(|(g, s, _)| g == group && s == source)
        .map(|(_, _, sender)| sender)
        .collect()
}

/// What the reading `judged` found: the source is outside its range, on `side`.
fn against(judged: &throughput::Judged, side: throughput::Outside) -> String {
    format!("{}normal, {}", off_by(judged, side), read(judged))
}

/// The rows `judged` read and its range.
fn read(judged: &throughput::Judged) -> String {
    format!(
        "{} rows in {} against {} to {} at this time of day",
        throughput::grouped(judged.rows),
        humanize_secs(judged.window.as_secs()),
        throughput::grouped(judged.band.low),
        throughput::grouped(judged.band.high),
    )
}

/// How far past its range's nearest edge a reading is, in percent of that edge, and which way, as the warning opens:
/// a count in the millions is hard to set against another by eye. The edge is never zero, so the percent is defined: a
/// reading is below a low edge only if that edge is above zero, and a width judges only where its usual window holds
/// rows, so the high edge is above zero too.
fn off_by(judged: &throughput::Judged, side: throughput::Outside) -> String {
    let (edge, word) = match side {
        throughput::Outside::Below => (judged.band.low, "below"),
        throughput::Outside::Above => (judged.band.high, "above"),
    };
    let percent = ((judged.rows - edge) / edge * 100.0).abs();
    // Any reading outside is past the edge, which "0%" would deny.
    let percent = if percent < 1.0 {
        "slightly".to_string()
    } else {
        format!("{percent:.0}%")
    };
    format!("{percent} {word} ")
}

/// When one warning about a source or destination held, for a chart to mark.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WarningSpan {
    pub(crate) condition: Condition,
    severity: Severity,
    pub(crate) started_millis: i64,
    /// `None` while it still holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ended_millis: Option<i64>,
    /// Why a below-normal warning began, where it kept why.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<throughput::Reason>,
}

/// The warnings a source's chart marks.
pub(crate) const SOURCE_SPANS: &[(Condition, Severity)] = &[
    (Condition::SourceBlocked, Severity::Failed),
    (Condition::SourceRefused, Severity::Failed),
    (Condition::SourceWaiting, Severity::Warning),
    (Condition::SourceUnreachable, Severity::Failed),
    (Condition::SourceRowsBelow, Severity::Warning),
    (Condition::SourceRowsAbove, Severity::Info),
];

/// The warnings a destination's chart marks.
const DESTINATION_SPANS: &[(Condition, Severity)] = &[
    (Condition::DestinationRefusing, Severity::Failed),
    (Condition::DestinationUnreachable, Severity::Failed),
];

/// Every below-normal warning about `group`'s `source`'s `sender` that held at any time since `since_ms`, oldest
/// first.
pub(crate) fn sender_spans(
    store: &RegistryStore,
    group: &str,
    source: &str,
    sender: &Sender,
    since_ms: i64,
) -> Result<Vec<WarningSpan>, crate::leader::store::StoreError> {
    Ok(store
        .fact_spans(
            &[Fact::SenderRowsBelow.name()],
            &sender_subject(group, source, sender),
            since_ms,
        )?
        .into_iter()
        .map(|span| WarningSpan {
            condition: Condition::SendersBelow,
            severity: Severity::Warning,
            started_millis: span.started_ms,
            ended_millis: span.ended_ms,
            reason: reason(&span),
        })
        .collect())
}

/// Why `span`'s warning began, as it kept it.
fn reason(span: &FactSpan) -> Option<throughput::Reason> {
    serde_json::from_str(span.reason.as_deref()?).ok()
}

/// Every warning about `group`'s source or destination `id` that held at any time since `since_ms`, oldest first.
pub(crate) fn spans(
    store: &RegistryStore,
    kind: SubjectKind,
    group: &str,
    id: &str,
    since_ms: i64,
) -> Result<Vec<WarningSpan>, crate::leader::store::StoreError> {
    let table = match kind {
        SubjectKind::Source => SOURCE_SPANS,
        SubjectKind::Destination => DESTINATION_SPANS,
        _ => return Ok(Vec::new()),
    };
    let entries: Vec<&str> = table.iter().map(|(condition, _)| condition.name()).collect();
    Ok(store
        .fact_spans(&entries, &scoped_subject(group, id), since_ms)?
        .into_iter()
        .filter_map(|span| {
            let (condition, severity) = table.iter().find(|(c, _)| c.name() == span.entry)?;
            Some(WarningSpan {
                condition: *condition,
                severity: *severity,
                started_millis: span.started_ms,
                ended_millis: span.ended_ms,
                reason: reason(&span),
            })
        })
        .collect())
}

/// Every (group, source, topic, partition) whose lag's [`LAG_TIER`] peaks have strictly risen through the
/// [`throughput::WINDOW`] that just closed (E6) -- a trend, which a single
/// heartbeat cannot show, so this reads the series rather than `snapshot`. `None` `store` (no durable registry behind
/// this leader; see [`crate::leader::registry::Registry::series`]) answers with nothing: there is no history yet to
/// judge a trend against.
///
/// Not a fact-clock entry: unlike `source_blocked`/`destination_refusing`, the series already carries real timestamps,
/// so `since_millis` is the window's first bucket rather than something a separate clock has to remember. A longer
/// climb is still dated from there: the source's chart shows how far back it goes.
fn lag_climbing(store: Option<&RegistryStore>, now_ms: i64) -> Vec<Warning> {
    let Some(store) = store else { return Vec::new() };
    let open = LAG_TIER.align(now_ms);
    let since = open - millis(throughput::WINDOW);
    let series = match store.peaks_since(SOURCE_LAG_METRIC, LAG_TIER.bucket_ms(), since) {
        Ok(series) => series,
        Err(e) => {
            tracing::warn!(
                name: "lag_series_unreadable", target: "status",
                error = %e,
                "could not read the lag series, so no lag warnings are derived this pass"
            );
            return Vec::new();
        }
    };

    let mut out: Vec<Warning> = Vec::new();
    // Counted over the pass rather than reported per subject: an unparseable key is a shape this reader does not
    // know, and the store holds every other key of that shape too.
    let (mut unreadable, mut incomplete) = (0usize, 0usize);
    // A count says how much; one key says what shape, which is the difference between a format this reader has
    // not learned and a row that is corrupt.
    let (mut unreadable_key, mut incomplete_key) = (None, None);
    // Lag is drained at the rate of what it counts: a queue's messages, which it counts as finished, else records,
    // which are rows read.
    let read = per_source(store, super::ROWS_IN_METRIC, since);
    let finished = per_source(store, MESSAGES_FINISHED, since);
    // Rows read are counted per source, lag per partition, so a partition's share of the reading is taken as even.
    let mut partitions: HashMap<(String, String), usize> = HashMap::new();
    for labels in series.iter().filter_map(|(key, _)| subject_labels(key)) {
        if let (Some(group), Some(source)) = (label(&labels, "group"), label(&labels, "source")) {
            *partitions.entry((group.to_string(), source.to_string())).or_default() += 1;
        }
    }
    for (subject_key, mut points) in series {
        // The open bucket's peak is only the highest so far, which would read as a dip.
        points.retain(|(bucket, _)| *bucket < open);
        if points
            .last()
            .is_none_or(|(bucket, _)| *bucket != open - LAG_TIER.bucket_ms())
        {
            continue; // not reporting now
        }
        let (run_len, since_millis) = trailing_climb(&points);
        if run_len < LAG_CLIMB_PEAKS {
            continue; // rose, but not for long enough in a row
        }
        let Some(labels) = subject_labels(&subject_key) else {
            unreadable += 1;
            unreadable_key.get_or_insert_with(|| subject_key.clone());
            continue;
        };
        // `registry::subject_key` folds the reporting group into every key it builds, and no release has stored a
        // row without it, so it is required rather than merely preferred.
        let (Some(group), Some(source_id), Some(topic), Some(partition)) = (
            label(&labels, "group"),
            label(&labels, "source"),
            label(&labels, "topic"),
            label(&labels, "partition"),
        ) else {
            incomplete += 1;
            incomplete_key.get_or_insert_with(|| subject_key.clone());
            continue;
        };
        let first_lag = points[points.len() - run_len].1 as i64;
        let last_lag = points[points.len() - 1].1 as i64;
        let key = (group.to_string(), source_id.to_string());
        let span_ms = points[points.len() - 1].0 + LAG_TIER.bucket_ms() - since_millis;
        let queue = finished.contains_key(&key);
        let drained = (if queue { &finished } else { &read })
            .get(&key)
            .map_or(0.0, |buckets| {
                buckets
                    .iter()
                    .filter(|(at, _)| (since_millis..open).contains(at))
                    .map(|(_, n)| n)
                    .sum()
            });
        let per_second = drained / (span_ms as f64 / 1000.0) / partitions.get(&key).copied().unwrap_or(1) as f64;
        // Nothing read while lag climbs is a reader that has stopped, as far behind as it gets.
        let behind = if per_second > 0.0 {
            last_lag as f64 / per_second
        } else {
            f64::INFINITY
        };
        if behind < LAG_WARN_BEHIND.as_secs_f64() {
            continue; // climbing, but by less than a minute of what this source reads
        }
        out.push(Warning::new(Condition::LagClimbing, SubjectKind::Source, source_id.to_string(), Some(group.to_string()), Severity::Warning, Some(since_millis), format!(
                "source {source_id}{} in worker group {group:?} has lag climbing, {first_lag} to {last_lag} over the last \
                 {}, {}; add workers if every worker reads this source, or reduce what is written to it",
                if queue {
                    String::new()
                } else {
                    format!(" partition {partition} of topic {topic}")
                },
                humanize_secs((span_ms / 1000) as u64),
                if behind.is_finite() {
                    format!("about {} behind", humanize_secs(behind as u64))
                } else {
                    format!("with nothing {} meanwhile", if queue { "finished" } else { "read" })
                }
            )));
    }
    if unreadable > 0 {
        tracing::warn!(
            name: "lag_subjects_unreadable", target: "status",
            subjects = unreadable,
            exemplar = unreadable_key.as_deref(),
            "lag series subjects were dropped because their keys could not be parsed"
        );
    }
    if incomplete > 0 {
        tracing::warn!(
            name: "lag_subjects_incomplete", target: "status",
            subjects = incomplete,
            exemplar = incomplete_key.as_deref(),
            "lag series subjects were dropped for naming no group, source, topic or partition"
        );
    }
    out
}

/// A log line whose warning repeats a catalog warning: its latest detail is told on that warning, and it raises
/// no warning of its own, so one fault reads as one warning.
struct Fold {
    /// The line's class and type.
    line: (&'static str, &'static str),
    condition: Condition,
    /// The field that says what went wrong. A row without it is told by its sentence.
    detail: &'static str,
    /// Whether the catalog warning's subject is the row's `subject` field or the worker that logged it.
    by: FoldBy,
}

enum FoldBy {
    /// A source or destination, by its author's name in the row's field of this name, within the group the row was
    /// delivered under.
    Field(&'static str),
    Worker,
}

const FOLDS: &[Fold] = &[
    Fold {
        line: ("destinations", "stalled"),
        condition: Condition::DestinationUnreachable,
        detail: "error",
        by: FoldBy::Field("destination"),
    },
    Fold {
        line: ("deploy", "commit_refused"),
        condition: Condition::WorkerNotDeployingItsTarget,
        detail: "error",
        by: FoldBy::Worker,
    },
];

/// Log lines, by class and type, whose warning a catalog warning already gives in full, reason and all, read off
/// the heartbeat. They raise nothing of their own and tell nothing on it.
const REPEATED: &[(&str, &str)] = &[
    ("pipelines", "source_blocked"),
    ("pipelines", "source_error"),
    ("pipelines", "rows_rejected"),
    ("sources", "receiver_not_bound"),
];

/// One worker's latest row of one class and type, its fields read out of their JSON.
struct Logged {
    row: LoggedType,
    fields: Vec<(String, String)>,
}

impl Logged {
    /// Whether this row is the line `class` and `kind` name.
    fn is(&self, (class, kind): (&str, &str)) -> bool {
        self.row.class.as_deref() == Some(class) && self.row.r#type == kind
    }

    fn field(&self, key: &str) -> Option<&str> {
        self.fields.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }
}

/// Every worker's latest row at `warn` or `error` per class and type in the last [`WORKER_LOG_WINDOW`], read once for
/// [`worker_logged_warnings`] and [`fold_logged_details`] both. A revoked worker's logs never speak for it, the same
/// exclusion `worker_silent` and `enrolled_never_heartbeating` apply.
fn recent_logs(store: Option<&RegistryStore>, credentials: &[WorkerCredentialRecord], now_ms: i64) -> Vec<Logged> {
    let Some(store) = store else { return Vec::new() };
    let revoked: HashSet<&str> = credentials
        .iter()
        .filter(|c| c.revoked)
        .map(|c| c.worker_id.as_str())
        .collect();

    let levels = ["warn".to_string(), "error".to_string()];
    // One query, not a page walk: no cap to pick means no cap to pick wrong -- whatever the table holds, past
    // `LOGS_KEPT` or not, this reads the window once and groups as it goes.
    let rows = match store.latest_log_by_type(&levels, now_ms - millis(WORKER_LOG_WINDOW), now_ms) {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!(
                name: "logs_unreadable", target: "status",
                error = %e,
                "could not read recent logs, so no worker-logged-warnings warnings are derived this pass"
            );
            return Vec::new();
        }
    };
    rows.into_iter()
        .filter(|row| !revoked.contains(row.worker_id.as_str()))
        .map(|row| {
            let fields = serde_json::from_str::<Vec<(String, crate::heartbeat::FieldValueDto)>>(&row.fields_json)
                .unwrap_or_default()
                .into_iter()
                .map(|(key, value)| (key, crate::logs::render_value(&value.into())))
                .collect();
            Logged { row, fields }
        })
        // A line that is an issue's own history (`Registry::observe_facts`) is that issue, not a second one.
        .filter(|logged| logged.field("issue").is_none())
        .collect()
}

/// A worker that has logged at `warn` or `error` one class and type of line in the last [`WORKER_LOG_WINDOW`] --
/// not broken,
/// but worth a look, so [`Severity::Warning`] rather than `Failed`, an error as much as a warning: what a log line
/// says is worth reading, and the faults that stop work have catalog entries of their own. Reads the log store
/// rather than `snapshot`: a heartbeat carries a thread's current metrics, not whether its runtime has logged
/// anything.
///
/// One warning per worker, class and type, carrying that line's latest sentence: several rows of one line are one
/// thing to read, and two lines are two. A line in [`FOLDS`] or [`REPEATED`] raises none -- its catalog warning
/// says it already. Not a fact-clock entry, for the reason [`lag_climbing`]'s doc comment gives -- a stored log
/// already carries its own timestamp, so `since_millis` is the earliest row of that line in the window, and the
/// warning clears a window after the latest.
fn worker_logged_warnings(logged: &[Logged]) -> Vec<Warning> {
    // `logged` is per subject as well; a line's warning is its latest row about any subject, since its earliest.
    let mut by_line: BTreeMap<(&str, Option<&str>, &str), (&Logged, i64)> = BTreeMap::new();
    for l in logged
        .iter()
        .filter(|l| !FOLDS.iter().any(|f| l.is(f.line)) && !REPEATED.iter().any(|&line| l.is(line)))
    {
        by_line
            .entry((l.row.worker_id.as_str(), l.row.class.as_deref(), l.row.r#type.as_str()))
            .and_modify(|(latest, first)| {
                *first = (*first).min(l.row.first_ms);
                if l.row.at_ms > latest.row.at_ms {
                    *latest = l;
                }
            })
            .or_insert((l, l.row.first_ms));
    }
    by_line
        .into_values()
        .map(|(l, first_ms)| {
            let row = &l.row;
            let what = if row.level == "error" { "an error" } else { "a warning" };
            let fields = crate::logs::render_fields(l.fields.iter().map(|(k, v)| (k.as_str(), v.clone())));
            Warning {
                class: row.class.clone(),
                r#type: Some(row.r#type.clone()),
                ..Warning::new(
                    Condition::WorkerLoggedWarnings,
                    SubjectKind::Worker,
                    row.worker_id.clone(),
                    row.group_id.clone(),
                    Severity::Warning,
                    Some(first_ms),
                    format!(
                        "worker {} logged {what} ({}): {}{fields}",
                        row.worker_id,
                        row.class
                            .iter()
                            .chain([&row.r#type])
                            .map(String::as_str)
                            .collect::<Vec<_>>()
                            .join(", "),
                        row.message
                    ),
                )
            }
        })
        .collect()
}

/// Tell each catalog warning a [`FOLDS`] line repeats the latest detail any worker logged there about its subject.
/// Severity, spread and start time stay the catalog's: the log adds the words, not the judgement.
fn fold_logged_details(out: &mut [Warning], logged: &[Logged]) {
    for warning in out.iter_mut() {
        let Some(fold) = FOLDS.iter().find(|f| f.condition == warning.condition) else {
            continue;
        };
        let latest = logged
            .iter()
            .filter(|l| l.is(fold.line))
            .filter(|l| match fold.by {
                FoldBy::Field(field) => {
                    l.row.group_id == warning.group && l.field(field) == Some(warning.subject_id.as_str())
                }
                FoldBy::Worker => l.row.worker_id == warning.subject_id,
            })
            .max_by_key(|l| l.row.at_ms);
        if let Some(l) = latest {
            let detail = l.field(fold.detail).unwrap_or(&l.row.message);
            warning.message = format!(
                "{}. Last reported by worker {}: {detail}",
                warning.message, l.row.worker_id
            );
        }
    }
}

/// A worker whose supervisor has found a commit it is not running. Every deployment passes through this state for
/// as long as it takes to start, so what raises it is staying there: a heartbeat proves the supervisor is healthy
/// and says nothing at all about whether the deployment it is trying to make ever happened.
///
/// This is what tells a worker that refused a commit from one that is simply up to date. Before a worker said what
/// it was looking for, the two read identically.
/// One worker's side of the mismatch, read from its freshest row.
struct BehindTarget<'a> {
    desired: &'a str,
    /// What it is running instead, which is nothing at all for a worker whose first deployment never ran.
    running: Option<&'a str>,
    failure: Option<&'a str>,
    group: &'a str,
}

fn worker_not_deploying_its_target(
    snapshot: &[ThreadHealth],
    starts: &HashMap<FactKey, i64>,
    now_ms: i64,
) -> Vec<Warning> {
    // The group comes from the same row the rest of this does. A worker keeps its rows for every thread id it has
    // ever reported, so one that restarted into another group still has rows naming the old one, and reading the
    // group from all of them would file the failure under whichever the snapshot happened to hold last.
    let behind: BTreeMap<&str, BehindTarget<'_>> = freshest_per_worker(snapshot)
        .into_iter()
        .filter(|(_, t)| t.stopped_at_millis.is_none())
        .filter_map(|(worker_id, t)| {
            let supervising = t.supervising.as_ref()?;
            let desired = supervising.desired_commit.as_deref()?;
            not_running_as_found(t.commit.as_deref(), desired, supervising.failure.as_deref()).then_some((
                worker_id,
                BehindTarget {
                    desired,
                    running: t.commit.as_deref(),
                    failure: supervising.failure.as_deref(),
                    group: t.report.group_id.as_str(),
                },
            ))
        })
        .collect();

    behind
        .into_iter()
        .filter_map(|(worker_id, behind)| {
            let BehindTarget {
                desired,
                running,
                failure,
                group,
            } = behind;
            // A deployment takes as long as its connectors do, and a worker gives a runtime three minutes to say
            // it has started. Judged against a few heartbeats, most slow-but-fine deployments would read as failed
            // for the whole of their startup; this is that budget with room to spare.
            let since = starts.get(&not_deploying_key(worker_id, desired)).copied();
            if since.is_none_or(|start| now_ms - start < NOT_DEPLOYING_AFTER_MS) {
                return None;
            }
            Some(Warning::new(Condition::WorkerNotDeployingItsTarget, SubjectKind::Worker, worker_id.to_string(), Some(group.to_string()), Severity::Failed, since,
// A worker whose first deployment never ran has nothing to fall back to, so what reassures an
// operator about every other failure here -- that the old bundle is still processing -- is the
// opposite of true for this one.
match (failure, running) {
                    (Some(why), Some(running)) if running == desired => {
                        format!(
                            "worker {worker_id} could not restart {desired} with the certificates it holds now: {why}. It keeps \
                             running {desired} unchanged"
                        )
                    }
                    (Some(why), Some(_)) => {
                        format!("worker {worker_id} has not deployed {desired}: {why}. It is still running what it had")
                    }
                    (Some(why), None) => {
                        format!("worker {worker_id} has not deployed {desired}: {why}. It is not processing")
                    }
                    (None, _) => format!("worker {worker_id} has found {desired} and is not running it; read its logs"),
                }))
        })
        .collect()
}

/// How long a worker may be behind the commit it found before that is a warning. Longer than the startup budget a
/// worker gives a runtime, so a deployment that is merely slow is never reported as one that failed.
const NOT_DEPLOYING_AFTER_MS: i64 = 5 * 60 * 1000;

/// The fleet's part of the fixed catalog (design doc, Control plane), read fresh from `snapshot` and `credentials` on
/// every call. `starts` is the fact clock's answer (`Registry::observe_facts`) for [`not_deploying_facts`]; a warning
/// the clock dates is dated afterwards ([`date_by_clock`]). `series_store` is the durable registry's series half
/// (`crate::leader::registry::Registry::series`), and `deployed` is every group the deployed commit holds a subtree
/// for, with what it runs there (`crate::leader::git::ContentId::key`).
pub(crate) fn derive(
    snapshot: &[ThreadHealth],
    credentials: &[WorkerCredentialRecord],
    starts: &HashMap<FactKey, i64>,
    now_ms: i64,
    heartbeat_interval: Duration,
    series_store: Option<&RegistryStore>,
    deployed: &HashMap<String, String>,
) -> Vec<Warning> {
    let deployed_groups: HashSet<String> = deployed.keys().cloned().collect();
    let mut out = worker_silent(snapshot, credentials, now_ms, heartbeat_interval);
    out.extend(enrolled_never_heartbeating(snapshot, credentials));
    out.extend(source_blocked(snapshot, stale_after_ms(heartbeat_interval)));
    out.extend(source_errors(snapshot, stale_after_ms(heartbeat_interval)));
    out.extend(destination_refusing(snapshot, now_ms, heartbeat_interval));
    out.extend(destination_unreachable(snapshot, heartbeat_interval));
    out.extend(lag_climbing(series_store, now_ms));
    out.extend(destinations_memory_bound(series_store, now_ms));
    let logged = recent_logs(series_store, credentials, now_ms);
    out.extend(worker_logged_warnings(&logged));
    out.extend(group_not_deployed(snapshot, &deployed_groups));
    out.extend(worker_not_deploying_its_target(snapshot, starts, now_ms));
    out.extend(workers_on_another_build(
        snapshot,
        crate::version::commit(),
        crate::version::RELEASE,
    ));
    out.extend(workers_on_another_release(
        snapshot,
        crate::version::commit(),
        crate::version::RELEASE,
    ));
    out.extend(workers_memory_high(snapshot, heartbeat_interval));
    out.extend(workers_cpu_high(series_store, now_ms));
    out.extend(authority_expiring(snapshot, credentials, now_ms));
    out.extend(streams_unrouted(series_store, now_ms, deployed));
    fold_logged_details(&mut out, &logged);
    out
}

/// Returns the key that places `warning` in the catalog: its condition in the catalog's order, then its group, then its
/// subject. A warning with no group sorts first.
pub(crate) fn order(warning: &Warning) -> (Condition, &str, &str) {
    (
        warning.condition,
        warning.group.as_deref().unwrap_or(""),
        warning.subject_id.as_str(),
    )
}

/// The fleet held behind `main`'s head by a rollback. Raised for as long as the hold lasts, because a fleet that does
/// not take what is deployed after it looks, to anyone who did not do the rollback, like a deploy that failed.
pub(crate) fn deploy_held(held: &crate::leader::git::Hold) -> Warning {
    let short = super::git::short;
    Warning::new(
        Condition::DeployHeld,
        SubjectKind::Leader,
        held.commit.clone(),
        None,
        Severity::Warning,
        Some(held.since * 1000),
        format!(
            "the fleet is held at {}, deployed there by {}, and does not run the {} commit{} on main since, up to {}. \
             Release it on the History page to deploy main's head",
            short(&held.commit),
            held.by.display_name,
            held.behind,
            if held.behind == 1 { "" } else { "s" },
            short(&held.head),
        ),
    )
}

/// The fleet does not run the head of the remote the leader follows, and why. Raised until a sync succeeds: a remote
/// commit the fleet does not run is one a person merged on the host and expects to be running.
pub(crate) fn remote_not_followed(failure: &crate::leader::remote::Failure) -> Warning {
    Warning::new(
        Condition::RemoteNotFollowed,
        SubjectKind::Leader,
        failure.commit.clone().unwrap_or_default(),
        None,
        Severity::Warning,
        Some(failure.since),
        format!("{}. The fleet keeps running what it runs", failure.message),
    )
}

/// An alert channel that did not take the last send, and why. Raised until one is taken: until then, whoever the
/// channel reaches is not told of what it takes.
pub(crate) fn alert_channel_failing(channel: &str, failing: &crate::leader::alerts::Failing) -> Warning {
    Warning::new(
        Condition::AlertChannelFailing,
        SubjectKind::Leader,
        channel.to_string(),
        None,
        Severity::Warning,
        Some(failing.since),
        format!(
            "The alert channel {channel} did not take what was sent: {}. Smeltr sends it again every minute",
            failing.message
        ),
    )
}

/// A published release newer than this leader's own (`leader::updates`). Info: running an older release is no fault.
pub(crate) fn newer_release(newer: &crate::leader::updates::Newer, own: &str) -> Warning {
    Warning::new(
        Condition::NewerRelease,
        SubjectKind::Leader,
        "leader".to_string(),
        None,
        Severity::Info,
        Some(newer.since),
        format!("smeltr {} is out, and this leader runs {own}", newer.release),
    )
}

/// A certificate this leader issued: its name, how it is issued, and its newest chain described.
pub(crate) type IssuedChain = (String, crate::leader::store::Issued, Vec<crate::leader::tls::Described>);

/// Why a certificate this leader issued is due for its next version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Due {
    /// Two thirds of the way through its newest version's life, as an ordered one is, since the time it holds.
    Aged(i64),
    /// Ending at a root other than the one the leader signs under, which a rotation's cutover leaves it doing.
    OtherRoot,
    /// Its newest chain cannot be read, so nothing says it is not due.
    Unreadable,
}

/// Whether the certificate whose newest chain is `chain`, described, is due for its next version under `signing`.
pub(crate) fn issued_due(chain: &[crate::leader::tls::Described], signing: &str, now_ms: i64) -> Option<Due> {
    let (Some(leaf), Some(root)) = (chain.first(), chain.last()) else {
        return Some(Due::Unreadable);
    };
    let renew_after = leaf.not_before_millis + (leaf.not_after_millis - leaf.not_before_millis) * 2 / 3;
    if root.fingerprint != signing {
        Some(Due::OtherRoot)
    } else if now_ms >= renew_after {
        Some(Due::Aged(renew_after))
    } else {
        None
    }
}

/// How long a certificate may stay due before it is a warning. The leader looks for one due every hour, so a day is
/// a renewal that failed, not one that has yet to run.
const RENEWAL_GRACE_MILLIS: i64 = 24 * 60 * 60 * 1000;

/// The certificates this leader issued that it should have renewed and has not, by name and newest chain described.
/// Only the aged ones: after a cutover every one is due at once and is renewed within the hour, and a failure there
/// is in the log, as one here is.
pub(crate) fn issued_certificates_not_renewed(issued: &[IssuedChain], signing: &str, now_ms: i64) -> Vec<Warning> {
    let mut out = Vec::new();
    for (name, _, chain) in issued {
        let Some(Due::Aged(since)) = issued_due(chain, signing, now_ms) else {
            continue;
        };
        if now_ms < since + RENEWAL_GRACE_MILLIS {
            continue;
        }
        let remaining = chain[0].not_after_millis - now_ms;
        let when = expiry(remaining);
        out.push(Warning::new(
            Condition::IssuedCertificateNotRenewed,
            SubjectKind::Certificate,
            name.clone(),
            None,
            if remaining <= 0 {
                Severity::Failed
            } else {
                Severity::Warning
            },
            Some(since),
            format!(
                "{when}, and this leader has not renewed it. The leader's log says why: Status → Logs \
                 (leader.certificate_renewal_failed)"
            ),
        ));
    }
    out
}

/// A key of the key account called `account` running out: said in the last part of its life ([`notice_millis`]), and
/// as a failure once it has expired, until it is revoked.
fn api_key_expiring(account: &str, key: &ApiKeyRecord, now_ms: i64) -> Option<Warning> {
    let expires_at = key.expires_at?;
    let notice = notice_millis(key.created_at, expires_at);
    let remaining = expires_at - now_ms;
    if remaining > notice {
        return None;
    }
    let when = expiry(remaining);
    let name = match key.label.as_str() {
        "" => "a key".to_string(),
        label => format!("key {label:?}"),
    };
    let message = format!(
        "{name} of account {account:?} {when}. In Admin → Accounts, create a new key, switch the script to it, then revoke the old one"
    );
    Some(Warning {
        subject_name: Some(account.to_string()),
        ..Warning::new(
            Condition::ApiKeyExpiring,
            SubjectKind::ApiKey,
            key.id.clone(),
            None,
            if remaining <= 0 {
                Severity::Failed
            } else {
                Severity::Warning
            },
            Some(expires_at - notice),
            message,
        )
    })
}

/// What the key's failure is about, as the Issues page names it.
const KEY_SUBJECT: &str = "secrets encryption key";

/// The facts the secrets encryption key's warnings start from, so each says how long it has held.
pub(crate) fn encryption_key_facts(standing: &KeyStanding, channels: &[Channel]) -> HashSet<FactKey> {
    if standing.broken() {
        return HashSet::from([FactKey::new(Condition::SecretsKeyUnusable, KEY_SUBJECT)]);
    }
    standing
        .unopenable
        .iter()
        .map(|u| FactKey::new(Condition::SecretNeedsValue, unopenable_id(u, channels)))
        .collect()
}

/// A key that is missing or wrong, as one failure: nothing sealed can be stored or changed until it is fixed. Once
/// it holds again, each value it cannot open is a warning of its own, which clears when that value is entered again.
/// A warning rather than a failure, because a running worker still holds what it was given.
/// `issued` names the certificates this leader issued, which are renewed rather than replaced.
pub(crate) fn encryption_key_warnings(
    standing: &KeyStanding,
    channels: &[Channel],
    kept: &std::collections::BTreeMap<String, crate::leader::store::Kept>,
    starts: &HashMap<FactKey, i64>,
) -> Vec<Warning> {
    let leader = |condition: Condition, subject_id: String, severity, message| {
        let since = starts.get(&FactKey::new(condition, subject_id.clone())).copied();
        Warning::new(
            condition,
            SubjectKind::Leader,
            subject_id,
            None,
            severity,
            since,
            message,
        )
    };
    if let Some(problem) = standing.problem() {
        return vec![leader(
            Condition::SecretsKeyUnusable,
            KEY_SUBJECT.to_string(),
            Severity::Failed,
            problem,
        )];
    }
    standing
        .unopenable
        .iter()
        .map(|u| {
            let (subject_kind, message) = match u {
                Unopenable::Secret(_) => (
                    SubjectKind::Secret,
                    "encrypted with a key this leader no longer has. Store a new version".to_string(),
                ),
                Unopenable::Certificate(name) => (
                    SubjectKind::Certificate,
                    match kept.get(name) {
                        Some(crate::leader::store::Kept::Issued(_)) => {
                            "encrypted with a key this leader no longer has. The leader issues a new version within \
                             the hour, and workers take it on their next heartbeat"
                                .to_string()
                        }
                        Some(crate::leader::store::Kept::Acme) => format!(
                            "encrypted with a key this leader no longer has. Order it again in {LEADER_CERTIFICATE_TAB}"
                        ),
                        None => {
                            format!("encrypted with a key this leader no longer has. Replace it in {CERTIFICATE_LIST}")
                        }
                    },
                ),
                Unopenable::Setting(key) => (
                    SubjectKind::Leader,
                    format!(
                        "encrypted with a key this leader no longer has. Enter it again under {}",
                        sealed_setting_place(key, channels).1
                    ),
                ),
            };
            Warning {
                subject_kind,
                ..leader(
                    Condition::SecretNeedsValue,
                    unopenable_id(u, channels),
                    Severity::Warning,
                    message,
                )
            }
        })
        .collect()
}

fn unopenable_id(u: &Unopenable, channels: &[Channel]) -> String {
    match u {
        Unopenable::Secret(name) | Unopenable::Certificate(name) => name.clone(),
        Unopenable::Setting(key) => sealed_setting_place(key, channels).0.into_owned(),
    }
}

/// What a sealed leader setting is called, and where it is entered.
/// `channels` are the alert channels, whose secrets are named for them.
pub(crate) fn sealed_setting_place<'a>(key: &'a str, channels: &[Channel]) -> (Cow<'a, str>, &'static str) {
    let (name, place) = match key {
        crate::leader::remote::TOKEN_KEY => ("Git remote token", "System, Git remote"),
        crate::leader::oidc::CLIENT_SECRET_KEY => ("Single sign-on client secret", "Accounts, Single sign-on"),
        crate::leader::model::API_KEY_KEY => ("AI agents API key", "System, AI agents"),
        crate::leader::acme::EAB_HMAC_KEY => ("ACME EAB HMAC key", "System, Certificates"),
        crate::leader::acme::CLOUDFLARE_TOKEN_KEY => ("Cloudflare API token", "System, Certificates"),
        alerts::MAIL_PASSWORD_KEY => ("Mail server password", "System, Alerts"),
        other => {
            let channel = channels.iter().find(|c| alerts::secret_key(&c.id) == other);
            return match channel.and_then(alerts::secret_label) {
                Some(label) => (Cow::Owned(label), "System, Alerts"),
                None => (Cow::Borrowed(other), "System"),
            };
        }
    };
    (Cow::Borrowed(name), place)
}

/// What is wrong with the deployed commit, as warnings: [`derive`]'s catalog takes these beside its own.
pub(crate) fn deploy_checked(checks: &Findings, starts: &HashMap<FactKey, i64>) -> Vec<Warning> {
    let mut out = deploy_does_not_load(checks, starts);
    out.extend(deploy_fails_tests(checks, starts));
    out.extend(deploy_breaks_schemas(checks, starts));
    out
}

/// The schema findings at the deployed commit, one warning per pipeline of a group. A finding refuses nothing: the
/// rows flow as they are, and whoever reads them by the schema meets what does not fit.
fn deploy_breaks_schemas(checks: &Findings, starts: &HashMap<FactKey, i64>) -> Vec<Warning> {
    let short = super::git::short(&checks.commit);
    let mut by_pipeline: BTreeMap<(&str, &str), Vec<&str>> = BTreeMap::new();
    for (group, f) in &checks.schemas {
        by_pipeline.entry((group, &f.pipeline)).or_default().push(&f.message);
    }
    by_pipeline
        .into_iter()
        .map(|((group, pipeline), each)| {
            Warning::new(
                Condition::DeployBreaksSchemas,
                SubjectKind::Pipeline,
                pipeline.to_string(),
                Some(group.to_string()),
                Severity::Warning,
                starts.get(&breaks_schemas_key(group, pipeline)).copied(),
                format!(
                    "{} at the deployed commit {short}: {}",
                    if each.len() == 1 {
                        "a schema finding".to_string()
                    } else {
                        format!("{} schema findings", each.len())
                    },
                    each.join(" "),
                ),
            )
        })
        .collect()
}

/// A group the deployed commit holds that does not load. Its workers refuse it and keep running what they had, and a
/// worker that starts now runs nothing, so it is a failure however many workers are up to say so.
fn deploy_does_not_load(checks: &Findings, starts: &HashMap<FactKey, i64>) -> Vec<Warning> {
    let short = super::git::short(&checks.commit);
    checks
        .not_loading
        .iter()
        .map(|n| Warning::new(Condition::DeployDoesNotLoad, SubjectKind::Group, n.group.clone(), Some(n.group.clone()), Severity::Failed, starts.get(&does_not_load_key(&n.group)).copied(), format!(
                "worker group {:?} does not load at the deployed commit {short}: {}. Running workers keep their old config, \
                 but a restarted worker stops processing. Deploy a fix, or roll back on the History page",
                n.group, n.why
            )))
        .collect()
}

/// Production no longer matching what a Parser step declares (design doc, Deferred: drift is the leader's to
/// propose), one warning per pipeline of a group and per kind: a declared field whose values failed to coerce within
/// the drift window, and one that its step has read rows for a whole drift window without ([`DRIFT_WINDOW`]). A field
/// is summed over every source and route of the group that ran its step, so it is gone only once none of them carries
/// it.
fn declared_fields_drifted(store: Option<&RegistryStore>, pipelines: &PipelineNames, now_ms: i64) -> Vec<Warning> {
    let Some(store) = store else { return Vec::new() };
    let fields = match store.declared_fields(now_ms) {
        Ok(fields) => fields,
        Err(e) => {
            tracing::warn!(
                name: "declared_fields_unreadable", target: "status",
                error = %e,
                "could not read the declared fields production saw, so no drift warnings are derived this pass"
            );
            return Vec::new();
        }
    };
    // Failing first, then gone; within each, by group and pipeline: the fields each names, and since when.
    let mut drifted: BTreeMap<(bool, &str, &str), (Vec<String>, i64)> = BTreeMap::new();
    for f in &fields {
        for (gone, since) in [(false, f.failing_since_ms), (true, f.gone_since_ms)] {
            let Some(since) = since else { continue };
            let (named, earliest) = drifted
                .entry((gone, &f.group_id, &f.pipeline))
                .or_insert_with(|| (Vec::new(), since));
            named.push(format!("{} in step {}", f.field, f.step));
            *earliest = since.min(*earliest);
        }
    }
    drifted
        .into_iter()
        .map(|((gone, group, pipeline), (named, since))| {
            let named = named.join(", ");
            let name = pipelines.find(Some(group), pipeline).map_or(pipeline, |(_, name)| name);
            Warning::new(
                if gone {
                    Condition::DeclaredFieldGone
                } else {
                    Condition::DeclaredFieldFailing
                },
                SubjectKind::Pipeline,
                pipeline.to_string(),
                Some(group.to_string()),
                Severity::Warning,
                Some(since),
                if gone {
                    format!(
                        "pipeline {name} in worker group {group:?}: No records contained the following fields in the \
                         last hour: {named}. Check whether the incoming field names have changed."
                    )
                } else {
                    format!(
                        "pipeline {name} in worker group {group:?}: In the last hour, Smeltr couldn't convert some \
                         values to the declared types for these fields: {named}. Compare the incoming values with the \
                         types declared in the step."
                    )
                },
            )
        })
        .collect()
}

/// Rows a source received that no route took, within the drift window, while its group ran what `deployed_configs`
/// says it is deployed at: one warning per source of a group, naming the streams they came under. It clears once a
/// window passes with none, which is how a route that takes them shows, however its condition is written, and at
/// once when its group is deployed at anything else.
fn streams_unrouted(
    store: Option<&RegistryStore>,
    now_ms: i64,
    deployed_configs: &HashMap<String, String>,
) -> Vec<Warning> {
    let Some(store) = store else { return Vec::new() };
    let deployed = |group: &str| deployed_configs.get(group).cloned();
    let sources = match store.unrouted_since(now_ms - millis(DRIFT_WINDOW), deployed) {
        Ok(sources) => sources,
        Err(e) => {
            tracing::warn!(
                name: "streams_unreadable", target: "status",
                error = %e,
                "could not read the streams production saw, so no unrouted-stream warnings are derived this pass"
            );
            return Vec::new();
        }
    };
    sources
        .into_iter()
        .map(|s| {
            Warning::new(
                Condition::StreamUnrouted,
                SubjectKind::Source,
                s.source.clone(),
                Some(s.group_id.clone()),
                Severity::Warning,
                s.since_ms,
                format!(
                    "source {} in worker group {:?}: no route took {} in the last hour.",
                    s.source,
                    s.group_id,
                    untaken(&s.keys)
                ),
            )
        })
        .collect()
}

/// What a `StreamUnrouted` warning says no route took: its named streams, and the rows filed under none.
fn untaken(keys: &[String]) -> String {
    let named: Vec<&str> = keys.iter().filter(|k| !k.is_empty()).map(String::as_str).collect();
    let unnamed = named.len() < keys.len() || keys.is_empty();
    let streams = match named.len() {
        0 => None,
        1 => Some(format!("stream {}", named[0])),
        _ => Some(format!("streams {}", named.join(", "))),
    };
    match (streams, unnamed) {
        (Some(s), false) => s,
        (Some(s), true) => format!("{s} and rows under no stream"),
        (None, _) => "its rows".to_string(),
    }
}

/// The tests that fail at the deployed commit, one warning per subject: the pipeline they run, so the map shows it
/// there, or for an end-to-end test, which names no pipeline, its group. A test in `shared/` belongs to no one group.
fn deploy_fails_tests(checks: &Findings, starts: &HashMap<FactKey, i64>) -> Vec<Warning> {
    let short = super::git::short(&checks.tests_at);
    // While a deploy's own tests run, what is shown is what the commit before it found.
    let tested = if checks.tests_pending() {
        format!("{short}, the last deployed commit tested")
    } else {
        format!("the deployed commit {short}")
    };
    // By scope, then pipeline: `None` is an end-to-end test, about its group.
    let mut by_subject: std::collections::BTreeMap<(&str, Option<&str>), Vec<&FailingTest>> = Default::default();
    for t in &checks.failing {
        by_subject.entry((&t.scope, t.pipeline.as_deref())).or_default().push(t);
    }
    by_subject
        .into_iter()
        .map(|((scope, pipeline), tests)| {
            let (subject_kind, subject_id) = match pipeline {
                Some(pipeline) => (SubjectKind::Pipeline, pipeline.to_string()),
                None => (SubjectKind::Group, scope.to_string()),
            };
            let each: Vec<String> = tests.iter().map(|t| format!("{:?}: {}", t.name, t.why)).collect();
            Warning::new(
                Condition::DeployFailsTests,
                subject_kind,
                subject_id,
                (scope != SHARED_DIR).then(|| scope.to_string()),
                Severity::Warning,
                tests
                    .iter()
                    .filter_map(|t| starts.get(&fails_tests_key(&t.scope, &t.id)).copied())
                    .min(),
                format!(
                    "{} at {}: {}. Fix what it tests, or lock it again if the new output is \
                     right",
                    if tests.len() == 1 {
                        "a test fails".to_string()
                    } else {
                        format!("{} tests fail", tests.len())
                    },
                    tested,
                    each.join("; "),
                ),
            )
        })
        .collect()
}

/// The fixed catalog (design doc, Control plane) without its info entries: what every view that judges health reads,
/// so none of them can count a fact that asks nothing as trouble. [`catalog`] is the whole of it.
pub async fn warnings_snapshot(state: &AppState) -> Result<Vec<Warning>, StoreError> {
    let mut out = catalog(state).await?;
    out.retain(|w| w.severity != Severity::Info);
    Ok(out)
}

/// What `GET /api/warnings?info=true`, `GET /api/metrics` and the alert channels are given: the fixed catalog (design
/// doc, Control plane), info entries and all, derived fresh from the registry and the worker roster on every call --
/// there is no warning table, so this is the only place the answer lives.
pub(crate) async fn catalog(state: &AppState) -> Result<Vec<Warning>, StoreError> {
    let now_ms = now_millis();
    let heartbeat_interval = crate::startup_config::leader_heartbeat_interval();
    let snapshot = state.registry.snapshot();
    let data_dir = state.data_dir.clone();
    let checks = state.deploy_checks.clone();
    let (held, findings) = blocking(move || {
        let hold = git::hold(&git::repo_path(&data_dir)).ok().flatten();
        Ok::<_, StoreError>((hold, checks.findings(&data_dir)))
    })
    .await?;
    let mut active_facts: HashSet<FactKey> = not_deploying_facts(&snapshot).collect();
    active_facts.extend(deploy_facts(&findings, &state.registry));
    let readings = throughput::readings(state, now_ms, heartbeat_interval, true).await;
    active_facts.extend(outside_normal_facts(&readings, &snapshot, heartbeat_interval));
    let (key, kept, channels, marks) = run_store(state.store.clone(), |s| {
        Ok((
            s.key_standing()?,
            s.kept_certificates()?,
            Vec::<Channel>::read(s),
            marks::Marks::read(s),
        ))
    })
    .await?;
    // Only to name a channel's secret: unreadable channels are the alerts loop's to report, not every warning's.
    let channels = channels.unwrap_or_default();
    active_facts.extend(encryption_key_facts(&key, &channels));
    // Read, not yet observed: what else is active is known only once the whole catalog is.
    let starts = state.registry.starts_of(&active_facts, now_ms);
    if let Some(series) = state.registry.series()
        && let Err(e) = series.keep_reasons(&below_reasons(&readings, &snapshot, heartbeat_interval))
    {
        tracing::warn!(
            name: "reasons_not_kept", target: "status",
            error = %e,
            "could not keep why a warning began, so it shows no reason"
        );
    }
    let key_warnings = encryption_key_warnings(&key, &channels, &kept, &starts);
    let mut normal_warnings = outside_normal_warnings(&readings, &snapshot, &starts, &marks, heartbeat_interval);
    if let Some(series) = state.registry.series() {
        // A crossing the clock has not stamped yet reads as this look's now. A look beside this one reads it as its
        // own, so it is told from the next look on, once stamped, and is named by one time.
        let stamped: std::collections::HashMap<FactKey, i64> = starts
            .iter()
            .filter(|(_, at)| **at != now_ms)
            .map(|(k, at)| (k.clone(), *at))
            .collect();
        normal_warnings.extend(senders_below_warnings(
            &readings,
            &snapshot,
            &stamped,
            &marks,
            heartbeat_interval,
            |group, source, since| senders_back(series, group, source, since),
        ));
    }
    let credentials = run_store(state.store.clone(), |s| s.list_worker_credentials()).await?;
    let expiring_keys = run_store(state.store.clone(), move |s| {
        let mut out = Vec::new();
        for account in s.list_users()?.iter().filter(|u| u.auth_source == AuthSource::Key) {
            let keys = s.api_keys_of(&account.id)?;
            out.extend(
                keys.iter()
                    .filter_map(|key| api_key_expiring(&account.display_name, key, now_ms)),
            );
        }
        Ok(out)
    })
    .await?;
    let (signing, rotating) = serving_authority(&state.data_dir);
    let serving = serving_certificate(&state.data_dir);
    let presenting = enrollment_codes::Presenting::read(&tls::dir_of(&state.data_dir));
    // Read only while a rotation is open, which is the only time an enrollment code can be about to be stranded by one.
    // The steady state is every poll, and it does not pay for a table nothing would say anything about. Asked of the
    // same value the standing is read from, so the two cannot disagree about what an empty list means.
    let codes = if presenting.rotating() {
        run_store(state.store.clone(), move |s| s.list_usable_enrollment_codes(now_ms)).await?
    } else {
        Vec::new()
    };
    // Off the async runtime: reading the tree and parsing PEM is blocking work, and it is what the cache is for
    // that it is done once per commit rather than once per poll.
    let data_dir = state.data_dir.clone();
    let expiries = state.expiries.clone();
    let store = state.store.clone();
    let running = running_deployments(&snapshot, &credentials, heartbeat_interval);
    let certificates = blocking(move || {
        let chain = |name: &str| newest_chain(&store, name).ok().flatten().map(|(_, chain)| chain);
        Ok::<_, StoreError>(deployed_certificates(&data_dir, &expiries, running, &chain))
    })
    .await?;
    // Off the async runtime: `worker_logged_warnings` reads the logs table the same way `GET /api/logs` does, and
    // that handler already makes this same trip through `spawn_blocking` rather than block the runtime on it.
    let registry = state.registry.clone();
    let remote_failure = state.remote.state().failure;
    let newer_release = state.updates.newer();
    let deploy_warnings = deploy_checked(&findings, &starts);
    let data_dir = state.data_dir.clone();
    let deployed = findings.clone();
    let mut out = blocking(move || {
        let mut out = derive(
            &snapshot,
            &credentials,
            &starts,
            now_ms,
            heartbeat_interval,
            registry.series(),
            &deployed_configs(&data_dir, &deployed.commit, &deployed.groups),
        );
        out.extend(declared_fields_drifted(registry.series(), &deployed.pipelines, now_ms));
        Ok::<_, StoreError>(out)
    })
    .await?;
    out.extend(authority_aging(signing.as_ref(), &rotating, now_ms));
    out.extend(enrollment_code_names_outgoing_authority(&codes, &presenting));
    out.extend(certificate_expiring(&certificates, now_ms));
    out.extend(held.as_ref().map(deploy_held));
    out.extend(remote_failure.as_ref().map(remote_not_followed));
    out.extend(
        state
            .alerts
            .failing()
            .values()
            .map(|f| alert_channel_failing(&f.channel, f)),
    );
    out.extend(
        newer_release
            .as_ref()
            .zip(crate::version::RELEASE)
            .map(|(n, own)| self::newer_release(n, own)),
    );
    out.extend(deploy_warnings);
    out.extend(normal_warnings);
    out.extend(key_warnings);
    out.extend(super::certificates::issued_certificates_not_renewed(state, now_ms).await?);
    out.extend(serving.map(|s| leader_certificate(&s, now_ms)).unwrap_or_default());
    out.extend(expiring_keys);
    for w in out.iter_mut().filter(|w| w.subject_kind == SubjectKind::Pipeline) {
        if let Some((area, name)) = findings.pipelines.find(w.group.as_deref(), &w.subject_id) {
            w.area = Some(area.to_string());
            w.subject_name = Some(name.to_string());
        }
    }
    // Every warnings read derives them, so the counts are made only when they will be said.
    if crate::log_enabled!(name: "derived", target: "status", tracing::Level::TRACE) {
        let mut by_condition = std::collections::BTreeMap::new();
        for w in &out {
            *by_condition.entry(w.condition.name()).or_insert(0usize) += 1;
        }
        tracing::trace!(
            name: "derived", target: "status",
            warnings = out.len(),
            by_condition = ?by_condition,
            "the current issues were worked out"
        );
    }
    out.sort_by(|a, b| order(a).cmp(&order(b)));
    let issues = issue_facts(&out, &active_facts);
    active_facts.extend(issues);
    date_by_clock(
        &mut out,
        &state.registry.observe_facts(&active_facts, &findings.pipelines, now_ms),
    );
    Ok(out)
}

/// The root this leader signs the certificate it serves under, and whether it is already rotating away from it.
///
/// Of however many `ca.pem` holds: the others are there so a worker keeps verifying across a change, and their
/// dates are nobody's to act on. Both `None` and false where this leader serves plain HTTP, which has no authority
/// to run out.
fn serving_authority(data_dir: &std::path::Path) -> (Option<tls::Described>, Rotating) {
    // A leader behind a proxy has no authority of its own, whatever files an earlier configuration left behind:
    // warning about one nothing presents is a warning nobody can act on.
    if !crate::startup_config::leader_tls_enabled() {
        return (None, Rotating::None);
    }
    let dir = tls::dir_of(data_dir);
    // Which of the three, not merely whether a file is there. A rotation that cannot reach a cutover is when the
    // operator most needs telling that the authority is running out -- and telling them to start another would
    // send them to a page that refuses while this one is open.
    let rotating = match tls::rotation(&dir) {
        Ok(None) => Rotating::None,
        Ok(Some(_)) => match tls::cut_over_is_possible(&dir) {
            Ok(()) => Rotating::UnderWay,
            Err(why) => Rotating::Stuck(why.message().to_string()),
        },
        Err(why) => Rotating::Unreadable(why),
    };
    let signing = tls::current(&dir)
        .ok()
        // An operator's certificate is issued by an authority this leader does not hold, and rotating it is
        // theirs to do wherever they issue it. Telling them to use a page that refuses is worse than silence.
        .filter(|materials| !materials.supplied)
        .and_then(|materials| tls::signing_root(&materials.ca_pem, &materials.served).ok());
    (signing, rotating)
}

/// The certificate this leader serves, for its warnings. `None` where it serves plain HTTP, which has no certificate
/// to run out, or where what it serves cannot be read, which the Leader certificate tab says.
fn serving_certificate(data_dir: &std::path::Path) -> Option<Serving> {
    if !crate::startup_config::leader_tls_enabled() {
        return None;
    }
    let dir = tls::dir_of(data_dir);
    let served = tls::current(&dir).ok()?.served;
    Some(Serving {
        certificate: tls::describe(&served, "the certificate this leader serves").ok()?,
        source: acme::source(&dir).ok()?,
        entry: tls::served(&dir).ok().flatten().map(|entry| entry.name),
        acme: acme::state(&dir).unwrap_or_default(),
    })
}

/// Every certificate the fleet's connectors present or trust, with its validity window, from what each `running`
/// `(group, commit)` says and the chain each presented entry holds now, through `chain`. A commit's answer is
/// remembered and dropped once nothing runs it. A group whose bundle does not load contributes none -- something
/// else already says so, and a warning about a certificate inside a bundle nothing can read would be the second
/// answer to a question already asked.
fn deployed_certificates(
    data_dir: &std::path::Path,
    cache: &Expiries,
    running: std::collections::HashSet<(String, String)>,
    chain: &dyn Fn(&str) -> Option<String>,
) -> Vec<DeployedCertificate> {
    let repo = git::repo_path(data_dir);
    if !git::repo_ready(&repo) {
        return Vec::new();
    }

    // Rebuilt rather than pruned in place: a commit no worker is running any more must not linger and grow this
    // cache forever, and the fleet moves on from one every time it redeploys.
    let mut cached = cache.0.lock();
    let mut fresh = std::collections::HashMap::with_capacity(running.len());
    let mut out = Vec::new();
    for (group, commit) in running {
        let key = (group.clone(), commit.clone());
        let found = cached.remove(&key).unwrap_or_else(|| {
            tree::load_group_at(&repo, &commit, &group)
                .map(|system| tls_of(&system.topology))
                .unwrap_or_default()
        });
        for deployed in &found {
            let carried = |half, described: &tls::Described| DeployedCertificate {
                group: group.clone(),
                commit: commit.clone(),
                subject_kind: deployed.subject_kind,
                subject_id: deployed.subject_id.clone(),
                half,
                not_before_millis: described.not_before_millis,
                not_after_millis: described.not_after_millis,
            };
            out.extend(deployed.trusted.iter().map(|c| carried(Half::Trusted, c)));
            let presented = (deployed.certificate.as_deref().and_then(chain))
                .and_then(|pem| tls::describe_each(pem.as_bytes(), "it").ok())
                .unwrap_or_default();
            out.extend(presented.iter().map(|c| carried(Half::Presented, c)));
        }
        fresh.insert(key, found);
    }
    *cached = fresh;
    out
}

/// What a group's connectors say about their TLS: the list entry each presents and the authorities each trusts.
/// PEM the connector would refuse is passed over: a bundle holding one never validated, and the save that refused
/// it is where that is said.
fn tls_of(topology: &crate::topology::TopologyConfig) -> Vec<DeployedTls> {
    let sources =
        (topology.sources.iter()).filter_map(|s| Some((SubjectKind::Source, s.name.as_str(), s.tls.as_ref()?)));
    let destinations = (topology.destinations.iter())
        .filter_map(|d| Some((SubjectKind::Destination, d.name.as_str(), d.tls.as_ref()?)));
    sources
        .chain(destinations)
        .map(|(subject_kind, id, tls)| DeployedTls {
            subject_kind,
            subject_id: id.to_string(),
            certificate: tls.certificate.clone(),
            trusted: (tls.authorities.as_deref())
                .and_then(|pem| tls::describe_each(pem.as_bytes(), "it").ok())
                .unwrap_or_default(),
        })
        .collect()
}

/// The TLS each deployed group's connectors speak, remembered per `(group, commit)`. Answering means loading a
/// bundle and parsing PEM, and the answer changes only when the bundle does -- the same reckoning
/// [`Entitlements`](super::Entitlements) makes, about the same commit. Keyed by commit rather than overwritten in place: a group
/// mid-rollout has workers on two commits at once, and each needs its own answer.
#[derive(Default)]
pub struct Expiries(crate::sync::Mutex<std::collections::HashMap<(String, String), Vec<DeployedTls>>>);

/// One deployed connector's TLS as its bundle says it: the list entry it presents, by name, and the authorities it
/// trusts, described. The chain the entry holds is read when it is asked for, since it changes without the bundle.
#[derive(Clone, Debug)]
struct DeployedTls {
    subject_kind: SubjectKind,
    subject_id: String,
    certificate: Option<String>,
    trusted: Vec<tls::Described>,
}

#[cfg(test)]
mod tests {
    /// The catalog as it goes over the wire. `gui-frontend/src/api.ts` and `website/src/lib/fleet-demo.ts`
    /// declare these same names and switch on them, so a variant added or renamed here without them is a label
    /// they cannot produce. Nothing across that boundary is checked by a compiler; this is what stands in.
    #[test]
    fn every_condition_keeps_the_name_its_clients_know() {
        let wire = |c: Condition| serde_json::to_string(&c).unwrap();
        assert_eq!(wire(Condition::CertificateExpiring), "\"certificateExpiring\"");
        assert_eq!(wire(Condition::WorkerSilent), "\"workerSilent\"");
        assert_eq!(wire(Condition::WorkerNeverHeartbeated), "\"workerNeverHeartbeated\"");
        assert_eq!(wire(Condition::SourceBlocked), "\"sourceBlocked\"");
        assert_eq!(wire(Condition::SourceUnreachable), "\"sourceUnreachable\"");
        assert_eq!(wire(Condition::DestinationRefusing), "\"destinationRefusing\"");
        assert_eq!(wire(Condition::DestinationUnreachable), "\"destinationUnreachable\"");
        assert_eq!(wire(Condition::LagClimbing), "\"lagClimbing\"");
        assert_eq!(wire(Condition::GroupNotDeployed), "\"groupNotDeployed\"");
        assert_eq!(
            wire(Condition::WorkerNotDeployingItsTarget),
            "\"workerNotDeployingItsTarget\""
        );
        assert_eq!(wire(Condition::WorkerLoggedWarnings), "\"workerLoggedWarnings\"");
    }

    use std::path::Path;

    use super::*;
    use crate::heartbeat::{MetricSampleDto, ThreadHeartbeat, ThreadKind};

    const NOW: i64 = 1_000_000_000;

    /// The root every fixture below is rotating away from, and the one an enrollment code has to name to be worth
    /// saying.
    const OUTGOING: &str = "the outgoing root";

    /// A leader rotating away from [`OUTGOING`], which is what makes an enrollment code naming it worth saying anything
    /// about.
    fn under_way() -> crate::leader::enrollment_codes::Presenting {
        crate::leader::enrollment_codes::Presenting::Own {
            signing: OUTGOING.to_string(),
            coming: "the root being moved to".to_string(),
        }
    }

    /// The same leader with nothing being replaced.
    fn settled() -> crate::leader::enrollment_codes::Presenting {
        crate::leader::enrollment_codes::Presenting::Own {
            signing: OUTGOING.to_string(),
            coming: OUTGOING.to_string(),
        }
    }

    /// The page switches on these names in another language, where an entry it has never heard of is a blank
    /// label rather than a compile error. This is that compile error.
    #[test]
    fn the_page_labels_every_condition() {
        let api = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("gui-frontend/src/api.ts"))
            .expect("the typed client");
        for condition in Condition::ALL {
            let name = condition.name();
            assert_eq!(
                serde_json::to_string(condition).unwrap(),
                format!("\"{name}\""),
                "{condition:?} is serialized as something other than what it calls itself"
            );
            assert!(
                api.contains(&format!("| '{name}'")),
                "WarningCondition does not list {name}"
            );
            let labels = format!(r"case '{name}':\s*return '{}';", regex::escape(condition.label()));
            assert!(
                regex::Regex::new(&labels).unwrap().is_match(&api),
                "conditionLabel does not label {name} as {:?}, which is what is sent for it",
                condition.label()
            );
        }
    }

    /// The page lists the sections in another language, where one it has never heard of has no label. Its switch on
    /// them is exhaustive, so its type listing each is what keeps it whole.
    #[test]
    fn the_page_lists_every_section() {
        let api = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("gui-frontend/src/api.ts"))
            .expect("the typed client");
        let start = api.find("export type AlertSection =").expect("AlertSection");
        let listed = &api[start..start + api[start..].find(';').unwrap()];
        for section in Section::ALL {
            let name = serde_json::to_string(section).unwrap().replace('"', "'");
            assert!(
                listed.contains(&format!("| {name}")),
                "AlertSection does not list {name}"
            );
        }
    }
    /// A group that does not load is a failure about that group; failing tests are one warning per pipeline they
    /// run, an end-to-end test's about its group, and a `shared/` test's about no group.
    #[test]
    fn what_is_wrong_with_the_deployed_commit_is_said_once_per_subject() {
        use crate::leader::deploy_checks::{FailingTest, Findings, NotLoading};
        let failing = |scope: &str, id: &str, pipeline: Option<&str>| FailingTest {
            scope: scope.to_string(),
            id: id.to_string(),
            name: id.to_string(),
            pipeline: pipeline.map(str::to_string),
            why: "it differs".to_string(),
        };
        let checks = Findings {
            commit: "0123456789abcdef".to_string(),
            tests_at: "0123456789abcdef".to_string(),
            not_loading: vec![NotLoading {
                group: "west".to_string(),
                why: "bad manifest".to_string(),
            }],
            failing: vec![
                failing("east", "a", Some("orders")),
                failing("east", "b", Some("orders")),
                failing("east", "routes", None),
                failing("shared", "c", Some("enrich")),
            ],
            schemas: vec![(
                "east".to_string(),
                crate::config_file::SchemaFinding {
                    pipeline: "orders".to_string(),
                    step: None,
                    message: "Login requires `x`; the rows lack it.".to_string(),
                    breaks: true,
                    recommended: None,
                },
            )],
            ..Findings::default()
        };
        let registry = crate::leader::registry::Registry::default();
        let starts: HashMap<FactKey, i64> = deploy_facts(&checks, &registry).into_iter().zip(1..).collect();
        let warnings = deploy_checked(&checks, &starts);
        let seen: Vec<(Condition, SubjectKind, &str, Option<&str>, Severity)> = warnings
            .iter()
            .map(|w| {
                (
                    w.condition,
                    w.subject_kind,
                    w.subject_id.as_str(),
                    w.group.as_deref(),
                    w.severity,
                )
            })
            .collect();
        assert_eq!(
            seen,
            vec![
                (
                    Condition::DeployDoesNotLoad,
                    SubjectKind::Group,
                    "west",
                    Some("west"),
                    Severity::Failed
                ),
                (
                    Condition::DeployFailsTests,
                    SubjectKind::Group,
                    "east",
                    Some("east"),
                    Severity::Warning
                ),
                (
                    Condition::DeployFailsTests,
                    SubjectKind::Pipeline,
                    "orders",
                    Some("east"),
                    Severity::Warning
                ),
                (
                    Condition::DeployFailsTests,
                    SubjectKind::Pipeline,
                    "enrich",
                    None,
                    Severity::Warning
                ),
                (
                    Condition::DeployBreaksSchemas,
                    SubjectKind::Pipeline,
                    "orders",
                    Some("east"),
                    Severity::Warning
                ),
            ]
        );
        assert_eq!(
            warnings[4].message,
            "a schema finding at the deployed commit 01234567: Login requires `x`; the rows lack it."
        );
        assert!(warnings[0].message.contains("01234567"), "{}", warnings[0].message);
        assert!(
            warnings[2].message.starts_with("2 tests fail"),
            "{}",
            warnings[2].message
        );
        assert_eq!(warnings[2].since_millis, Some(2), "the earliest of the two");
    }

    /// While a deploy's tests run, a failing test's start time is kept rather than forgotten.
    #[test]
    fn a_failing_tests_clock_survives_the_run_after_a_deploy() {
        use crate::leader::deploy_checks::Findings;
        let registry = crate::leader::registry::Registry::default();
        let key = fails_tests_key("east", "t");
        registry.observe_facts(&HashSet::from([key.clone()]), &PipelineNames::default(), 1_000);
        let pending = Findings {
            commit: "b".to_string(),
            tests_at: "a".to_string(),
            ..Default::default()
        };
        let active: HashSet<FactKey> = deploy_facts(&pending, &registry).into_iter().collect();
        assert_eq!(
            registry
                .observe_facts(&active, &PipelineNames::default(), 9_000)
                .get(&key),
            Some(&1_000)
        );
        let settled = Findings {
            tests_at: "b".to_string(),
            ..pending
        };
        assert!(
            deploy_facts(&settled, &registry).is_empty(),
            "once they land, it holds only if it still fails"
        );
    }

    const INTERVAL: Duration = Duration::from_secs(2);

    /// A worker reporting the commit it runs and the commit its supervisor has found.
    fn behind(worker_id: &str, running: Option<&str>, desired: &str, failure: Option<&str>) -> ThreadHealth {
        let mut health = thread_health(worker_id, "t0", 10, vec![]);
        health.commit = running.map(str::to_string);
        health.supervising = Some(crate::heartbeat::Supervising {
            desired_commit: Some(desired.to_string()),
            failure: failure.map(str::to_string),
            ..Default::default()
        });
        health
    }

    /// Being behind is what every deployment is while it starts, so the fact has to have been true for a while
    /// before it is a warning. The fact clock is what remembers since when.
    #[test]
    fn a_worker_that_has_just_found_a_commit_is_not_yet_a_warning() {
        let snapshot = vec![behind("w1", Some("older"), "newer", None)];
        assert!(
            not_deploying_facts(&snapshot).any(|k| k == not_deploying_key("w1", "newer")),
            "the fact is true from the first beat that names it"
        );

        let just_now = HashMap::from([(not_deploying_key("w1", "newer"), NOW)]);
        let warnings = derive(&snapshot, &[], &just_now, NOW, INTERVAL, None, &deployed());
        assert!(
            !warnings
                .iter()
                .any(|w| w.condition == Condition::WorkerNotDeployingItsTarget),
            "a deployment that has only just started is not a failure"
        );
    }

    /// A worker on the commit it found that refused to restart onto a new version of a certificate it presents keeps
    /// presenting the old one until it expires. Nothing else says so: the expiry warning reads the newest version.
    #[test]
    fn a_worker_refusing_to_restart_what_it_runs_is_a_warning() {
        let refusing =
            "source \"in\" presents a certificate whose Extended Key Usage does not permit client authentication";
        let snapshot = vec![behind("w1", Some("newer"), "newer", Some(refusing))];
        assert!(not_deploying_facts(&snapshot).any(|k| k == not_deploying_key("w1", "newer")));
        let stuck = HashMap::from([(not_deploying_key("w1", "newer"), NOW - 600_000)]);
        let warnings = derive(&snapshot, &[], &stuck, NOW, INTERVAL, None, &deployed());
        let raised = (warnings.iter())
            .find(|w| w.condition == Condition::WorkerNotDeployingItsTarget)
            .expect("a worker refusing to restart is a warning");
        assert_eq!(
            raised.message,
            format!(
                "worker w1 could not restart newer with the certificates it holds now: {refusing}. It keeps running newer unchanged"
            )
        );

        let running = vec![behind("w1", Some("newer"), "newer", None)];
        assert!(!not_deploying_facts(&running).any(|k| k == not_deploying_key("w1", "newer")));
    }

    /// The distinction the leader could not draw before a worker said what it was looking for: this one refused a
    /// commit and kept running the one before it, which read exactly like being up to date.
    #[test]
    fn a_worker_stuck_on_a_commit_it_will_not_run_is_a_warning_naming_why() {
        let snapshot = vec![behind(
            "w1",
            Some("older"),
            "newer",
            Some("it names a credential this host lacks"),
        )];
        let stuck = HashMap::from([(not_deploying_key("w1", "newer"), NOW - 600_000)]);
        let warnings = derive(&snapshot, &[], &stuck, NOW, INTERVAL, None, &deployed());
        let raised = warnings
            .iter()
            .find(|w| w.condition == Condition::WorkerNotDeployingItsTarget)
            .expect("a worker that is not running what it found is a warning");
        assert_eq!(raised.subject_id, "w1");
        assert!(
            raised.message.contains("newer"),
            "it names the commit: {}",
            raised.message
        );
        assert!(
            raised.message.contains("credential"),
            "it says why, when the worker said: {}",
            raised.message
        );
    }

    /// Being behind one commit says nothing about the next. A worker that spent its whole grace failing to deploy
    /// one commit, and is then pointed at another, is starting afresh -- and a clock carried over from the commit
    /// it was moved off would make the replacement a failure the moment discovery found it.
    #[test]
    fn a_worker_pointed_at_a_different_commit_starts_its_grace_again() {
        let stuck_on_first = vec![behind("w1", None, "first", Some("it will not compile"))];
        let long_ago = HashMap::from([(not_deploying_key("w1", "first"), NOW - 600_000)]);
        assert!(
            derive(&stuck_on_first, &[], &long_ago, NOW, INTERVAL, None, &deployed())
                .iter()
                .any(|w| w.condition == Condition::WorkerNotDeployingItsTarget),
            "a worker past its grace on the commit it is stuck behind is a warning"
        );

        // Discovery has since found another commit, and this worker is at the very start of deploying it.
        let now_on_second = vec![behind("w1", None, "second", None)];
        assert!(
            derive(&now_on_second, &[], &long_ago, NOW, INTERVAL, None, &deployed())
                .iter()
                .all(|w| w.condition != Condition::WorkerNotDeployingItsTarget),
            "the replacement commit inherited the grace the one before it had already spent"
        );
    }

    /// A worker whose very first deployment never ran has no older bundle behind it. Telling an operator it is
    /// "still running what it had" sends them looking for data that was never being processed.
    #[test]
    fn a_worker_that_has_never_deployed_is_not_said_to_be_running_what_it_had() {
        let snapshot = vec![behind(
            "w1",
            None,
            "first",
            Some("it names a credential this host lacks"),
        )];
        let stuck = HashMap::from([(not_deploying_key("w1", "first"), NOW - 600_000)]);
        let warnings = derive(&snapshot, &[], &stuck, NOW, INTERVAL, None, &deployed());
        let raised = warnings
            .iter()
            .find(|w| w.condition == Condition::WorkerNotDeployingItsTarget)
            .expect("a worker that never deployed what it found is still a warning");
        assert!(
            !raised.message.contains("still running what it had"),
            "it claimed an idle worker was still processing: {}",
            raised.message
        );
        assert!(
            raised.message.contains("not processing"),
            "it does not say what is actually true of it: {}",
            raised.message
        );
    }

    /// A worker running exactly what it found raises nothing, however long it has been doing so.
    #[test]
    fn a_worker_running_the_commit_it_found_is_not_a_warning() {
        let snapshot = vec![behind("w1", Some("same"), "same", None)];
        let long_ago = HashMap::from([(not_deploying_key("w1", "same"), NOW - 600_000)]);
        let warnings = derive(&snapshot, &[], &long_ago, NOW, INTERVAL, None, &deployed());
        assert!(
            !warnings
                .iter()
                .any(|w| w.condition == Condition::WorkerNotDeployingItsTarget),
            "a worker that is up to date is not behind"
        );
        assert!(not_deploying_facts(&snapshot).all(|k| k != not_deploying_key("w1", "same")));
    }

    fn thread_health(
        worker_id: &str,
        thread_id: &str,
        last_seen_millis_ago: u64,
        metrics: Vec<MetricSampleDto>,
    ) -> ThreadHealth {
        thread_health_in("g", worker_id, thread_id, last_seen_millis_ago, metrics)
    }

    /// Like [`thread_health`], but in a named group -- for a test that must tell two groups apart.
    fn thread_health_in(
        group_id: &str,
        worker_id: &str,
        thread_id: &str,
        last_seen_millis_ago: u64,
        metrics: Vec<MetricSampleDto>,
    ) -> ThreadHealth {
        ThreadHealth {
            worker_id: worker_id.to_string(),
            last_seen_millis_ago,
            stop_after_unreachable_secs: None,
            commit: None,
            smeltr_version: crate::version::VERSION.to_string(),
            release: None,
            supervising: None,
            resources: None,
            authority_expires_millis: None,
            stopped_at_millis: None,
            report: ThreadHeartbeat {
                thread_id: thread_id.to_string(),
                group_id: group_id.to_string(),
                kind: Some(ThreadKind::Reader),
                partitions_owned: vec![],
                metrics,
            },
        }
    }

    /// Like [`thread_health`], but with the egress thread kind, which `DESTINATION_HEALTHY` counts and
    /// [`unreachable_destinations`] requires.
    fn egress_thread_health(
        worker_id: &str,
        thread_id: &str,
        last_seen_millis_ago: u64,
        metrics: Vec<MetricSampleDto>,
    ) -> ThreadHealth {
        let mut health = thread_health(worker_id, thread_id, last_seen_millis_ago, metrics);
        health.report.kind = Some(ThreadKind::Egress);
        health
    }

    const DAY: i64 = 24 * 60 * 60 * 1000;

    fn holding_authority_until(worker_id: &str, expires: i64) -> ThreadHealth {
        ThreadHealth {
            authority_expires_millis: Some(expires),
            ..thread_health(worker_id, "t0", 0, vec![])
        }
    }

    fn authority(life_days: i64, remaining_days: i64) -> crate::leader::tls::Described {
        let day = DAY;
        crate::leader::tls::Described {
            subject: "smeltr leader certificate authority".to_string(),
            fingerprint: "ab".repeat(32),
            names: Vec::new(),
            not_before_millis: NOW + remaining_days * day - life_days * day,
            not_after_millis: NOW + remaining_days * day,
        }
    }

    // -- the certificate this leader serves -----------------------------------

    /// What this leader serves: a 45-day certificate with `remaining_days` left, from `source`.
    fn serving(source: crate::leader::acme::Source, remaining_days: i64) -> Serving {
        let not_after_millis = NOW + remaining_days * DAY;
        Serving {
            certificate: crate::leader::tls::Described {
                subject: "smeltr.example.com".to_string(),
                fingerprint: "cd".repeat(32),
                names: vec!["smeltr.example.com".to_string()],
                not_before_millis: not_after_millis - 45 * DAY,
                not_after_millis,
            },
            source,
            entry: None,
            acme: crate::leader::acme::State {
                renew_after_millis: Some(not_after_millis - 15 * DAY),
                ..Default::default()
            },
        }
    }

    /// The last try, at `NOW`, failed with `error`.
    fn failing(mut serving: Serving, error: &str) -> Serving {
        serving.acme.last_error = Some(crate::logs::Noted::unlogged(error));
        serving.acme.last_attempt_millis = Some(NOW);
        serving
    }

    /// Said once a renewal is due and the last try failed, dated from when it fell due: the leader has been trying
    /// since then.
    #[test]
    fn a_failing_acme_renewal_is_said_from_when_it_fell_due() {
        let due = failing(
            serving(crate::leader::acme::Source::Acme, 12),
            "the authority refused the order.",
        );
        let said = leader_certificate(&due, NOW);
        assert_eq!(said.len(), 1);
        assert_eq!(said[0].condition, Condition::AcmeRenewalFailing);
        assert_eq!(said[0].severity, Severity::Warning);
        assert_eq!(said[0].since_millis, due.acme.renew_after_millis);
        assert_eq!(said[0].subject_id, "smeltr.example.com");
        assert!(
            said[0].message.ends_with("Last error: the authority refused the order"),
            "{}",
            said[0].message
        );
        assert!(said[0].message.contains("expires in 12 days"), "{}", said[0].message);
    }

    /// A 90-day key made 81 days before `NOW` starts its last tenth at `NOW`.
    #[test]
    fn a_key_is_said_in_its_last_tenth_and_fails_once_it_expires() {
        const DAY: i64 = 24 * 60 * 60 * 1000;
        let key = |label: &str, expires_at: Option<i64>| ApiKeyRecord {
            id: "key_1".into(),
            label: label.into(),
            created_at: expires_at.unwrap_or(NOW) - 90 * DAY,
            expires_at,
            last_used_at: None,
        };
        let said = |remaining: i64| api_key_expiring("CI", &key("deploys", Some(NOW + remaining)), NOW);
        assert_eq!(said(9 * DAY + 1), None);
        assert_eq!(
            api_key_expiring("CI", &key("deploys", None), NOW),
            None,
            "it never expires"
        );

        let first = said(9 * DAY).unwrap();
        assert_eq!((first.severity, first.since_millis), (Severity::Warning, Some(NOW)));
        assert_eq!((first.subject_id.as_str(), &first.group), ("key_1", &None));
        assert_eq!(first.subject_name.as_deref(), Some("CI"));
        assert_eq!(
            first.message,
            "key \"deploys\" of account \"CI\" expires in 9 days. In Admin → Accounts, create a new key, switch the script to it, \
             then revoke the old one"
        );
        assert_eq!(said(1).unwrap().severity, Severity::Warning);
        for remaining in [0, -40 * DAY] {
            assert_eq!(said(remaining).unwrap().severity, Severity::Failed);
        }

        let unnamed = api_key_expiring("CI", &key("", Some(NOW)), NOW).unwrap();
        assert!(
            unnamed.message.starts_with("a key of account \"CI\" has expired."),
            "{}",
            unnamed.message
        );
    }

    /// A renewal not yet due, or one that has not failed, is nothing to say.
    #[test]
    fn an_acme_certificate_renewing_on_time_is_not_said() {
        let early = failing(serving(crate::leader::acme::Source::Acme, 20), "the authority is down");
        assert!(leader_certificate(&early, NOW).is_empty(), "failed before it was due");
        let quiet = serving(crate::leader::acme::Source::Acme, 10);
        assert!(leader_certificate(&quiet, NOW).is_empty(), "due, and nothing failed");
    }

    /// An error from before the renewal fell due, such as a Renew now that failed early, is not the renewal
    /// failing: nothing has tried since.
    #[test]
    fn an_error_from_before_the_renewal_fell_due_is_not_said() {
        let mut stale = failing(serving(crate::leader::acme::Source::Acme, 12), "the authority is down");
        stale.acme.last_attempt_millis = stale.acme.renew_after_millis.map(|due| due - 1);
        assert!(leader_certificate(&stale, NOW).is_empty());
    }

    /// ACME turned off, or its names no longer orderable, tries nothing and records no failure: the certificate
    /// still has to be said before it runs out.
    #[test]
    fn an_acme_certificate_nothing_renews_is_said_in_its_last_tenth() {
        let said = leader_certificate(&serving(crate::leader::acme::Source::Acme, 4), NOW);
        assert_eq!(said[0].condition, Condition::LeaderCertificateRunningOut);
        assert!(
            said[0]
                .message
                .starts_with("this leader's certificate expires in 4 days, and ACME is not renewing it"),
            "{}",
            said[0].message
        );
    }

    /// Every message about something running out says the time left this way.
    #[test]
    fn the_last_days_are_said_as_a_person_says_them() {
        const DAY: i64 = 24 * 60 * 60 * 1000;
        for (remaining, said) in [
            (2 * DAY, "expires in 2 days"),
            (2 * DAY - 1, "expires in 1 day"),
            (DAY - 1, "expires in less than a day"),
            (0, "has expired"),
        ] {
            assert_eq!(expiry(remaining), said);
        }
    }

    #[test]
    fn an_acme_certificate_that_ran_out_is_a_failure() {
        let expired = failing(serving(crate::leader::acme::Source::Acme, -1), "the authority is down");
        let said = leader_certificate(&expired, NOW);
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(
            said[0]
                .message
                .starts_with("this leader could not renew its certificate, and the certificate has expired"),
            "{}",
            said[0].message
        );
    }

    /// An uploaded certificate is said in its last tenth, by the entry it is a copy of, where it is replaced.
    #[test]
    fn an_uploaded_certificate_is_said_in_its_last_tenth() {
        let mut uploaded = serving(crate::leader::acme::Source::Upload, 5);
        uploaded.entry = Some("web".to_string());
        assert!(
            leader_certificate(&uploaded, NOW).is_empty(),
            "45 days, 5 left: not in its last tenth yet"
        );

        let mut uploaded = serving(crate::leader::acme::Source::Upload, 4);
        uploaded.entry = Some("web".to_string());
        let said = leader_certificate(&uploaded, NOW);
        assert_eq!(said[0].condition, Condition::LeaderCertificateRunningOut);
        assert_eq!(
            said[0].since_millis,
            Some(uploaded.certificate.not_after_millis - 45 * DAY / 10)
        );
        assert!(
            said[0]
                .message
                .starts_with("this leader's certificate \"web\" expires in 4 days. Replace it")
        );
    }

    #[test]
    fn the_leaders_own_certificate_says_its_renewal_failed() {
        let said = leader_certificate(&serving(crate::leader::acme::Source::Own, 0), NOW + 1);
        assert_eq!(said[0].severity, Severity::Failed);
        assert_eq!(
            said[0].message,
            "this leader's certificate has expired, and renewing it failed. It tries again every hour. Status → Logs \
             says why"
        );
    }

    /// An authority's error goes inside a sentence, so it must not end the sentence or swamp the row.
    #[test]
    fn an_authority_error_is_one_clause() {
        assert_eq!(one_line("refused.\ndetail"), "refused");
        let long = "word ".repeat(60);
        let clipped = one_line(&long);
        assert!(clipped.chars().count() <= 201, "{clipped}");
        assert!(clipped.ends_with("word…"), "{clipped}");
    }

    // -- a deployed connector's certificates -----------------------------------

    /// One certificate a source carries: how long it is good for, and how much of that is left. Every caller
    /// not testing a split rollout wants the same commit, so two certificates it built are one trust store unless
    /// `on_commit` says otherwise.
    fn carried(source: &str, half: Half, life_days: i64, remaining_days: i64) -> DeployedCertificate {
        on_commit(source, half, life_days, remaining_days, "c0")
    }

    fn on_commit(source: &str, half: Half, life_days: i64, remaining_days: i64, commit: &str) -> DeployedCertificate {
        DeployedCertificate {
            group: "g".to_string(),
            commit: commit.to_string(),
            subject_kind: SubjectKind::Source,
            subject_id: source.to_string(),
            half,
            not_before_millis: NOW + remaining_days * DAY - life_days * DAY,
            not_after_millis: NOW + remaining_days * DAY,
        }
    }

    #[test]
    fn a_certificate_with_most_of_its_life_left_is_not_work_yet() {
        let year = carried("acme", Half::Presented, 365, 200);
        assert!(certificate_expiring(&[year], NOW).is_empty());
    }

    #[test]
    fn the_certificate_a_source_presents_is_worth_saying_before_it_goes() {
        let said = certificate_expiring(&[carried("acme", Half::Presented, 365, 20)], NOW);
        assert_eq!(said.len(), 1);
        assert_eq!(said[0].condition, Condition::CertificateExpiring);
        assert_eq!(said[0].subject_kind, SubjectKind::Source);
        assert_eq!(said[0].subject_id, "acme");
        assert_eq!(said[0].group.as_deref(), Some("g"));
        assert_eq!(said[0].severity, Severity::Warning);
        assert!(said[0].message.contains("expires in 20 days"), "{}", said[0].message);
    }

    /// A source and a destination may share an id, and each is its own connector with its own certificate.
    #[test]
    fn a_source_and_a_destination_sharing_an_id_are_warned_about_apart() {
        let source = carried("kafka", Half::Presented, 365, 5);
        let destination = DeployedCertificate {
            subject_kind: SubjectKind::Destination,
            ..carried("kafka", Half::Presented, 365, 20)
        };
        let said = certificate_expiring(&[source, destination], NOW);
        let messages: Vec<&str> = said.iter().map(|w| w.message.as_str()).collect();
        assert_eq!(said.len(), 2, "{messages:?}");
        assert!(
            messages
                .iter()
                .any(|m| m.starts_with("source \"kafka\"") && m.contains("in 5 days")),
            "{messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.starts_with("destination \"kafka\"") && m.contains("in 20 days")),
            "{messages:?}"
        );
    }

    /// Working and something is off, until the day it is not working at all.
    #[test]
    fn a_certificate_that_has_run_out_is_a_failure_rather_than_a_warning() {
        let said = certificate_expiring(&[carried("acme", Half::Presented, 365, -1)], NOW);
        assert_eq!(said.len(), 1);
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(
            said[0].message.contains("fails at the handshake"),
            "{}",
            said[0].message
        );
    }

    /// A certificate that has not started yet is a current failure, not a countdown: a TLS peer rejects it today
    /// whatever the notice window says about a `not_after` a year off, which is why this is not caught by the
    /// ordinary "expires soon" check at all.
    #[test]
    fn a_certificate_not_valid_yet_is_a_failure_however_far_off_it_expires() {
        let said = certificate_expiring(&[carried("acme", Half::Presented, 365, 400)], NOW);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(said[0].message.contains("not valid yet"), "{}", said[0].message);
    }

    /// The decisive member for a countdown is the soonest-expiring one, but that is not necessarily the same
    /// member whose start matters: a leaf good today beside an intermediate not valid yet is a chain path
    /// validation rejects regardless of which member a min-expiry selection happened to keep.
    #[test]
    fn a_presented_chain_is_not_yet_valid_when_any_member_is_even_if_the_soonest_expiring_one_is_fine() {
        let leaf = carried("acme", Half::Presented, 3650, 20);
        let intermediate = carried("acme", Half::Presented, 3650, 4000);
        assert!(
            NOW >= leaf.not_before_millis && NOW < leaf.not_after_millis,
            "the fixture's leaf must actually be valid now"
        );
        assert!(
            NOW < intermediate.not_before_millis,
            "the fixture's intermediate must actually not be valid yet"
        );
        assert!(
            intermediate.not_after_millis > leaf.not_after_millis,
            "the intermediate must not be the decisive member on its own expiry"
        );

        let said = certificate_expiring(&[leaf, intermediate], NOW);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(said[0].message.contains("not valid yet"), "{}", said[0].message);
    }

    #[test]
    fn an_authority_not_valid_yet_is_a_failure_however_far_off_it_expires() {
        let said = certificate_expiring(&[carried("acme", Half::Trusted, 365, 400)], NOW);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(said[0].message.contains("not valid yet"), "{}", said[0].message);
    }

    /// A trust store's roots are alternatives, not a chain: staging tomorrow's rollover root today, ahead of the
    /// swap, must not report the source failed while the root actually in use still verifies fine. Picking the
    /// largest `not_after` among candidates -- without asking whether one is even valid yet -- is exactly the bug
    /// that would have outranked the good root with the pre-staged one.
    #[test]
    fn a_pre_staged_rollover_root_does_not_fail_a_source_a_current_root_still_verifies() {
        let current = carried("acme", Half::Trusted, 3650, 3600);
        let pre_staged = carried("acme", Half::Trusted, 3650, 4000);
        assert!(
            now_ms_is_within(&current, NOW),
            "the fixture must actually be valid now"
        );
        assert!(
            NOW < pre_staged.not_before_millis,
            "the fixture must actually not be valid yet"
        );

        let said = certificate_expiring(&[current, pre_staged], NOW);
        assert!(
            said.is_empty(),
            "a root the fleet can still verify against was outranked by one not valid yet: {said:?}"
        );
    }

    fn now_ms_is_within(certificate: &DeployedCertificate, now_ms: i64) -> bool {
        certificate.not_before_millis <= now_ms && now_ms < certificate.not_after_millis
    }

    /// A date, so the warning knows exactly when it began rather than when it was first looked for: notice
    /// opened a tenth of this certificate's life before it runs out.
    #[test]
    fn a_certificate_warning_begins_when_its_notice_did() {
        let year = carried("acme", Half::Presented, 365, 20);
        let notice = (365 * DAY) / 10;
        let said = certificate_expiring(std::slice::from_ref(&year), NOW);
        assert_eq!(said[0].since_millis, Some(year.not_after_millis - notice));
    }

    /// A chain is only as good as its soonest part: an intermediate that has run out breaks it whatever the leaf
    /// says about itself.
    #[test]
    fn a_presented_chain_runs_out_with_its_soonest_part() {
        let said = certificate_expiring(
            &[
                carried("acme", Half::Presented, 3650, 2000),
                carried("acme", Half::Presented, 365, 10),
            ],
            NOW,
        );
        assert_eq!(said.len(), 1, "one source, one thing to say about what it presents");
        assert!(said[0].message.contains("expires in 10 days"), "{}", said[0].message);
    }

    /// The other way round, and the reason the two halves are counted apart: a trust store holds several roots on
    /// purpose, and during a far end's own rollover the outgoing one expires sooner and matters to nobody.
    #[test]
    fn trust_runs_out_with_the_last_authority_rather_than_the_first() {
        let rolling_over = [
            carried("acme", Half::Trusted, 3650, 5),
            carried("acme", Half::Trusted, 3650, 2000),
        ];
        assert!(
            certificate_expiring(&rolling_over, NOW).is_empty(),
            "an outgoing root beside an incoming one is not trust running out"
        );

        let said = certificate_expiring(
            &[
                carried("acme", Half::Trusted, 3650, 5),
                carried("acme", Half::Trusted, 3650, 20),
            ],
            NOW,
        );
        assert_eq!(said.len(), 1);
        assert!(said[0].message.contains("last authority"), "{}", said[0].message);
    }

    /// A group mid-rollout runs two commits, and the same source in each is never one trust store: a worker
    /// on the old commit has only its own roots, so a fresh root the new commit added must not hide the old
    /// commit's own running out.
    #[test]
    fn a_commits_own_authorities_are_never_hidden_by_anothers() {
        let said = certificate_expiring(
            &[
                on_commit("acme", Half::Trusted, 3650, 5, "old"),
                on_commit("acme", Half::Trusted, 3650, 2000, "new"),
            ],
            NOW,
        );
        assert_eq!(
            said.len(),
            1,
            "the old commit's own root is a warning; the new commit's is nowhere near expiring: {said:?}"
        );
        assert!(said[0].message.contains("expires in 5 days"), "{}", said[0].message);
    }

    /// An ordinary rollout has both commits still carrying the same certificate for a source neither is
    /// rotating: two decisive entries, one per commit, saying the exact same thing. That is one warning, not a
    /// duplicate in the ribbon.
    #[test]
    fn two_commits_carrying_the_same_untouched_certificate_are_one_warning() {
        let said = certificate_expiring(
            &[
                on_commit("acme", Half::Trusted, 30, 2, "old"),
                on_commit("acme", Half::Trusted, 30, 2, "new"),
            ],
            NOW,
        );
        assert_eq!(said.len(), 1, "{said:?}");
    }

    /// Each half fails on its own and is said on its own.
    #[test]
    fn the_two_halves_of_one_source_are_counted_apart() {
        let said = certificate_expiring(
            &[
                carried("acme", Half::Presented, 365, 10),
                carried("acme", Half::Trusted, 365, 10),
            ],
            NOW,
        );
        assert_eq!(said.len(), 2);
        assert!(said.iter().all(|w| w.subject_id == "acme"));
    }

    /// `shared/` declares one source and every group runs its own deployment of it, so each group is
    /// told separately -- which is what the fleet view rolls up by.
    #[test]
    fn a_source_two_groups_deploy_is_said_once_for_each() {
        let mut west = carried("corp-root", Half::Presented, 365, 10);
        west.group = "west".to_string();
        let mut east = carried("corp-root", Half::Presented, 365, 10);
        east.group = "east".to_string();
        let said = certificate_expiring(&[west, east], NOW);
        assert_eq!(said.len(), 2);
        assert_eq!(
            said.iter().map(|w| w.group.clone().unwrap()).collect::<Vec<_>>(),
            vec!["east".to_string(), "west".to_string()],
            "and in an order a poll cannot change under a reader"
        );
    }

    /// Proportional, because how long is long enough is proportional: a rotation waits for every worker to come
    /// round, and what that costs is a property of the fleet rather than of the calendar.
    #[test]
    fn the_leaders_own_authority_is_worth_saying_in_the_last_part_of_its_life() {
        let decade = authority(3650, 400);
        assert!(
            authority_aging(Some(&decade), &Rotating::None, NOW).is_empty(),
            "a decade-long authority with over a year left is not work yet"
        );

        let decade = authority(3650, 300);
        let said = authority_aging(Some(&decade), &Rotating::None, NOW);
        assert_eq!(said.len(), 1, "a tenth of a decade left and nothing said");
        assert_eq!(said[0].severity, Severity::Warning);
        assert_eq!(said[0].subject_kind, SubjectKind::Leader);
    }

    /// The answer is already under way, and a warning nobody can clear is one an operator learns to ignore.
    #[test]
    fn an_authority_already_being_rotated_is_not_worth_saying() {
        let expiring = authority(3650, 10);
        assert!(!authority_aging(Some(&expiring), &Rotating::None, NOW).is_empty());
        assert!(authority_aging(Some(&expiring), &Rotating::UnderWay, NOW).is_empty());
    }

    /// Past the date it is not a warning about work to start, it is a leader no worker given that authority can
    /// reach.
    #[test]
    fn an_expired_authority_is_a_failure_rather_than_a_warning() {
        let gone = authority(3650, -1);
        let said = authority_aging(Some(&gone), &Rotating::None, NOW);
        assert_eq!(said[0].severity, Severity::Failed);
        assert!(said[0].message.contains("has expired"), "{}", said[0].message);
    }

    /// The registry never evicts, so a thread a deployment removed keeps reporting the authority that worker held
    /// before it was re-provisioned. A warning drawn from it could never be cleared.
    #[test]
    fn a_retired_thread_does_not_outvote_what_a_worker_says_now() {
        let stale = ThreadHealth {
            authority_expires_millis: Some(NOW + DAY),
            last_seen_millis_ago: 900_000,
            ..thread_health("w1", "retired", 900_000, vec![])
        };
        let live = ThreadHealth {
            authority_expires_millis: Some(NOW + 400 * DAY),
            last_seen_millis_ago: 200,
            ..thread_health("w1", "running", 200, vec![])
        };
        assert!(
            authority_expiring(&[stale, live], &[], NOW).is_empty(),
            "the retired thread's old authority raised a warning the worker cannot clear"
        );
    }

    /// The same retired thread against a worker that now reports no authority at all -- one moved onto plain HTTP,
    /// or behind a proxy. Its live silence is the most recent thing it has said, and has to win.
    #[test]
    fn a_retired_thread_does_not_outvote_a_worker_that_now_reports_none() {
        let stale = ThreadHealth {
            authority_expires_millis: Some(NOW + DAY),
            last_seen_millis_ago: 900_000,
            ..thread_health("w1", "retired", 900_000, vec![])
        };
        let live = ThreadHealth {
            last_seen_millis_ago: 200,
            ..thread_health("w1", "running", 200, vec![])
        };
        assert!(
            authority_expiring(&[stale, live], &[], NOW).is_empty(),
            "a retired thread's old authority raised a warning the worker no longer reports on"
        );
    }

    /// A decommissioned worker can never heartbeat again, so nothing would ever clear this.
    #[test]
    fn a_revoked_worker_is_not_told_to_update_its_authority() {
        let snapshot = vec![holding_authority_until("w1", NOW + 10 * DAY)];
        let revoked = [WorkerCredentialRecord {
            worker_id: "w1".to_string(),
            token_hash: String::new(),
            revoked: true,
            used: true,
            kind: crate::leader::store::WorkerKind::Permanent,
            enrolled_at: None,
        }];
        assert_eq!(
            authority_expiring(&snapshot, &[], NOW).len(),
            1,
            "warned while enrolled"
        );
        assert!(authority_expiring(&snapshot, &revoked, NOW).is_empty());
    }

    #[test]
    fn an_authority_with_plenty_of_life_left_is_not_worth_saying() {
        let snapshot = vec![holding_authority_until("w1", NOW + 365 * DAY)];
        assert!(authority_expiring(&snapshot, &[], NOW).is_empty());
    }

    #[test]
    fn an_authority_running_out_is_a_warning_naming_the_worker_and_the_days() {
        let snapshot = vec![holding_authority_until("w1", NOW + 10 * DAY)];
        let out = authority_expiring(&snapshot, &[], NOW);

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].condition, Condition::AuthorityExpiring);
        assert_eq!(out[0].subject_id, "w1");
        assert_eq!(out[0].severity, Severity::Warning);
        assert!(out[0].message.contains("10 days"), "{}", out[0].message);
        assert!(out[0].message.contains("ca.pem"), "{}", out[0].message);
    }

    /// Past the date it is no longer advice: that worker has stopped fetching configuration and the leader will
    /// not have noticed, because its heartbeats still arrive.
    #[test]
    fn an_authority_already_expired_has_failed_rather_than_warned() {
        let snapshot = vec![holding_authority_until("w1", NOW - DAY)];
        let out = authority_expiring(&snapshot, &[], NOW);

        assert_eq!(out[0].severity, Severity::Failed);
        assert!(out[0].message.contains("expired"), "{}", out[0].message);
    }

    /// One worker, one warning, whatever it is running: the authority is the process's, not each thread's.
    #[test]
    fn a_worker_with_several_threads_is_warned_about_once() {
        let snapshot = vec![
            ThreadHealth {
                authority_expires_millis: Some(NOW + 5 * DAY),
                ..thread_health("w1", "t0", 0, vec![])
            },
            ThreadHealth {
                authority_expires_millis: Some(NOW + 5 * DAY),
                ..thread_health("w1", "t1", 0, vec![])
            },
        ];
        assert_eq!(authority_expiring(&snapshot, &[], NOW).len(), 1);
    }

    /// A worker on plain HTTP, and one older than the field, report nothing. Silence is not an expiry.
    #[test]
    fn a_worker_that_reports_no_authority_raises_nothing() {
        let snapshot = vec![thread_health("w1", "t0", 0, vec![])];
        assert!(authority_expiring(&snapshot, &[], NOW).is_empty());
    }

    fn blocked_metric(source_id: &str, reason: &str) -> MetricSampleDto {
        MetricSampleDto {
            metric: SOURCE_BLOCKED_REASON.to_string(),
            labels: vec![("source".to_string(), source_id.to_string())],
            value: MetricValueDto::Text(reason.to_string()),
        }
    }

    fn unreachable_metric(source_id: &str, reason: &str) -> MetricSampleDto {
        MetricSampleDto {
            metric: SOURCE_CONNECTION_ERROR.to_string(),
            labels: vec![("source".to_string(), source_id.to_string())],
            value: MetricValueDto::Text(reason.to_string()),
        }
    }

    fn refusal_metric(dest_id: &str, at_millis: i64, message: &str) -> MetricSampleDto {
        MetricSampleDto {
            metric: DESTINATION_LAST_REFUSAL.to_string(),
            labels: vec![
                ("destination".to_string(), dest_id.to_string()),
                ("at_millis".to_string(), at_millis.to_string()),
            ],
            value: MetricValueDto::Text(message.to_string()),
        }
    }

    fn destination_healthy_metric(dest_id: &str, healthy: f64) -> MetricSampleDto {
        MetricSampleDto {
            metric: DESTINATION_HEALTHY.to_string(),
            labels: vec![("destination".to_string(), dest_id.to_string())],
            value: MetricValueDto::Gauge(healthy),
        }
    }

    fn credential(worker_id: &str, revoked: bool) -> WorkerCredentialRecord {
        WorkerCredentialRecord {
            worker_id: worker_id.to_string(),
            token_hash: "h".to_string(),
            revoked,
            used: true,
            kind: crate::leader::store::WorkerKind::Permanent,
            enrolled_at: None,
        }
    }

    // -- outside_normal_warnings ------------------------------------------------

    fn rows_metric(source_id: &str) -> MetricSampleDto {
        MetricSampleDto {
            metric: "smeltr_rows_polled_total".to_string(),
            labels: vec![("source".to_string(), source_id.to_string())],
            value: MetricValueDto::Counter(0),
        }
    }

    fn reading_of(source: &str, rows: f64) -> throughput::Reading {
        reading_in(
            source,
            rows,
            throughput::Band {
                low: 1000.0,
                high: 5000.0,
            },
        )
    }

    /// `rows` in the last 30 minutes, and in each of the readings before it, against `band`.
    fn reading_in(source: &str, rows: f64, band: throughput::Band) -> throughput::Reading {
        let (below, above) = (rows < band.low, rows > band.high);
        throughput::Reading {
            group: "g".to_string(),
            source: source.to_string(),
            sender: None,
            ended_ms: NOW,
            judged: vec![throughput::Judged {
                window: throughput::WINDOW,
                rows,
                band,
                below,
                above,
            }],
            outside: if below {
                Some(throughput::Outside::Below)
            } else if above {
                Some(throughput::Outside::Above)
            } else {
                None
            },
            gap: None,
        }
    }

    fn outside(readings: &[throughput::Reading], snapshot: &[ThreadHealth]) -> Vec<(Condition, String)> {
        outside_normal_warnings(readings, snapshot, &HashMap::new(), &Marks::default(), INTERVAL)
            .into_iter()
            .map(|w| (w.condition, w.message))
            .collect()
    }

    #[test]
    fn a_reading_just_past_its_normal_is_not_zero_percent_past_it() {
        let r = reading_of("high", 5010.0);
        assert_eq!(off_by(&r.judged[0], throughput::Outside::Above), "slightly above ");
    }

    #[test]
    fn a_source_held_below_with_no_width_to_judge_it_says_so() {
        let held = throughput::Reading {
            judged: Vec::new(),
            outside: Some(throughput::Outside::Below),
            ..reading_of("quiet", 0.0)
        };
        let snapshot = [thread_health_in("g", "w1", "t0", 0, vec![rows_metric("quiet")])];
        assert_eq!(
            outside(&[held], &snapshot),
            [(
                Condition::SourceRowsBelow,
                "source quiet: below normal, and cannot be judged now; Reset history ends it".to_string()
            )]
        );
    }

    #[test]
    fn a_source_quiet_too_long_says_for_how_long_against_its_longest_normal_quiet_spell() {
        let silent = throughput::Reading {
            judged: Vec::new(),
            outside: Some(throughput::Outside::Below),
            gap: Some(throughput::Gap {
                silence_ms: 15 * 3_600_000,
                longest_ms: 175 * 60_000,
                edge_ms: 10 * 3_600_000,
            }),
            ..reading_of("sparse", 0.0)
        };
        let snapshot = [thread_health_in("g", "w1", "t0", 0, vec![rows_metric("sparse")])];
        assert_eq!(
            outside(&[silent], &snapshot)[0].1,
            "source sparse: no rows for 15 hours, longest normal quiet spell 2 hours"
        );
    }

    #[test]
    fn a_source_outside_its_normal_warns_on_the_side_it_is_on() {
        let snapshot = [thread_health_in(
            "g",
            "w1",
            "t0",
            0,
            vec![rows_metric("low"), rows_metric("high"), rows_metric("ok")],
        )];
        let readings = [
            reading_of("high", 9000.0),
            reading_of("low", 1800.0 / 3.0),
            reading_of("ok", 2000.0),
        ];
        let warned = outside(&readings, &snapshot);
        assert_eq!(
            warned,
            [
                (
                    Condition::SourceRowsAbove,
                    "source high: 80% above normal, 9,000 rows in 30 minutes against 1,000 to 5,000 at this time of day".to_string()
                ),
                (
                    Condition::SourceRowsBelow,
                    "source low: 40% below normal, 600 rows in 30 minutes against 1,000 to 5,000 at this time of day".to_string()
                ),
            ]
        );
        let raised = outside_normal_warnings(&readings, &snapshot, &HashMap::new(), &Marks::default(), INTERVAL);
        let seen: Vec<_> = raised
            .iter()
            .map(|w| (w.condition, w.severity, w.subject_kind, w.group.as_deref()))
            .collect();
        assert_eq!(
            seen,
            [
                (
                    Condition::SourceRowsAbove,
                    Severity::Info,
                    SubjectKind::Source,
                    Some("g")
                ),
                (
                    Condition::SourceRowsBelow,
                    Severity::Warning,
                    SubjectKind::Source,
                    Some("g")
                ),
            ]
        );
    }

    #[test]
    fn a_source_whose_low_reading_has_another_cause_does_not_also_warn() {
        let readings = [reading_of("s", 0.0)];
        for metrics in [
            vec![rows_metric("s"), blocked_metric("s", "held")],
            vec![rows_metric("s"), unreachable_metric("s", "no route to host")],
        ] {
            assert!(outside(&readings, &[thread_health_in("g", "w1", "t0", 0, metrics)]).is_empty());
        }
        // One of its workers silent.
        let silent = stale_after_ms(INTERVAL) as u64 + 1;
        let snapshot = [
            thread_health_in("g", "w1", "t0", 0, vec![rows_metric("s")]),
            thread_health_in("g", "w2", "t0", silent, vec![rows_metric("s")]),
        ];
        assert!(outside(&readings, &snapshot).is_empty());
        // No worker runs it any more.
        assert!(
            outside(
                &readings,
                &[thread_health_in("g", "w1", "t0", 0, vec![rows_metric("other")])]
            )
            .is_empty()
        );
    }

    #[test]
    fn a_sources_warnings_come_back_as_spans_oldest_first_and_the_one_still_held_open() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let fact = |entry: &str, id: &str| vec![(entry.to_string(), scoped_subject("g", id))];
        store
            .sync_fact_clock(&[], &fact(Condition::SourceBlocked.name(), "s"), NOW - 30 * 60_000)
            .unwrap();
        store
            .sync_fact_clock(&fact(Condition::SourceBlocked.name(), "s"), &[], NOW - 20 * 60_000)
            .unwrap();
        store
            .sync_fact_clock(&[], &fact(Condition::SourceRowsBelow.name(), "s"), NOW - 10 * 60_000)
            .unwrap();
        store
            .sync_fact_clock(&[], &fact(Condition::SourceBlocked.name(), "other"), NOW - 10 * 60_000)
            .unwrap();

        let got = spans(&store, SubjectKind::Source, "g", "s", NOW - 60 * 60_000).unwrap();
        assert_eq!(
            got,
            vec![
                WarningSpan {
                    condition: Condition::SourceBlocked,
                    severity: Severity::Failed,
                    started_millis: NOW - 30 * 60_000,
                    ended_millis: Some(NOW - 20 * 60_000),
                    reason: None,
                },
                WarningSpan {
                    condition: Condition::SourceRowsBelow,
                    severity: Severity::Warning,
                    started_millis: NOW - 10 * 60_000,
                    ended_millis: None,
                    reason: None,
                },
            ]
        );
        assert_eq!(
            spans(&store, SubjectKind::Source, "g", "s", NOW - 15 * 60_000)
                .unwrap()
                .len(),
            1,
            "a span that ended before the window is left out"
        );
        assert!(spans(&store, SubjectKind::Destination, "g", "s", 0).unwrap().is_empty());
    }

    #[test]
    fn a_source_outside_its_normal_is_dated_from_when_it_left_it() {
        let snapshot = [thread_health_in("g", "w1", "t0", 0, vec![rows_metric("s")])];
        let readings = [reading_of("s", 0.0)];
        let facts = outside_normal_facts(&readings, &snapshot, INTERVAL);
        let starts: HashMap<FactKey, i64> = facts.into_iter().map(|k| (k, NOW - 60_000)).collect();
        let w = &outside_normal_warnings(&readings, &snapshot, &starts, &Marks::default(), INTERVAL)[0];
        assert_eq!(w.since_millis, Some(NOW - 60_000));
    }

    #[test]
    fn an_answered_rows_warning_is_info_until_it_ends() {
        let snapshot = [thread_health_in("g", "w1", "t0", 0, vec![rows_metric("s")])];
        let readings = [reading_of("s", 0.0)];
        let facts = outside_normal_facts(&readings, &snapshot, INTERVAL);
        let answered = |was| Marks {
            answers: vec![Mark {
                sender: None,
                group: "g".into(),
                source: "s".into(),
                since_millis: NOW - 60_000,
                was,
                by: "John".into(),
            }],
            ..Marks::default()
        };
        let outage = answered(Was::Outage);
        let at = |since: i64, marks: &Marks| -> Warning {
            let starts: HashMap<FactKey, i64> = facts.iter().map(|k| (k.clone(), since)).collect();
            outside_normal_warnings(&readings, &snapshot, &starts, marks, INTERVAL).remove(0)
        };
        let marked = at(NOW - 60_000, &outage);
        assert_eq!((marked.severity, marked.said_normal), (Severity::Info, false));
        assert!(
            marked.message.ends_with("; marked Outage by John"),
            "{}",
            marked.message
        );
        let normal = at(NOW - 60_000, &answered(Was::Normal));
        assert_eq!((normal.severity, normal.said_normal), (Severity::Info, true));
        assert!(
            normal.message.ends_with("; marked Normal by John"),
            "{}",
            normal.message
        );
        assert_eq!(
            at(NOW - 30_000, &outage).severity,
            Severity::Warning,
            "a warning that began since is a new one"
        );
    }

    /// The senders of one source that crossed on one reading are one warning, naming them and how many were judged;
    /// a later crossing is a warning of its own. One that came back is named as back, and a warning whose every
    /// sender an editor answered is info.
    #[test]
    fn senders_that_cross_together_are_one_warning() {
        let snapshot = [thread_health_in("g", "w1", "t0", 0, vec![rows_metric("s")])];
        let sender = |field: &str, value: &str| Sender {
            field: field.into(),
            value: value.into(),
        };
        let of = |sender: Sender, rows| throughput::Reading {
            sender: Some(sender),
            ..reading_of("s", rows)
        };
        let readings = [
            reading_of("s", 100.0),
            of(sender("devname", "fw-01"), 0.0),
            of(sender("devname", "fw-07"), 0.0),
            of(sender("action", "deny"), 0.0),
            of(sender("devname", "fw-12"), 100.0),
        ];
        let (first, later) = (NOW - 120_000, NOW - 60_000);
        let starts: HashMap<FactKey, i64> = readings[1..4]
            .iter()
            .map(|r| {
                let at = if r.sender.as_ref().is_some_and(|s| s.field == "action") {
                    later
                } else {
                    first
                };
                (outside_key(r, throughput::Outside::Below), at)
            })
            .collect();
        let marks = Marks {
            answers: vec![Mark {
                sender: Some(sender("action", "deny")),
                group: "g".into(),
                source: "s".into(),
                since_millis: later,
                was: Was::Outage,
                by: "John".into(),
            }],
            ..Marks::default()
        };
        let back = |_: &str, _: &str, since: i64| match since == first {
            true => vec![sender("devname", "fw-12")],
            false => Vec::new(),
        };
        let got: Vec<(Option<i64>, Severity, String)> =
            senders_below_warnings(&readings, &snapshot, &starts, &marks, INTERVAL, back)
                .into_iter()
                .map(|w| (w.crossed_millis, w.severity, w.message))
                .collect();
        assert_eq!(
            got,
            [
                (
                    Some(first),
                    Severity::Warning,
                    "source s: 2 of 4 senders below normal, devname fw-01 and fw-07; devname fw-12 is back".into()
                ),
                (
                    Some(later),
                    Severity::Info,
                    "source s: 1 of 4 senders below normal, action deny; action deny marked Outage by John".into()
                ),
            ]
        );
    }

    // -- running_deployments ---------------------------------------------------

    fn thread_on_commit(group: &str, worker_id: &str, commit: &str, last_seen_millis_ago: u64) -> ThreadHealth {
        ThreadHealth {
            commit: Some(commit.to_string()),
            ..thread_health_in(group, worker_id, "t0", last_seen_millis_ago, vec![])
        }
    }

    #[test]
    fn a_worker_reporting_a_commit_is_a_running_deployment() {
        let snapshot = [thread_on_commit("g", "w1", "c1", 0)];
        assert_eq!(
            running_deployments(&snapshot, &[], INTERVAL),
            HashSet::from([("g".to_string(), "c1".to_string())])
        );
    }

    /// A row `record_heartbeat` refreshed for a worker's *current* group, not the stale one an old thread's row
    /// is still frozen under, goes stale itself the moment that thread drops out of a heartbeat -- the same
    /// staleness window `worker_silent` already uses.
    #[test]
    fn a_stale_row_left_behind_by_a_worker_that_moved_groups_is_not_running() {
        let stale_after = stale_after_ms(INTERVAL) as u64;
        let snapshot = [
            // The row a worker's old group left behind: still carries a commit, but nothing has refreshed
            // `last_seen` on it since the worker stopped running that thread.
            thread_on_commit("west", "w1", "c9", stale_after + 1),
            // What the worker is actually running now.
            thread_on_commit("east", "w1", "c9", 0),
        ];
        assert_eq!(
            running_deployments(&snapshot, &[], INTERVAL),
            HashSet::from([("east".to_string(), "c9".to_string())]),
            "the stale row from the group the worker left must not invent a deployment nobody runs"
        );
    }

    #[test]
    fn a_revoked_workers_commit_is_never_a_running_deployment() {
        let snapshot = [thread_on_commit("g", "w1", "c1", 0)];
        assert!(running_deployments(&snapshot, &[credential("w1", true)], INTERVAL).is_empty());
    }

    /// `main` holding a subtree for every group `thread_health` ever reports ("g"), the ordinary case every test
    /// but the ones about [`Condition::GroupNotDeployed`] itself wants.
    fn deployed() -> HashMap<String, String> {
        HashMap::from([("g".to_string(), "config".to_string())])
    }

    /// The key `registry::subject_key` would produce for `smeltr_source_lag { group, source, topic, partition }` --
    /// labels sorted alphabetically, `thread` already dropped.
    fn lag_subject_key(group: &str, source: &str, topic: &str, partition: &str) -> String {
        serde_json::to_string(&[
            ("group", group),
            ("partition", partition),
            ("source", source),
            ("topic", topic),
        ])
        .unwrap()
    }

    /// The start of the `i`th of `of` consecutive [`LAG_TIER`] buckets, the last of them the one just closed at
    /// [`NOW`].
    fn lag_bucket(i: usize, of: usize) -> i64 {
        LAG_TIER.align(NOW) - (of - i) as i64 * LAG_TIER.bucket_ms()
    }

    /// An in-memory registry with one partition's lag gauge seeded at consecutive [`LAG_TIER`] buckets, oldest
    /// first and the last just closed at [`NOW`] -- one peak per bucket, the shape [`lag_climbing`] reads. Group
    /// "g", the ordinary case every test but the ones about two groups wants.
    fn store_with_lag(values: &[f64]) -> RegistryStore {
        store_with_lag_in("g", values)
    }

    /// Like [`store_with_lag`], but in a named group -- for a test that must tell two groups' lag apart.
    fn store_with_lag_in(group: &str, values: &[f64]) -> RegistryStore {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let key = lag_subject_key(group, "7", "orders", "0");
        for (i, v) in values.iter().enumerate() {
            store
                .record_gauge_max(SOURCE_LAG_METRIC, &key, lag_bucket(i, values.len()), *v)
                .unwrap();
        }
        store
    }

    // -- declared fields drifted ------------------------------------------------

    /// One window of source `source` through step `parse` of pipeline `normalize`, whose declared field `ts` was
    /// present in `present` of its 10 rows and failed in `failed`.
    fn declared_window(source: &str, present: u64, failed: u64) -> crate::heartbeat::StreamReport {
        use crate::heartbeat::*;
        StreamReport {
            senders: Vec::new(),
            parsers: vec![ParserShape {
                source: source.into(),
                route: "to-es".into(),
                pipeline: "normalize".into(),
                step: "parse".into(),
                rows: 10,
                fields: vec![FieldShape {
                    name: "ts".into(),
                    declared: true,
                    suggested: "datetime".into(),
                    present,
                    failed,
                    ..Default::default()
                }],
                fields_dropped: 0,
            }],
            unmatched: Vec::new(),
        }
    }

    const HOUR: i64 = 60 * 60 * 1000;

    #[test]
    fn a_declared_field_failing_within_the_window_warns_from_when_its_failures_began() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        for (source, failed, at) in [("a", 1, 1_000), ("a", 2, 5_000), ("b", 0, 6_000)] {
            store
                .record_streams("prod", &declared_window(source, 10, failed), true, None, at)
                .unwrap();
        }
        let warnings = declared_fields_drifted(Some(&store), &PipelineNames::default(), 5_000 + HOUR);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let w = &warnings[0];
        assert_eq!(
            (
                w.condition,
                w.subject_kind,
                w.subject_id.as_str(),
                w.group.as_deref(),
                w.since_millis
            ),
            (
                Condition::DeclaredFieldFailing,
                SubjectKind::Pipeline,
                "normalize",
                Some("prod"),
                Some(1_000)
            )
        );
        assert_eq!(
            w.message,
            "pipeline normalize in worker group \"prod\": In the last hour, Smeltr couldn't convert some values to the \
             declared types for these fields: ts in step parse. Compare the incoming values with the types declared in \
             the step."
        );
        assert!(
            declared_fields_drifted(Some(&store), &PipelineNames::default(), 5_001 + HOUR).is_empty(),
            "a failure older than the window is past"
        );
    }

    // -- streams unrouted ------------------------------------------------------

    /// Rows of `source` that no route took, `rows` under each of `keys`, as a worker reports them.
    fn untaken_window(source: &str, keys: &[(&str, u64)]) -> crate::heartbeat::StreamReport {
        use crate::heartbeat::*;
        StreamReport {
            senders: Vec::new(),
            parsers: Vec::new(),
            unmatched: vec![UnmatchedStreams {
                source: source.into(),
                rows: keys.iter().map(|(_, rows)| rows).sum(),
                keys: keys
                    .iter()
                    .map(|(key, rows)| StreamKey {
                        key: (*key).into(),
                        rows: *rows,
                    })
                    .collect(),
                keys_dropped: 0,
            }],
        }
    }

    #[test]
    fn a_stream_is_unrouted_while_rows_no_route_took_arrive_under_it_within_the_window() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let beat = |keys: &[(&str, u64)], at: i64| {
            store
                .record_streams("prod", &untaken_window("hec", keys), true, None, at)
                .unwrap();
        };
        beat(&[("okta:system", 3), ("pan:threat", 2)], 1_000);
        beat(&[("pan:threat", 4)], 2_000 + HOUR);
        let warnings = streams_unrouted(Some(&store), 2_000 + HOUR, &HashMap::new());
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let w = &warnings[0];
        assert_eq!(
            (w.condition, w.subject_kind, w.subject_id.as_str(), w.group.as_deref()),
            (Condition::StreamUnrouted, SubjectKind::Source, "hec", Some("prod"))
        );
        assert_eq!(
            w.message, "source hec in worker group \"prod\": no route took stream pan:threat in the last hour.",
            "okta:system came an hour before, and is taken now"
        );
        assert_eq!(
            w.since_millis,
            Some(2_000 + HOUR),
            "an hour with none ended the run that began at 1_000"
        );
        beat(&[("pan:threat", 1)], 3_000 + HOUR);
        assert_eq!(
            streams_unrouted(Some(&store), 3_000 + HOUR, &HashMap::new())[0].since_millis,
            Some(2_000 + HOUR),
            "rows within the hour carry the run on"
        );
        assert!(
            streams_unrouted(Some(&store), 3_001 + 2 * HOUR, &HashMap::new()).is_empty(),
            "a window with none clears it, whatever route took them"
        );
    }

    /// A stream is unrouted by what its group is deployed at: a deployment that changes what the group runs starts
    /// over, so a route it adds clears the warning at once, and rows another configuration left count for nothing.
    #[test]
    fn a_stream_is_unrouted_by_what_its_group_is_deployed_at() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let beat = |key: &str, deployed: bool, config: &str, at: i64| {
            store
                .record_streams("prod", &untaken_window("hec", &[(key, 1)]), deployed, Some(config), at)
                .unwrap();
        };
        let at = |config: &str| HashMap::from([("prod".to_string(), config.to_string())]);
        let named = |config: &str, now: i64| {
            streams_unrouted(Some(&store), now, &at(config))
                .into_iter()
                .map(|w| (w.message, w.since_millis))
                .collect::<Vec<_>>()
        };
        beat("pan:threat", true, "old", 1_000);
        assert_eq!(
            named("new", 2_000),
            [],
            "a deployment that took the stream still showed it"
        );
        beat("okta:system", false, "new", 2_000);
        assert_eq!(
            named("new", 2_000),
            [],
            "a worker still on the old configuration was counted"
        );
        beat("okta:system", true, "new", 3_000);
        assert_eq!(
            named("new", 3_000),
            [(
                "source hec in worker group \"prod\": no route took stream okta:system in the last hour.".to_string(),
                Some(3_000)
            )],
            "the old configuration's stream was named, or its run carried on"
        );
    }

    #[test]
    fn an_unrouted_source_names_its_streams_and_the_rows_filed_under_none() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let said = |keys: &[(&str, u64)]| {
            store
                .record_streams("prod", &untaken_window("in", keys), true, None, 1_000)
                .unwrap();
            streams_unrouted(Some(&store), 1_000, &HashMap::new()).remove(0).message
        };
        assert_eq!(
            said(&[("", 2)]),
            "source in in worker group \"prod\": no route took its rows in the last hour."
        );
        assert_eq!(
            said(&[("a", 1), ("b", 1)]),
            "source in in worker group \"prod\": no route took streams a, b and rows under no stream in the last hour."
        );
    }

    /// Records each of `beats` (source, rows holding `ts`, time) and returns, after each, whether `ts` is gone.
    fn gone_after(store: &RegistryStore, beats: impl IntoIterator<Item = (&'static str, u64, i64)>) -> Vec<bool> {
        beats
            .into_iter()
            .map(|(source, present, at)| {
                store
                    .record_streams("prod", &declared_window(source, present, 0), true, None, at)
                    .unwrap();
                !declared_fields_drifted(Some(store), &PipelineNames::default(), at).is_empty()
            })
            .collect()
    }

    const FIVE_MINUTES: i64 = HOUR / 12;

    #[test]
    fn a_declared_field_is_gone_once_no_source_of_its_step_has_carried_it_for_an_hour_of_reading() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        gone_after(&store, [("a", 10, 1_000), ("b", 10, 2_000)]);
        // Two sources that read in the same buckets are one hour of reading, not two.
        let missing = (1..=12).flat_map(|i| [("a", 0, 1_500 + i * FIVE_MINUTES), ("b", 0, 2_001 + i * FIVE_MINUTES)]);
        let gone = gone_after(&store, missing);
        assert_eq!(gone.iter().position(|&g| g), Some(23), "{gone:?}");
        let now = 2_001 + HOUR;
        let warnings = declared_fields_drifted(Some(&store), &PipelineNames::default(), now);
        assert_eq!(
            warnings
                .iter()
                .map(|w| (w.condition, w.since_millis))
                .collect::<Vec<_>>(),
            [(Condition::DeclaredFieldGone, Some(2_000))]
        );
        assert_eq!(
            warnings[0].message,
            "pipeline normalize in worker group \"prod\": No records contained the following fields in the last \
             hour: ts in step parse. Check whether the incoming field names have changed."
        );
        assert!(
            declared_fields_drifted(Some(&store), &PipelineNames::default(), now + HOUR + 1).is_empty(),
            "a step that stopped reading has nothing to say of its fields"
        );
        assert_eq!(gone_after(&store, [("b", 1, now + 1)]), [false], "a row held it again");
    }

    #[test]
    fn a_field_missing_from_the_first_rows_after_a_quiet_spell_is_not_gone() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let resumed = 1_000 + 9 * HOUR;
        let gone = gone_after(
            &store,
            [("a", 10, 1_000), ("a", 0, resumed), ("a", 1, resumed + 10_000)],
        );
        assert_eq!(gone, [false; 3]);
    }

    /// Reading that comes a little at a time adds up to the hour.
    #[test]
    fn a_step_that_reads_rarely_loses_a_field_after_as_much_reading() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        gone_after(&store, [("a", 10, 1_000)]);
        let gone = gone_after(&store, (1..=12).map(|i| ("a", 0, 1_000 + i * 3 * HOUR)));
        assert_eq!(gone.iter().position(|&g| g), Some(11), "{gone:?}");
    }

    // -- worker logged warnings ------------------------------------------------

    /// A log line at `at_ms`, for seeding [`RegistryStore::record_logs`].
    fn log_event(seq: u64, at_ms: i64, level: &str, message: &str) -> crate::heartbeat::LogDto {
        crate::heartbeat::LogDto {
            seq,
            timestamp_ms: at_ms,
            level: level.to_string(),
            class: Some("logs".to_string()),
            r#type: "warnings_test".to_string(),
            service: None,
            site: String::new(),
            message: message.to_string(),
            thread: None,
            boot_id: None,
            fields: Vec::new(),
        }
    }

    fn log_warnings(store: &RegistryStore) -> Vec<Warning> {
        log_warnings_with(store, &[])
    }

    fn log_warnings_with(store: &RegistryStore, credentials: &[WorkerCredentialRecord]) -> Vec<Warning> {
        derive(
            &[],
            credentials,
            &HashMap::new(),
            NOW,
            INTERVAL,
            Some(store),
            &deployed(),
        )
    }

    /// An issue's own history line (`Registry::observe_facts`) is not a second issue about the leader.
    #[test]
    fn an_issues_own_log_line_raises_nothing() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let mut event = log_event(0, NOW - 60_000, "warn", "an issue began");
        event.class = Some("status".to_string());
        event.r#type = "began".to_string();
        event.fields = vec![(
            "issue".to_string(),
            crate::heartbeat::FieldValueDto::Str("sourceBlocked".to_string()),
        )];
        store.record_logs("leader", 1, None, &[event]).unwrap();

        assert!(log_warnings(&store).is_empty());
    }

    /// A line whose reason a catalog warning already gives is not a second issue about the worker.
    #[test]
    fn a_repeated_line_raises_nothing() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let repeated = [
            ("pipelines", "source_blocked"),
            ("pipelines", "source_error"),
            ("pipelines", "rows_rejected"),
            ("sources", "receiver_not_bound"),
        ];
        for (seq, (class, kind)) in (0..).zip(repeated) {
            let mut event = log_event(seq, NOW - 60_000, "warn", "a source error");
            event.class = Some(class.to_string());
            event.r#type = kind.to_string();
            store.record_logs("w1", 1, Some("g"), &[event]).unwrap();
        }

        assert!(log_warnings(&store).is_empty());
    }

    #[test]
    fn a_warn_log_in_the_window_raises() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[log_event(0, NOW - 60_000, "warn", "a source is blocked")],
            )
            .unwrap();

        let warnings = log_warnings(&store);
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert_eq!(w.condition, Condition::WorkerLoggedWarnings);
        assert_eq!(w.subject_kind, SubjectKind::Worker);
        assert_eq!(w.subject_id, "w1");
        assert_eq!(w.group.as_deref(), Some("g"));
        assert_eq!(w.severity, Severity::Warning);
        assert_eq!(w.since_millis, Some(NOW - 60_000));
        assert_eq!(line(w).as_deref(), Some("logs.warnings_test"));
        assert!(w.message.contains("w1"), "{}", w.message);
        assert!(w.message.contains("a source is blocked"), "{}", w.message);
    }

    #[test]
    fn info_and_debug_logs_do_not_raise() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    log_event(0, NOW - 60_000, "info", "worker starting"),
                    log_event(1, NOW - 30_000, "debug", "polled a batch"),
                ],
            )
            .unwrap();
        assert!(log_warnings(&store).is_empty());
    }

    #[test]
    fn a_warn_log_outside_the_window_does_not_raise() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[log_event(
                    0,
                    NOW - millis(WORKER_LOG_WINDOW) - 1,
                    "warn",
                    "too long ago",
                )],
            )
            .unwrap();
        assert!(log_warnings(&store).is_empty());
    }

    #[test]
    fn since_millis_is_the_earliest_qualifying_log() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    log_event(0, NOW - 200_000, "warn", "first"),
                    log_event(1, NOW - 100_000, "error", "second"),
                    log_event(2, NOW - 10_000, "warn", "third"),
                ],
            )
            .unwrap();
        let warnings = log_warnings(&store);
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].since_millis, Some(NOW - 200_000));
    }

    #[test]
    fn a_revoked_workers_logs_do_not_raise() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs("w1", 1, Some("g"), &[log_event(0, NOW - 60_000, "error", "boom")])
            .unwrap();
        assert!(
            log_warnings_with(&store, &[credential("w1", true)]).is_empty(),
            "revocation is deliberate, not a failure"
        );
    }

    #[test]
    fn two_workers_logging_warnings_each_raise_their_own() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs("w1", 1, Some("g"), &[log_event(0, NOW - 60_000, "warn", "a")])
            .unwrap();
        // w2 logs only an error. An error is as much a reason to look as a warning, so it raises the same condition.
        store
            .record_logs("w2", 1, Some("g"), &[log_event(0, NOW - 30_000, "error", "b")])
            .unwrap();

        let mut warnings = log_warnings(&store);
        warnings.sort_by(|a, b| a.subject_id.cmp(&b.subject_id));
        assert_eq!(warnings.len(), 2);
        assert_eq!(warnings[0].subject_id, "w1");
        assert_eq!(warnings[1].subject_id, "w2");
    }

    /// The `class.type` of the log line `w` is about.
    fn line(w: &Warning) -> Option<String> {
        w.r#type
            .as_ref()
            .map(|kind| format!("{}.{kind}", w.class.as_deref().unwrap_or_default()))
    }

    /// A log line of `line`, as `class.type`, carrying `fields` as string values.
    fn line_event(
        seq: u64,
        at_ms: i64,
        line: &str,
        message: &str,
        fields: &[(&str, &str)],
    ) -> crate::heartbeat::LogDto {
        crate::heartbeat::LogDto {
            class: line.split_once('.').map(|(class, _)| class.to_string()),
            r#type: line.split_once('.').map_or(line, |(_, kind)| kind).to_string(),
            fields: fields
                .iter()
                .map(|(k, v)| (k.to_string(), crate::heartbeat::FieldValueDto::Str(v.to_string())))
                .collect(),
            ..log_event(seq, at_ms, "warn", message)
        }
    }

    #[test]
    fn each_line_a_worker_logs_is_its_own_warning_carrying_its_latest_sentence() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    line_event(0, NOW - 200_000, "deploy.fetch_failed", "first fetch failed", &[]),
                    line_event(1, NOW - 100_000, "heartbeats.failed", "a heartbeat failed", &[]),
                    line_event(
                        2,
                        NOW - 10_000,
                        "deploy.fetch_failed",
                        "fetch failed again",
                        &[("error", "refused")],
                    ),
                ],
            )
            .unwrap();

        let warnings = log_warnings(&store);
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        let fetch = warnings
            .iter()
            .find(|w| line(w).as_deref() == Some("deploy.fetch_failed"))
            .unwrap();
        assert_eq!(
            fetch.since_millis,
            Some(NOW - 200_000),
            "since the line's earliest row in the window"
        );
        assert!(fetch.message.contains("fetch failed again"), "{}", fetch.message);
        assert!(!fetch.message.contains("first fetch failed"), "{}", fetch.message);
        assert!(fetch.message.contains("[error=refused]"), "{}", fetch.message);
        let heartbeat = warnings
            .iter()
            .find(|w| line(w).as_deref() == Some("heartbeats.failed"))
            .unwrap();
        assert_eq!(heartbeat.since_millis, Some(NOW - 100_000));
    }

    #[test]
    fn a_line_clears_a_window_after_its_last_log_while_a_fresher_one_stays() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    line_event(
                        0,
                        NOW - millis(WORKER_LOG_WINDOW) - 1,
                        "deploy.fetch_failed",
                        "old",
                        &[],
                    ),
                    line_event(1, NOW - 1_000, "heartbeats.failed", "fresh", &[]),
                ],
            )
            .unwrap();
        let warnings = log_warnings(&store);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(line(&warnings[0]).as_deref(), Some("heartbeats.failed"));
    }

    #[test]
    fn a_stalled_destination_log_is_told_on_destination_unreachable_rather_than_raised_alone() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    line_event(
                        0,
                        NOW - 60_000,
                        "destinations.stalled",
                        "a destination is stalled",
                        &[("destination", "search"), ("error", "connection refused")],
                    ),
                    line_event(
                        1,
                        NOW - 30_000,
                        "destinations.stalled",
                        "a destination is stalled",
                        &[("destination", "search"), ("error", "503 unavailable")],
                    ),
                ],
            )
            .unwrap();
        let snapshot = vec![egress_thread_health(
            "w1",
            "egress-0",
            0,
            vec![destination_healthy_metric("search", 0.0)],
        )];
        let starts: HashMap<FactKey, i64> = [(
            FactKey::new(Condition::DestinationUnreachable, scoped_subject("g", "search")),
            NOW - 90_000,
        )]
        .into();
        let mut warnings = derive(
            &snapshot,
            &[credential("w1", false)],
            &HashMap::new(),
            NOW,
            INTERVAL,
            Some(&store),
            &deployed(),
        );
        date_by_clock(&mut warnings, &starts);

        assert!(
            warnings.iter().all(|w| w.condition != Condition::WorkerLoggedWarnings),
            "{warnings:?}"
        );
        let unreachable = warnings
            .iter()
            .find(|w| w.condition == Condition::DestinationUnreachable)
            .unwrap();
        assert!(
            unreachable
                .message
                .ends_with(". Last reported by worker w1: 503 unavailable"),
            "the latest row's error: {}",
            unreachable.message
        );
        assert_eq!(unreachable.severity, Severity::Failed);
        assert_eq!(
            unreachable.since_millis,
            Some(NOW - 90_000),
            "the catalog's own start time"
        );
        assert!(
            unreachable.message.contains("all 1 worker in this group"),
            "the spread stays: {}",
            unreachable.message
        );
    }

    /// A catalog warning as its own function would raise it, for [`fold_logged_details`] to tell a log on.
    fn catalog(condition: Condition, subject_kind: SubjectKind, subject_id: &str, group: &str) -> Warning {
        Warning {
            crossed_millis: None,
            said_normal: false,
            area: None,
            condition,
            subject_kind,
            subject_id: subject_id.to_string(),
            subject_name: None,
            class: None,
            r#type: None,
            group: Some(group.to_string()),
            severity: Severity::Failed,
            since_millis: Some(NOW - 90_000),
            message: "it is wrong".to_string(),
        }
    }

    /// Each warning is a series a scraper can page on, labeled by what it is and what it is about, with its start
    /// where known. One about the leader names no group, and the label is left out rather than empty.
    #[test]
    fn a_warning_is_a_series_a_scraper_pages_on() {
        let blocked = catalog(Condition::SourceBlocked, SubjectKind::Source, "orders", "payments");
        let leader = Warning {
            group: None,
            since_millis: None,
            ..catalog(Condition::RemoteNotFollowed, SubjectKind::Leader, "leader", "")
        };
        let text = as_metrics(&[blocked, leader]);
        let start = (NOW - 90_000) as f64 / 1000.0;
        assert_eq!(
            text,
            format!(
                "# TYPE smeltr_warning gauge\n\
                 smeltr_warning{{condition=\"remoteNotFollowed\",severity=\"failed\",subject=\"leader\",subject_kind=\"leader\"}} 1\n\
                 smeltr_warning{{condition=\"sourceBlocked\",group=\"payments\",severity=\"failed\",subject=\"orders\",subject_kind=\"source\"}} 1\n\
                 # TYPE smeltr_warning_start_time_seconds gauge\n\
                 smeltr_warning_start_time_seconds{{condition=\"sourceBlocked\",group=\"payments\",severity=\"failed\",subject=\"orders\",subject_kind=\"source\"}} {start}\n"
            )
        );
    }

    /// A viewer sees the warnings of the groups they hold. One about the leader itself names no group, and only an
    /// administrator sees it.
    #[test]
    fn a_warning_is_seen_by_whoever_holds_its_group() {
        let payments = Access::Areas(BTreeMap::from([("payments".to_string(), Level::Viewer)]));
        let theirs = catalog(Condition::SourceBlocked, SubjectKind::Source, "orders", "payments");
        let elsewhere = catalog(Condition::SourceBlocked, SubjectKind::Source, "orders", "search");
        let leader = Warning {
            group: None,
            ..catalog(Condition::RemoteNotFollowed, SubjectKind::Leader, "leader", "payments")
        };
        assert!(theirs.visible_to(&payments));
        assert!(!elsewhere.visible_to(&payments));
        assert!(!leader.visible_to(&payments));
        assert!(
            [theirs, elsewhere, leader]
                .iter()
                .all(|w| w.visible_to(&Access::Administrator))
        );
    }

    #[test]
    fn each_folded_line_tells_its_detail_on_the_catalog_warning_it_repeats() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    line_event(
                        0,
                        NOW - 50_000,
                        "destinations.stalled",
                        "a destination is stalled",
                        &[("destination", "es-prod"), ("error", "connection refused")],
                    ),
                    // No `error` field: the sentence stands in for it.
                    line_event(
                        1,
                        NOW - 30_000,
                        "deploy.commit_refused",
                        "a commit will not run",
                        &[("subject", "abc123")],
                    ),
                    // Repeated lines tell nothing, though their subject matches by accident.
                    line_event(
                        2,
                        NOW - 20_000,
                        "pipelines.rows_rejected",
                        "a destination refused rows",
                        &[("subject", "es-prod"), ("reason", "mapper_parsing_exception")],
                    ),
                    line_event(
                        3,
                        NOW - 10_000,
                        "pipelines.source_blocked",
                        "a source is blocked",
                        &[("subject", "orders"), ("why", "es-prod refuses")],
                    ),
                ],
            )
            .unwrap();
        let logged = recent_logs(Some(&store), &[], NOW);
        let mut out = vec![
            catalog(
                Condition::DestinationUnreachable,
                SubjectKind::Destination,
                "es-prod",
                "g",
            ),
            catalog(Condition::WorkerNotDeployingItsTarget, SubjectKind::Worker, "w1", "g"),
            // The same destination name in another group is another destination.
            catalog(
                Condition::DestinationUnreachable,
                SubjectKind::Destination,
                "es-prod",
                "other",
            ),
            catalog(Condition::DestinationRefusing, SubjectKind::Destination, "es-prod", "g"),
            catalog(Condition::SourceBlocked, SubjectKind::Source, "orders", "g"),
        ];
        fold_logged_details(&mut out, &logged);

        let told: Vec<&str> = out.iter().map(|w| w.message.as_str()).collect();
        assert_eq!(
            told,
            vec![
                "it is wrong. Last reported by worker w1: connection refused",
                "it is wrong. Last reported by worker w1: a commit will not run",
                "it is wrong",
                "it is wrong",
                "it is wrong",
            ]
        );
        assert!(
            out.iter()
                .all(|w| w.severity == Severity::Failed && w.since_millis == Some(NOW - 90_000))
        );
        assert!(
            worker_logged_warnings(&logged).is_empty(),
            "a folded or repeated line raises nothing alone"
        );
    }

    #[test]
    fn a_fold_tells_the_latest_report_across_workers() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        for (worker, at, error) in [("w1", NOW - 20_000, "newer"), ("w2", NOW - 60_000, "older")] {
            store
                .record_logs(
                    worker,
                    1,
                    Some("g"),
                    &[line_event(
                        0,
                        at,
                        "destinations.stalled",
                        "stalled",
                        &[("destination", "search"), ("error", error)],
                    )],
                )
                .unwrap();
        }
        let mut out = vec![catalog(
            Condition::DestinationUnreachable,
            SubjectKind::Destination,
            "search",
            "g",
        )];
        fold_logged_details(&mut out, &recent_logs(Some(&store), &[], NOW));
        assert_eq!(out[0].message, "it is wrong. Last reported by worker w1: newer");
    }

    /// One worker stalled on two destinations tells each its own error, and a line it logs about two subjects is
    /// still one warning, the latest of them since the earliest.
    #[test]
    fn one_workers_line_about_two_subjects_folds_onto_each_and_warns_once() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[
                    line_event(
                        0,
                        NOW - 50_000,
                        "destinations.stalled",
                        "stalled",
                        &[("destination", "search"), ("error", "search refused")],
                    ),
                    line_event(
                        1,
                        NOW - 20_000,
                        "destinations.stalled",
                        "stalled",
                        &[("destination", "archive"), ("error", "archive refused")],
                    ),
                    line_event(
                        2,
                        NOW - 40_000,
                        "destinations.message_ceiling",
                        "first",
                        &[("subject", "a")],
                    ),
                    line_event(
                        3,
                        NOW - 10_000,
                        "destinations.message_ceiling",
                        "second",
                        &[("subject", "b")],
                    ),
                ],
            )
            .unwrap();
        let logged = recent_logs(Some(&store), &[], NOW);
        let mut out = vec![
            catalog(
                Condition::DestinationUnreachable,
                SubjectKind::Destination,
                "search",
                "g",
            ),
            catalog(
                Condition::DestinationUnreachable,
                SubjectKind::Destination,
                "archive",
                "g",
            ),
        ];
        fold_logged_details(&mut out, &logged);
        let told: Vec<&str> = out.iter().map(|w| w.message.as_str()).collect();
        assert_eq!(
            told,
            vec![
                "it is wrong. Last reported by worker w1: search refused",
                "it is wrong. Last reported by worker w1: archive refused",
            ]
        );

        let alone = worker_logged_warnings(&logged);
        assert_eq!(alone.len(), 1, "{alone:?}");
        assert!(alone[0].message.contains("second"), "{}", alone[0].message);
        assert_eq!(alone[0].since_millis, Some(NOW - 40_000));
    }

    #[test]
    fn a_revoked_workers_log_is_not_folded() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        store
            .record_logs(
                "w1",
                1,
                Some("g"),
                &[line_event(
                    0,
                    NOW - 20_000,
                    "destinations.stalled",
                    "stalled",
                    &[("destination", "search"), ("error", "refused")],
                )],
            )
            .unwrap();
        let mut out = vec![catalog(
            Condition::DestinationUnreachable,
            SubjectKind::Destination,
            "search",
            "g",
        )];
        fold_logged_details(&mut out, &recent_logs(Some(&store), &[credential("w1", true)], NOW));
        assert_eq!(out[0].message, "it is wrong");
    }

    #[test]
    fn nothing_wrong_is_an_empty_catalog() {
        let healthy = vec![thread_health("w1", "reader-1", 0, vec![])];
        let warnings = derive(
            &healthy,
            &[credential("w1", false)],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &deployed(),
        );
        assert!(warnings.is_empty());
    }

    #[test]
    fn worker_silent_raises_past_the_threshold_and_is_absent_within_it() {
        let quiet = vec![thread_health("w1", "t0", 10_000, vec![])];
        let warnings = derive(&quiet, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].subject_kind, SubjectKind::Worker);
        assert_eq!(warnings[0].subject_id, "w1");
        assert_eq!(warnings[0].severity, Severity::Failed);
        assert_eq!(warnings[0].since_millis, Some(NOW - 10_000));
        assert!(warnings[0].message.contains("w1"));

        let fresh = vec![thread_health("w1", "t0", 500, vec![])];
        assert!(
            derive(&fresh, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "within the threshold, silence is absent -- this is the point of derived, never stored"
        );
    }

    /// Each status from the worker's freshest thread, revoked before all of them.
    #[test]
    fn a_worker_stands_where_its_freshest_thread_puts_it() {
        let status = |revoked, t: Option<&ThreadHealth>| WorkerStatus::of(revoked, t, INTERVAL * STALE_AFTER_INTERVALS);
        let fresh = thread_health("w1", "t0", 500, vec![]);
        let quiet = thread_health("w1", "t0", stale_after_ms(INTERVAL) as u64 + 1, vec![]);
        let mut stopped = thread_health("w1", "t0", stale_after_ms(INTERVAL) as u64 + 1, vec![]);
        stopped.stopped_at_millis = Some(NOW);
        assert_eq!(status(false, Some(&fresh)), WorkerStatus::Online);
        assert_eq!(status(false, Some(&quiet)), WorkerStatus::Silent);
        assert_eq!(status(false, Some(&stopped)), WorkerStatus::Stopped);
        assert_eq!(status(false, None), WorkerStatus::NeverHeartbeated);
        assert_eq!(status(true, Some(&fresh)), WorkerStatus::Revoked);
        assert_eq!(status(true, None), WorkerStatus::Revoked);
    }

    #[test]
    fn worker_silent_excludes_a_revoked_worker() {
        let quiet = vec![thread_health("w1", "t0", 10_000, vec![])];
        let warnings = derive(
            &quiet,
            &[credential("w1", true)],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &deployed(),
        );
        assert!(warnings.is_empty(), "revocation is deliberate, not a failure");
    }

    #[test]
    fn a_worker_on_another_build_is_raised_until_it_matches() {
        let on = |worker_id: &str, version: &str, release: Option<&str>| {
            let mut t = thread_health(worker_id, "reader-0", 0, vec![]);
            t.smeltr_version = version.to_string();
            t.release = release.map(str::to_string);
            t
        };
        let raised = workers_on_another_build(
            &[
                on("w1", "2026.1.1+main.0000000", None),
                on("w2", "2026.1.1+main.1a2b3c4", None),
                on("w3", "", None),
            ],
            "1a2b3c4",
            None,
        );
        assert_eq!(
            raised.iter().map(|w| w.subject_id.as_str()).collect::<Vec<_>>(),
            ["w1", "w3"],
            "the date and branch do not count, and a worker that names no build is on another one"
        );
        assert!(
            raised[0].message.contains("0000000") && raised[0].message.contains("1a2b3c4"),
            "{raised:?}"
        );

        let raised = workers_on_another_build(
            &[
                on("w1", "2026.1.1+main.0000000", Some("1.2.0")),
                on("w2", "2026.1.1+main.2222222", Some("2.0.0")),
                on("w3", "2026.1.1+main.3333333", None),
            ],
            "1a2b3c4",
            Some("1.3.1"),
        );
        assert_eq!(
            raised.iter().map(|w| w.subject_id.as_str()).collect::<Vec<_>>(),
            ["w2", "w3"],
            "a release of the leader's major is on its build, and another major or a dev build is not"
        );
        assert!(
            raised[0].message.contains("2.0.0") && raised[0].message.contains("1.3.1"),
            "{raised:?}"
        );

        let mut stopped = on("w1", "2026.1.1+main.0000000", None);
        stopped.stopped_at_millis = Some(NOW);
        assert!(
            workers_on_another_build(&[stopped], "1a2b3c4", None).is_empty(),
            "a stopped worker is not deploying"
        );
    }

    #[test]
    fn a_worker_on_another_release_it_is_compatible_with_is_info() {
        let on = |worker_id: &str, commit: &str, release: Option<&str>| {
            let mut t = thread_health(worker_id, "reader-0", 0, vec![]);
            t.smeltr_version = format!("2026.1.1+main.{commit}");
            t.release = release.map(str::to_string);
            t
        };
        let fleet = [
            on("w1", "1111111", Some("1.2.0")),
            on("w2", "2222222", Some("1.3.1")),
            on("w3", "3333333", Some("2.0.0")),
            on("w4", "4444444", None),
            on("w5", "5555555", Some("1.4.0-rc1")),
            on("w6", "6666666", Some("1.4.0")),
        ];
        let raised = workers_on_another_release(&fleet, "2222222", Some("1.3.1"));
        assert_eq!(
            raised.iter().map(|w| w.subject_id.as_str()).collect::<Vec<_>>(),
            ["w1", "w6"],
            "older or newer within the major; not the leader's own, another major, a dev build or a pre-release"
        );
        assert!(raised.iter().all(|w| w.severity == Severity::Info), "{raised:?}");
        assert_eq!(raised[0].message, "worker w1 is on 1.2.0, and this leader on 1.3.1");

        assert!(
            workers_on_another_release(&fleet, "2222222", None).is_empty(),
            "a leader that is no release has none to compare"
        );
        let mut stopped = on("w1", "1111111", Some("1.2.0"));
        stopped.stopped_at_millis = Some(NOW);
        assert!(
            workers_on_another_release(&[stopped], "2222222", Some("1.3.1")).is_empty(),
            "a stopped worker runs nothing"
        );
    }

    #[test]
    fn a_newer_release_is_info_about_this_leader_since_it_was_first_seen() {
        let newer = crate::leader::updates::Newer {
            release: "1.3.0".into(),
            url: "https://github.com/smeltr-sh/smeltr/releases/tag/v1.3.0".into(),
            since: 42,
        };
        let w = newer_release(&newer, "1.2.0");
        assert_eq!(
            (w.severity, w.subject_kind, w.since_millis),
            (Severity::Info, SubjectKind::Leader, Some(42))
        );
        assert_eq!(w.group, None, "for administrators only");
        assert_eq!(w.message, "smeltr 1.3.0 is out, and this leader runs 1.2.0");
    }

    #[test]
    fn a_worker_near_its_memory_limit_is_raised() {
        let using = |worker_id: &str, used: u64, limit: Option<u64>| {
            let mut t = thread_health(worker_id, "reader-0", 0, vec![]);
            t.resources = Some(crate::heartbeat::ResourceReport {
                memory_used_bytes: used,
                memory_limit_bytes: limit,
                memory_limited: true,
                ..Default::default()
            });
            t
        };
        const GIB: u64 = 1 << 30;
        let raised = workers_memory_high(
            &[
                using("w1", 9 * GIB, Some(10 * GIB)),
                using("w2", 89 * GIB / 10, Some(10 * GIB)),
                using("w3", GIB, None),
            ],
            INTERVAL,
        );
        assert_eq!(
            raised.iter().map(|w| w.subject_id.as_str()).collect::<Vec<_>>(),
            ["w1"],
            "90% is raised, 89% is not, and no limit is nothing to measure against"
        );
        assert_eq!(raised[0].severity, Severity::Warning);
        assert_eq!(raised[0].group.as_deref(), Some("g"));
        assert!(
            raised[0].message.contains("90%")
                && raised[0].message.contains("9.0 GiB")
                && raised[0].message.contains("10.0 GiB"),
            "{raised:?}"
        );

        let mut stopped = using("w1", GIB, Some(GIB));
        stopped.stopped_at_millis = Some(NOW);
        assert!(
            workers_memory_high(&[stopped], INTERVAL).is_empty(),
            "a stopped worker is not using memory"
        );

        let silent = using("w1", GIB, Some(GIB));
        let silent = ThreadHealth {
            last_seen_millis_ago: stale_after_ms(INTERVAL) as u64 + 1,
            ..silent
        };
        assert!(
            workers_memory_high(&[silent], INTERVAL).is_empty(),
            "a silent worker's last reading is too old to act on"
        );
    }

    /// A worker that said it was stopping and then went quiet did what it said. Its silence is not a failure, and
    /// what its last report says about deploying -- nothing running, a commit found -- is a deployment let go of
    /// on purpose.
    #[test]
    fn a_worker_that_stopped_on_notice_is_neither_silent_nor_behind() {
        let mut stopped = behind("w1", None, "newer", None);
        stopped.last_seen_millis_ago = 60_000;
        stopped.stopped_at_millis = Some(NOW - 60_000);
        let long_ago = HashMap::from([(not_deploying_key("w1", "newer"), NOW - 60 * 60 * 1000)]);
        let derived = |snapshot: &[ThreadHealth]| {
            derive(
                snapshot,
                &[credential("w1", false)],
                &long_ago,
                NOW,
                INTERVAL,
                None,
                &deployed(),
            )
        };

        assert!(derived(std::slice::from_ref(&stopped)).is_empty());
        assert!(
            !not_deploying_facts(std::slice::from_ref(&stopped)).any(|k| k == not_deploying_key("w1", "newer")),
            "the clock would age a failure that is not one"
        );

        let failed = ThreadHealth {
            stopped_at_millis: None,
            ..stopped
        };
        let conditions: Vec<Condition> = derived(&[failed]).into_iter().map(|w| w.condition).collect();
        assert_eq!(
            conditions,
            [Condition::WorkerSilent, Condition::WorkerNotDeployingItsTarget],
            "the same worker gone without a word"
        );
    }

    #[test]
    fn enrolled_never_heartbeating_raises_and_clears_once_a_thread_appears() {
        let creds = vec![credential("w2", false)];
        let warnings = derive(&[], &creds, &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].subject_kind, SubjectKind::Worker);
        assert_eq!(warnings[0].subject_id, "w2");
        assert_eq!(warnings[0].severity, Severity::Warning);
        assert_eq!(
            warnings[0].since_millis, None,
            "the registry cannot know when this started"
        );

        let now_reporting = vec![thread_health("w2", "t0", 0, vec![])];
        assert!(
            derive(
                &now_reporting,
                &creds,
                &HashMap::new(),
                NOW,
                INTERVAL,
                None,
                &deployed()
            )
            .is_empty(),
            "absent the moment a thread shows up, even an empty bootstrap one"
        );
    }

    #[test]
    fn enrolled_never_heartbeating_excludes_a_revoked_worker() {
        let warnings = derive(
            &[],
            &[credential("w3", true)],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &deployed(),
        );
        assert!(warnings.is_empty());
    }

    #[test]
    fn source_held_raises_from_the_reason_text_and_clears_when_it_stops() {
        let held = vec![thread_health(
            "w1",
            "reader-3",
            0,
            vec![blocked_metric(
                "7",
                "destination 2 refused a record and is set to block: bad schema. fix the schema, then it resumes.",
            )],
        )];
        let warnings = derive(&held, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert_eq!(w.subject_kind, SubjectKind::Source);
        assert_eq!(w.subject_id, "7");
        assert_eq!(w.severity, Severity::Failed);
        assert!(w.message.contains("destination 2"), "{}", w.message);
        assert!(w.message.contains("fix the schema"), "{}", w.message);

        let resumed = vec![thread_health("w1", "reader-3", 0, vec![])];
        assert!(
            derive(&resumed, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the fact clears the moment the reader stops reporting a reason"
        );
    }

    /// A source blocked on a different cause on each worker raises each cause, each in its reader's own words: one
    /// worker waiting does not hide another held.
    #[test]
    fn a_source_blocked_on_two_causes_across_workers_raises_both() {
        let caused = |cause: &str| {
            let mut m = blocked_metric("7", cause);
            m.labels.push(("cause".to_string(), cause.to_string()));
            m
        };
        let health = vec![
            thread_health("w1", "reader-3", 0, vec![caused("waiting")]),
            thread_health("w2", "reader-3", 0, vec![caused("held")]),
        ];
        let w = derive(&health, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let got: Vec<_> = w.iter().map(|w| (w.condition, w.message.as_str())).collect();
        assert_eq!(got.len(), 2, "{w:?}");
        assert!(got.contains(&(Condition::SourceBlocked, "held")), "{got:?}");
        assert!(got.contains(&(Condition::SourceWaiting, "waiting")), "{got:?}");
    }

    /// Each cause a reader names is its own condition, so a source waiting on a destination reads apart from one a
    /// config change has to clear. A reader that names none is blocked as before.
    #[test]
    fn a_blocked_source_s_condition_is_its_cause() {
        let caused = |cause: Option<&str>| {
            let mut m = blocked_metric("7", "why");
            if let Some(cause) = cause {
                m.labels.push(("cause".to_string(), cause.to_string()));
            }
            let health = vec![thread_health("w1", "reader-3", 0, vec![m])];
            let w = derive(&health, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
            assert_eq!(w.len(), 1, "{w:?}");
            (w[0].condition, w[0].severity)
        };
        assert_eq!(caused(None), (Condition::SourceBlocked, Severity::Failed));
        assert_eq!(caused(Some("held")), (Condition::SourceBlocked, Severity::Failed));
        assert_eq!(caused(Some("refused")), (Condition::SourceRefused, Severity::Failed));
        assert_eq!(caused(Some("waiting")), (Condition::SourceWaiting, Severity::Warning));
        assert_eq!(
            caused(Some("a cause from a newer build")),
            (Condition::SourceBlocked, Severity::Failed)
        );
    }

    #[test]
    fn source_helds_since_time_comes_from_the_fact_clock() {
        let held = vec![thread_health("w1", "reader-3", 0, vec![blocked_metric("7", "blocked")])];
        let mut starts = HashMap::new();
        starts.insert(
            FactKey::new(Condition::SourceBlocked, scoped_subject("g", "7")),
            NOW - 240_000,
        );
        let mut warnings = derive(&held, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        date_by_clock(&mut warnings, &starts);
        assert_eq!(warnings[0].since_millis, Some(NOW - 240_000));

        // No entry in the clock (as if this were the fact's first heartbeat) leaves it unknown rather than "now".
        date_by_clock(&mut warnings, &HashMap::new());
        assert_eq!(warnings[0].since_millis, None);
    }

    /// The defect E4 exists to fix, at the layer an operator actually reads: which source, and why, in words that
    /// name the fix -- and the recovery half, since a fact that never clears is worse than one that never fired.
    #[test]
    fn source_unreachable_raises_from_the_reason_text_and_clears_when_it_recovers() {
        let unreachable = vec![thread_health(
            "w1",
            "reader-3",
            0,
            vec![unreachable_metric(
                "7",
                "Global error: BrokerTransportFailure: kafka-nowhere.invalid:9092/bootstrap: Failed to resolve \
                 'kafka-nowhere.invalid:9092': Name or service not known",
            )],
        )];
        let warnings = derive(&unreachable, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert_eq!(w.condition, Condition::SourceUnreachable);
        assert_eq!(w.subject_kind, SubjectKind::Source);
        assert_eq!(w.subject_id, "7");
        assert_eq!(w.severity, Severity::Failed);
        assert!(w.message.contains("kafka-nowhere.invalid"), "{}", w.message);
        assert!(w.message.starts_with("source 7 fails: Global error"), "{}", w.message);

        // Recovered: the reader stopped reporting the metric (`Reader::connection_error_fact` cleared it), same as
        // `SourceBlocked` clearing once a reader stops reporting a block reason.
        let recovered = vec![thread_health("w1", "reader-3", 0, vec![])];
        assert!(
            derive(&recovered, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the fact clears the moment the reader stops reporting a reason"
        );
    }

    /// A capture waits for the workers holding rows it is shown: a reader whose block keeps records, for a capture of
    /// its source, and an egress thread keeping refused rows, for one at its destination. A source blocked on a
    /// destination holds nothing there, and a worker not expected, in another group, or heard from only by a thread
    /// long gone, is not waited for.
    #[test]
    fn a_capture_waits_for_the_workers_holding_its_rows() {
        const WITHIN: Duration = Duration::from_secs(30);
        let caused = |source: &str, cause: BlockCause| MetricSampleDto {
            labels: vec![
                ("source".to_string(), source.to_string()),
                ("cause".to_string(), cause.name().to_string()),
            ],
            ..blocked_metric(source, "blocked")
        };
        let kept = |destination: &str, rows: f64| MetricSampleDto {
            metric: DESTINATION_HELD_ROWS.to_string(),
            labels: vec![("destination".to_string(), destination.to_string())],
            value: MetricValueDto::Gauge(rows),
        };
        let snapshot = vec![
            thread_health("held", "reader-0", 0, vec![caused("orders", BlockCause::Held)]),
            thread_health("unnamed", "reader-0", 0, vec![blocked_metric("orders", "blocked")]),
            thread_health("refused", "reader-0", 0, vec![caused("orders", BlockCause::Refused)]),
            thread_health("other", "reader-0", 0, vec![caused("audit", BlockCause::Held)]),
            thread_health("keeps", "egress-0", 0, vec![kept("search", 3.0)]),
            thread_health("drained", "egress-0", 0, vec![kept("search", 0.0)]),
            thread_health("unexpected", "reader-0", 0, vec![caused("orders", BlockCause::Held)]),
            thread_health_in(
                "h",
                "elsewhere",
                "reader-0",
                0,
                vec![caused("orders", BlockCause::Held)],
            ),
            thread_health("gone", "reader-1", 60_000, vec![caused("orders", BlockCause::Held)]),
        ];
        let expected: HashSet<String> = [
            "held",
            "unnamed",
            "refused",
            "other",
            "keeps",
            "drained",
            "elsewhere",
            "gone",
        ]
        .map(String::from)
        .into();
        let mut source: Vec<String> = holding_for_capture(&snapshot, "g", &expected, WITHIN, Some("orders"), None)
            .into_iter()
            .collect();
        source.sort();
        assert_eq!(source, ["held", "unnamed"]);
        let destination = holding_for_capture(&snapshot, "g", &expected, WITHIN, None, Some("search"));
        assert_eq!(destination, HashSet::from(["keeps".to_string()]));
    }

    /// An idle source -- polling and finding nothing, `SOURCE_BLOCKED_REASON`'s absence already proves this is not
    /// `SourceBlocked` -- must not read as `SourceUnreachable` either: the whole point is telling the two apart.
    #[test]
    fn an_idle_source_raises_no_unreachable_warning() {
        let idle = vec![thread_health(
            "w1",
            "reader-3",
            0,
            vec![MetricSampleDto {
                metric: "smeltr_tick_idle_polls_total".to_string(),
                labels: vec![("source".to_string(), "7".to_string())],
                value: MetricValueDto::Counter(40),
            }],
        )];
        assert!(derive(&idle, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty());
    }

    #[test]
    fn source_unreachables_since_time_comes_from_the_fact_clock() {
        let unreachable = vec![thread_health(
            "w1",
            "reader-3",
            0,
            vec![unreachable_metric("7", "down")],
        )];
        let mut starts = HashMap::new();
        starts.insert(
            FactKey::new(Condition::SourceUnreachable, scoped_subject("g", "7")),
            NOW - 60_000,
        );
        let mut warnings = derive(&unreachable, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        date_by_clock(&mut warnings, &starts);
        assert_eq!(warnings[0].since_millis, Some(NOW - 60_000));

        date_by_clock(&mut warnings, &HashMap::new());
        assert_eq!(warnings[0].since_millis, None);
    }

    /// A source can be blocked by a destination and unreachable at once -- two different facts about the same
    /// subject, each its own warning, neither masking the other.
    #[test]
    fn source_held_and_source_unreachable_are_independent_warnings_on_the_same_source() {
        let both = vec![thread_health(
            "w1",
            "reader-3",
            0,
            vec![blocked_metric("7", "blocked"), unreachable_metric("7", "down")],
        )];
        let warnings = derive(&both, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 2);
        assert!(warnings.iter().any(|w| w.condition == Condition::SourceBlocked));
        assert!(warnings.iter().any(|w| w.condition == Condition::SourceUnreachable));
    }

    /// The defect a destination that has lost its connection leaves, at the layer an operator reads: which
    /// destination, and the recovery half, since a fact that never clears is worse than one that never fired.
    #[test]
    fn destination_unreachable_raises_when_unhealthy_and_clears_when_it_recovers() {
        let down = vec![egress_thread_health(
            "w1",
            "egress-2",
            0,
            vec![destination_healthy_metric("2", 0.0)],
        )];
        let warnings = derive(&down, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert_eq!(w.condition, Condition::DestinationUnreachable);
        assert_eq!(w.subject_kind, SubjectKind::Destination);
        assert_eq!(w.subject_id, "2");
        assert_eq!(w.group.as_deref(), Some("g"));
        assert_eq!(w.severity, Severity::Failed);
        assert!(
            w.message.contains("destination 2 cannot be set up or reached"),
            "{}",
            w.message
        );

        // Recovered: the egress thread reports 1.0 again, same as `clear_stall` does on the next success.
        let recovered = vec![egress_thread_health(
            "w1",
            "egress-2",
            0,
            vec![destination_healthy_metric("2", 1.0)],
        )];
        assert!(
            derive(&recovered, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the fact clears the moment the gauge reports healthy again"
        );
    }

    /// The registry never evicts: a thread that stops heartbeating (moved groups, redeployed without this
    /// destination, or simply stopped) leaves its last-reported 0.0 behind forever. Past `stale_after` that row is
    /// not this worker's current say, the same bound `running_deployments` applies -- without it, a warning would
    /// outlive every worker that could ever clear it.
    #[test]
    fn a_stale_threads_reported_unhealthy_destination_does_not_raise() {
        let stale_ago = stale_after_ms(INTERVAL) as u64 + 1;
        let frozen = vec![egress_thread_health(
            "w1",
            "egress-2",
            stale_ago,
            vec![destination_healthy_metric("2", 0.0)],
        )];
        // The worker itself going silent is its own, correct warning (`WorkerSilent`); what must not also appear
        // is a `DestinationUnreachable` extrapolated from a row nothing has refreshed in just as long.
        assert!(
            !derive(&frozen, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed())
                .iter()
                .any(|w| w.condition == Condition::DestinationUnreachable),
            "a frozen row from a thread that has gone silent is not a current fact"
        );
    }

    /// A deploy that removes a blocked source stops its reader, and the worker's later heartbeats no longer list
    /// that thread, but the registry keeps the reader's last row. Past `stale_after` that row says nothing about now,
    /// so it raises no source warning and starts no fact clock.
    #[test]
    fn a_gone_readers_blocked_or_unreachable_source_does_not_raise() {
        let stale_ago = stale_after_ms(INTERVAL) as u64 + 1;
        let snapshot = vec![
            thread_health("w1", "egress-1", 0, vec![]),
            thread_health(
                "w1",
                "reader-orders",
                stale_ago,
                vec![
                    blocked_metric("orders", "held"),
                    unreachable_metric("orders", "refused"),
                ],
            ),
        ];
        assert!(
            !derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed())
                .iter()
                .any(|w| w.subject_kind == SubjectKind::Source),
            "a gone reader's row raises no source warning"
        );
    }

    /// The registry keeps the row of a source's thread after the worker stops it, and a heartbeat carries registry
    /// samples under a thread id that no thread runs; the spread clause counts neither, only the workers that run the
    /// source now.
    #[test]
    fn a_source_unreachables_spread_counts_only_workers_running_it_now() {
        let stale_ago = stale_after_ms(INTERVAL) as u64 + 1;
        let mut leftover = thread_health(
            "w3",
            "reader-orders",
            0,
            vec![MetricSampleDto {
                metric: "smeltr_source_records_total".to_string(),
                labels: vec![("source".to_string(), "orders".to_string())],
                value: MetricValueDto::Gauge(1.0),
            }],
        );
        leftover.report.kind = None;
        let snapshot = vec![
            leftover,
            thread_health("w1", "reader-orders", 0, vec![unreachable_metric("orders", "refused")]),
            thread_health(
                "w2",
                "reader-orders",
                stale_ago,
                vec![unreachable_metric("orders", "refused")],
            ),
        ];
        let w = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed())
            .into_iter()
            .find(|w| w.condition == Condition::SourceUnreachable)
            .expect("w1 still cannot reach the broker");
        assert!(w.message.contains("all 1 worker in this group"), "{}", w.message);
    }

    /// A redeploy that drops a destination leaves the registry's last gauge for its old thread id owed;
    /// `worker::report::thread_reports` carries it forward under a perfectly current heartbeat, but with no kind, since
    /// nothing running claims that thread id any more (`RuntimeReport::followed_by`). Staleness alone would not
    /// catch this -- the row's age is zero -- so this must not raise either.
    #[test]
    fn an_orphaned_leftover_gauge_with_no_kind_does_not_raise() {
        let mut orphan = thread_health("w1", "egress-2", 0, vec![destination_healthy_metric("2", 0.0)]);
        orphan.report.kind = None;
        assert!(
            !derive(&[orphan], &[], &HashMap::new(), NOW, INTERVAL, None, &deployed())
                .iter()
                .any(|w| w.condition == Condition::DestinationUnreachable),
            "a leftover carried under a thread id nothing runs is not this worker's current say"
        );
    }

    #[test]
    fn destination_unreachables_since_time_comes_from_the_fact_clock() {
        let down = vec![egress_thread_health(
            "w1",
            "egress-2",
            0,
            vec![destination_healthy_metric("2", 0.0)],
        )];
        let mut starts = HashMap::new();
        starts.insert(
            FactKey::new(Condition::DestinationUnreachable, scoped_subject("g", "2")),
            NOW - 90_000,
        );
        let mut warnings = derive(&down, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        date_by_clock(&mut warnings, &starts);
        assert_eq!(warnings[0].since_millis, Some(NOW - 90_000));

        date_by_clock(&mut warnings, &HashMap::new());
        assert_eq!(warnings[0].since_millis, None);
    }

    /// Two workers sharing one destination, only one of them cut off from it: the message has to say so rather than
    /// reading as the broker itself being down.
    #[test]
    fn destination_unreachables_message_names_a_subset_of_the_groups_workers() {
        let snapshot = vec![
            egress_thread_health("w1", "egress-2", 0, vec![destination_healthy_metric("2", 0.0)]),
            egress_thread_health("w2", "egress-2", 0, vec![destination_healthy_metric("2", 1.0)]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let w = warnings
            .iter()
            .find(|w| w.condition == Condition::DestinationUnreachable)
            .unwrap();
        assert!(w.message.contains("1 of 2 workers"), "{}", w.message);
    }

    /// A worker gone stale must not inflate the denominator either: two workers on paper, one of them not
    /// currently anything, reads as the one live worker's own complete outage -- not a partial one that points
    /// at particular hosts over the broker itself.
    #[test]
    fn a_stale_worker_does_not_inflate_the_spread_denominator() {
        let stale_ago = stale_after_ms(INTERVAL) as u64 + 1;
        let snapshot = vec![
            egress_thread_health("w1", "egress-2", 0, vec![destination_healthy_metric("2", 0.0)]),
            egress_thread_health("w2", "egress-2", stale_ago, vec![destination_healthy_metric("2", 1.0)]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let w = warnings
            .iter()
            .find(|w| w.condition == Condition::DestinationUnreachable)
            .unwrap();
        assert!(w.message.contains("all 1 worker"), "{}", w.message);
    }

    /// A destination can be refusing records and unreachable at once -- two different facts about the same
    /// subject, each its own warning, neither masking the other.
    #[test]
    fn destination_refusing_and_destination_unreachable_are_independent_warnings_on_the_same_destination() {
        let both = vec![egress_thread_health(
            "w1",
            "egress-2",
            0,
            vec![
                refusal_metric("2", NOW - 100, "429"),
                destination_healthy_metric("2", 0.0),
            ],
        )];
        let warnings = derive(&both, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 2);
        assert!(warnings.iter().any(|w| w.condition == Condition::DestinationRefusing));
        assert!(
            warnings
                .iter()
                .any(|w| w.condition == Condition::DestinationUnreachable)
        );
    }

    #[test]
    fn destination_refusing_raises_when_fresh_and_is_absent_once_stale() {
        let fresh = vec![thread_health(
            "w1",
            "egress-2",
            0,
            vec![refusal_metric("2", NOW - 500, "429 es_rejected_execution_exception")],
        )];
        let warnings = derive(&fresh, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].subject_kind, SubjectKind::Destination);
        assert_eq!(warnings[0].subject_id, "2");
        assert_eq!(warnings[0].severity, Severity::Failed);
        assert!(warnings[0].message.contains("429 es_rejected_execution_exception"));

        let stale_at = NOW - stale_after_ms(INTERVAL) - 1;
        let old = vec![thread_health(
            "w1",
            "egress-2",
            0,
            vec![refusal_metric("2", stale_at, "429 ...")],
        )];
        assert!(
            derive(&old, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the ring keeps history; a warning is not a log of what once happened"
        );
    }

    #[test]
    fn destination_refusing_prefers_the_freshest_of_several_threads() {
        let snapshot = vec![
            thread_health(
                "w1",
                "egress-2",
                0,
                vec![refusal_metric("2", NOW - 5_000, "old wording")],
            ),
            thread_health("w2", "egress-2", 0, vec![refusal_metric("2", NOW - 100, "new wording")]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(
            warnings.len(),
            1,
            "one destination is one warning, however many workers dispatch to it"
        );
        assert!(warnings[0].message.contains("new wording"));
    }

    /// A store holding destination "out"'s mean pace headroom, one value per ten-second bucket, the last at `last`,
    /// with bytes delivered in each bucket `delivered` says.
    fn store_with_headroom(values: &[f64], delivered: impl Fn(usize) -> bool, last: i64) -> RegistryStore {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let key = serde_json::to_string(&[("destination", "out"), ("group", "g")]).unwrap();
        let first = last - (values.len() as i64 - 1) * 10_000;
        for (i, v) in values.iter().enumerate() {
            let at = first + i as i64 * 10_000;
            store.record_gauge_max(PACE_HEADROOM_METRIC, &key, at, *v).unwrap();
            if delivered(i) {
                store
                    .record_delta(super::super::BYTES_DELIVERED_METRIC, &key, at, 4096.0)
                    .unwrap();
            }
        }
        store
    }

    #[test]
    fn a_destination_near_its_share_for_five_minutes_is_held_back_by_memory() {
        let now = 1_000_000_000;
        // Mostly at its share, with the dips a running estimate makes.
        let mut values = vec![0.0; 30];
        for (i, dip) in [(3, 0.3), (6, 0.5), (11, 0.4), (18, 0.2), (24, 0.1)] {
            values[i] = dip;
        }
        let warnings = destinations_memory_bound(Some(&store_with_headroom(&values, |_| true, now)), now);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0].condition, Condition::DestinationMemoryBound);
        assert_eq!(warnings[0].severity, Severity::Info);
        assert_eq!(warnings[0].subject_id, "out");
        assert_eq!(warnings[0].since_millis, Some(now - 29 * 10_000));
    }

    #[test]
    fn a_destination_with_room_or_too_little_time_is_not_held_back() {
        let now = 1_000_000_000;
        let mut values = vec![0.0; 30];
        values[10] = 3.5;
        assert!(
            destinations_memory_bound(Some(&store_with_headroom(&values, |_| true, now)), now).is_empty(),
            "a mean of more than a tenth"
        );
        assert!(
            destinations_memory_bound(Some(&store_with_headroom(&[0.0; 26], |_| true, now)), now).is_empty(),
            "less than five minutes"
        );
    }

    #[test]
    fn a_destination_that_stopped_delivering_is_not_held_back() {
        let now = 1_000_000_000;
        // It stalled half way, and its last reading stood.
        let store = store_with_headroom(&[0.0; 30], |i| i < 15, now);
        assert!(destinations_memory_bound(Some(&store), now).is_empty());
        let store = store_with_headroom(&[0.0; 30], |i| i != 7, now);
        assert_eq!(
            destinations_memory_bound(Some(&store), now).len(),
            1,
            "a quiet moment is not a stall"
        );
    }

    /// A store holding worker "w1"'s CPU usage, the share of its limit used in each ten-second bucket, the last at
    /// `last`, added up as the worker's counter adds it.
    /// Each bucket holds the share of its CPU limit a worker used and the seconds that share was measured over; the
    /// last bucket is at `last`. A bucket of no seconds is one no heartbeat reached.
    fn store_with_cpu(buckets: &[(f64, f64)], last: i64) -> RegistryStore {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let key = serde_json::to_string(&[("group", "g"), ("worker", "w1")]).unwrap();
        let first = last - (buckets.len() as i64 - 1) * 10_000;
        for (i, (share, secs)) in buckets.iter().enumerate().filter(|(_, (_, secs))| *secs > 0.0) {
            let at = first + i as i64 * 10_000;
            store.record_delta(CPU_USAGE_METRIC, &key, at, share * secs).unwrap();
            store.record_delta(CPU_MEASURED_METRIC, &key, at, *secs).unwrap();
        }
        store
    }

    #[test]
    fn a_worker_near_its_cpu_limit_for_five_minutes_is_raised() {
        let now = 1_000_000_000;
        // Busy throughout, with short dips.
        let mut buckets = vec![(0.95, 10.0); 30];
        buckets[4].0 = 0.7;
        buckets[20].0 = 0.8;
        let warnings = workers_cpu_high(Some(&store_with_cpu(&buckets, now)), now);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0].condition, Condition::WorkerCpuHigh);
        assert_eq!(warnings[0].severity, Severity::Warning);
        assert_eq!(warnings[0].subject_id, "w1");
        assert_eq!(warnings[0].group.as_deref(), Some("g"));
        assert_eq!(warnings[0].since_millis, Some(now - 29 * 10_000));
        assert!(
            warnings[0].message.contains("used 94% of its CPU"),
            "{}",
            warnings[0].message
        );
    }

    #[test]
    fn the_bucket_still_filling_does_not_pull_a_busy_worker_below_the_limit() {
        let now = 1_000_000_000;
        let mut buckets = vec![(0.91, 10.0); 30];
        buckets[29].1 = 5.0;
        assert_eq!(workers_cpu_high(Some(&store_with_cpu(&buckets, now)), now).len(), 1);
    }

    #[test]
    fn cpu_time_a_late_heartbeat_carries_is_shared_over_the_buckets_it_missed() {
        let now = 1_000_000_000;
        let mut buckets = vec![(0.85, 10.0); 30];
        buckets[10..12].fill((0.0, 0.0));
        buckets[12].1 = 30.0;
        assert!(workers_cpu_high(Some(&store_with_cpu(&buckets, now)), now).is_empty());
    }

    #[test]
    fn a_worker_with_room_a_burst_or_too_little_time_is_not_raised() {
        let now = 1_000_000_000;
        assert!(
            workers_cpu_high(Some(&store_with_cpu(&[(0.85, 10.0); 30], now)), now).is_empty(),
            "below the share"
        );
        let mut burst = vec![(0.2, 10.0); 30];
        burst[25..].fill((1.0, 10.0));
        assert!(
            workers_cpu_high(Some(&store_with_cpu(&burst, now)), now).is_empty(),
            "a burst"
        );
        assert!(
            workers_cpu_high(Some(&store_with_cpu(&[(1.0, 10.0); 26], now)), now).is_empty(),
            "less than five minutes"
        );
        assert!(
            workers_cpu_high(Some(&store_with_cpu(&[(1.0, 10.0); 30], now - 60_000)), now).is_empty(),
            "a worker that went silent a minute ago"
        );
    }

    #[test]
    fn lag_climbing_stays_silent_on_too_few_samples_to_judge() {
        // Five rising peaks, one short of LAG_CLIMB_PEAKS.
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0]);
        assert!(lag_climbing(Some(&store), NOW).is_empty());
    }

    #[test]
    fn lag_climbing_raises_once_it_climbs_for_enough_straight_samples() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].condition, Condition::LagClimbing);
        assert_eq!(warnings[0].subject_kind, SubjectKind::Source);
        assert_eq!(warnings[0].subject_id, "7");
        assert_eq!(warnings[0].group.as_deref(), Some("g"));
        assert_eq!(warnings[0].severity, Severity::Warning);
        assert_eq!(
            warnings[0].since_millis,
            Some(lag_bucket(0, 6)),
            "the run started at the very first peak"
        );
    }

    /// Rows source 7 in group "g" read in each of the last `buckets` [`LAG_TIER`] buckets closed at [`NOW`].
    fn read_rows(store: &RegistryStore, per_bucket: f64, buckets: usize) {
        let key = serde_json::to_string(&[("group", "g"), ("source", "7")]).unwrap();
        for i in 0..buckets {
            store
                .record_delta(super::super::ROWS_IN_METRIC, &key, lag_bucket(i, buckets), per_bucket)
                .unwrap();
        }
    }

    /// The false alarm this gate is for: 35 records a second, lag rising 24 to 39, about a second behind.
    #[test]
    fn lag_climbing_stays_silent_on_a_climb_worth_under_a_minute_of_reading() {
        let store = store_with_lag(&[24.0, 27.0, 30.0, 33.0, 36.0, 39.0]);
        read_rows(&store, 10_500.0, 6);
        assert!(lag_climbing(Some(&store), NOW).is_empty());
    }

    #[test]
    fn lag_climbing_raises_once_the_climb_is_over_a_minute_of_reading() {
        // One record a second read, 600 behind.
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        read_rows(&store, 300.0, 6);
        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0]
                .message
                .contains("100 to 600 over the last 30 minutes, about 10 minutes behind;"),
            "{}",
            warnings[0].message
        );
    }

    /// Messages source 7 in group "g" finished in each of the last `buckets` [`LAG_TIER`] buckets closed at [`NOW`].
    fn finish_messages(store: &RegistryStore, per_bucket: f64, buckets: usize) {
        let key = serde_json::to_string(&[("group", "g"), ("source", "7")]).unwrap();
        for i in 0..buckets {
            store
                .record_delta(MESSAGES_FINISHED, &key, lag_bucket(i, buckets), per_bucket)
                .unwrap();
        }
    }

    /// A queue's lag counts messages, each an object of many rows: it drains at the messages it finishes, not at the
    /// rows it reads, which would hide its climb.
    #[test]
    fn a_queues_climb_is_judged_by_the_messages_it_finishes() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        read_rows(&store, 100_000.0, 6);
        finish_messages(&store, 300.0, 6);
        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(warnings.len(), 1, "one message a second, 600 behind");
        let msg = &warnings[0].message;
        assert!(msg.contains("source 7 in worker group"), "{msg}");
        assert!(msg.contains("about 10 minutes behind"), "{msg}");

        let store = store_with_lag(&[24.0, 27.0, 30.0, 33.0, 36.0, 39.0]);
        finish_messages(&store, 10_500.0, 6);
        assert!(
            lag_climbing(Some(&store), NOW).is_empty(),
            "35 messages a second, a second behind"
        );

        // Stuck on its first object: many rows read, no message finished yet.
        let store = store_with_lag(&[24.0, 27.0, 30.0, 33.0, 36.0, 39.0]);
        read_rows(&store, 100_000.0, 6);
        finish_messages(&store, 0.0, 6);
        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(
            warnings.len(),
            1,
            "a queue is judged by messages before it finishes one"
        );
        assert!(
            warnings[0].message.contains("with nothing finished meanwhile"),
            "{}",
            warnings[0].message
        );
    }

    #[test]
    fn lag_climbing_is_absent_once_a_sample_no_longer_rises() {
        let flat = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 500.0]);
        assert!(
            lag_climbing(Some(&flat), NOW).is_empty(),
            "holding steady is not climbing"
        );

        let falls = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 450.0]);
        assert!(
            lag_climbing(Some(&falls), NOW).is_empty(),
            "catching up clears it immediately"
        );
    }

    #[test]
    fn a_longer_climb_is_dated_from_the_windows_start() {
        // Eight rising peaks: only the window's six are read.
        let store = store_with_lag(&[10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0]);
        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(warnings[0].since_millis, Some(lag_bucket(2, 8)));
        assert!(warnings[0].message.contains("30 to 80"), "{}", warnings[0].message);
    }

    #[test]
    fn lag_climbing_is_absent_when_the_window_holds_a_dip() {
        // Dips at the window's second peak (300 -> 250), then rises to its end.
        let store = store_with_lag(&[100.0, 200.0, 300.0, 250.0, 260.0, 270.0, 280.0]);
        assert!(lag_climbing(Some(&store), NOW).is_empty());
    }

    #[test]
    fn lag_climbing_judges_each_partition_on_its_own() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let climbing = lag_subject_key("g", "7", "orders", "0");
        let steady = lag_subject_key("g", "7", "orders", "1");
        for (i, v) in [100.0, 200.0, 300.0, 400.0, 500.0, 600.0].into_iter().enumerate() {
            store
                .record_gauge_max(SOURCE_LAG_METRIC, &climbing, lag_bucket(i, 6), v)
                .unwrap();
        }
        for (i, v) in [50.0; 6].into_iter().enumerate() {
            store
                .record_gauge_max(SOURCE_LAG_METRIC, &steady, lag_bucket(i, 6), v)
                .unwrap();
        }

        let warnings = lag_climbing(Some(&store), NOW);
        assert_eq!(warnings.len(), 1, "only the climbing partition raises");
        assert!(warnings[0].message.contains("partition 0"), "{}", warnings[0].message);
    }

    #[test]
    fn lag_climbings_sentence_names_the_source_the_partition_the_group_and_the_fix() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        let warnings = lag_climbing(Some(&store), NOW);
        let msg = &warnings[0].message;
        assert!(msg.contains("source 7"), "{msg}");
        assert!(msg.contains("partition 0"), "{msg}");
        assert!(msg.contains("orders"), "{msg}");
        assert!(msg.contains("\"g\""), "{msg}");
        assert!(msg.contains("add workers if every worker reads this source"), "{msg}");
    }

    /// Two groups running a source of the same id keep a lag series each, so a climb in one is told from a climb in
    /// the other.
    #[test]
    fn two_groups_reporting_lag_for_the_same_source_id_are_two_series_and_two_warnings() {
        let g1 = store_with_lag_in("g1", &[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        // Same subject id ("7", "orders", "0"), a different group: independent series, so seed it directly rather
        // than reopening a store `store_with_lag_in` already committed to one group.
        let key = lag_subject_key("g2", "7", "orders", "0");
        for (i, v) in [60.0, 50.0, 40.0, 30.0, 20.0, 10.0].into_iter().enumerate() {
            g1.record_gauge_max(SOURCE_LAG_METRIC, &key, lag_bucket(i, 6), v)
                .unwrap();
        }

        let warnings = lag_climbing(Some(&g1), NOW);
        assert_eq!(
            warnings.len(),
            1,
            "g2's lag is falling, not climbing -- only g1's series raises: {warnings:?}"
        );
        assert_eq!(warnings[0].group.as_deref(), Some("g1"));
    }

    /// The demo's lag: it climbs between commits and falls when one lands, every half minute. Every bucket's peak is
    /// the same, so nothing climbs.
    #[test]
    fn lag_climbing_stays_silent_on_lag_that_rises_and_falls_with_each_commit() {
        let store = RegistryStore::open(Path::new(":memory:")).unwrap();
        let key = lag_subject_key("g", "7", "orders", "0");
        let from = lag_bucket(0, 6);
        for (n, at) in (from..LAG_TIER.align(NOW)).step_by(10_000).enumerate() {
            let lag = [300.0, 1_400.0, 2_900.0][n % 3];
            store.record_gauge_max(SOURCE_LAG_METRIC, &key, at, lag).unwrap();
        }
        assert!(lag_climbing(Some(&store), NOW).is_empty());
    }

    #[test]
    fn lag_climbing_is_absent_once_the_partition_stops_reporting() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        let later = NOW + LAG_TIER.bucket_ms();
        assert!(lag_climbing(Some(&store), later).is_empty());
    }

    #[test]
    fn lag_climbing_does_not_read_the_open_bucket_as_a_dip() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        let key = lag_subject_key("g", "7", "orders", "0");
        store
            .record_gauge_max(SOURCE_LAG_METRIC, &key, LAG_TIER.align(NOW), 10.0)
            .unwrap();
        assert_eq!(lag_climbing(Some(&store), NOW).len(), 1);
    }

    #[test]
    fn derive_folds_lag_climbing_into_the_catalog() {
        let store = store_with_lag(&[100.0, 200.0, 300.0, 400.0, 500.0, 600.0]);
        let warnings = derive(&[], &[], &HashMap::new(), NOW, INTERVAL, Some(&store), &deployed());
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].condition, Condition::LagClimbing);
    }

    #[test]
    fn group_not_deployed_raises_for_a_worker_whose_group_main_holds_no_subtree_for() {
        let heartbeating = vec![thread_health("w1", "t0", 0, vec![])];
        let warnings = derive(
            &heartbeating,
            &[],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &HashMap::new(),
        );
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert_eq!(w.condition, Condition::GroupNotDeployed);
        assert_eq!(w.subject_kind, SubjectKind::Worker);
        assert_eq!(w.subject_id, "w1");
        assert_eq!(
            w.group.as_deref(),
            Some("g"),
            "the group the worker reported, not the worker itself"
        );
        assert_eq!(w.severity, Severity::Warning);
        assert!(w.message.contains("\"g\""), "{}", w.message);
    }

    /// One worker restarted from group `a` into group `b`: its old thread's row, older, still names `a`. Returns
    /// two snapshots, with its rows in each order, since a snapshot promises no order.
    fn moved_from_a_to_b() -> [Vec<ThreadHealth>; 2] {
        let old = || thread_health_in("a", "w1", "t-old", 20_000, vec![]);
        let new = || thread_health_in("b", "w1", "t-new", 10_000, vec![]);
        [vec![old(), new()], vec![new(), old()]]
    }

    fn deployed_at(groups: &[&str]) -> HashMap<String, String> {
        groups.iter().map(|g| (g.to_string(), "config".to_string())).collect()
    }

    fn of(warnings: &[Warning], condition: Condition) -> Vec<&Warning> {
        warnings.iter().filter(|w| w.condition == condition).collect()
    }

    #[test]
    fn worker_silent_names_the_group_of_the_workers_freshest_row() {
        for snapshot in moved_from_a_to_b() {
            let warnings = derive(
                &snapshot,
                &[],
                &HashMap::new(),
                NOW,
                INTERVAL,
                None,
                &deployed_at(&["a", "b"]),
            );
            let silent = of(&warnings, Condition::WorkerSilent);
            assert_eq!(silent.len(), 1);
            assert_eq!(silent[0].group.as_deref(), Some("b"));
        }
    }

    #[test]
    fn group_not_deployed_judges_a_worker_by_the_group_of_its_freshest_row() {
        for snapshot in moved_from_a_to_b() {
            let only_b = derive(
                &snapshot,
                &[],
                &HashMap::new(),
                NOW,
                INTERVAL,
                None,
                &deployed_at(&["b"]),
            );
            assert!(of(&only_b, Condition::GroupNotDeployed).is_empty());

            let only_a = derive(
                &snapshot,
                &[],
                &HashMap::new(),
                NOW,
                INTERVAL,
                None,
                &deployed_at(&["a"]),
            );
            let not_deployed = of(&only_a, Condition::GroupNotDeployed);
            assert_eq!(not_deployed.len(), 1);
            assert_eq!(not_deployed[0].group.as_deref(), Some("b"));
        }
    }

    #[test]
    fn group_not_deployed_is_absent_once_main_holds_the_groups_subtree() {
        let heartbeating = vec![thread_health("w1", "t0", 0, vec![])];
        assert!(
            derive(&heartbeating, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the worker is fine -- the group it reports is what main lacks"
        );
    }

    #[test]
    fn group_not_deployed_since_time_comes_from_the_fact_clock() {
        let heartbeating = vec![thread_health("w1", "t0", 0, vec![])];
        let mut starts = HashMap::new();
        starts.insert(FactKey::new(Condition::GroupNotDeployed, "w1"), NOW - 60_000);
        let mut warnings = derive(
            &heartbeating,
            &[],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &HashMap::new(),
        );
        date_by_clock(&mut warnings, &starts);
        assert_eq!(warnings[0].since_millis, Some(NOW - 60_000));
    }

    #[test]
    fn a_group_not_deployed_fact_is_keyed_by_the_worker_alone() {
        let heartbeating = vec![thread_health("w1", "t0", 0, vec![])];
        let warnings = derive(
            &heartbeating,
            &[],
            &HashMap::new(),
            NOW,
            INTERVAL,
            None,
            &HashMap::new(),
        );
        assert!(issue_facts(&warnings, &HashSet::new()).contains(&FactKey::new(Condition::GroupNotDeployed, "w1")));
    }

    #[test]
    fn a_warning_serializes_to_the_wire_spelling() {
        let w = Warning {
            crossed_millis: None,
            said_normal: false,
            area: None,
            condition: Condition::SourceBlocked,
            subject_kind: SubjectKind::Source,
            class: None,
            r#type: None,
            subject_id: "7".to_string(),
            subject_name: None,
            group: Some("g".to_string()),
            severity: Severity::Failed,
            since_millis: Some(1234),
            message: "destination 2 refused a record".to_string(),
        };
        let json = serde_json::to_string(&w).unwrap();
        assert_eq!(
            json,
            r#"{"condition":"sourceBlocked","subjectKind":"source","subjectId":"7","group":"g","severity":"failed","sinceMillis":1234,"message":"destination 2 refused a record"}"#
        );

        let no_group_or_start = Warning {
            group: None,
            since_millis: None,
            ..w
        };
        let json = serde_json::to_string(&no_group_or_start).unwrap();
        assert!(json.contains(r#""group":null"#), "{json}");
        assert!(json.contains(r#""sinceMillis":null"#), "{json}");
    }

    // -- group scoping (a source or destination id is unique only within its group) ------------------

    /// Two groups running a source of the same id must not collapse into one warning: source ids are unique only
    /// within a group plus `shared/`.
    #[test]
    fn two_groups_running_a_source_of_the_same_id_are_two_separate_warnings() {
        let snapshot = vec![
            thread_health_in("g1", "w1", "reader-3", 0, vec![blocked_metric("7", "blocked in g1")]),
            thread_health_in("g2", "w2", "reader-3", 0, vec![blocked_metric("7", "blocked in g2")]),
        ];
        let deployed = HashMap::from([
            ("g1".to_string(), "c1".to_string()),
            ("g2".to_string(), "c2".to_string()),
        ]);
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed);
        let held: Vec<&Warning> = warnings
            .iter()
            .filter(|w| w.condition == Condition::SourceBlocked)
            .collect();

        assert_eq!(held.len(), 2, "one source id, two groups, two facts: {held:?}");
        assert!(
            held.iter()
                .any(|w| w.group.as_deref() == Some("g1") && w.message.contains("blocked in g1"))
        );
        assert!(
            held.iter()
                .any(|w| w.group.as_deref() == Some("g2") && w.message.contains("blocked in g2"))
        );
    }

    /// A `shared/` source runs in every group that draws on it; a worker reports the group it serves, not where the
    /// config was authored, so the same source id blocked in one group is not blocked in another that also runs it.
    #[test]
    fn a_shared_source_held_in_one_group_does_not_raise_in_another() {
        let snapshot = vec![
            thread_health_in("g1", "w1", "reader-3", 0, vec![blocked_metric("shared-src", "blocked")]),
            thread_health_in("g2", "w2", "reader-3", 0, vec![]), // g2 runs it too, but it is fine there
        ];
        let deployed = HashMap::from([
            ("g1".to_string(), "c1".to_string()),
            ("g2".to_string(), "c2".to_string()),
        ]);
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed);
        let held: Vec<&Warning> = warnings
            .iter()
            .filter(|w| w.condition == Condition::SourceBlocked)
            .collect();

        assert_eq!(held.len(), 1, "only the group it is actually blocked in: {held:?}");
        assert_eq!(held[0].group.as_deref(), Some("g1"));
    }

    /// Only some of a group's workers currently unreachable points at those hosts, not the broker -- the message
    /// has to say so.
    #[test]
    fn source_unreachables_message_names_a_subset_of_the_groups_workers() {
        fn idle_poll(source_id: &str) -> MetricSampleDto {
            MetricSampleDto {
                metric: "smeltr_tick_idle_polls_total".to_string(),
                labels: vec![("source".to_string(), source_id.to_string())],
                value: MetricValueDto::Counter(3),
            }
        }
        let snapshot = vec![
            thread_health("w1", "reader-3", 0, vec![unreachable_metric("7", "down")]),
            thread_health("w2", "reader-3", 0, vec![idle_poll("7")]),
            thread_health("w3", "reader-3", 0, vec![idle_poll("7")]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let w = warnings
            .iter()
            .find(|w| w.condition == Condition::SourceUnreachable)
            .unwrap();
        assert!(w.message.contains("1 of 3 workers"), "{}", w.message);
    }

    /// Every one of a group's workers reporting the same fact says so plainly too, rather than leaving "how many"
    /// for the reader to count.
    #[test]
    fn destination_refusings_message_says_when_every_worker_reports_it() {
        let snapshot = vec![
            thread_health("w1", "egress-2", 0, vec![refusal_metric("2", NOW - 100, "429")]),
            thread_health("w2", "egress-2", 0, vec![refusal_metric("2", NOW - 100, "429")]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let w = warnings
            .iter()
            .find(|w| w.condition == Condition::DestinationRefusing)
            .unwrap();
        assert!(w.message.contains("all 2 workers"), "{}", w.message);
    }

    #[test]
    fn a_worker_whose_refusal_is_no_longer_fresh_is_not_counted_as_refusing() {
        let snapshot = vec![
            thread_health("w1", "egress-2", 0, vec![refusal_metric("2", NOW - 100, "429")]),
            thread_health("w2", "egress-2", 0, vec![refusal_metric("2", NOW - 600_000, "429")]),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        let w = of(&warnings, Condition::DestinationRefusing)[0];
        assert!(w.message.contains("1 of 2 workers"), "{}", w.message);
    }

    #[test]
    fn of_several_workers_blocked_the_first_by_worker_gives_the_reason() {
        let snapshot = vec![
            thread_health(
                "w2",
                "reader-7",
                0,
                vec![blocked_metric("7", "the second worker's reason")],
            ),
            thread_health(
                "w1",
                "reader-7",
                0,
                vec![blocked_metric("7", "the first worker's reason")],
            ),
        ];
        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());
        assert_eq!(
            of(&warnings, Condition::SourceBlocked)[0].message,
            "the first worker's reason"
        );
    }

    /// The constraint that keeps a capture out of the fleet's alarms. A cold capture opens a throwaway consumer
    /// against a source nothing is deployed to read, on a session with its own deadline -- so its trouble is the
    /// author's to see in the capture panel, not a condition about a production source. That holds today because
    /// the catalog reads four metric names and all four are written by `Reader`, which a cold capture bypasses.
    /// Nothing enforces that but this test: give the cold path a fact channel and the catalog starts raising
    /// warnings about sources no bundle names.
    #[test]
    fn a_captures_own_samples_raise_nothing_in_the_catalog() {
        let from_capture = MetricSampleDto {
            metric: "smeltr_capture_records_total".to_string(),
            labels: vec![("source".to_string(), "orders-west".to_string())],
            value: MetricValueDto::Counter(40),
        };
        let snapshot = vec![thread_health("w1", "capture", 0, vec![from_capture])];

        let warnings = derive(&snapshot, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed());

        assert!(
            warnings.is_empty(),
            "a capture's own counters are not facts about a production source: {warnings:?}"
        );

        // The control, so the emptiness above means something: the same thread carrying a name the catalog does
        // read raises against the source it names. What keeps a capture quiet is which names it writes, nothing else.
        let as_a_fact = vec![thread_health(
            "w1",
            "capture",
            0,
            vec![unreachable_metric("orders-west", "no brokers")],
        )];
        assert!(
            !derive(&as_a_fact, &[], &HashMap::new(), NOW, INTERVAL, None, &deployed()).is_empty(),
            "the harness raises when the name is one the catalog reads"
        );
    }

    fn code(id: &str, fingerprint: &str) -> crate::leader::store::UsableEnrollmentCode {
        crate::leader::store::UsableEnrollmentCode {
            id: id.to_string(),
            group_id: String::new(),
            fingerprint: fingerprint.to_string(),
        }
    }

    /// An enrollment code names its root inside the value an operator pastes, so a rotation dooms the ones naming the
    /// root it is leaving. Said while it is open, which is the whole window in which anything can be done about it:
    /// spent before the cutover, or minted again after.
    #[test]
    fn an_enrollment_code_naming_the_outgoing_root_is_said_while_the_rotation_is_open() {
        let doomed = code("ec_outgoing", OUTGOING);
        let fine = code("ec_incoming", "the root being moved to");
        // From before some earlier authority change: it brings nobody in already, and this rotation is not what
        // an operator should be told to act on about it. The Enrollment codes page calls this one replaced.
        let already_dead = code("ec_older", "a root left behind long ago");

        let said = enrollment_code_names_outgoing_authority(
            &[doomed.clone(), fine.clone(), already_dead.clone()],
            &under_way(),
        );
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].subject_id, "ec_outgoing");
        assert_eq!(said[0].subject_kind, SubjectKind::EnrollmentCode);
        assert!(
            said[0].message.contains("withdrawn when the rotation finishes"),
            "the operator is not told what becomes of it: {}",
            said[0].message
        );

        assert!(
            enrollment_code_names_outgoing_authority(&[doomed, fine, already_dead], &settled()).is_empty(),
            "an enrollment code is only doomed by a rotation, and none is open"
        );
    }

    /// Every enrollment code reads as doomed against a root this leader could not read, and a fleet of warnings naming
    /// enrollment codes that are fine is how an operator learns to ignore the one that is not.
    #[test]
    fn a_rotation_this_leader_cannot_read_dooms_no_enrollment_code() {
        let any = code("ec_any", OUTGOING);
        assert!(
            enrollment_code_names_outgoing_authority(&[any], &crate::leader::enrollment_codes::Presenting::Unreadable)
                .is_empty()
        );
    }

    /// A rotation that cannot finish un-silences this warning, and the remedy it names has to be one the leader
    /// will accept: starting another rotation is refused while this one is open.
    #[test]
    fn a_stuck_rotation_is_told_what_it_can_actually_do() {
        let dying = authority(3650, 10);
        let said = authority_aging(
            Some(&dying),
            &Rotating::Stuck("the incoming authority's private key is missing.".to_string()),
            NOW,
        );
        assert_eq!(said.len(), 1, "a stuck rotation said nothing");
        assert!(
            said[0].message.contains("abandon the rotation"),
            "the remedy is one the leader refuses: {}",
            said[0].message
        );
        assert!(
            said[0].message.contains("private key is missing"),
            "the operator is not told what is stuck: {}",
            said[0].message
        );
        assert!(
            authority_aging(Some(&dying), &Rotating::UnderWay, NOW).is_empty(),
            "a rotation that can still finish is an answer already coming"
        );
    }

    fn standing(key: crate::leader::store::KeyState, unopenable: Vec<Unopenable>) -> KeyStanding {
        KeyStanding {
            path: std::path::PathBuf::from("/var/lib/smeltr-keys/sealing.key"),
            key,
            unopenable,
        }
    }

    /// Issue 21: a leader whose key is gone says so once, as a failure about itself, and names the fix.
    #[test]
    fn a_missing_encryption_key_is_one_failure_that_names_the_fix() {
        let broken = standing(
            crate::leader::store::KeyState::Missing,
            vec![
                Unopenable::Secret("es-auth".to_string()),
                Unopenable::Setting(crate::leader::remote::TOKEN_KEY.to_string()),
            ],
        );
        let facts = encryption_key_facts(&broken, &[]);
        let starts: HashMap<FactKey, i64> = facts.iter().map(|f| (f.clone(), NOW)).collect();
        let said = encryption_key_warnings(&broken, &[], &Default::default(), &starts);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].condition, Condition::SecretsKeyUnusable);
        assert_eq!(said[0].severity, Severity::Failed);
        assert_eq!(said[0].subject_kind, SubjectKind::Leader);
        assert_eq!(said[0].since_millis, Some(NOW));
        assert!(
            said[0]
                .message
                .contains("is missing, so the 2 stored secrets cannot be opened"),
            "{}",
            said[0].message
        );
        assert!(
            said[0].message.contains("Secrets, Encryption key"),
            "{}",
            said[0].message
        );
    }

    /// After a regeneration each value to enter again is its own warning, named where it is entered.
    #[test]
    fn each_value_a_regenerated_key_cannot_open_is_its_own_warning() {
        let held = standing(
            crate::leader::store::KeyState::Held {
                key_id: "5be1a09c44d7f312".to_string(),
            },
            vec![
                Unopenable::Secret("es-auth".to_string()),
                Unopenable::Setting(crate::leader::oidc::CLIENT_SECRET_KEY.to_string()),
                Unopenable::Certificate("ingest-tls".to_string()),
                Unopenable::Certificate("receiver-tls".to_string()),
                Unopenable::Certificate("acme".to_string()),
            ],
        );
        let issued = crate::leader::store::Kept::Issued(crate::leader::store::Issued {
            names: vec!["receiver.example.com".to_string()],
            validity_days: 365,
            key_type: crate::leader::tls::KeyType::default(),
        });
        let kept = [
            ("receiver-tls".to_string(), issued),
            ("acme".to_string(), crate::leader::store::Kept::Acme),
        ]
        .into_iter()
        .collect();
        let said = encryption_key_warnings(&held, &[], &kept, &HashMap::new());
        assert_eq!(said.len(), 5);
        assert!(
            said.iter()
                .all(|w| w.condition == Condition::SecretNeedsValue && w.severity == Severity::Warning)
        );
        assert_eq!(
            (said[0].subject_kind, said[0].subject_id.as_str()),
            (SubjectKind::Secret, "es-auth")
        );
        assert!(said[0].message.ends_with("Store a new version"));
        assert_eq!(
            (said[1].subject_kind, said[1].subject_id.as_str()),
            (SubjectKind::Leader, "Single sign-on client secret")
        );
        assert!(
            said[1]
                .message
                .ends_with("Enter it again under Accounts, Single sign-on"),
            "{}",
            said[1].message
        );
        assert_eq!(
            (said[2].subject_kind, said[2].subject_id.as_str()),
            (SubjectKind::Certificate, "ingest-tls")
        );
        assert!(
            said[2].message.ends_with("Replace it in Admin → Certificates"),
            "{}",
            said[2].message
        );
        assert!(
            said[3]
                .message
                .contains("The leader issues a new version within the hour"),
            "{}",
            said[3].message
        );
        assert!(
            said[4]
                .message
                .ends_with("Order it again in Admin → System → Leader certificate"),
            "{}",
            said[4].message
        );
        assert!(said.iter().all(|w| w.group.is_none()), "an administrator's to act on");

        assert!(
            encryption_key_warnings(
                &standing(crate::leader::store::KeyState::Absent, vec![]),
                &[],
                &Default::default(),
                &HashMap::new()
            )
            .is_empty()
        );
    }

    /// An alert channel's secret is named for its channel, as its row names it, and the mail password for the server.
    #[test]
    fn an_alert_secret_to_enter_again_is_named_for_its_channel() {
        use crate::leader::alerts::{Channel, Format, Kind, MAIL_PASSWORD_KEY, secret_key};
        let channel = Channel {
            id: "c1".into(),
            name: "On call".into(),
            kind: Kind::Webhook {
                url: "https://events.pagerduty.com/v2/enqueue".into(),
                format: Format::PagerDuty,
                secret_header: None,
            },
            groups: None,
            include_message: false,
            conditions: Vec::new(),
            muted_until: None,
        };
        let held = standing(
            crate::leader::store::KeyState::Held {
                key_id: "5be1a09c44d7f312".to_string(),
            },
            vec![
                Unopenable::Setting(MAIL_PASSWORD_KEY.to_string()),
                Unopenable::Setting(secret_key("c1")),
            ],
        );
        let said = encryption_key_warnings(&held, &[channel], &Default::default(), &HashMap::new());
        let named: Vec<&str> = said.iter().map(|w| w.subject_id.as_str()).collect();
        assert_eq!(named, ["Mail server password", "On call: routing key"]);
        assert!(
            said.iter()
                .all(|w| w.message.ends_with("Enter it again under System, Alerts")),
            "{said:?}"
        );
    }

    /// Every issue gets one fact on the clock: one that times itself keeps its own, any other gets one by its name.
    #[test]
    fn issue_facts_add_one_for_each_issue_not_on_the_clock() {
        let issue = |condition, subject: &str, group: Option<&str>| Warning {
            crossed_millis: None,
            said_normal: false,
            condition,
            subject_kind: SubjectKind::Source,
            subject_id: subject.into(),
            subject_name: None,
            group: group.map(str::to_owned),
            severity: Severity::Warning,
            since_millis: None,
            message: String::new(),
            class: None,
            r#type: None,
            area: None,
        };
        let clocked = HashSet::from([
            FactKey::new(Condition::SourceBlocked, scoped_subject("edge", "orders")),
            FactKey::new(Condition::SecretsKeyUnusable, KEY_SUBJECT),
        ]);
        let issues = [
            issue(Condition::SourceBlocked, "orders", Some("edge")),
            issue(Condition::SecretsKeyUnusable, KEY_SUBJECT, None),
            issue(Condition::LagClimbing, "orders", Some("edge")),
            issue(Condition::WorkerSilent, "w1", None),
        ];
        assert_eq!(
            issue_facts(&issues, &clocked),
            HashSet::from([
                FactKey::new(Condition::LagClimbing, scoped_subject("edge", "orders")),
                FactKey::new(Condition::WorkerSilent, "w1"),
            ])
        );
    }

    /// Every fact is stored under one name and read back from it, and a name no fact has is none.
    #[test]
    fn a_facts_stored_name_reads_back_as_that_fact() {
        let facts = Condition::ALL
            .iter()
            .copied()
            .map(Fact::Issue)
            .chain([Fact::SenderRowsBelow, Fact::TestFailing]);
        for fact in facts {
            assert_eq!(Fact::from_name(fact.name()), Some(fact));
        }
        assert_eq!(Fact::from_name("source_blocked"), None);
    }

    /// A failing test's clock is its own, apart from the issue of the pipeline it tests, even where the test and a
    /// pipeline share an id; and the log says only the pipeline's issue.
    #[test]
    fn a_failing_tests_clock_is_apart_from_its_pipelines_issue() {
        let test = fails_tests_key("edge", "orders");
        let pipeline = FactKey::new(Condition::DeployFailsTests, scoped_subject("edge", "orders"));
        assert_ne!(test, pipeline);
        assert!(test.logged().is_none());
        assert!(pipeline.logged().is_some());
    }

    /// One sender's reading below normal is no issue, so the log says nothing of it; its source's issue is said.
    #[test]
    fn a_senders_fact_is_not_logged_as_an_issue() {
        assert!(FactKey::new(Fact::SenderRowsBelow, "x").logged().is_none());
        let source = FactKey::new(Condition::SendersBelow, scoped_subject("edge", "syslog"));
        assert_eq!(source.logged().map(|it| it.issue), Some("sendersBelow"));
    }

    /// A fact keyed without a group times its issue even where the warning names one, so the issue gets no second fact.
    #[test]
    fn issue_facts_add_none_for_an_issue_timed_by_a_fact_without_its_group() {
        let issue = |condition, kind, subject: &str| {
            Warning::new(
                condition,
                kind,
                subject.to_string(),
                Some("edge".to_string()),
                Severity::Failed,
                None,
                String::new(),
            )
        };
        let clocked = HashSet::from([
            FactKey::new(Condition::GroupNotDeployed, "w1"),
            does_not_load_key("edge"),
            not_deploying_key("w2", "abc123"),
        ]);
        let issues = [
            issue(Condition::GroupNotDeployed, SubjectKind::Worker, "w1"),
            issue(Condition::DeployDoesNotLoad, SubjectKind::Group, "edge"),
            issue(Condition::WorkerNotDeployingItsTarget, SubjectKind::Worker, "w2"),
        ];
        assert_eq!(issue_facts(&issues, &clocked), HashSet::new());
    }
}

#[cfg(test)]
pub(super) mod deployed_certificate_tests {
    use super::*;
    use crate::config_file::test_fixtures::example_json;
    use crate::leader::store;

    /// A self-signed certificate good for `days`, in PEM.
    pub(in crate::leader) fn certificate(days: i64) -> String {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["smeltr-test".to_string()]).unwrap();
        params.not_before = time::OffsetDateTime::now_utc() - std::time::Duration::from_secs(60);
        params.not_after = time::OffsetDateTime::now_utc() + std::time::Duration::from_secs(days as u64 * 24 * 60 * 60);
        params.self_signed(&key).unwrap().pem()
    }

    /// A bundle whose Kafka source trusts `authorities`.
    fn deployed(authorities: &str) -> crate::topology::TopologyConfig {
        let json = example_json().replacen(
            r#""groupId": "smeltr""#,
            &format!(
                r#""groupId": "smeltr", "properties": {{"security.protocol": "SSL"}}, "trustedAuthorities": {}"#,
                serde_json::to_string(authorities).unwrap()
            ),
            1,
        );
        crate::config_file::load_str(&json)
            .expect("a bundle trusting an authority")
            .topology
    }

    /// The window comes off the certificate itself, so a warning about it is about a date rather than about when
    /// anybody looked.
    #[test]
    fn a_deployed_connectors_authorities_are_read_off_the_bundle() {
        let found = tls_of(&deployed(&certificate(90)));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].subject_kind, SubjectKind::Source);
        assert_eq!(found[0].subject_id, "kafka-main");
        assert_eq!(found[0].certificate, None);
        assert_eq!(found[0].trusted.len(), 1);
        let life = found[0].trusted[0].not_after_millis - found[0].trusted[0].not_before_millis;
        assert!(
            (89..=91).contains(&(life / (24 * 60 * 60 * 1000))),
            "read a life of {life}ms off a 90-day certificate"
        );
    }

    /// A trust store holds more than one root, and each is its own answer about when trust runs out.
    #[test]
    fn every_authority_in_a_store_is_read_out_of_it() {
        let store = format!("{}{}", certificate(30), certificate(3650));
        let found = tls_of(&deployed(&store));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].trusted.len(), 2);
    }

    pub(in crate::leader) fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-leader-deployed-certs-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A group's own commit on `main`, with a Kafka source presenting the certificate `acme` and trusting
    /// `authorities`.
    pub(in crate::leader) fn commit_group(
        repo: &std::path::Path,
        parent: &str,
        group: &str,
        authorities: &str,
        message: &str,
    ) -> String {
        let source = format!(
            r#"[{{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g","properties":{{"security.protocol":"SSL"}},"certificate":"acme","trustedAuthorities":{}}}]"#,
            serde_json::to_string(authorities).unwrap()
        );
        let edits = [
            (format!("groups/{group}/system.json"), br#"{"version":1}"#.to_vec()),
            (format!("groups/{group}/sources.json"), source.into_bytes()),
        ]
        .map(|(path, content)| git::FileEdit {
            path,
            content: Some(content),
        });
        match git::commit_edits(
            repo,
            git::MAIN_BRANCH,
            parent,
            Some(parent),
            &edits,
            message,
            &store::Actor::system(),
        )
        .unwrap()
        {
            git::Committed::At(commit) => commit,
            _ => panic!("{message} did not land"),
        }
    }

    /// The commit changed underneath a worker that has not caught up: `deployed_certificates` must keep answering
    /// about what that worker actually runs, not about `main`.
    #[test]
    fn a_certificate_is_read_off_the_commit_a_worker_reports_not_off_main() {
        let data = temp_dir("stale-worker");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();

        let old = commit_group(&repo, &root, "g", &certificate(3), "issue a short-lived certificate");
        // `main` moves on to a replacement, but the worker in this test has not redeployed onto it yet.
        commit_group(
            &repo,
            &old,
            "g",
            &certificate(3650),
            "rotate onto a long-lived certificate",
        );
        assert_ne!(
            git::main_head(&repo).unwrap(),
            old,
            "the fixture must have actually moved main"
        );

        let running = std::collections::HashSet::from([("g".to_string(), old.clone())]);
        let found = deployed_certificates(&data, &Expiries::default(), running, &|_| None);

        assert_eq!(found.len(), 1, "{found:?}");
        let life = found[0].not_after_millis - found[0].not_before_millis;
        assert!(
            life < 4 * 24 * 60 * 60 * 1000,
            "read the long-lived replacement off main instead of the commit the worker reports: {life}ms"
        );
    }

    /// A group split across a rollout has workers on two commits, and a certificate on either is real: replacing
    /// one on `main` must not silently drop the warning for a worker still running the one it replaced.
    #[test]
    fn a_group_split_across_two_commits_reads_both() {
        let data = temp_dir("split-rollout");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();

        let old = commit_group(&repo, &root, "g", &certificate(3), "issue a short-lived certificate");
        let new = commit_group(
            &repo,
            &old,
            "g",
            &certificate(3650),
            "rotate onto a long-lived certificate",
        );

        let running = std::collections::HashSet::from([("g".to_string(), old), ("g".to_string(), new)]);
        let found = deployed_certificates(&data, &Expiries::default(), running, &|_| None);

        assert_eq!(
            found.len(),
            2,
            "a worker on each commit contributes its own certificate: {found:?}"
        );
    }

    /// The certificate a connector presents is read from the list at its newest version, on every poll: it changes
    /// without the bundle.
    #[test]
    fn a_presented_certificate_is_read_from_the_list_as_it_is_now() {
        let data = temp_dir("presented-from-list");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();
        let commit = commit_group(&repo, &root, "g", &certificate(3650), "name a certificate");
        let running = std::collections::HashSet::from([("g".to_string(), commit)]);
        let cache = Expiries::default();

        let listed = certificate(30);
        let chain = |name: &str| (name == "acme").then(|| listed.clone());
        let found = deployed_certificates(&data, &cache, running.clone(), &chain);
        let presented: Vec<_> = found.iter().filter(|c| c.half == Half::Presented).collect();
        assert_eq!(presented.len(), 1, "{found:?}");
        assert_eq!(presented[0].subject_id, "s");
        let life = presented[0].not_after_millis - presented[0].not_before_millis;
        assert!(life < 31 * 24 * 60 * 60 * 1000, "{life}ms");

        let renewed = certificate(365);
        let chain = |name: &str| (name == "acme").then(|| renewed.clone());
        let found = deployed_certificates(&data, &cache, running, &chain);
        let presented: Vec<_> = found.iter().filter(|c| c.half == Half::Presented).collect();
        let life = presented[0].not_after_millis - presented[0].not_before_millis;
        assert!(
            life > 364 * 24 * 60 * 60 * 1000,
            "the cached commit still reads the chain afresh: {life}ms"
        );
    }

    /// A commit nothing has deployed yet -- `main` moved, no worker has heartbeated onto it -- must not raise a
    /// warning about material nobody is running.
    #[test]
    fn a_commit_no_worker_reports_running_contributes_nothing() {
        let data = temp_dir("nobody-running");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let root = git::main_head(&repo).unwrap();
        commit_group(
            &repo,
            &root,
            "g",
            &certificate(3),
            "issue a certificate nobody has deployed",
        );

        let found = deployed_certificates(&data, &Expiries::default(), std::collections::HashSet::new(), &|_| None);
        assert!(found.is_empty(), "{found:?}");
    }
}
