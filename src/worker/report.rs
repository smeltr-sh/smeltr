use super::{assigned, child, memory};
use crate::heartbeat::{self, HeartbeatRequest, PartitionRef, ThreadHeartbeat, ThreadKind};
use crate::metrics::{Metrics, MetricsHandle};
use std::sync::Arc;

/// The `thread` label the deployment-wide gauges are recorded under. Not a thread; the heartbeat reports the bucket as
/// the worker's own.
pub(crate) const DEPLOY_LABEL: &str = "deploy";

pub(crate) fn registry_gauge(registry: &Arc<Metrics>, name: &'static str, value: f64) {
    MetricsHandle::new(registry.clone(), DEPLOY_LABEL).gauge(name, &[], value);
}

/// Records the most each of `parts` may hold, under [`DEPLOY_LABEL`]. Once, at deploy: a gauge reports its value on
/// every read of the registry (`Metrics::peek_delta`), and a runtime runs one deployment, so its parts never change.
pub(crate) fn record_memory_parts(registry: &Arc<Metrics>, parts: &[memory::Part]) {
    let handle = MetricsHandle::new(registry.clone(), DEPLOY_LABEL);
    for part in parts {
        let owner = match part.owner {
            memory::Owner::Worker => None,
            memory::Owner::Source(id) => Some(("source", id.to_string())),
            memory::Owner::Destination(id) => Some(("destination", id.to_string())),
        };
        let mut labels = vec![("part", part.part)];
        labels.extend(owner.as_ref().map(|(key, id)| (*key, id.as_str())));
        handle.gauge("smeltr_memory_part_bytes", &labels, part.bytes as f64);
    }
}

/// One report per running thread, then one for every other bucket the registry has samples under.
///
/// The deployment-wide gauges are recorded under [`DEPLOY_LABEL`], which names no thread, so they match nothing in
/// `running` -- but the cursor is committed past everything peeked, so a bucket left behind here is lost rather than
/// owed. That bucket reports as the worker's own. Any other leftover carries no kind: a label nothing here knows, which
/// is worth seeing rather than guessing at.
pub(crate) fn thread_reports(
    group_id: &str,
    running: &[(String, ThreadKind, Vec<PartitionRef>)],
    mut by_thread: std::collections::HashMap<String, Vec<crate::heartbeat::MetricSampleDto>>,
) -> Vec<ThreadHeartbeat> {
    let mut out: Vec<ThreadHeartbeat> = running
        .iter()
        .map(|(thread_id, kind, partitions_owned)| ThreadHeartbeat {
            thread_id: thread_id.clone(),
            group_id: group_id.to_string(),
            kind: Some(*kind),
            partitions_owned: partitions_owned.clone(),
            metrics: by_thread.remove(thread_id).unwrap_or_default(),
        })
        .collect();
    // Sorted: the request is compared in tests and read by a human, and a HashMap's order is neither stable nor
    // meaningful.
    let mut rest: Vec<(String, Vec<crate::heartbeat::MetricSampleDto>)> = by_thread.into_iter().collect();
    rest.sort_by(|a, b| a.0.cmp(&b.0));
    out.extend(rest.into_iter().map(|(thread_id, metrics)| ThreadHeartbeat {
        kind: (thread_id == DEPLOY_LABEL).then_some(ThreadKind::Worker),
        thread_id,
        group_id: group_id.to_string(),
        partitions_owned: vec![],
        metrics,
    }));
    out
}

/// Attach facts to the thread that knows them first-hand -- a reader's block, a destination's refusals. The registry
/// never saw these, so the leader can only read a subject from the thread reporting it. Each is labeled by position,
/// as its owner wrote it, and goes on resolved against `subjects`.
fn attach_owned_facts(
    by_thread: &mut std::collections::HashMap<String, Vec<crate::heartbeat::MetricSampleDto>>,
    subjects: &crate::metrics::Subjects,
    owned: impl IntoIterator<Item = (String, Vec<crate::heartbeat::MetricSampleDto>)>,
) {
    for (thread_id, mut facts) in owned {
        if !facts.is_empty() {
            resolve_subject_labels(&mut facts, subjects);
            by_thread.entry(thread_id).or_default().extend(facts);
        }
    }
}

/// Rewrite every `source`/`destination`/`pipeline`/`function` label across `metrics` from its positional id to the
/// author's own name (`Subjects::resolve`). One pass over the assembled report rather than the write sites: a hold or
/// a refusal is labeled the same way a registry sample is (`Reader::blocked_fact`, `RefusalRing::heartbeat_facts`),
/// and this is the one place all of them pass through before the wire.
///
pub(crate) fn resolve_subject_labels(
    metrics: &mut [crate::heartbeat::MetricSampleDto],
    subjects: &crate::metrics::Subjects,
) {
    for sample in metrics {
        subjects.resolve(&mut sample.labels);
    }
}

/// Samples grouped by their `thread` label, for samples that arrived over a pipe rather than from a registry: a
/// runtime's own counters are already DTOs by the time this process sees them.
fn split_dtos_by_thread(
    samples: &[crate::heartbeat::MetricSampleDto],
) -> std::collections::HashMap<String, Vec<crate::heartbeat::MetricSampleDto>> {
    let mut out: std::collections::HashMap<String, Vec<crate::heartbeat::MetricSampleDto>> =
        std::collections::HashMap::new();
    for sample in samples {
        out.entry(thread_of(sample).to_string())
            .or_default()
            .push(sample.clone());
    }
    out
}

/// The thread `sample` is reported under: its `thread` label, or none.
fn thread_of(sample: &crate::heartbeat::MetricSampleDto) -> &str {
    sample
        .labels
        .iter()
        .find(|(k, _)| k == crate::metrics::THREAD_LABEL)
        .map_or("", |(_, v)| v.as_str())
}

/// What a heartbeat says about the worker itself, rather than about the threads it is running.
pub(crate) struct Reporting<'a> {
    pub(crate) worker_id: &'a str,
    pub(crate) group_id: &'a str,
    /// The commit this worker represents, which is the supervisor's answer and not the runtime's.
    pub(crate) commit: Option<&'a str>,
    pub(crate) supervising: Option<heartbeat::Supervising>,
    /// What this process is spending against what it is allowed to run in, sampled fresh for this beat.
    pub(crate) resources: Option<heartbeat::ResourceReport>,
    pub(crate) stop_after_unreachable_secs: Option<u64>,
    /// When the authority this worker verifies its leader with runs out. The copy this worker holds, which is
    /// what its own verification uses, rather than whatever the leader is serving under.
    pub(crate) authority_expires_millis: Option<i64>,
    /// The roots that copy holds. A date says when this worker can verify nothing; this says which authorities it
    /// would accept, which is what a leader rotating its own has to know before it signs under the new one.
    pub(crate) authority_fingerprints: Vec<String>,
    /// Whether the leader may replace that copy. False once an operator has named one with `SMELTR_LEADER_CA`.
    pub(crate) takes_authority: bool,
    /// Whether this is the notice that the worker is stopping. It always carries the report about the worker
    /// itself, since that is all the leader keeps of a worker that has stopped.
    pub(crate) stopping: bool,
    pub(crate) accepts: Vec<heartbeat::DirectiveAction>,
    pub(crate) took: Option<String>,
}

/// One window of what this worker owes the leader: what its own registry and log buffer, and its runtime's report,
/// gathered since the window before. A window goes to the leader as it was taken, under its number, beat after beat
/// until one carrying it is answered -- the leader records each number once, and a beat whose answer was lost may
/// have been recorded. What arrives meanwhile waits for the window after. What the beat says of what is running now
/// is not part of it: that is read fresh for every beat.
#[derive(Debug, Default)]
pub(crate) struct Window {
    /// This process's own samples as peeked, which the registry's cursor passes once the leader has them.
    pub(crate) own: Vec<crate::metrics::MetricSample>,
    /// Every sample the window carries: this process's own, labeled by the subjects of the deployment running when
    /// it was taken, then the runtime's.
    pub(crate) samples: Vec<heartbeat::MetricSampleDto>,
    /// This process's own logs, then the runtime's, each carrying the boot id of the process that numbered it.
    pub(crate) logs: Vec<heartbeat::LogDto>,
    /// How many of `logs` are this process's own, to drop from its buffer once the leader has them.
    pub(crate) own_logs: usize,
    pub(crate) streams: Option<heartbeat::StreamReport>,
    /// The oldest progress of the runtime that fits in [`PROGRESS_BYTES_PER_HEARTBEAT`] bytes of JSON.
    pub(crate) progress: Vec<heartbeat::SourceProgress>,
    /// The threads whose counters wait for a later window, past [`COUNTERS_BYTES_PER_HEARTBEAT`].
    pub(crate) counters_held: std::collections::BTreeSet<String>,
}

/// The number of the last window this process took, and that window while the leader has not answered it.
#[derive(Default)]
pub(crate) struct Owed {
    pub(crate) seq: u64,
    pub(crate) window: Option<Window>,
    /// The last thread whose counters a window took, when some had to wait: the next window starts after it.
    pub(crate) counters_after: Option<String>,
}

/// A new window: what this process's registry and log buffer hold that the leader has not had, and what `held`, the
/// runtime's report, has gathered. The runtime's logs take whatever room this process's leave, and its progress
/// the oldest ledger entries' worth; the rest of each waits in `held` for the windows that follow.
///
/// Gauges all go: each is what is true now, and a beat without one would say it had gone. Counters, which are what
/// accumulates, go by whole threads, `counters_bytes` of them, from the thread after `counters_after` round to it
/// again, which this moves to the last thread taken. Counters that wait stay owed: this process's in its registry's
/// cursor, the runtime's in `held`, which sums them.
pub(crate) fn take_window(
    registry: &Metrics,
    mut held: Option<&mut child::RuntimeReport>,
    counters_bytes: usize,
    counters_after: &mut Option<String>,
) -> Window {
    // The process's registry, read whether or not anything is deployed: what a capture recorded, and what a
    // deployment that has since stopped left owed, travel either way.
    let peeked = heartbeat::peek_for_heartbeat(registry);
    let mut own_samples: Vec<heartbeat::MetricSampleDto> =
        peeked.iter().cloned().map(heartbeat::MetricSampleDto::from).collect();
    let mut runtime_samples = Vec::new();
    if let Some(held) = held.as_deref_mut() {
        // Subject identity, resolved once for the whole window (GOAL ONE): every sample the registry holds labels
        // its source or destination by the positional id `Reader`/`egress` wrote, which does not survive a config
        // edit that reorders or deletes an unrelated entry.
        resolve_subject_labels(&mut own_samples, &held.state.subjects);
        // What the runtime's own registry recorded, already resolved when it arrived (`absorb`). It reaches the
        // leader through this process because the process that recorded it has no connection of its own.
        runtime_samples = std::mem::take(&mut held.gathered.metrics);
    }
    let counters_held = threads_held(
        own_samples.iter().chain(&runtime_samples).filter(|s| is_counter(s)),
        counters_bytes,
        counters_after,
    );
    let taken = |sample: &heartbeat::MetricSampleDto| !is_counter(sample) || !counters_held.contains(thread_of(sample));
    let (own, mut samples): (Vec<_>, Vec<_>) = peeked
        .into_iter()
        .zip(own_samples)
        .filter(|(_, sample)| taken(sample))
        .unzip();
    let (runtime_taken, runtime_waiting): (Vec<_>, Vec<_>) = runtime_samples.into_iter().partition(taken);
    samples.extend(runtime_taken);
    let mut logs = crate::logs::pending_map(heartbeat::LOGS_PER_HEARTBEAT, |event| heartbeat::LogDto::from(event));
    let own_logs = logs.len();
    let Some(held) = held else {
        return Window {
            own,
            samples,
            logs,
            own_logs,
            counters_held,
            ..Default::default()
        };
    };
    let gathered = &mut held.gathered;
    gathered.metrics = runtime_waiting;
    let room = heartbeat::LOGS_PER_HEARTBEAT
        .saturating_sub(own_logs)
        .min(gathered.logs.len());
    logs.extend(gathered.logs.drain(..room));
    Window {
        own,
        samples,
        logs,
        own_logs,
        streams: gathered.streams.take(),
        progress: assigned::take_ledger(&mut gathered.progress, PROGRESS_BYTES_PER_HEARTBEAT),
        counters_held,
    }
}

/// Whether `sample` is a count of what happened since the last, which can wait and arrive summed, rather than what
/// is true now.
fn is_counter(sample: &heartbeat::MetricSampleDto) -> bool {
    matches!(
        sample.value,
        heartbeat::MetricValueDto::Counter(_) | heartbeat::MetricValueDto::FloatCounter(_)
    )
}

/// The threads of `samples` that wait for a later window: none while all of them fit in `bytes` as JSON.
/// Otherwise whole threads are taken in order from the one after `after`, round to it again, until the next would
/// not fit, and `after` moves to the last taken, so each thread's turn comes. The first is taken whatever it
/// weighs, so every window carries some.
pub(crate) fn threads_held<'a>(
    samples: impl Iterator<Item = &'a heartbeat::MetricSampleDto>,
    bytes: usize,
    after: &mut Option<String>,
) -> std::collections::BTreeSet<String> {
    let mut weight: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for sample in samples {
        *weight.entry(thread_of(sample)).or_default() += serde_json::to_vec(sample).map_or(0, |json| json.len());
    }
    if weight.values().sum::<usize>() <= bytes {
        *after = None;
        return Default::default();
    }
    let threads: Vec<&str> = weight.keys().copied().collect();
    let start = after
        .as_deref()
        .map_or(0, |after| threads.partition_point(|thread| *thread <= after));
    let mut left = bytes;
    let mut last = None;
    for &thread in threads[start..].iter().chain(&threads[..start]) {
        let w = weight[thread];
        if w > left && last.is_some() {
            break;
        }
        left = left.saturating_sub(w);
        weight.remove(thread);
        last = Some(thread);
    }
    *after = last.map(str::to_string);
    weight.into_keys().map(str::to_string).collect()
}

/// How much of a heartbeat's body its progress may take, as JSON: a quarter of what the leader accepts, so a beat
/// carrying it and a full batch of logs stays inside the limit however its entries escape.
pub(crate) const PROGRESS_BYTES_PER_HEARTBEAT: usize = heartbeat::HEARTBEAT_BODY_LIMIT / 4;

/// How much of a heartbeat's body its counters may take, as JSON: a quarter of what the leader accepts, beside the
/// quarter progress takes, so a deployment with more series than fit spreads them over beats rather than outgrowing
/// the limit on every one.
pub(crate) const COUNTERS_BYTES_PER_HEARTBEAT: usize = heartbeat::HEARTBEAT_BODY_LIMIT / 4;

/// What `process`'s log buffer has lost, and what each site has actually said, as counters in its `registry`,
/// labeled with the process so the supervisor's and the runtime's stay two series. Called just before the read that
/// carries them. `logs` keeps the running totals rather than the registry, so it stays underneath it, and each call
/// raises a counter to its total.
///
/// Together they answer the question that decides whether these events ever need folding: one site drowning the
/// rest shows as its own line climbing while `dropped` climbs beside it.
///
/// Written straight to the registry rather than through a `MetricsHandle`, which would stamp a `thread` label and
/// so hand them to `retire_threads_except` to throw away on the next redeploy. The buffer belongs to the process,
/// and so does what it reports about itself. A line's class and type are its call site's, or a library's name and the
/// class of the span around it, so the labels' cardinality is a property of the code rather than of the traffic.
pub(crate) fn record_log_counts(registry: &Metrics, process: &str) {
    let process = ("process", process);
    registry.count_to("smeltr_logs_dropped_total", &[process], crate::logs::dropped());
    registry.count_to("smeltr_logs_unwritable_total", &[process], crate::logs::unwritable());
    registry.count_to("smeltr_logs_undelivered_total", &[process], crate::logs::undelivered());
    registry.count_to("smeltr_logs_unread_total", &[process], crate::logs::unread());
    for (class, kind, written) in crate::logs::written_by_type() {
        let labels: Vec<_> = [process, ("type", kind.as_str())]
            .into_iter()
            .chain(class.as_deref().map(|class| ("class", class)))
            .collect();
        registry.count_to("smeltr_logs_written_total", &labels, written);
    }
}

/// What `process` holds in memory, as a gauge in its `registry`, labeled as [`record_log_counts`] labels its own and
/// for the same reason. The runtime's is what its memory parts (`smeltr_memory_part_bytes`) are checked against.
/// Gives the bytes it recorded.
pub(crate) fn record_memory_gauge(registry: &Metrics, process: &str) -> u64 {
    let bytes = crate::resources::own_memory_bytes();
    registry.gauge("smeltr_process_memory_bytes", &[("process", process)], bytes as f64);
    bytes
}

/// Records `usage`, what this worker spends against what it may spend, in its supervisor's `registry`, so an admin
/// can look back over it. Each figure is there twice: as it is, and as a fraction of the worker's own limit, so workers
/// given different limits read on one scale. CPU is a counter rather than a gauge of its rate, because the leader
/// keeps a gauge's highest value in each bucket and a counter's sum, and only the sum shows a worker that sits idle.
pub(crate) fn record_resource_metrics(registry: &Metrics, usage: &crate::resources::ResourceUsage) {
    if let Some(crate::resources::CpuUsed { time: used, over }) = usage.cpu_used {
        registry.incr_seconds("smeltr_worker_cpu_seconds_total", &[], used.as_secs_f64());
        registry.incr_seconds("smeltr_worker_cpu_measured_seconds_total", &[], over.as_secs_f64());
        // `cpu_limit_cores` is above zero whenever `cpu_used` is `Some`, so this divides safely.
        registry.incr_seconds(
            "smeltr_worker_cpu_usage_ratio_total",
            &[],
            used.as_secs_f64() / usage.cpu_limit_cores,
        );
    }
    registry.gauge("smeltr_worker_cpu_limit_cores", &[], usage.cpu_limit_cores);
    // A gauge is an f64; a byte count passes 2^53 only past 8 PiB.
    registry.gauge("smeltr_worker_memory_bytes", &[], usage.memory_used_bytes as f64);
    if let Some(limit) = usage.memory_limit_bytes.filter(|l| *l > 0) {
        registry.gauge("smeltr_worker_memory_limit_bytes", &[], limit as f64);
        registry.gauge(
            "smeltr_worker_memory_usage_ratio",
            &[],
            usage.memory_used_bytes as f64 / limit as f64,
        );
    }
}

/// The request: `window`, numbered `seq`, with what `about` and `deployed` say of the worker and what it runs now.
pub(crate) fn build_heartbeat_request(
    about: Reporting<'_>,
    deployed: Option<&child::RuntimeState>,
    window: &Window,
    seq: u64,
    secrets: &crate::io::secrets::HeldSecrets,
) -> HeartbeatRequest {
    let Reporting {
        worker_id,
        group_id,
        commit,
        supervising,
        resources,
        stop_after_unreachable_secs,
        authority_expires_millis,
        authority_fingerprints,
        takes_authority,
        stopping,
        accepts,
        took,
    } = about;
    let mut by_thread = split_dtos_by_thread(&window.samples);
    // A thread whose counters wait is still reported, with what is true of it now.
    for thread in &window.counters_held {
        by_thread.entry(thread.clone()).or_default();
    }
    // Not a thread: a worker with nothing deployed reports so it learns a directive, and counts as zero. It is
    // what a worker says while it has no runtime, including while it still owes the leader what its last one
    // counted -- a report with no threads in it describes a worker running nothing just as an absent one does.
    let bootstrap = || ThreadHeartbeat {
        thread_id: format!("{worker_id}-bootstrap"),
        group_id: group_id.to_string(),
        kind: Some(ThreadKind::Worker),
        partitions_owned: vec![],
        metrics: vec![],
    };
    let threads = match deployed {
        // What the registry holds rides beside it rather than waiting for a deployment to carry it -- there are
        // no source or destination names to resolve against, so those labels stay as they were written.
        None => {
            let mut out = vec![bootstrap()];
            out.extend(thread_reports(group_id, &[], by_thread));
            out
        }
        Some(d) => {
            // A reader carries the shards it owns; nothing else holds a source, so nothing else owns any.
            let running: Vec<(String, ThreadKind, Vec<PartitionRef>)> = d
                .readers
                .iter()
                .map(|r| (r.thread_id.clone(), ThreadKind::Reader, r.partitions.clone()))
                .chain(
                    d.pool_thread_ids
                        .iter()
                        .map(|id| (id.clone(), ThreadKind::Transform, vec![])),
                )
                .chain(
                    d.egress_ids
                        .iter()
                        .map(|id| (format!("egress-{id}"), ThreadKind::Egress, vec![])),
                )
                .collect();
            attach_owned_facts(
                &mut by_thread,
                &d.subjects,
                d.readers
                    .iter()
                    .map(|r| (r.thread_id.clone(), r.held.clone().into_iter().collect())),
            );
            attach_owned_facts(
                &mut by_thread,
                &d.subjects,
                d.readers
                    .iter()
                    .map(|r| (r.thread_id.clone(), r.connection_error.clone().into_iter().collect())),
            );
            attach_owned_facts(
                &mut by_thread,
                &d.subjects,
                d.egress_refusals
                    .iter()
                    .map(|(id, facts)| (format!("egress-{id}"), facts.clone())),
            );
            let mut out = if running.is_empty() || stopping {
                vec![bootstrap()]
            } else {
                Vec::new()
            };
            out.extend(thread_reports(group_id, &running, by_thread));
            out
        }
    };
    HeartbeatRequest {
        single_worker: deployed.map(|d| d.single_worker.clone()).unwrap_or_default(),
        tables: deployed.map(|d| d.tables.clone()).unwrap_or_default(),
        // Already capped, by `take_window`.
        progress: window.progress.clone(),
        streams: window.streams.clone(),
        streams_window: Some(seq),
        stopping,
        accepts,
        took,
        authority_fingerprints,
        takes_authority,
        secret_versions: secrets.versions(),
        supervising,
        resources,
        worker_id: worker_id.to_string(),
        // This process's own, plus whatever the runtime said about itself. A runtime has no connection to
        // the leader, so its logs reach the Logs screen on the supervisor's beat or not at all; each carries
        // the boot id of the process that numbered it, so two sequences cannot collide under one key.
        logs: window.logs.clone(),
        boot_id: crate::logs::boot_id(),
        group_id: group_id.to_string(),
        stop_after_unreachable_secs,
        // What is running, not what was last offered: a commit this worker fetched but refused never becomes
        // a deployment, and reporting it would tell the leader the fleet had moved when it had not.
        commit: commit.map(str::to_string),
        smeltr_version: crate::version::VERSION.to_string(),
        release: crate::version::RELEASE.map(str::to_string),
        authority_expires_millis,
        threads,
    }
}

/// Whether a heartbeat body of `bytes` has crossed [`heartbeat::HEARTBEAT_BODY_WARNING`] of
/// [`heartbeat::HEARTBEAT_BODY_LIMIT`].
fn heartbeat_body_is_large(bytes: usize) -> bool {
    bytes as f64 > heartbeat::HEARTBEAT_BODY_LIMIT as f64 * heartbeat::HEARTBEAT_BODY_WARNING
}

/// Warns once a heartbeat's body has grown past [`heartbeat::HEARTBEAT_BODY_WARNING`] of what the leader will
/// accept. A window's parts each have their share of the limit; what the beat says of the threads running does not,
/// so this is the operator's notice of a deployment whose state alone heads toward the limit, well before a beat
/// is ever refused.
pub(crate) fn warn_if_heartbeat_body_large(req: &HeartbeatRequest) {
    let Ok(bytes) = serde_json::to_vec(req) else {
        return;
    };
    if heartbeat_body_is_large(bytes.len()) {
        tracing::warn!(
            name: "body_large", target: "heartbeats",
            bytes = bytes.len(),
            limit = heartbeat::HEARTBEAT_BODY_LIMIT,
            "a heartbeat has grown past half of what the leader will accept"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::worker::tests::beat_from;
    use crate::worker::tests::sample;

    use std::sync::Arc;

    use crate::heartbeat::{self};

    use crate::metrics::{Metrics, MetricsHandle};

    use super::*;
    use crate::worker::*;

    /// A block and a refusal are known only to the thread holding the source or dispatching to the destination, so
    /// they reach the leader by riding that thread's report rather than the registry.
    #[test]
    fn a_facts_owner_carries_it_onto_its_own_thread() {
        let text = |metric: &str| crate::heartbeat::MetricSampleDto {
            metric: metric.to_string(),
            labels: vec![("source".to_string(), "orders-west".to_string())],
            value: crate::heartbeat::MetricValueDto::Text("es-prod is refusing".to_string()),
        };
        let mut by_thread =
            std::collections::HashMap::from([("reader-0".to_string(), vec![sample("smeltr_rows_polled_total")])]);

        attach_owned_facts(
            &mut by_thread,
            &Default::default(),
            [
                ("reader-0".to_string(), vec![text("smeltr_source_blocked_reason")]),
                // A reader that is not blocked offers nothing, and must not create an entry.
                ("reader-1".to_string(), vec![]),
                ("egress-3".to_string(), vec![text("smeltr_destination_last_refusal")]),
            ],
        );

        let names = |t: &str| {
            by_thread
                .get(t)
                .map(|v| v.iter().map(|s| s.metric.clone()).collect::<Vec<_>>())
                .unwrap_or_default()
        };
        assert_eq!(
            names("reader-0"),
            vec!["smeltr_rows_polled_total", "smeltr_source_blocked_reason"],
            "the hold joins what the registry already had for that thread"
        );
        assert_eq!(names("egress-3"), vec!["smeltr_destination_last_refusal"]);
        assert!(
            !by_thread.contains_key("reader-1"),
            "a reader with no block reports no fact"
        );
    }

    /// Why the registry belongs to the process. A capture runs whether or not anything is deployed, and a
    /// deployment that has stopped leaves counts owed; while the heartbeat read only a deployment's own registry,
    /// both had nowhere to go and were simply dropped.
    #[test]
    fn a_worker_with_nothing_deployed_still_reports_what_the_registry_holds() {
        let registry = Arc::new(Metrics::new());
        MetricsHandle::new(registry.clone(), capture::cold::CAPTURE_LABEL).incr("smeltr_capture_records_total", &[], 4);

        let (req, window) = beat_from(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: None,
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            None,
            &registry,
        );

        assert!(
            window.own.iter().any(|s| s.key.name == "smeltr_capture_records_total"),
            "peeked, so the count can be committed once the request lands: {:?}",
            window.own
        );
        let from_capture = req
            .threads
            .iter()
            .find(|t| t.thread_id == capture::cold::CAPTURE_LABEL)
            .expect("the capture's own report rides beside the bootstrap one");
        assert_eq!(from_capture.metrics[0].metric, "smeltr_capture_records_total");
        assert!(
            req.threads.iter().any(|t| t.thread_id.ends_with("-bootstrap")),
            "and the worker still reports itself, so it still learns a directive"
        );
    }

    /// A stopping worker's notice is all the leader keeps of it, and the leader keeps only what it says about
    /// itself. So the notice always says it, even from a worker whose runtime would not confirm it had stopped.
    #[test]
    fn the_notice_always_carries_the_worker_s_own_report() {
        let running = child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["1-0".to_string()],
                ..Default::default()
            },
            ..Default::default()
        };
        let threads = |stopping: bool| -> Vec<String> {
            let (req, _) = beat_from(
                Reporting {
                    worker_id: "w1",
                    group_id: "g",
                    commit: None,
                    supervising: None,
                    resources: None,
                    stop_after_unreachable_secs: None,
                    authority_expires_millis: None,
                    authority_fingerprints: Vec::new(),
                    takes_authority: true,
                    stopping,
                    accepts: Vec::new(),
                    took: None,
                },
                Some(&running),
                &Arc::new(Metrics::new()),
            );
            assert_eq!(req.stopping, stopping);
            req.threads.into_iter().map(|t| t.thread_id).collect()
        };

        let (running_on, stopping) = (threads(false), threads(true));
        assert!(!running_on.contains(&"w1-bootstrap".to_string()), "{running_on:?}");
        assert!(stopping.contains(&"w1-bootstrap".to_string()), "{stopping:?}");
        assert!(stopping.contains(&"1-0".to_string()), "{stopping:?}");
    }

    /// The logs buffer is the process's, so what it reports about itself carries no thread -- and a
    /// redeploy, which retires every thread-labeled key the new deployment has no counterpart for, leaves it
    /// alone. `smeltr_logs_written_total` does carry a `class` and `type`, which name a line rather than a thread
    /// and so are nobody's to retire.
    #[test]
    fn what_the_logs_buffer_reports_belongs_to_no_thread() {
        let registry = Arc::new(Metrics::new());
        MetricsHandle::new(registry.clone(), "reader-0").incr("smeltr_rows_in_total", &[], 1);
        beat_from(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: None,
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            None,
            &registry,
        );

        let gauges = |registry: &Metrics| -> Vec<crate::metrics::MetricSample> {
            registry
                .snapshot()
                .into_iter()
                .filter(|s| s.key.name.starts_with("smeltr_logs_"))
                .collect()
        };

        let reported = gauges(&registry);
        assert!(!reported.is_empty(), "the buffer reports itself: {reported:?}");
        assert!(
            reported
                .iter()
                .all(|s| s.key.labels.iter().all(|(k, _)| *k != crate::metrics::THREAD_LABEL)),
            "and none of it carries a thread a redeploy could claim: {reported:?}"
        );

        assert!(
            reported
                .iter()
                .all(|s| s.key.labels.contains(&("process", "supervisor".to_string()))),
            "each names the process whose buffer it is: {reported:?}"
        );

        // What a redeploy does: keep the threads the new deployment named, retire the rest.
        registry.retire_threads_except(&[]);
        assert_eq!(
            gauges(&registry).len(),
            reported.len(),
            "so a redeploy leaves all of it"
        );
    }

    /// A thread whose counters wait still reports what is true of it now, its gauges, and what it counted meanwhile
    /// goes on a later window: this process's in its registry's cursor, the runtime's in its report.
    #[test]
    fn counters_that_wait_are_owed_and_their_thread_still_reports_its_gauges() {
        let registry = Arc::new(Metrics::new());
        MetricsHandle::new(registry.clone(), "capture").incr("smeltr_capture_records_total", &[], 2);
        let queue = heartbeat::MetricSampleDto {
            metric: "smeltr_destination_queue_bytes".to_string(),
            labels: vec![("thread".to_string(), "pool-0".to_string())],
            value: heartbeat::MetricValueDto::Gauge(7.0),
        };
        let mut runtime = child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![
                    heartbeat::MetricSampleDto {
                        metric: "smeltr_rows_in_total".to_string(),
                        labels: vec![("thread".to_string(), "pool-0".to_string())],
                        value: heartbeat::MetricValueDto::Counter(5),
                    },
                    queue.clone(),
                ],
                ..Default::default()
            },
        };
        let counted = |window: &Window, thread: &str| {
            window
                .samples
                .iter()
                .filter(|s| thread_of(s) == thread)
                .map(|s| match s.value {
                    heartbeat::MetricValueDto::Counter(n) => n,
                    _ => 0,
                })
                .sum::<u64>()
        };
        let mut after = None;

        // Room for one thread: "capture" goes first, and the runtime's counter waits in its report.
        let first = take_window(&registry, Some(&mut runtime), 1, &mut after);
        assert_eq!(counted(&first, "capture"), 2);
        assert_eq!(first.counters_held.iter().collect::<Vec<_>>(), ["pool-0"]);
        assert_eq!(
            runtime
                .gathered
                .metrics
                .iter()
                .map(|m| m.metric.as_str())
                .collect::<Vec<_>>(),
            ["smeltr_rows_in_total"],
            "the runtime's counter that waits was not kept, or its gauge waited with it"
        );
        let req = build_heartbeat_request(
            Reporting {
                worker_id: "w1",
                group_id: "g",
                commit: None,
                supervising: None,
                resources: None,
                stop_after_unreachable_secs: None,
                authority_expires_millis: None,
                authority_fingerprints: Vec::new(),
                takes_authority: true,
                stopping: false,
                accepts: Vec::new(),
                took: None,
            },
            Some(&runtime.state),
            &first,
            1,
            &Default::default(),
        );
        let pool = req
            .threads
            .iter()
            .find(|t| t.thread_id == "pool-0")
            .expect("a thread that waits reports");
        assert_eq!(
            serde_json::to_string(&pool.metrics).unwrap(),
            serde_json::to_string(&[&queue]).unwrap(),
            "a thread whose counters wait did not say what is true of it now"
        );

        // Answered; both count more. The next window takes "pool-0" with all it owed, and "capture" waits.
        heartbeat::commit_for_heartbeat(&registry, &first.own);
        MetricsHandle::new(registry.clone(), "capture").incr("smeltr_capture_records_total", &[], 3);
        runtime = runtime.followed_by(child::RuntimeReport {
            state: child::RuntimeState {
                pool_thread_ids: vec!["pool-0".to_string()],
                ..Default::default()
            },
            gathered: child::Gathered {
                metrics: vec![heartbeat::MetricSampleDto {
                    metric: "smeltr_rows_in_total".to_string(),
                    labels: vec![("thread".to_string(), "pool-0".to_string())],
                    value: heartbeat::MetricValueDto::Counter(4),
                }],
                ..Default::default()
            },
        });
        let second = take_window(&registry, Some(&mut runtime), 1, &mut after);
        assert_eq!(counted(&second, "pool-0"), 9, "what waited was lost");
        assert_eq!(second.counters_held.iter().collect::<Vec<_>>(), ["capture"]);
        assert!(second.own.is_empty());
        let third = take_window(&registry, Some(&mut runtime), 1, &mut after);
        assert_eq!(
            counted(&third, "capture"),
            3,
            "this process's counts that waited were lost"
        );
    }

    /// The boundary `warn_if_heartbeat_body_large` acts on: nothing bounds what a beat says of the threads running,
    /// so this share of the limit is the only thing standing between silence and an operator's notice.
    #[test]
    fn a_heartbeat_body_past_the_warning_share_is_flagged_and_the_share_itself_is_not() {
        let warn_at = (heartbeat::HEARTBEAT_BODY_LIMIT as f64 * heartbeat::HEARTBEAT_BODY_WARNING) as usize;
        assert!(
            !heartbeat_body_is_large(warn_at),
            "the share itself was already flagged, so the warning fires before its own threshold"
        );
        assert!(
            heartbeat_body_is_large(warn_at + 1),
            "one byte past the warning share was not flagged"
        );
    }

    fn resource_metrics(registry: &Metrics) -> std::collections::BTreeMap<&'static str, crate::metrics::MetricValue> {
        registry
            .snapshot()
            .into_iter()
            .filter(|s| s.key.name.starts_with("smeltr_worker_"))
            .map(|s| (s.key.name, s.value))
            .collect()
    }

    /// Two workers given different limits can be compared only by the fraction of their own limit, and CPU only by
    /// what it added up to between samples, so a worker idle most of a bucket is not read by its busiest moment.
    #[test]
    fn a_workers_resources_are_kept_as_they_are_and_as_a_fraction_of_its_limit() {
        use crate::metrics::MetricValue::{FloatCounter, Gauge};
        let registry = Metrics::new();
        let usage = |cpu_secs: Option<u64>| crate::resources::ResourceUsage {
            cpu_percent: cpu_secs.map(|_| 0.0),
            cpu_used: cpu_secs.map(|secs| crate::resources::CpuUsed {
                time: std::time::Duration::from_secs(secs),
                over: std::time::Duration::from_secs(2),
            }),
            cpu_limit_cores: 2.0,
            memory_used_bytes: 256,
            memory_limit_bytes: Some(1024),
            ..Default::default()
        };

        record_resource_metrics(&registry, &usage(None));
        record_resource_metrics(&registry, &usage(Some(3)));
        record_resource_metrics(&registry, &usage(Some(1)));

        assert_eq!(
            resource_metrics(&registry),
            std::collections::BTreeMap::from([
                ("smeltr_worker_cpu_seconds_total", FloatCounter(4.0)),
                ("smeltr_worker_cpu_measured_seconds_total", FloatCounter(4.0)),
                ("smeltr_worker_cpu_usage_ratio_total", FloatCounter(2.0)),
                ("smeltr_worker_cpu_limit_cores", Gauge(2.0)),
                ("smeltr_worker_memory_bytes", Gauge(256.0)),
                ("smeltr_worker_memory_limit_bytes", Gauge(1024.0)),
                ("smeltr_worker_memory_usage_ratio", Gauge(0.25)),
            ])
        );
        assert!(
            registry
                .snapshot()
                .iter()
                .filter(|s| s.key.name.starts_with("smeltr_worker_"))
                .all(|s| s.key.labels.is_empty()),
            "about the worker as a whole, so the leader labels each with the worker that sent it"
        );
    }

    /// A worker whose memory limit could not be read has nothing to measure a fraction against.
    #[test]
    fn a_worker_with_no_memory_limit_reports_no_memory_usage() {
        let registry = Metrics::new();
        record_resource_metrics(
            &registry,
            &crate::resources::ResourceUsage {
                memory_used_bytes: 256,
                cpu_limit_cores: 1.0,
                ..Default::default()
            },
        );
        let names: Vec<_> = resource_metrics(&registry).into_keys().collect();
        assert_eq!(names, ["smeltr_worker_cpu_limit_cores", "smeltr_worker_memory_bytes"]);
    }
}
