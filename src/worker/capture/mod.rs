//! Capture on a worker: what a source is delivering, filtered, bounded, and handed to the leader.
//!
//! A worker holds nothing until a heartbeat names a session. Then, per source:
//!
//! - **Running it already** — the transform thread copies matching records past on their way through
//!   (`runtime::Transform`), after decode and before any pipeline. Nothing about the flow changes: a full buffer
//!   drops rather than blocking, so a capture cannot slow what it is watching.
//! - **Not running it** — the worker opens the source itself and never commits. That is the whole of "read without
//!   advancing": no `CommitTracker` exists on this path, so no offset can move. It reads under a group id of the
//!   session's own, so several workers doing this split the partitions between them and production's consumer group
//!   is never joined.
//!
//! A filter is a `Bool` expression over the record and what the source declares, compiled exactly as a route condition
//! is. It runs before any pipeline, so it reads the record as it arrived and not a parsed field.
//!
//! At a destination, the transform thread copies each row a route's pipeline finished for it, as the pipeline left it,
//! before it is handed to egress. Its filter reads that row, compiled exactly as a `deliver` rule's `when` is.

pub mod cold;
pub mod rows;
pub mod session;

use crate::metrics::Metrics;
use std::sync::Arc;

/// Serve one capture invitation. A source this deployment already reads is tapped by the transform threads with
/// no help from here, unless the capture reads the source itself; any other is opened on a thread of its own, which
/// never commits. A destination is tapped by its egress thread, and one nothing here sends to is answered as such: a
/// capture there opens nothing.
pub(crate) fn serve(
    captures: &Arc<session::Captures>,
    invitation: crate::heartbeat::CaptureInvitation,
    registry: &Arc<Metrics>,
    secrets: &crate::io::secrets::HeldSecrets,
) {
    for admitted in captures.admit(std::slice::from_ref(&invitation)) {
        if let Some(destination) = &admitted.invitation.destination {
            if !captures.sends_to(destination) {
                captures.fail(
                    &admitted,
                    format!("no deployment on this worker sends to destination {destination:?}"),
                );
            }
            continue;
        }
        if captures.served(&admitted) {
            continue;
        }
        let _about = admitted.invitation.span().entered();
        let (captures, thread_captures, registry) = (captures.clone(), captures.clone(), registry.clone());
        // Its own copy: a capture opens a source of its own, and a secured broker answers it no differently than
        // it answers the deployment.
        let secrets = secrets.clone();
        let name = format!("smeltr-capture-{}", admitted.invitation.session);
        let driven = admitted.clone();
        if let Err(e) = std::thread::Builder::new()
            .name(name)
            .spawn(move || cold::run_cold_capture(&thread_captures, &driven, &registry, &secrets))
        {
            tracing::warn!(
                name: "thread_failed", target: "captures",
                error = %e,
                "could not start a capture thread"
            );
            // Admitted above, so a repeated invitation for this session would otherwise be ignored as a
            // duplicate forever. Reported rather than silently timing out as a quiet source.
            captures.fail(&admitted, format!("starting a capture thread failed: {e}"));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use crate::config_file::KafkaSourceDto;
    use crate::config_file::{SourceDto, SourceKindDto};
    use crate::core::buffer::BufferPool;
    use crate::core::column::DataType;
    use crate::heartbeat::{CaptureBatch, CaptureColumn, CaptureInvitation};
    use crate::io::{DecodedBatch, SourceRecord};
    use crate::plan::fields::SourceMeta;

    use super::rows::{noted_by_row, source_row};
    use super::session::{Admitted, Captures, Filter, HeldAt};
    use crate::heartbeat::CapturedRow;

    /// Captures charged to a bank that always has room, for a test that is not about memory.
    pub(crate) fn with_room() -> Captures {
        let captures = Captures::default();
        captures.charge_to(&crate::memory_bank::MemoryBank::new(usize::MAX), 0);
        captures
    }

    /// Runs `read` over `records` decoded as those of a Kafka source named `orders`, each with its text of `text`.
    pub(crate) fn decoded<T>(records: &[SourceRecord], text: &[&str], read: impl FnOnce(&DecodedBatch) -> T) -> T {
        let mut pool = BufferPool::new();
        let decoded = SourceMeta::KAFKA.decode(records, Some(text), None, Some("orders"), &mut pool);
        let out = read(&decoded);
        decoded.batch.reclaim(&mut pool);
        out
    }

    pub(crate) fn offer(captures: &Captures, admitted: &Admitted, records: &[SourceRecord], text: &[&str]) {
        decoded(records, text, |decoded| {
            captures.offer(admitted, records, &SourceMeta::KAFKA, decoded)
        })
    }

    pub(crate) fn tap(captures: &Captures, records: &[SourceRecord], text: &[&str]) {
        decoded(records, text, |decoded| {
            captures.tap("orders", records, &SourceMeta::KAFKA, decoded)
        })
    }

    /// Shows `captures` the records a block keeps at the source `orders`, each with `why`.
    pub(crate) fn tap_held(captures: &Captures, records: &[SourceRecord], text: &[&str], why: &str) {
        let at = HeldAt::Source("orders".to_string());
        let why = vec![Some(why.to_string()); records.len()];
        decoded(records, text, |decoded| {
            captures.tap_held(&at, &mut HashSet::new(), records, &SourceMeta::KAFKA, decoded, &why)
        })
    }

    pub(crate) fn kept(filter: &Filter, records: &[SourceRecord], text: &[&str]) -> Vec<bool> {
        decoded(records, text, |decoded| filter.keeps(decoded))
    }

    /// The first of `records` as `source_row` shows it, with no `__source` object.
    pub(crate) fn first_row(meta: &SourceMeta, records: &[SourceRecord]) -> CapturedRow {
        let mut pool = BufferPool::new();
        let writers = Arc::default();
        let decoded = meta.decode(records, None::<&[&str]>, Some(&writers), None, &mut pool);
        let row = source_row(
            meta,
            &decoded,
            0,
            &crate::io::SourceFields::new(),
            &noted_by_row(&decoded)[0],
        );
        decoded.batch.reclaim(&mut pool);
        row
    }

    pub(crate) fn kafka_source(id: &str) -> SourceDto {
        SourceDto {
            folder: None,
            id: id.to_string(),
            kind: SourceKindDto::Kafka(KafkaSourceDto {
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
        }
    }

    /// Every row's value in the column `name`, across `batches`, and null for a row whose batch has no such column.
    pub(crate) fn column(batches: &[CaptureBatch], name: &str) -> Vec<serde_json::Value> {
        batches
            .iter()
            .flat_map(|b| {
                let at = b.column(name);
                b.rows
                    .iter()
                    .map(move |r| at.map_or(serde_json::Value::Null, |i| r.values[i].clone()))
            })
            .collect()
    }

    pub(crate) fn rows(batches: &[CaptureBatch]) -> usize {
        batches.iter().map(|b| b.rows.len()).sum()
    }

    pub(crate) fn syslog_receiver(port: u16) -> SourceDto {
        serde_json::from_value(
            serde_json::json!({"id": "sys", "type": "socketReceiver", "framing": "syslog", "port": port, "allowFrom": ["127.0.0.1"]}),
        )
        .unwrap()
    }

    pub(crate) fn columns(spelled: &[(&str, &str)]) -> Vec<CaptureColumn> {
        spelled
            .iter()
            .map(|(name, ty)| CaptureColumn {
                name: name.to_string(),
                ty: ty.to_string(),
            })
            .collect()
    }

    pub(crate) fn object(v: serde_json::Value) -> crate::io::RecordObject {
        v.as_object().unwrap().clone()
    }

    /// The closed record type of `fields`, each typed as spelled.
    pub(crate) fn record(fields: &[(&str, &str)]) -> DataType {
        let typed = |(name, ty): &(&str, &str)| (name.to_string(), crate::expr::parse::parse_type(ty).unwrap());
        DataType::Struct(fields.iter().map(typed).collect(), false)
    }

    /// A row a destination refused and keeps, `{"n": n}`.
    pub(crate) fn refused(n: u64) -> crate::io::OwnedRecord {
        crate::io::OwnedRecord::from(&crate::io::OutgoingRecord::new(format!(r#"{{"n":{n}}}"#).as_bytes()))
    }

    pub(crate) fn invitation(
        session: &str,
        max_matches: usize,
        max_bytes: usize,
        deadline_secs: u64,
    ) -> CaptureInvitation {
        CaptureInvitation {
            raw: false,
            original: false,
            session: session.to_string(),
            group: "prod-west".to_string(),
            source: Some(kafka_source("orders")),
            destination: None,
            secrets: Vec::new(),
            filter: None,
            start: None,
            max_matches,
            max_bytes,
            deadline_secs,
        }
    }

    /// A capture at `destination`, of up to `max_matches` rows.
    pub(crate) fn at_destination(session: &str, destination: &str, max_matches: usize) -> CaptureInvitation {
        CaptureInvitation {
            source: None,
            destination: Some(destination.to_string()),
            ..invitation(session, max_matches, 1_000_000, 60)
        }
    }

    /// Records as a broker delivers them: consecutive offsets from `base`, which is what tells one apart from
    /// another.
    pub(crate) fn records(base: i64, raws: &[&str]) -> Vec<SourceRecord> {
        raws.iter()
            .enumerate()
            .map(|(i, r)| SourceRecord::of_topic(r.as_bytes(), "orders", 0, base + i as i64).with_headers(&[]))
            .collect()
    }

    /// A deployment reading `sources`.
    pub(crate) fn deployed(sources: &[&str]) -> Arc<crate::metrics::Subjects> {
        Arc::new(crate::metrics::Subjects {
            sources: sources.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        })
    }
}
