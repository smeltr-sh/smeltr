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

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use crate::config_file::KafkaSourceDto;
    use crate::config_file::{SourceDto, SourceKindDto};
    use crate::core::column::DataType;
    use crate::heartbeat::{CaptureBatch, CaptureColumn, CaptureInvitation, CapturedRow};
    use crate::io::SourceRecord;
    use crate::worker::capture::rows::{finished_row, place, written_fields};
    use crate::worker::capture::session::Captures;

    pub(crate) fn kafka_source(id: &str) -> SourceDto {
        SourceDto {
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
                fetch_bytes: Default::default(),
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

    /// `object` as a capture at a destination shows it, under `written`, placed and identified, made by `route`.
    pub(crate) fn sent(
        v: serde_json::Value,
        written: &[(&str, &str)],
        route: &str,
    ) -> (Vec<CaptureColumn>, CapturedRow) {
        let destination = [
            Some("orders-2026".to_string()),
            Some("d1".to_string()),
            Some(route.to_string()),
            Some(format!("{route} name")),
        ];
        let mut sent = finished_row(object(v), &written_fields(&record(written)), &[], Vec::new());
        place(&mut sent, destination);
        sent
    }

    /// What `session` holds so far.
    pub(crate) fn held(captures: &Captures, session: &str) -> Vec<CaptureBatch> {
        captures.sessions.lock()[session].batches.clone()
    }

    /// Records as a broker delivers them: consecutive offsets from `base`, which is what tells one apart from
    /// another.
    pub(crate) fn records(base: i64, raws: &[&str]) -> Vec<SourceRecord> {
        raws.iter()
            .enumerate()
            .map(|(i, r)| SourceRecord {
                chunk: crate::io::RecordChunk::of_bytes(r.as_bytes()),
                row: 0,
                offset: base + i as i64,
                partition: 0,
                topic: std::sync::Arc::from("orders"),
                headers: Some(Vec::new()),
            })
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
