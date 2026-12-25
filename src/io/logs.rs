//! smeltr's own logs as a source, so a bundle can route them to a destination like anything else.
//!
//! The metrics source's twin (design doc, Observability). What a process says about
//! itself already reaches its console and its leader; this is the third consumer, and the only one an operator
//! configures.
//!
//! A record is the event as JSON -- the fields as fields, not a sentence to parse at the other end.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::io::{BatchId, IoError, Source, SourceRecord};
use crate::logs::{Event, Tap, Value};
use crate::sync::Mutex;

/// The `__source.topic` every logs record carries, so a route can select them like any other source's.
const LOGS_TOPIC: &str = "__smeltr_logs";

/// How this source is configured. Nothing to reach and nothing to authenticate: what it reads is already here.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LogsSourceConfig {
    /// The lowest level this source carries. A line its process did not keep (`crate::logs::levels`) is not
    /// here to read.
    pub min_level: tracing::Level,
}

/// The finest level any logs source carries. Below it is trace, which describes the pipelines themselves.
const CARRIED_AT_MOST: tracing::Level = tracing::Level::DEBUG;

/// An ordinary `Source` whose "waiting for data" is the buffer filling. Transform threads fill its batches.
pub struct LogsSource(Arc<Logs>);

/// What a logs source reads, shared with the transform threads that fill its batches.
struct Logs {
    tap: Tap,
    min_level: tracing::Level,
    /// Held while a batch is taken, so batches take the logs in the order the logs were written.
    taking: Mutex<()>,
    fillers: OnceLock<Box<dyn Fn() + Send + Sync>>,
}

impl LogsSource {
    /// Open a queue of this process's logs, and of what the worker's other process mirrors here, for this
    /// source alone.
    pub fn new(config: LogsSourceConfig) -> LogsSource {
        let tap = crate::logs::tap();
        // Trace describes the pipelines that carry it, this one's included: carrying it would make the lines that
        // the next batch is made of, and the source would never be idle.
        let min_level = config.min_level.min(CARRIED_AT_MOST);
        if min_level != config.min_level {
            tracing::warn!(
                name: "trace_not_carried", target: "logs",
                min_level = %config.min_level,
                "a logs source is set to trace, but that would feed its own reading back into it, so it reads debug \
                 and above"
            );
        }
        LogsSource(Arc::new(Logs {
            tap,
            min_level,
            taking: Mutex::new(()),
            fillers: OnceLock::new(),
        }))
    }
}

impl Logs {
    /// Up to `max_rows` logs and `max_bytes` of them, the first whatever its size, without waiting.
    fn take(&self, max_rows: usize, max_bytes: usize) -> Vec<SourceRecord> {
        // Everything this thread says while reading is console-only. Without it, a read that reports a problem
        // hands itself that report to carry, and carrying it is what produces the next one.
        crate::logs::while_delivering(|| {
            let _taking = self.taking.lock();
            let mut out = crate::io::RecordChunkBuilder::new(&[], 0);
            let mut bytes = 0usize;
            let mut taken = self.tap.drain(max_rows).into_iter();
            for event in taken.by_ref() {
                if event.level > self.min_level {
                    continue;
                }
                let raw = json(&event);
                if !out.is_empty() && bytes + raw.len() > max_bytes {
                    // Past the budget, so this batch ends here. `max_rows` was the only bound the queue could
                    // apply, and a row's size is knowable only once it is encoded, so overshooting is ordinary
                    // rather than exceptional -- which is why it costs a batch rather than the events.
                    self.tap.put_back(std::iter::once(event).chain(taken).collect());
                    break;
                }
                bytes += raw.len();
                out.push(&[&raw], &[]);
            }
            let topic = crate::io::Meta::Str(LOGS_TOPIC.as_bytes());
            out.into_chunk().with_constant("__source.topic", topic).into_records()
        })
    }
}

impl crate::io::Fill for Logs {
    fn fill(&self, _batch: BatchId, max_rows: usize, max_bytes: usize) -> crate::io::Filled {
        crate::io::Filled {
            records: self.take(max_rows, max_bytes),
            serve: false,
        }
    }

    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>) {
        let _ = self.fillers.set(wake);
    }
}

impl Source for LogsSource {
    fn poll_batch(
        &mut self,
        _batch: BatchId,
        max_rows: usize,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<SourceRecord>, IoError> {
        let records = self.0.take(max_rows, max_bytes);
        if !records.is_empty() {
            return Ok(records);
        }
        // No logs is the steady state of a healthy process, so this is the common path, and returning straight away
        // would spin a reader thread against an empty buffer for the life of the deployment. Waiting is this source's
        // poll.
        std::thread::sleep(timeout);
        Ok(self.0.take(max_rows, max_bytes))
    }

    /// Nothing upstream to acknowledge.
    fn commit(&mut self, _done: &[BatchId]) -> Result<(), IoError> {
        Ok(())
    }

    /// Nothing else holds them.
    fn read_again(&mut self, given_up: &[(BatchId, u64)]) -> Result<crate::io::GivenBack, IoError> {
        Ok(crate::io::GivenBack::Lost(given_up.iter().map(|(_, rows)| rows).sum()))
    }

    fn filler(&self) -> Option<Arc<dyn crate::io::Fill>> {
        Some(self.0.clone())
    }

    /// Nothing tells it when a log is said, so each turn of its reader has the transform threads look.
    fn serve(&mut self) -> Result<(), IoError> {
        if let Some(wake) = self.0.fillers.get() {
            wake();
        }
        Ok(())
    }
}

/// One event as JSON, its fields at their own keys under `fields` so whatever reads them indexes them without
/// being told a schema -- which is the whole reason a log is data rather than a sentence.
///
/// A field this cannot spell is left out rather than spelled wrong: a record the destination refuses is a
/// refusal reported here, and that report is the next record.
fn json(event: &Event) -> Vec<u8> {
    use crate::format::json::write_json_string;
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(br#"{"timestamp":"#);
    out.extend_from_slice(millis(event).to_string().as_bytes());
    out.extend_from_slice(br#","level":"#);
    write_json_string(event.level.as_str().to_lowercase().as_bytes(), &mut out);
    if let Some(class) = &event.class {
        field(&mut out, b"class", class.as_bytes());
    }
    field(&mut out, b"type", event.r#type.as_bytes());
    if let Some(service) = &event.service {
        field(&mut out, b"service", service.as_bytes());
    }
    field(&mut out, b"message", event.message.as_bytes());
    if let Some(worker) = event.worker {
        field(&mut out, b"worker", worker.as_bytes());
    }
    if let Some(thread) = &event.thread {
        field(&mut out, b"thread", thread.as_bytes());
    }
    // A field JSON cannot hold is dropped, so the object stays parseable; `writable` is what decides, and an
    // event whose every field it refuses writes no `fields` key at all rather than an empty one.
    if event.fields.iter().any(writable) {
        out.extend_from_slice(br#","fields":{"#);
        let mut first = true;
        for (name, value) in event.fields.iter().filter(|f| writable(f)) {
            if !first {
                out.push(b',');
            }
            first = false;
            write_json_string(name.as_bytes(), &mut out);
            out.push(b':');
            match value {
                Value::Str(s) => write_json_string(s.as_bytes(), &mut out),
                Value::Int(n) => out.extend_from_slice(n.to_string().as_bytes()),
                Value::Uint(n) => out.extend_from_slice(n.to_string().as_bytes()),
                // `{n:?}`, not `{n}`: Display spells `6.0` as `6`, and the first document a destination sees is
                // what types the field there -- after which `6.5` at the same site is refused. It is also the
                // shortest form that reads back as what was recorded (`format::json`).
                Value::Float(n) => out.extend_from_slice(format!("{n:?}").as_bytes()),
                Value::Bool(b) => out.extend_from_slice(b.to_string().as_bytes()),
            }
        }
        out.push(b'}');
    }
    out.push(b'}');
    out
}

/// JSON has no NaN and no infinity, and a dropped field beats a record nothing can parse (`format::json` makes
/// the same call). Every other value has a spelling.
fn writable((_, value): &(Cow<'static, str>, Value)) -> bool {
    match value {
        Value::Float(n) => n.is_finite(),
        _ => true,
    }
}

fn millis(event: &Event) -> i64 {
    event
        .timestamp
        .duration_since(std::time::UNIX_EPOCH)
        .map(crate::core::time::millis)
        .unwrap_or_default()
}

fn field(out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    use crate::format::json::write_json_string;
    out.push(b',');
    write_json_string(name, out);
    out.push(b':');
    write_json_string(value, out);
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;

    fn with(fields: Vec<(&'static str, Value)>) -> String {
        let event = Event {
            timestamp: std::time::SystemTime::UNIX_EPOCH,
            level: tracing::Level::ERROR,
            class: Some("logs".into()),
            r#type: "json_test".into(),
            service: None,
            message: "a site said something".into(),
            fields: fields.into_iter().map(|(name, value)| (name.into(), value)).collect(),
            worker: None,
            thread: None,
            local_only: false,
            seq: 0,
        };
        String::from_utf8(json(&event)).expect("the encoder writes UTF-8")
    }

    /// A float keeps its decimal point, because the first record a destination sees is what types the field
    /// there: `6` would make it an integer and refuse the `6.5` that follows.
    #[test]
    fn a_whole_float_is_not_written_as_an_integer() {
        let out = with(vec![("ratio", Value::Float(6.0))]);
        assert!(out.contains(r#""ratio":6.0"#), "{out}");
    }

    /// JSON has no NaN and no infinity. The field goes rather than the record: a record nothing can parse is a
    /// refusal, and a refusal is the next record.
    #[test]
    fn a_float_json_cannot_spell_is_dropped_and_the_rest_still_parses() {
        let out = with(vec![
            ("rate", Value::Float(f64::NAN)),
            ("rows", Value::Uint(5)),
            ("ceiling", Value::Float(f64::INFINITY)),
        ]);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
        assert_eq!(parsed["fields"]["rows"], 5);
        assert!(parsed["fields"]["rate"].is_null(), "{out}");
        assert!(parsed["fields"]["ceiling"].is_null(), "{out}");
    }

    /// An event whose every field is unspellable writes no `fields` key rather than an empty object, so nothing
    /// downstream has to tell "no fields" from "a field that went".
    #[test]
    fn an_event_left_with_no_writable_field_carries_no_fields_key() {
        let out = with(vec![("rate", Value::Float(f64::NAN))]);
        let parsed: serde_json::Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"));
        assert!(parsed.get("fields").is_none(), "{out}");
        assert_eq!(parsed["message"], "a site said something");
    }

    /// No logs source carries trace, which describes the pipeline carrying it: a source asked for it carries
    /// debug and above, and says so.
    #[test]
    fn a_logs_source_never_carries_trace() {
        let _taps = crate::logs::TAPS_LOCK.lock();
        let said = crate::logs::said(|| {
            let source = LogsSource::new(LogsSourceConfig {
                min_level: tracing::Level::TRACE,
            });
            assert_eq!(source.0.min_level, tracing::Level::DEBUG);
        });
        assert!(
            said.iter()
                .any(|(_, class, kind, _)| (class.as_str(), kind.as_str()) == ("logs", "trace_not_carried"))
        );
    }

    /// Two logs sources read side by side, and each sees the whole stream.
    #[test]
    fn two_logs_sources_each_read_every_event() {
        let _taps = crate::logs::TAPS_LOCK.lock();
        // Every ceiling collects ERROR, so opening one raises no warning.
        let cfg = LogsSourceConfig {
            min_level: tracing::Level::ERROR,
        };
        let mut first = LogsSource::new(cfg);
        let mut second = LogsSource::new(cfg);
        crate::logs::mirror([Event {
            timestamp: std::time::SystemTime::now(),
            level: tracing::Level::ERROR,
            class: Some("logs".into()),
            r#type: "two_sources_test".into(),
            service: None,
            message: "said once".into(),
            fields: Vec::new(),
            worker: None,
            thread: None,
            local_only: false,
            seq: 0,
        }]);
        for source in [&mut first, &mut second] {
            let got = crate::fake::poll(source, 64, 1 << 20, Duration::ZERO).expect("a poll");
            assert!(
                got.iter()
                    .any(|r| String::from_utf8_lossy(r.bytes().unwrap()).contains("two_sources_test")),
                "a reader missed an event the other read"
            );
        }
    }

    /// Each turn of a logs source's reader wakes the transform threads that fill it, since nothing else says when a
    /// log is said, and a fill takes what was said.
    #[test]
    fn a_logs_sources_reader_wakes_its_fillers_and_a_fill_takes_what_was_said() {
        let _taps = crate::logs::TAPS_LOCK.lock();
        let mut source = LogsSource::new(LogsSourceConfig {
            min_level: tracing::Level::ERROR,
        });
        let fill = source.filler().expect("a logs source is filled");
        let woken = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        fill.wake_with(Box::new({
            let woken = woken.clone();
            move || {
                woken.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }));
        source.serve().unwrap();
        assert_eq!(woken.load(std::sync::atomic::Ordering::SeqCst), 1);
        crate::logs::mirror([Event {
            timestamp: std::time::SystemTime::now(),
            level: tracing::Level::ERROR,
            class: Some("logs".into()),
            r#type: "filled_test".into(),
            service: None,
            message: "said once".into(),
            fields: Vec::new(),
            worker: None,
            thread: None,
            local_only: false,
            seq: 0,
        }]);
        let got = fill.fill(crate::io::next_batch_id(), 64, 1 << 20).records;
        assert!(
            got.iter()
                .any(|r| String::from_utf8_lossy(r.bytes().unwrap()).contains("filled_test"))
        );
    }
}
