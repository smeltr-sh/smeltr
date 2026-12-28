//! What a HEC receiver reads: Splunk's HTTP Event Collector format, as its clients send it.
//!
//! The event endpoint takes a body of envelopes one after another, `{"event": ..., "time": ..., "host": ...}`, with
//! or without whitespace between them. Each envelope is one record: its `event`, a string as its text and anything
//! else as its JSON. What the envelope files the event under rides with the record as its `__source` fields. The raw
//! endpoint takes a record per line, each filed under what the request's query names.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::framing::Framed;
use super::values::Value;
use super::{Meta, RecordChunk, SourceColumn, SourceRecord, elastic_receiver, otlp};
use crate::core::column::DataType;
use crate::core::variant::EncodedBuf;
use crate::format::json_scan::{Malformed, Next, Reader};

/// Where a HEC receiver answers whether it takes requests, as Splunk does.
pub(crate) const HEALTH_PATH: &str = "/services/collector/health";

/// What an event is filed under, each by the `__source` field it is read as: `SourceRecord::headers` carries them.
/// `host`, `source`, `sourcetype` and `index` are text; `time` is microseconds since the epoch as decimal text; and
/// `fields` is in `core::variant`'s encoding.
pub(crate) type Filed = Vec<(&'static str, Vec<u8>)>;

/// Appends `under` to `filed`, which holds one entry for each row. When the previous row's `Filed` equals `under`, the
/// new entry shares it, so rows filed alike share one `Filed`.
pub(crate) fn file_under(filed: &mut Vec<Arc<Filed>>, under: Filed) {
    let shared = match filed.last() {
        Some(previous) if **previous == under => Arc::clone(previous),
        _ => Arc::new(under),
    };
    filed.push(shared);
}

/// The keys of [`Filed`] that are text, as the envelope and the raw endpoint's query name them.
pub(crate) const NAMED: [&str; 4] = ["host", "source", "sourcetype", "index"];
pub(crate) const TIME: &str = "time";
/// The key an OTLP or remote_write request's payload files its content type under, by which transform decodes it.
pub(crate) const CONTENT_TYPE: &str = "content-type";
pub(crate) const FIELDS: &str = "fields";

/// Each key of [`Filed`], as the `__source` field it is read as. The content type is read by transform's decoding,
/// not by a pipeline.
const FILED_AS: [(&str, &str, DataType); 13] = [
    ("host", "__source.host", DataType::Str),
    ("source", "__source.source", DataType::Str),
    ("sourcetype", "__source.sourcetype", DataType::Str),
    ("index", "__source.index", DataType::Str),
    (TIME, "__source.time", DataType::DateTime),
    (FIELDS, "__source.fields", DataType::Variant),
    (elastic_receiver::ID, "__source.id", DataType::Str),
    (elastic_receiver::PIPELINE, "__source.pipeline", DataType::Str),
    (otlp::RESOURCE, "__source.resource", DataType::Variant),
    (otlp::SCOPE_NAME, "__source.scope.name", DataType::Str),
    (otlp::SCOPE_VERSION, "__source.scope.version", DataType::Str),
    (otlp::SCOPE_ATTRIBUTES, "__source.scope.attributes", DataType::Variant),
    (CONTENT_TYPE, CONTENT_TYPE, DataType::Str),
];

/// What `record` is filed under, each value by its key, as a file keeps it.
pub(crate) fn stored(record: &SourceRecord) -> BTreeMap<String, Value> {
    let values = FILED_AS.iter().filter_map(|(key, name, data_type)| {
        let value = match data_type {
            DataType::DateTime => Value::Time(record.int(name)?),
            DataType::Variant => Value::Json(EncodedBuf::check(record.variant(name)?.bytes().to_vec())),
            _ => Value::Str(record.text(name)?.into_owned()),
        };
        Some((key.to_string(), value))
    });
    values.collect()
}

/// The [`Filed`] that [`stored`] was made from. A key this build does not know is left out.
pub(crate) fn restored(mut stored: BTreeMap<String, Value>) -> Filed {
    let values = FILED_AS.iter().filter_map(|(key, ..)| {
        let value = match stored.remove(*key)? {
            Value::Time(micros) => micros.to_string().into_bytes(),
            Value::Json(object) => object.get().bytes().to_vec(),
            Value::Str(text) => text.into_bytes(),
            _ => return None,
        };
        Some((*key, value))
    });
    values.collect()
}

/// `chunk` with what each of its rows is filed under, `filed`, as its `__source` fields: a field for each key any row
/// is filed under, null in a row filed under no such key.
pub(crate) fn with_filed(mut chunk: RecordChunk, filed: &[Arc<Filed>]) -> RecordChunk {
    fn at<'a>(filed: &'a Filed, key: &str) -> Option<&'a [u8]> {
        filed.iter().find(|(k, _)| *k == key).map(|(_, v)| v.as_slice())
    }
    // Rows filed alike share one `Filed`, so each run of them is read once.
    let runs = filed.chunk_by(Arc::ptr_eq);
    for (key, name, data_type) in &FILED_AS {
        if !runs.clone().any(|run| at(&run[0], key).is_some()) {
            continue;
        }
        let values = runs.clone().flat_map(|run| {
            let value = match (at(&run[0], key), data_type) {
                (None, _) => Meta::Null,
                (Some(time), DataType::DateTime) => {
                    (std::str::from_utf8(time).ok().and_then(|t| t.parse().ok())).map_or(Meta::Null, Meta::Time)
                }
                (Some(object), DataType::Variant) => Meta::Variant(object, false),
                (Some(text), _) => Meta::Str(text),
            };
            std::iter::repeat_n(value, run.len())
        });
        chunk = chunk.with_source(SourceColumn::of(name, data_type.clone(), values));
    }
    chunk
}

/// Why HEC refuses a body: its code, its text, and the envelope it refuses, counted from 0.
#[derive(Debug, PartialEq)]
pub(crate) struct Invalid {
    pub(crate) code: u16,
    pub(crate) text: &'static str,
    pub(crate) event: Option<usize>,
}

impl Invalid {
    pub(crate) const NO_DATA: Invalid = Invalid {
        code: 5,
        text: "No data",
        event: None,
    };

    pub(crate) const NO_CHANNEL: Invalid = Invalid {
        code: 10,
        text: "Data channel is missing",
        event: None,
    };

    fn at(code: u16, text: &'static str, event: usize) -> Invalid {
        Invalid {
            code,
            text,
            event: Some(event),
        }
    }

    fn format(event: usize) -> Invalid {
        Invalid::at(6, "Invalid data format", event)
    }
}

/// The payloads framed from an event endpoint's body when it was read, and what each is filed under.
pub(crate) struct Events {
    framed: Framed,
    filed: Vec<Arc<Filed>>,
}

impl Events {
    /// `body`'s envelopes, or why HEC refuses it. Every envelope is read here, so none of a refused body is taken.
    pub(crate) fn new(body: Vec<u8>) -> Result<Events, Invalid> {
        let body = match String::from_utf8(body) {
            Ok(body) => body,
            // The envelopes before the first byte that is no UTF-8 read; the one holding it does not.
            Err(e) => {
                let valid = e.utf8_error().valid_up_to();
                let text = std::str::from_utf8(&e.as_bytes()[..valid]).expect("UTF-8 up to here");
                return Err(Invalid::format(read_all(text, &mut Framed::default())?.len()));
            }
        };
        let mut framed = Framed::default();
        match read_all(&body, &mut framed)? {
            filed if filed.is_empty() => Err(Invalid::NO_DATA),
            filed => Ok(Events { framed, filed }),
        }
    }

    /// The payloads framed, and what each is filed under, in order.
    pub(super) fn into_parts(self) -> (Framed, Vec<Arc<Filed>>) {
        (self.framed, self.filed)
    }
}

/// Frames into `out` the payloads of the envelopes `text` holds, and answers what each is filed under, or why HEC
/// refuses the first it cannot take.
fn read_all(text: &str, out: &mut Framed) -> Result<Vec<Arc<Filed>>, Invalid> {
    let mut r = Reader::of_str(text);
    let mut filed: Vec<Arc<Filed>> = Vec::new();
    while let Some(envelope) = cut(&mut r, filed.len()) {
        let (record, under) = envelope?;
        out.push(&record);
        file_under(&mut filed, under);
    }
    Ok(filed)
}

/// An envelope's payload, as the body writes it or with its string unescaped, and what it is filed under.
type Envelope<'d> = (Cow<'d, [u8]>, Filed);

/// The envelope `r` is at, numbered `n`. `None` once only whitespace is left.
fn cut<'d>(r: &mut Reader<'d>, n: usize) -> Option<Result<Envelope<'d>, Invalid>> {
    (!r.end()).then(|| envelope(r, n))
}

/// An envelope's members, each as the document writes it. The whole envelope is read before any member is judged,
/// so a body that is no JSON is refused as such whatever it names.
fn envelope<'d>(r: &mut Reader<'d>, n: usize) -> Result<Envelope<'d>, Invalid> {
    let bad = |_: Malformed| Invalid::format(n);
    if r.value().map_err(bad)? != Next::Object {
        return Err(Invalid::format(n));
    }
    let (mut event, mut time, mut fields) = (None, None, None);
    let mut named: [Option<&str>; 4] = [None; 4];
    let mut seen = 0u8;
    while let Some(key) = r.key().map_err(bad)? {
        let member = match &*key {
            "event" => 0,
            "time" => 1,
            "fields" => 2,
            name => match NAMED.iter().position(|n| *n == name) {
                Some(i) => 3 + i,
                None => {
                    r.skip().map_err(bad)?;
                    continue;
                }
            },
        };
        // HEC takes each member once.
        if seen & 1 << member != 0 {
            return Err(Invalid::format(n));
        }
        seen |= 1 << member;
        match member {
            0 => {
                event = Some(match r.string().map_err(bad)? {
                    Some(text) => Event::Text(text),
                    None => Event::Json(raw(r).map_err(bad)?),
                })
            }
            1 => time = Some(raw(r).map_err(bad)?),
            2 => {
                let mut encoded = Vec::new();
                r.variant(&mut encoded).map_err(bad)?;
                fields = Some(encoded);
            }
            i => named[i - 3] = Some(raw(r).map_err(bad)?),
        }
    }
    let record = match event {
        Some(Event::Text(Cow::Borrowed(text))) => Cow::Borrowed(text.as_bytes()),
        Some(Event::Text(Cow::Owned(text))) => Cow::Owned(text.into_bytes()),
        Some(Event::Json(json)) if json != "null" => Cow::Borrowed(json.as_bytes()),
        _ => return Err(Invalid::at(12, "Event field is required", n)),
    };
    if record.is_empty() {
        return Err(Invalid::at(13, "Event field cannot be blank", n));
    }
    let mut filed = Filed::new();
    for (key, value) in NAMED.into_iter().zip(named) {
        match value.map(|v| Reader::of_str(v).value()) {
            None | Some(Ok(Next::Null)) => {}
            Some(Ok(value @ (Next::Str(_) | Next::Number(_)))) => {
                let text = super::splunk::text(value).ok_or_else(|| Invalid::format(n))?;
                filed.push((key, text.into_bytes()));
            }
            Some(_) => return Err(Invalid::format(n)),
        }
    }
    if let Some(time) = time.filter(|t| *t != "null") {
        let micros = epoch_micros(time).ok_or_else(|| Invalid::format(n))?;
        filed.push((TIME, micros.to_string().into_bytes()));
    }
    match fields {
        Some(fields) if fields[0] == crate::core::variant::OBJECT => filed.push((FIELDS, fields)),
        Some(fields) if fields[0] != crate::core::variant::NULL => {
            return Err(Invalid::at(15, "Error in handling indexed fields", n));
        }
        _ => {}
    }
    Ok((record, filed))
}

/// An envelope's `event`: a string's text, or anything else as the document writes it.
enum Event<'d> {
    Text(Cow<'d, str>),
    Json(&'d str),
}

/// The value `r` is at, as the document writes it.
fn raw<'d>(r: &mut Reader<'d>) -> Result<&'d str, Malformed> {
    Ok(std::str::from_utf8(r.raw()?).expect("a value of a document read as text"))
}

/// HEC's `time`, Unix seconds as a number or as text, in microseconds.
fn epoch_micros(time: &str) -> Option<i64> {
    let seconds: f64 = time.trim_matches('"').trim().parse().ok()?;
    let micros = (seconds * 1e6).round();
    (micros.is_finite() && micros.abs() < i64::MAX as f64).then_some(micros as i64)
}

/// What the raw endpoint's query files every line of a request under. A `time` that is not Unix seconds files none.
pub(crate) fn raw_filed(query: &HashMap<String, String>) -> Filed {
    let mut filed: Filed = NAMED
        .into_iter()
        .filter_map(|key| Some((key, query.get(key)?.clone().into_bytes())))
        .filter(|(_, value)| !value.is_empty())
        .collect();
    if let Some(micros) = query.get(TIME).and_then(|t| epoch_micros(t)) {
        filed.push((TIME, micros.to_string().into_bytes()));
    }
    filed
}

/// The most channels a receiver keeps `ackId`s for. A request on a new channel past it first forgets the channels idle
/// past [`CHANNEL_IDLE`], and is answered busy if that leaves no room.
const MAX_CHANNELS: usize = 10_000;

/// How long a channel nobody sends on or asks after is kept.
const CHANNEL_IDLE: Duration = Duration::from_secs(10 * 60);

/// How often a receiver with no room for a new channel looks for idle ones to forget. Looking reads every channel,
/// under the lock the reader takes too.
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// The most delivered `ackId`s a receiver keeps, across its channels, for senders to ask after. Past it the channel
/// holding the most forgets its oldest, so a sender that never asks costs only itself, and a sender asking after one
/// forgotten hears `false` and sends its request again: a duplicate, never a loss.
const MAX_DELIVERED: usize = 1_000_000;

/// The most bytes a receiver's `ackId`s hold: for each delivered ID, what a B-tree takes per ID at its emptiest, with
/// its share of the nodes above it; and for each channel, its name and state.
pub(crate) const ACKS_HELD: usize = MAX_DELIVERED * 24 + MAX_CHANNELS * 256;

/// The `ackId`s a receiver has given, by channel. Each is pending until its request is delivered, then delivered until
/// its sender asks after it. One no channel here knows is never delivered: it was given by another worker, or by this
/// one before it restarted, and its sender sends it again. A channel's IDs start at a random number, so an ID another
/// worker, or an earlier life of this channel, gave is not mistaken for one of this channel's.
#[derive(Default)]
pub(crate) struct Acks {
    channels: HashMap<Arc<str>, Channel>,
    /// Delivered IDs, across every channel.
    delivered: usize,
    /// The channel holding the most delivered IDs, or one that did when it was last looked for.
    fullest: Option<Arc<str>>,
    swept: Option<Instant>,
}

struct Channel {
    next: u64,
    delivered: BTreeSet<u64>,
    used: Instant,
}

impl Acks {
    /// A new `ackId` on `channel`, or `None` when this receiver keeps as many channels as it may, or cannot draw a
    /// channel's first ID.
    pub(crate) fn give(&mut self, channel: &Arc<str>, now: Instant) -> Option<u64> {
        if !self.channels.contains_key(channel) && self.channels.len() >= MAX_CHANNELS {
            if self.swept.is_some_and(|at| now.duration_since(at) < SWEEP_EVERY) {
                return None;
            }
            self.swept = Some(now);
            let mut forgotten = 0;
            self.channels.retain(|_, c| {
                let idle = now.duration_since(c.used) >= CHANNEL_IDLE;
                if idle {
                    forgotten += c.delivered.len();
                }
                !idle
            });
            self.delivered -= forgotten;
            if self.channels.len() >= MAX_CHANNELS {
                return None;
            }
        }
        let open = match self.channels.entry(channel.clone()) {
            std::collections::hash_map::Entry::Occupied(open) => open.into_mut(),
            std::collections::hash_map::Entry::Vacant(new) => new.insert(Channel {
                next: first_id()?,
                delivered: BTreeSet::new(),
                used: now,
            }),
        };
        open.used = now;
        open.next += 1;
        Some(open.next - 1)
    }

    pub(crate) fn deliver(&mut self, channel: &str, id: u64) {
        let Some((name, _)) = self.channels.get_key_value(channel) else {
            return;
        };
        let name = name.clone();
        if self.delivered >= MAX_DELIVERED && self.forget_oldest_of_fullest() {
            self.delivered -= 1;
        }
        let Some(open) = self.channels.get_mut(&name) else {
            return;
        };
        if open.delivered.insert(id) {
            self.delivered += 1;
        }
        let held = open.delivered.len();
        let fuller = (self.fullest.as_ref())
            .and_then(|f| self.channels.get(f))
            .is_none_or(|f| f.delivered.len() < held);
        if fuller {
            self.fullest = Some(name);
        }
    }

    /// Forgets the oldest delivered ID of the channel holding the most. Every channel is looked through only when the
    /// one last known fullest has none left, so a delivery at the cap is not a walk of every channel.
    fn forget_oldest_of_fullest(&mut self) -> bool {
        let known = (self.fullest.as_ref())
            .and_then(|f| self.channels.get(f))
            .is_some_and(|f| !f.delivered.is_empty());
        if !known {
            self.fullest = (self.channels.iter())
                .max_by_key(|(_, c)| c.delivered.len())
                .map(|(name, _)| name.clone());
        }
        (self.fullest.as_ref())
            .and_then(|f| self.channels.get_mut(f))
            .is_some_and(|f| f.delivered.pop_first().is_some())
    }

    /// Whether each of `ids` on `channel` is delivered. One that is, is forgotten once asked after, so `ids` names each
    /// ID once: a second asking would turn its `true` false.
    pub(crate) fn ask(&mut self, channel: &str, ids: &[u64], now: Instant) -> Vec<(u64, bool)> {
        let mut open = self.channels.get_mut(channel);
        if let Some(open) = open.as_deref_mut() {
            open.used = now;
        }
        let asked: Vec<(u64, bool)> = (ids.iter())
            .map(|&id| (id, open.as_deref_mut().is_some_and(|c| c.delivered.remove(&id))))
            .collect();
        self.delivered -= asked.iter().filter(|(_, done)| *done).count();
        asked
    }
}

/// A random first `ackId` below 2^52, so a channel's IDs stay exact in a sender that reads JSON numbers as doubles.
/// `None` when the system's randomness fails: starting at a known number could mistake another life's IDs for this
/// one's.
fn first_id() -> Option<u64> {
    use aws_lc_rs::rand::SecureRandom;
    let mut bytes = [0u8; 8];
    aws_lc_rs::rand::SystemRandom::new().fill(&mut bytes).ok()?;
    Some(u64::from_le_bytes(bytes) >> 12)
}

/// The channel a request names in `X-Splunk-Request-Channel` or its `channel` query, or why HEC refuses it.
pub(crate) fn channel(header: Option<&[u8]>, query: Option<&str>) -> Result<Option<Arc<str>>, Invalid> {
    match header.or(query.map(str::as_bytes)).map(<[u8]>::trim_ascii) {
        None => Ok(None),
        Some(named)
            if !named.is_empty()
                && named.len() <= 128
                && named
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_') =>
        {
            Ok(Some(Arc::from(String::from_utf8_lossy(named))))
        }
        Some(_) => Err(Invalid {
            code: 11,
            text: "Invalid data channel",
            event: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row filed like the previous row shares the previous row's `Filed`; a row filed differently, and the first row,
    /// get a `Filed` of their own.
    #[test]
    fn a_row_filed_as_the_previous_shares_its_filed() {
        let under = |host: &str| vec![("host", host.as_bytes().to_vec())];
        let mut filed = Vec::new();
        file_under(&mut filed, under("a"));
        file_under(&mut filed, under("a"));
        file_under(&mut filed, under("b"));
        assert!(
            Arc::ptr_eq(&filed[0], &filed[1]),
            "a repeat shares the previous row's `Filed`"
        );
        assert!(
            !Arc::ptr_eq(&filed[1], &filed[2]),
            "a changed row does not share the previous row's `Filed`"
        );
        assert_eq!(*filed[2], under("b"), "a changed row holds what it was filed under");
    }

    /// Events filed alike share what they are filed under; an event filed otherwise has its own.
    #[test]
    fn events_filed_alike_share_what_they_are_filed_under() {
        let body = br#"{"event":"a","host":"h"}{"event":"b","host":"h"}{"event":"c","host":"h","time":1}"#;
        let (_, filed) = Events::new(body.to_vec()).ok().unwrap().into_parts();
        let [a, also, c] = &filed[..] else {
            panic!("three events")
        };
        assert!(Arc::ptr_eq(a, also));
        assert!(!Arc::ptr_eq(also, c));
    }

    /// Each row's `__source` values are what it is filed under, whether or not a run of rows filed alike shares one
    /// `Filed`.
    #[test]
    fn each_row_is_filed_under_its_own_in_runs_or_not() {
        let (a, b) = (
            Arc::new(vec![("host", b"a".to_vec())]),
            Arc::new(vec![("source", b"s".to_vec())]),
        );
        let filed = [
            a.clone(),
            a.clone(),
            b,
            a.clone(),
            Arc::new(vec![("host", b"a".to_vec())]),
        ];
        let mut builder = crate::io::RecordChunkBuilder::new(&[], 0);
        filed.iter().for_each(|_| builder.push(&[b"r"], &[]));
        let chunk = with_filed(builder.into_chunk(), &filed);
        let values = |name| {
            let column = &chunk.source_column(name).unwrap().column;
            (0..filed.len())
                .map(|row| column.bytes_at(row).map(<[u8]>::to_vec))
                .collect::<Vec<_>>()
        };
        let (host, source) = (Some(b"a".to_vec()), Some(b"s".to_vec()));
        assert_eq!(
            values("__source.host"),
            [host.clone(), host.clone(), None, host.clone(), host]
        );
        assert_eq!(values("__source.source"), [None, None, source, None, None]);
    }

    fn all(body: &str) -> Result<Vec<(String, Filed)>, Invalid> {
        let (framed, filed) = Events::new(body.as_bytes().to_vec())?.into_parts();
        Ok(framed
            .strings()
            .into_iter()
            .zip(filed.iter().map(|f| Filed::clone(f)))
            .collect())
    }

    fn text(filed: &Filed, key: &str) -> Option<String> {
        filed
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
    }

    #[test]
    fn an_envelope_is_its_event_filed_under_what_it_names() {
        let read = all(
            r#"{"event":"one","host":"h","sourcetype":"st","index":"main","time":1700000000.25}
            {"event":{"a":1},"source":"s","time":"1700000001"}{"event":2}"#,
        )
        .unwrap();
        assert_eq!(
            read.iter().map(|(r, _)| r.as_str()).collect::<Vec<_>>(),
            ["one", r#"{"a":1}"#, "2"]
        );
        let (_, first) = &read[0];
        assert_eq!(text(first, "host").as_deref(), Some("h"));
        assert_eq!(text(first, "sourcetype").as_deref(), Some("st"));
        assert_eq!(text(first, "index").as_deref(), Some("main"));
        assert_eq!(text(first, TIME).as_deref(), Some("1700000000250000"));
        assert_eq!(text(&read[1].1, TIME).as_deref(), Some("1700000001000000"));
        assert_eq!(text(&read[1].1, "source").as_deref(), Some("s"));
        assert!(read[2].1.is_empty());
    }

    #[test]
    fn indexed_fields_are_carried_as_a_variant() {
        let read = all(r#"{"event":"e","fields":{"env":"prod","tags":["a","b"]}}"#).unwrap();
        let (_, encoded) = read[0].1.iter().find(|(k, _)| *k == FIELDS).unwrap();
        let env = crate::core::variant::member(crate::core::variant::Encoded::check(encoded), "env").unwrap();
        assert!(matches!(
            crate::core::variant::read(env),
            crate::core::variant::Value::Str("prod")
        ));
    }

    #[test]
    fn a_body_is_refused_whole_naming_the_envelope_at_fault() {
        let refused = |body: &str| all(body).unwrap_err();
        assert_eq!(refused(""), Invalid::NO_DATA);
        assert_eq!(refused("  \n"), Invalid::NO_DATA);
        assert_eq!(refused(r#"{"event":"a"}{"host":"h"}"#).code, 12);
        assert_eq!(refused(r#"{"event":"a"}{"host":"h"}"#).event, Some(1));
        assert_eq!(refused(r#"{"event":null}"#).code, 12);
        assert_eq!(refused(r#"{"event":""}"#).code, 13);
        assert_eq!(refused(r#"{"event":"a"} not json"#), Invalid::format(1));
        assert_eq!(refused(r#"[{"event":"a"}]"#).code, 6);
        assert_eq!(refused(r#"{"event":"a","time":"noon"}"#).code, 6);
        assert_eq!(refused(r#"{"event":"a","host":{"x":1}}"#).code, 6);
        assert_eq!(refused(r#"{"event":"a","fields":[1]}"#).code, 15);
        assert_eq!(
            refused(r#"{"event":"a","event":"b"}"#),
            Invalid::format(0),
            "each member once"
        );
        assert_eq!(
            refused(r#"{"event":"a","fields":[1}"#),
            Invalid::format(0),
            "no JSON before what it names"
        );
        let mut body = br#"{"event":"a"} {"event":""#.to_vec();
        body.extend_from_slice(b"\xff\"}");
        assert_eq!(
            Events::new(body).err().expect("refused"),
            Invalid::format(1),
            "the envelope holding what is no UTF-8"
        );
    }

    #[test]
    fn an_envelope_reads_its_event_and_names_as_json_does() {
        let got = all(r#"{"event":"a\"b","host":7,"source":1.5,"x":[1,{"y":2}]} {"event":{"k":[1, 2]}}"#).unwrap();
        assert_eq!(got[0].0, r#"a"b"#);
        assert_eq!(text(&got[0].1, "host").as_deref(), Some("7"));
        assert_eq!(text(&got[0].1, "source").as_deref(), Some("1.5"));
        assert_eq!(
            got[1].0, r#"{"k":[1, 2]}"#,
            "an event that is no string is its JSON as sent"
        );
    }

    #[test]
    fn an_ack_is_true_once_delivered_and_then_forgotten() {
        let (mut acks, now) = (Acks::default(), Instant::now());
        let c: Arc<str> = Arc::from("c1");
        let first = acks.give(&c, now).unwrap();
        assert_eq!(acks.give(&c, now), Some(first + 1));
        acks.deliver("c1", first + 1);
        assert_eq!(
            acks.ask("c1", &[first, first + 1], now),
            [(first, false), (first + 1, true)]
        );
        assert_eq!(
            acks.ask("c1", &[first + 1], now),
            [(first + 1, false)],
            "it is forgotten once asked after"
        );
        assert_eq!(
            acks.ask("other", &[first], now),
            [(first, false)],
            "another worker's channel is never delivered"
        );
        assert_ne!(
            Acks::default().give(&c, now),
            Some(first),
            "a channel's next life starts its IDs elsewhere"
        );
    }

    #[test]
    fn past_the_cap_the_channel_holding_most_forgets_its_oldest() {
        let (mut acks, now) = (Acks::default(), Instant::now());
        let (silent, asking): (Arc<str>, Arc<str>) = (Arc::from("silent"), Arc::from("asking"));
        let first = acks.give(&silent, now).unwrap();
        for id in first..first + MAX_DELIVERED as u64 {
            acks.deliver("silent", id);
        }
        let mine = acks.give(&asking, now).unwrap();
        acks.deliver("asking", mine);
        assert_eq!(acks.delivered, MAX_DELIVERED);
        assert_eq!(
            acks.ask("asking", &[mine], now),
            [(mine, true)],
            "a sender that never asks does not crowd out one that does"
        );
        assert_eq!(
            acks.ask("silent", &[first, first + 1], now),
            [(first, false), (first + 1, true)]
        );
        assert_eq!(acks.delivered, MAX_DELIVERED - 2);
    }

    #[test]
    fn a_full_table_looks_for_idle_channels_at_most_once_a_second() {
        let (mut acks, now) = (Acks::default(), Instant::now());
        for i in 0..MAX_CHANNELS {
            acks.give(&Arc::from(i.to_string()), now).unwrap();
        }
        let late: Arc<str> = Arc::from("late");
        let looked = now + CHANNEL_IDLE - Duration::from_millis(500);
        assert_eq!(acks.give(&late, looked), None, "none is idle yet");
        assert_eq!(acks.give(&late, now + CHANNEL_IDLE), None, "too soon to look again");
        assert!(acks.give(&late, looked + SWEEP_EVERY).is_some());
    }

    #[test]
    fn a_channel_past_the_last_is_refused_until_one_idles_out() {
        let (mut acks, now) = (Acks::default(), Instant::now());
        for i in 0..MAX_CHANNELS {
            assert!(acks.give(&Arc::from(i.to_string()), now).is_some());
        }
        let late: Arc<str> = Arc::from("late");
        assert_eq!(acks.give(&late, now), None);
        assert!(acks.give(&late, now + CHANNEL_IDLE).is_some());
    }

    #[test]
    fn a_channel_is_named_by_its_header_or_query() {
        assert_eq!(channel(None, None), Ok(None));
        assert_eq!(channel(Some(b"abc-1"), Some("x")), Ok(Some(Arc::from("abc-1"))));
        assert_eq!(channel(None, Some("q")), Ok(Some(Arc::from("q"))));
        assert_eq!(channel(Some(b"no spaces"), None).unwrap_err().code, 11);
        assert_eq!(channel(Some(b""), None).unwrap_err().code, 11);
        assert_eq!(channel(Some("caf\u{e9}".as_bytes()), None).unwrap_err().code, 11);
    }

    #[test]
    fn the_raw_query_files_every_line() {
        let query = HashMap::from([
            ("sourcetype".to_string(), "syslog".to_string()),
            ("channel".to_string(), "c".to_string()),
            ("host".to_string(), String::new()),
            ("time".to_string(), "1700000000".to_string()),
        ]);
        assert_eq!(
            raw_filed(&query),
            vec![
                ("sourcetype", b"syslog".to_vec()),
                ("time", b"1700000000000000".to_vec())
            ]
        );
    }
}
