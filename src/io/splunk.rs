//! The Splunk HTTP Event Collector destination, as a [`Protocol`] over the HTTP core (`io::http`). On the event
//! endpoint each row is one HEC envelope: the document's `_raw` is the event, its `_time`, `host`, `source` and
//! `sourcetype` file it, and every other member is an indexed field. On the raw endpoint each row is one line of text,
//! which Splunk parses by its sourcetype.
//!
//! A HEC 200 means the events are queued, not indexed. Under indexer acknowledgement the request carries a channel,
//! the answer carries an `ackId`, and the batch is delivered once `/services/collector/ack` says that id is indexed:
//!
//! ```text
//!   POST /event  ──► 200 {ackId: 7}
//!   POST /ack {acks:[7]} ──► {acks:{7:false}} ... wait ... {acks:{7:true}}  ──► delivered
//! ```
//!
//! A 400 naming an `invalid-event-number` refuses that event alone. Nothing in a refused request was acknowledged,
//! so the events before it go again, and Splunk keeps what it had queued from each try: an event arrives once more for
//! every refused event after it in its request. At-least-once.

use std::borrow::Cow;
use std::time::{Duration, Instant};

use super::IoError;
use super::http::{HttpTransport, Outcome, Protocol, Response, Sent, Transport, percent_encode, push_json_string};
use crate::format::bytes_text::BytesForm;
use crate::format::json_scan::{Next, Reader};
use crate::format::row_value::{Read, RowValue};
use crate::io::settings::{Acknowledgement, Endpoint, SplunkHecDestinationConfig};
use crate::plan::config::HecDefaults;

const ACK_PATH: &str = "/services/collector/ack";

/// The first wait between acknowledgement polls, doubling to [`MAX_ACK_POLL`]. An indexer acknowledges once the
/// events are written, which is commonly a second or two.
const FIRST_ACK_POLL: Duration = Duration::from_millis(100);
const MAX_ACK_POLL: Duration = Duration::from_secs(1);

/// The HEC request and answer.
#[derive(Clone, Debug)]
pub struct Hec {
    /// For a row with no `__destination.index`. `None` leaves the token's own default.
    index: Option<String>,
    endpoint: Endpoint,
    acknowledgement: Acknowledgement,
    /// On the raw endpoint, the destination's sourcetype, source and host as a query, for every request to share.
    filed: String,
    /// The endpoint, and on the raw one the destination's index and `filed` as its query.
    path: String,
}

/// What [`Hec`] sends for a row: on the event endpoint its envelope, on the raw endpoint its line without the newline.
#[derive(Clone, Debug)]
pub struct Item {
    bytes: Vec<u8>,
    /// On the raw endpoint, the path of a row whose `__destination.index` is not the destination's. The raw endpoint
    /// takes its index from the request, so such a row goes in a request for its own index. None otherwise.
    path: Option<String>,
}

impl Hec {
    pub fn new(config: &SplunkHecDestinationConfig) -> Hec {
        let filed = [
            ("sourcetype", &config.sourcetype),
            ("source", &config.source),
            ("host", &config.host),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some(format!("&{key}={}", percent_encode(value.as_deref()?))))
        .collect();
        let mut hec = Hec {
            index: config.index.clone(),
            endpoint: config.endpoint,
            acknowledgement: config.acknowledgement,
            filed,
            path: "/services/collector/event".to_string(),
        };
        if config.endpoint == Endpoint::Raw {
            hec.path = hec.raw_path(config.index.as_deref());
        }
        hec
    }

    /// The raw endpoint's path for a request filed under `index`, or under the token's default index.
    fn raw_path(&self, index: Option<&str>) -> String {
        let index = index.map_or(String::new(), |i| format!("&index={}", percent_encode(i)));
        let query = format!("{index}{}", self.filed);
        format!("/services/collector/raw?{}", query.trim_start_matches('&'))
    }

    /// Returns the path of `row` on the raw endpoint when it names an index other than the destination's. None
    /// otherwise.
    fn own_path(&self, row: Sent<'_>) -> Option<String> {
        let own = row.placement.filter(|&own| Some(own) != self.index.as_deref())?;
        (self.endpoint == Endpoint::Raw).then(|| self.raw_path(Some(own)))
    }

    /// The `"index":…,` member that files an event of `row` under its placement's index, or the destination's, where
    /// either names one.
    fn index_field(&self, row: Sent<'_>) -> Option<Vec<u8>> {
        let index = row.placement.or(self.index.as_deref())?;
        let mut field = Vec::with_capacity(index.len() + 11);
        push_field(&mut field, "index", index);
        Some(field)
    }
}

/// A transport to the collector at `config.url`, carrying `token`. Under indexer acknowledgement it also carries a
/// channel of its own: Splunk tracks acknowledgements per channel, so each sender's must be its own. The raw endpoint
/// asks every request for one. Otherwise it carries none, since acknowledgements nobody polls would pile up on it.
pub fn transport(config: &SplunkHecDestinationConfig, token: &str, agent: &super::http::AgentConfig) -> Collector {
    // Splunk's examples write the header as `Splunk <token>`, so a token pasted with `Splunk ` in front is used without
    // it.
    let token = token.strip_prefix("Splunk ").unwrap_or(token);
    let mut headers = vec![("Authorization".to_string(), format!("Splunk {token}"))];
    if config.acknowledgement == Acknowledgement::Indexer || config.endpoint == Endpoint::Raw {
        headers.push(("X-Splunk-Request-Channel".to_string(), channel()));
    }
    Collector::new(
        HttpTransport::new(&config.address.url, "application/json", headers, agent).compressing(config.gzip),
        config.acknowledgement,
        config.endpoint,
    )
}

/// Opens destination `d` with its kind's settings `c`; it names itself `d` in its log lines and counts into `metrics`
/// as `d`.
pub(crate) fn open(
    c: &SplunkHecDestinationConfig,
    d: &crate::io::settings::DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &crate::io::secrets::HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let token = super::http::credential("splunk destination", "token", &c.token, secrets)?;
    let config = super::http::agent_config(d.tls.as_ref(), secrets)?;
    // One transport per sender, as Elasticsearch's, and each with its own channel: Splunk tracks
    // acknowledgements per channel.
    let made = c.clone();
    let make = move || transport(&made, &token, &config);
    Ok(Box::new(
        super::http::HttpDestinationBuilder::for_destination(Hec::new(c), d, metrics)
            .with_max_request_bytes(c.max_request_bytes)
            .with_senders_from(make, c.in_flight, account),
    ))
}

/// A transport that, when it carries a channel, asks `/ack` once before its first request whether the token
/// acknowledges, and stops unless that matches `acknowledgement`. Both mismatches index what they are sent before
/// they show: under `indexer`, a token with acknowledgement off answers no `ackId`, so every batch would go again; under
/// `receipt` on the raw endpoint, which always carries a channel, ids nobody polls pile up until Splunk refuses events.
pub struct Collector<T = HttpTransport> {
    inner: T,
    acknowledgement: Acknowledgement,
    checked: bool,
}

impl<T: Transport> Collector<T> {
    pub fn new(inner: T, acknowledgement: Acknowledgement, endpoint: Endpoint) -> Self {
        Collector {
            inner,
            acknowledgement,
            checked: acknowledgement == Acknowledgement::Receipt && endpoint == Endpoint::Event,
        }
    }
}

impl<T: Transport> Transport for Collector<T> {
    fn post(&mut self, path: &str, body: &[u8], budget: Duration) -> Result<Response, IoError> {
        let started = Instant::now();
        if !self.checked {
            // Any other answer is left to the request itself to report.
            let answer = self.inner.post(ACK_PATH, br#"{"acks":[0]}"#, budget)?;
            let off = answer.status == 400 && HecAnswer::read(&answer.body).code == Some(14);
            match self.acknowledgement {
                Acknowledgement::Indexer if off => {
                    return Err(IoError::rejected(
                        "this token has indexer acknowledgement off. Turn it on for the token, or set \
                         acknowledgement to \"receipt\" to count a receipt as delivered",
                    ));
                }
                Acknowledgement::Receipt if answer.status == 200 => {
                    return Err(IoError::rejected(
                        "this token has indexer acknowledgement on, and receipt polls no acknowledgement. Set \
                         acknowledgement to \"indexer\", or turn acknowledgement off for the token",
                    ));
                }
                _ => {}
            }
            self.checked = true;
        }
        // The ask came out of this request's budget, not on top of it.
        self.inner.post(path, body, budget.saturating_sub(started.elapsed()))
    }
}

/// A fresh GUID.
fn channel() -> String {
    let hex = BytesForm::Hex.text(&crate::crypto::random_bytes(16));
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// `"key":"value",`, the value escaped as data: it can come from a pipeline expression.
fn push_field(out: &mut Vec<u8>, key: &str, value: &str) {
    push_json_string(out, key);
    out.push(b':');
    push_json_string(out, value);
    out.push(b',');
}

/// `micros` since the epoch as Unix seconds with six decimals, the form HEC's `time` takes.
pub fn write_epoch_seconds(micros: i64, out: &mut Vec<u8>) {
    if micros < 0 {
        out.push(b'-');
    }
    let abs = micros.unsigned_abs();
    out.extend_from_slice(format!("{}.{:06}", abs / 1_000_000, abs % 1_000_000).as_bytes());
}

/// Row `record` as a HEC event, written from its typed values: its `_raw` is the event, its `_time`, `host`, `source`
/// and `sourcetype` file it, `defaults` filing what it names none of, and every other member is an indexed field. The
/// destination adds the index, which the row's placement names.
pub(crate) fn event(defaults: &HecDefaults, record: RowValue<'_>) -> Vec<u8> {
    // A row's record is an object; one that holds nothing has no members.
    let members = match record.read() {
        Read::Object(members) => members,
        _ => Vec::new(),
    };
    let (mut time, mut host, mut source, mut sourcetype, mut raw) = (None, None, None, None, None);
    let mut fields = Vec::new();
    let mut name = String::new();
    for (key, value) in members {
        match &*key {
            "_time" => time = Some(value),
            "host" => host = Some(value),
            "source" => source = Some(value),
            "sourcetype" => sourcetype = Some(value),
            "_raw" => raw = Some(value),
            _ => {
                name.clear();
                name.push_str(&key);
                push_indexed(value, &mut name, &mut fields);
            }
        }
    }
    let mut out = Vec::with_capacity(fields.len() + 96);
    out.push(b'{');
    if let Some(time) = time {
        write_time(time, &mut out);
    }
    push_filed(defaults, [sourcetype, source, host], &mut out);
    if let Some(members) = fields.strip_suffix(b",") {
        out.extend_from_slice(br#""fields":{"#);
        out.extend_from_slice(members);
        out.extend_from_slice(b"},");
    }
    out.extend_from_slice(br#""event":"#);
    // Splunk answers success to a blank event that carries fields but indexes nothing, so a missing or blank `_raw`
    // sends `{}`, an event Splunk does keep.
    let blank = |raw: RowValue| match raw.read() {
        Read::Str(text) => text.trim().is_empty(),
        Read::Bytes(bytes) => bytes.is_empty(),
        _ => false,
    };
    match raw.filter(|&raw| !blank(raw)) {
        Some(raw) if raw.write_json(&mut out) => {}
        _ => out.extend_from_slice(b"{}"),
    }
    out.push(b'}');
    out
}

/// A text or bytes payload as a HEC event: its text, read as UTF-8 with any invalid sequence replaced, filed by
/// `defaults`. The destination adds the index.
pub(crate) fn text_event(defaults: &HecDefaults, text: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len() + 96);
    out.push(b'{');
    push_filed(defaults, [None, None, None], &mut out);
    out.extend_from_slice(br#""event":"#);
    push_json_string(&mut out, &String::from_utf8_lossy(text));
    out.push(b'}');
    out
}

/// `sourcetype`, `source` and `host`, each `"key":"value",`: the record's own, `[sourcetype, source, host]`, where it
/// names one, the destination's default where it does not.
fn push_filed(defaults: &HecDefaults, own: [Option<RowValue<'_>>; 3], out: &mut Vec<u8>) {
    let [sourcetype, source, host] = own.map(|value| value.and_then(named));
    for (key, value, default) in [
        ("sourcetype", sourcetype, &defaults.sourcetype),
        ("source", source, &defaults.source),
        ("host", host, &defaults.host),
    ] {
        if let Some(value) = value.as_deref().or(default.as_deref()) {
            push_field(out, key, value);
        }
    }
}

/// What `value` files an event under: its text, or a number spelled as [`text`] spells it. None for any other
/// value.
fn named(value: RowValue<'_>) -> Option<String> {
    match value.read() {
        Read::I64(n) | Read::Duration(n) => Some(n.to_string()),
        Read::F64(f) => f.is_finite().then(|| format!("{f:?}")),
        read => read.text().map(Cow::into_owned),
    }
}

/// `value` and each value inside it as indexed fields, each `"name":value,`: an object's members named
/// `name.key`, an array's items each named `name{}`.
fn push_indexed(value: RowValue<'_>, name: &mut String, fields: &mut Vec<u8>) {
    let at = name.len();
    match value.read() {
        Read::Object(members) => {
            for (key, member) in members {
                name.push('.');
                name.push_str(&key);
                push_indexed(member, name, fields);
                name.truncate(at);
            }
        }
        Read::Array(items) => {
            name.push_str("{}");
            for item in items {
                push_indexed(item, name, fields);
            }
            name.truncate(at);
        }
        Read::Null => {}
        _ => {
            let before = fields.len();
            push_json_string(fields, name);
            fields.push(b':');
            match value.write_json(fields) {
                true => fields.push(b','),
                false => fields.truncate(before),
            }
        }
    }
}

/// A string or a number as its text; anything else names nothing. What HEC files an event under is either. A number
/// is spelled as JSON's own reader spells it: a whole number as written, anything else as the f64 it reads as, and
/// one no f64 holds names nothing.
pub(crate) fn text(value: Next<'_>) -> Option<String> {
    match value {
        Next::Str(s) => Some(s.into_owned()),
        Next::Number(number) => {
            if let Ok(whole) = number.parse::<i64>() {
                return Some(whole.to_string());
            }
            if let Ok(whole) = number.parse::<u64>() {
                return Some(whole.to_string());
            }
            let f: f64 = number.parse().ok()?;
            f.is_finite().then(|| format!("{f:?}"))
        }
        _ => None,
    }
}

/// `_time` as HEC's `time`, `"time":seconds,`: a datetime and a number are Unix seconds, and text is read as a
/// datetime, the form a pipeline's datetime is written in. Anything else, or text that is no datetime, leaves the event
/// at the time Splunk receives it.
fn write_time(time: RowValue<'_>, out: &mut Vec<u8>) {
    let micros = match time.read() {
        Read::DateTime(micros) => Some(micros),
        Read::Str(s) => crate::ops::timeparse::parse_auto(&s),
        // A number is Unix seconds as it stands.
        Read::I64(_) | Read::F64(_) => {
            if let Some(seconds) = named(time) {
                out.extend_from_slice(br#""time":"#);
                out.extend_from_slice(seconds.as_bytes());
                out.push(b',');
            }
            return;
        }
        _ => None,
    };
    if let Some(micros) = micros {
        out.extend_from_slice(br#""time":"#);
        write_epoch_seconds(micros, out);
        out.push(b',');
    }
}

/// A number field of a HEC answer: `Some(None)` for `null`, `None` for anything else that is not one.
fn number<T: std::str::FromStr>(r: &mut Reader) -> Option<Option<T>> {
    match r.value().ok()? {
        Next::Number(n) => n.parse().ok().map(Some),
        Next::Null => Some(None),
        _ => None,
    }
}

/// Whether an answer to an ack poll says `id` is acknowledged: `{"acks":{"<id>":true}}`.
fn acked(body: &[u8], id: u64) -> bool {
    let id = id.to_string();
    let read = || -> Option<bool> {
        let mut r = Reader::new(body).ok()?;
        if r.value().ok()? != Next::Object {
            return None;
        }
        let mut acked = false;
        while let Some(key) = r.key().ok()? {
            if key != "acks" {
                r.skip().ok()?;
                continue;
            }
            acked = false;
            if r.value().ok()? != Next::Object {
                return None;
            }
            while let Some(asked) = r.key().ok()? {
                match asked == id {
                    true => acked = r.value().ok()? == Next::Bool(true),
                    false => r.skip().ok()?,
                }
            }
        }
        r.end().then_some(acked)
    };
    read() == Some(true)
}

/// One HEC answer's body, as far as it is read. Splunk answers JSON on every status it produces; a proxy in front of it
/// may not, and then there is no field to read.
#[derive(Default)]
struct HecAnswer {
    text: Option<String>,
    code: Option<i64>,
    invalid_event: Option<usize>,
    ack_id: Option<u64>,
}

impl HecAnswer {
    /// Nothing where the body is no JSON object, or a field is not of its type.
    fn read(body: &[u8]) -> HecAnswer {
        HecAnswer::fields(body).unwrap_or_default()
    }

    fn fields(body: &[u8]) -> Option<HecAnswer> {
        let mut r = Reader::new(body).ok()?;
        if r.value().ok()? != Next::Object {
            return None;
        }
        let mut answer = HecAnswer::default();
        while let Some(key) = r.key().ok()? {
            match &*key {
                "text" => {
                    answer.text = match r.value().ok()? {
                        Next::Str(text) => Some(text.into_owned()),
                        Next::Null => None,
                        _ => return None,
                    }
                }
                "code" => answer.code = number(&mut r)?,
                "invalid-event-number" => answer.invalid_event = number(&mut r)?,
                "ackId" => answer.ack_id = number(&mut r)?,
                _ => r.skip().ok()?,
            }
        }
        r.end().then_some(answer)
    }

    fn reason(&self, response: &Response) -> String {
        match (&self.text, self.code) {
            (Some(text), Some(code)) => format!("{text} (code {code})"),
            _ => response.describe(),
        }
    }
}

impl Protocol for Hec {
    type Item = Item;

    const COPIES: usize = 2;

    fn item_heap(&self, item: &Item) -> usize {
        let path = item
            .path
            .as_ref()
            .map_or(0, |p| crate::core::buffer::allocated(p.capacity()));
        crate::core::buffer::allocated(item.bytes.capacity()) + path
    }

    fn name(&self) -> &'static str {
        "splunk"
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn route<'a>(&'a self, item: &'a Item) -> &'a str {
        item.path.as_deref().unwrap_or(&self.path)
    }

    /// On the event endpoint, the envelope, which carries the row's index. On the raw endpoint, the line; the row's
    /// index picks the request it goes in.
    fn item(&self, row: Sent<'_>) -> Result<Item, String> {
        let path = self.own_path(row);
        // Transform wrote the envelope, all but the index, which goes first.
        let envelope = (self.endpoint == Endpoint::Event)
            .then(|| self.index_field(row))
            .flatten();
        let (Some(index), Some(members)) = (envelope, row.payload.strip_prefix(b"{")) else {
            let bytes = row.payload.to_vec();
            return Ok(Item { bytes, path });
        };
        let mut bytes = Vec::with_capacity(1 + index.len() + members.len());
        bytes.push(b'{');
        bytes.extend_from_slice(&index);
        bytes.extend_from_slice(members);
        Ok(Item { bytes, path })
    }

    /// What `item` holds, worked out without copying the payload.
    fn held(&self, row: Sent<'_>) -> usize {
        let len = match self.endpoint {
            // A row in a request of its own index holds that request's path too. The path is worked out from the row's
            // item, since this is the exception.
            Endpoint::Raw if self.own_path(row).is_some() => return super::http::held_by_item(self, row),
            Endpoint::Raw => row.payload.len(),
            Endpoint::Event => match (self.index_field(row), row.payload.first()) {
                (Some(index), Some(b'{')) => row.payload.len() + index.len(),
                _ => row.payload.len(),
            },
        };
        super::http::held_bytes::<Item>(len, 1, Self::COPIES)
    }

    /// The item and its newline.
    fn size(&self, item: &Item, _previous: Option<&Item>) -> usize {
        item.bytes.len() + 1
    }

    fn body(&self, items: &[Item]) -> Vec<u8> {
        let mut body = Vec::with_capacity(items.iter().map(|i| i.bytes.len() + 1).sum());
        for i in items {
            body.extend_from_slice(&i.bytes);
            body.push(b'\n');
        }
        body
    }

    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        let count = items.len();
        let answer = HecAnswer::read(&response.body);
        match (response.status, answer.invalid_event, answer.code) {
            // HEC reads a request in order and stops at the event it cannot take. The events before it may be queued,
            // but none is acknowledged, so they go again; those after it were never read. Neither is back-pressure.
            (400, Some(at), _) if at < count => Ok(Outcome {
                retryable: (0..count).filter(|&i| i != at).collect(),
                permanent: vec![(at, answer.reason(response))],
                ..Outcome::default()
            }),
            // A token with indexer acknowledgement on asks every request for a channel; receipt sends none.
            (400, _, Some(10)) if self.acknowledgement == Acknowledgement::Receipt => Err(IoError::rejected(format!(
                "HEC asked for a request channel, so this token has indexer acknowledgement on. Set \
                 acknowledgement to \"indexer\", or turn acknowledgement off for the token: {}",
                answer.reason(response)
            ))),
            // Data channel missing or invalid: this destination's own setup, fixed there.
            (400, _, Some(10 | 11)) => Err(IoError::rejected(format!(
                "HEC refused the request channel: {}",
                answer.reason(response)
            ))),
            // A refusal naming no event, or a request larger than the collector takes: split to find the events at fault.
            (400 | 413, _, _) => Ok(Outcome {
                split: Some(answer.reason(response)),
                ..Outcome::default()
            }),
            // Only HEC's own success lands a request. A 2xx from anything else in front of it -- a login page, a
            // proxy's placeholder, a misrouted path -- took nothing.
            (200..=299, _, Some(0)) => Ok(Outcome::default()),
            (200..=299, _, _) => Err(IoError::rejected(format!(
                "answered {} without HEC's success; is the URL the collector's?",
                response.describe()
            ))),
            (429 | 503, _, _) => Ok(Outcome {
                retryable: (0..count).collect(),
                throttled: true,
                ..Outcome::default()
            }),
            _ => Err(IoError::of_status(
                response.status,
                format!("HEC answered {}", answer.reason(response)),
            )),
        }
    }

    fn confirm(
        &self,
        response: &Response,
        transport: &mut dyn Transport,
        deadline: Instant,
        waited: &mut Duration,
    ) -> Result<bool, IoError> {
        if self.acknowledgement == Acknowledgement::Receipt {
            return Ok(false);
        }
        let Some(id) = HecAnswer::read(&response.body).ack_id else {
            return Err(IoError::rejected(
                "the answer has no ackId: this token has indexer acknowledgement off. Turn it on for the token, or \
                 set acknowledgement to \"receipt\" to count a receipt as delivered",
            ));
        };
        let body = format!(r#"{{"acks":[{id}]}}"#);
        let mut wait = FIRST_ACK_POLL;
        let mut busy = false;
        loop {
            let budget = deadline.saturating_duration_since(Instant::now());
            if budget.is_zero() {
                return Err(IoError::transient(format!(
                    "did not acknowledge ackId {id} in time; the request goes again"
                )));
            }
            let polled = transport.post(ACK_PATH, body.as_bytes(), budget)?;
            match polled.status {
                200 => {
                    if acked(&polled.body, id) {
                        return Ok(busy);
                    }
                }
                // Busy: ask again after the wait.
                429 | 503 => busy = true,
                _ => {
                    let why = HecAnswer::read(&polled.body).reason(&polled);
                    let why = format!("would not say whether ackId {id} is indexed: {why}");
                    return Err(IoError::of_status(polled.status, why));
                }
            }
            let nap = wait.min(deadline.saturating_duration_since(Instant::now()));
            std::thread::sleep(nap);
            // Throttled only once the endpoint has said busy: until then the wait is indexing, not the service
            // holding back.
            if busy {
                *waited += nap;
            }
            wait = (wait * 2).min(MAX_ACK_POLL);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_reads_its_fields_and_nothing_from_what_is_no_answer() {
        let answer = HecAnswer::read(br#"{"text":"Invalid data format","code":6,"invalid-event-number":2,"x":[1]}"#);
        assert_eq!(answer.text.as_deref(), Some("Invalid data format"));
        assert_eq!(
            (answer.code, answer.invalid_event, answer.ack_id),
            (Some(6), Some(2), None)
        );
        assert_eq!(HecAnswer::read(br#"{"ackId":7}"#).ack_id, Some(7));
        assert_eq!(
            HecAnswer::read(br#"{"text":5,"code":6}"#).code,
            None,
            "a field not of its type reads nothing"
        );
        assert_eq!(HecAnswer::read(b"<html>busy</html>").code, None);
    }

    #[test]
    fn an_ack_poll_reads_the_one_asked_after() {
        assert!(acked(br#"{"acks":{"6":false,"7":true}}"#, 7));
        assert!(!acked(br#"{"acks":{"7":false}}"#, 7));
        assert!(!acked(br#"{"acks":{"77":true}}"#, 7));
        assert!(!acked(b"not json", 7));
        assert!(!acked(br#"{"acks":[{"7":true}]}"#, 7));
        assert!(!acked(br#"{"acks":{"7":true}}x"#, 7));
    }

    /// `json` as transform writes it for a HEC destination filed by `defaults`, then as the destination sends it under
    /// `index`.
    fn sent(defaults: &HecDefaults, index: Option<&str>, json: &str) -> Vec<u8> {
        let payload = event(
            defaults,
            RowValue::Variant(crate::format::row_value::variant_of(json).get()),
        );
        hec(index).item(sent_as(&payload, None)).unwrap().bytes
    }

    fn sent_as<'a>(payload: &'a [u8], placement: Option<&'a str>) -> Sent<'a> {
        Sent {
            payload,
            placement,
            doc_id: None,
            record_of: None,
        }
    }

    fn hec(index: Option<&str>) -> Hec {
        Hec::new(&config(Endpoint::Event, index))
    }

    fn config(endpoint: Endpoint, index: Option<&str>) -> SplunkHecDestinationConfig {
        SplunkHecDestinationConfig {
            address: crate::io::settings::Address::new("http://collector:8088"),
            token: crate::io::settings::SecretRef::LeaderStored {
                name: "hec-token".to_string(),
                version: 1,
            },
            index: index.map(str::to_string),
            sourcetype: None,
            source: None,
            host: None,
            endpoint,
            payload: crate::plan::config::Payload::Record,
            acknowledgement: Acknowledgement::Receipt,
            gzip: None,
            in_flight: 1,
            max_request_bytes: 1 << 20,
        }
    }

    #[test]
    fn a_record_files_its_event_by_its_own_members_and_the_defaults_by_the_rest() {
        let defaults = HecDefaults {
            sourcetype: Some("st".into()),
            source: Some("src".into()),
            host: None,
        };
        let event = |json| String::from_utf8(sent(&defaults, Some("main"), json)).unwrap();
        assert_eq!(
            event(r#"{"_time":1.5,"host":7,"x":{"host":"no"},"_raw":"line"}"#),
            r#"{"index":"main","time":1.5,"sourcetype":"st","source":"src","host":"7","fields":{"x.host":"no"},"event":"line"}"#
        );
        assert_eq!(
            event(r#"{"_time":"2024-01-02T03:04:05.000006Z","a":[1,{"b":null,"c":true}],"_raw":"  "}"#),
            r#"{"index":"main","time":1704164645.000006,"sourcetype":"st","source":"src","fields":{"a{}":1,"a{}.c":true},"event":{}}"#,
            "a blank `_raw` sends `{{}}`, which Splunk keeps"
        );
        assert_eq!(
            event(r#"{"sourcetype":{"no":1},"_raw":{"k":"v"}}"#),
            r#"{"index":"main","sourcetype":"st","source":"src","event":{"k":"v"}}"#,
            "a member that names no text files by the default"
        );
    }

    #[test]
    fn text_is_its_event_as_a_json_string() {
        let defaults = HecDefaults::default();
        let payload = text_event(&defaults, b"a \"b\"\n\xff");
        assert_eq!(
            String::from_utf8(hec(None).item(sent_as(&payload, Some("own"))).unwrap().bytes).unwrap(),
            "{\"index\":\"own\",\"event\":\"a \\\"b\\\"\\n\u{fffd}\"}"
        );
        assert_eq!(
            hec(None).item(sent_as(&payload, None)).unwrap().bytes,
            payload,
            "no index leaves the token's own"
        );
    }

    /// What `held` says a row holds is what its item holds, on either endpoint, whatever index it names.
    #[test]
    fn a_row_holds_what_its_item_holds() {
        let record = crate::format::row_value::variant_of(r#"{"_raw":"x"}"#);
        let payload = event(&HecDefaults::default(), RowValue::Variant(record.get()));
        for endpoint in [Endpoint::Event, Endpoint::Raw] {
            for index in [None, Some("main"), Some("a\"b\\")] {
                let hec = Hec::new(&config(endpoint, index));
                for placement in [None, Some("main"), Some("other\n")] {
                    let row = sent_as(&payload, placement);
                    let measured = super::super::http::held_by_item(&hec, row);
                    assert_eq!(hec.held(row), measured, "{endpoint:?} {index:?} {placement:?}");
                }
            }
        }
    }

    /// On the raw endpoint the index is the request's: a row naming another index goes to that index's request, and
    /// one naming the destination's own, or none, to the destination's.
    #[test]
    fn the_raw_endpoint_sends_a_row_naming_another_index_in_a_request_for_it() {
        let mut c = config(Endpoint::Raw, Some("main"));
        c.sourcetype = Some("st 1".into());
        let raw = Hec::new(&c);
        let route = |placement| {
            let item = raw.item(sent_as(b"line", placement)).unwrap();
            assert_eq!(item.bytes, b"line");
            raw.route(&item).to_string()
        };
        let main = "/services/collector/raw?index=main&sourcetype=st%201";
        assert_eq!((route(None), route(Some("main"))), (main.to_string(), main.to_string()));
        assert_eq!(
            route(Some("a&b")),
            "/services/collector/raw?index=a%26b&sourcetype=st%201"
        );
        let token_default = Hec::new(&config(Endpoint::Raw, None));
        let item = token_default.item(sent_as(b"line", None)).unwrap();
        assert_eq!(token_default.route(&item), "/services/collector/raw?");
        let item = token_default.item(sent_as(b"line", Some("other"))).unwrap();
        assert_eq!(token_default.route(&item), "/services/collector/raw?index=other");
    }

    /// A record's event: `_raw` is the event, `_time` and the filing members file it, the defaults file what it names
    /// none of, and every other member is an indexed field, named by its path. The index, where there is one, goes
    /// first.
    #[test]
    fn a_record_is_written_as_its_event() {
        let defaults = HecDefaults {
            sourcetype: Some("st".into()),
            source: None,
            host: Some("h".into()),
        };
        let filed = r#""sourcetype":"st","host":"h","#;
        let cases: [(&str, String); 18] = [
            (r#"{}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (r#"{"_raw":"a"}"#, format!(r#"{{{filed}"event":"a"}}"#)),
            (
                r#"{"_raw":null,"x":1}"#,
                format!(r#"{{{filed}"fields":{{"x":1}},"event":{{}}}}"#),
            ),
            (r#"{"_raw":"","x":[]}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (r#"{"_raw":"  \n","x":{}}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (
                r#"{"_raw":["a",1],"y":"z"}"#,
                format!(r#"{{{filed}"fields":{{"y":"z"}},"event":["a",1]}}"#),
            ),
            (
                r#"{"_time":1700000000,"_raw":"a"}"#,
                format!(r#"{{"time":1700000000,{filed}"event":"a"}}"#),
            ),
            (
                r#"{"_time":1.25e3,"_raw":"a"}"#,
                format!(r#"{{"time":1250.0,{filed}"event":"a"}}"#),
            ),
            (
                r#"{"_time":-1.5,"_raw":"a"}"#,
                format!(r#"{{"time":-1.5,{filed}"event":"a"}}"#),
            ),
            (
                r#"{"_time":"2024-01-02T03:04:05Z"}"#,
                format!(r#"{{"time":1704164645.000000,{filed}"event":{{}}}}"#),
            ),
            (
                r#"{"_time":"2024-01-02 03:04:05.123"}"#,
                format!(r#"{{"time":1704164645.123000,{filed}"event":{{}}}}"#),
            ),
            (r#"{"_time":"no time"}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (r#"{"_time":true}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (
                r#"{"host":12.0,"source":"s","sourcetype":-3}"#,
                r#"{"sourcetype":"-3","source":"s","host":"12.0","event":{}}"#.to_string(),
            ),
            (r#"{"host":true,"source":null}"#, format!(r#"{{{filed}"event":{{}}}}"#)),
            (
                r#"{"a":{"b":{"c":[1,[2,3],{"d":"e"}]}},"f":"g\"h"}"#,
                format!(
                    r#"{{{filed}"fields":{{"a.b.c{{}}":1,"a.b.c{{}}{{}}":2,"a.b.c{{}}{{}}":3,"a.b.c{{}}.d":"e","f":"g\"h"}},"event":{{}}}}"#
                ),
            ),
            (
                r#"{"k.with.dots":1,"k{}":2,"\u00e9":"\u00e9"}"#,
                format!(r#"{{{filed}"fields":{{"k.with.dots":1,"k{{}}":2,"é":"é"}},"event":{{}}}}"#),
            ),
            (
                r#"{"m":-9223372036854775808,"f":0.1,"g":1e300}"#,
                format!(r#"{{{filed}"fields":{{"m":-9223372036854775808,"f":0.1,"g":1e+300}},"event":{{}}}}"#),
            ),
        ];
        for (json, event) in cases {
            assert_eq!(String::from_utf8(sent(&defaults, None, json)).unwrap(), event, "{json}");
            let indexed = format!(r#"{{"index":"i\"x",{}"#, &event[1..]);
            assert_eq!(
                String::from_utf8(sent(&defaults, Some("i\"x"), json)).unwrap(),
                indexed,
                "{json} under an index"
            );
        }
    }

    /// A `_raw` of no bytes is blank, as a blank text is: the event is `{}`, which Splunk keeps.
    #[test]
    fn an_empty_bytes_raw_is_a_blank_event() {
        use crate::core::variant::{EncodedBuf, begin_object, end, put_bytes, put_key};
        for (raw, event_json) in [(&b""[..], r#"{"event":{}}"#), (b"\xff", r#"{"event":"/w=="}"#)] {
            let mut record = Vec::new();
            let open = begin_object(&mut record);
            put_key(&mut record, "_raw");
            put_bytes(&mut record, raw);
            end(&mut record, open, 1);
            let record = EncodedBuf::check(record);
            let written = event(&HecDefaults::default(), RowValue::Variant(record.get()));
            assert_eq!(String::from_utf8(written).unwrap(), event_json, "{raw:?}");
        }
    }

    /// A datetime `_time` is its Unix seconds, to the microsecond.
    #[test]
    fn a_datetime_is_its_unix_seconds() {
        use crate::core::column::Scalar;
        for (micros, time) in [
            (0, r#""time":0.000000,"#),
            (1, r#""time":0.000001,"#),
            (1_704_164_645_000_006, r#""time":1704164645.000006,"#),
            (-1_500_000, r#""time":-1.500000,"#),
            (253_402_300_799_999_999, r#""time":253402300799.999999,"#),
        ] {
            let mut written = Vec::new();
            write_time(RowValue::Scalar(&Scalar::DateTime(micros)), &mut written);
            assert_eq!(String::from_utf8(written).unwrap(), time, "{micros}");
        }
    }
}
