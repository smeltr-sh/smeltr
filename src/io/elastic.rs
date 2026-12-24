//! Elasticsearch as a protocol over the HTTP destination core: documents shipped through the Bulk API.
//!
//! The Bulk API returns `200` on partial failure, with the failures per item in the body. A retryable item (`429`,
//! `es_rejected_execution_exception`, a circuit breaker) is re-sent alone; a permanent one (a mapping conflict, a
//! malformed document) is a rejection.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ureq::http::{Method, Request};

use super::elastic_nodes::{CONNECT_WITHIN, Nodes, Sniffing};
use super::elastic_templates::Templates;
use super::http::{self, HttpTransport, Outcome, Protocol, Response, Sent, Transport, Unwritten, push_json_string};
use super::{Destination, IoError, RecordOf};

use crate::format::bytes_text::BytesForm;
use crate::format::json::json_string_len;
use crate::format::json_scan::{Malformed, Next, Reader};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{BulkAction, DestinationConfig, ElasticDestinationConfig};
use crate::metrics::MetricsHandle;

/// What one document adds to a bulk body: its action line and the document, each ending in a newline. Kept as the
/// document's item until the cluster confirms it, so a retry joins the items that failed.
///
/// `document` holds no newline: it is the record as transform's JSON writer wrote it, which escapes every line break.
///
/// Under `Create` a re-send of an id already present comes back as a `version_conflict_engine_exception`, which
/// `classify_response` counts as success.
pub fn bulk_item(action: BulkAction, index: &str, id: Option<&str>, document: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(action_len(action, index, id) + document.len() + 1);
    out.extend_from_slice(opening(action));
    push_json_string(&mut out, index);
    if let Some(id) = id {
        out.extend_from_slice(ID_KEY);
        push_json_string(&mut out, id);
    }
    out.extend_from_slice(b"}}\n");
    out.extend_from_slice(document);
    out.push(b'\n');
    out
}

/// One document of a bulk request, kept until the cluster confirms it.
#[derive(Clone, Debug)]
pub struct Document {
    /// What it adds to a body, as [`bulk_item`] writes it.
    bulk: Vec<u8>,
    /// The index it goes to, where the destination readies it first.
    readied: Option<Box<str>>,
    /// Whose record type its record has, which says what its fields map to.
    record_of: Option<RecordOf>,
}

const ID_KEY: &[u8] = br#","_id":"#;

fn opening(action: BulkAction) -> &'static [u8] {
    match action {
        BulkAction::Create => br#"{"create":{"_index":"#,
        BulkAction::Index => br#"{"index":{"_index":"#,
    }
}

/// The length of the action line [`bulk_item`] writes, its newline included.
fn action_len(action: BulkAction, index: &str, id: Option<&str>) -> usize {
    opening(action).len() + json_string_len(index) + id.map_or(0, |id| ID_KEY.len() + json_string_len(id)) + 3
}

/// Reads one bulk response body and says what to do with each document. An item that cannot be found or parsed is
/// permanent rather than assumed fine.
pub fn classify_response(body: &[u8], count: usize, action: BulkAction) -> Result<Outcome, IoError> {
    classify(body, count, action).map(|(outcome, _)| outcome)
}

/// [`classify_response`]'s outcome, and how many documents a data stream's failure store took: each answered as
/// written, though not to the index it was sent to.
fn classify(body: &[u8], count: usize, action: BulkAction) -> Result<(Outcome, usize), IoError> {
    let Bulk { errors, items } = bulk(body)
        .map_err(|_| IoError::transient(format!("bulk response was not JSON: {}", crate::io::http::said(body))))?;
    let failure_stored = items.iter().flatten().flatten().filter(|a| a.failure_stored).count();

    if errors == Some(false) {
        return Ok((Outcome::default(), failure_stored));
    }

    let items = items.ok_or_else(|| IoError::transient("bulk response has no `items` array"))?;
    if items.len() != count {
        return Err(IoError::transient(format!(
            "bulk response answered {} of {count} documents",
            items.len()
        )));
    }

    let mut out = Outcome::default();
    for (i, item) in items.iter().enumerate() {
        let Some(answered) = item else {
            out.permanent.push((i, "unreadable bulk item".into()));
            continue;
        };
        let (status, error_type) = (answered.status, answered.error_type.as_deref());
        let reason = answered.reason.as_deref().unwrap_or("no reason given");

        match (status, error_type) {
            (200..=299, _) => {}
            // Under `Create` a conflict means the document is already there, as when an at-least-once re-send arrives
            // twice: the outcome the action exists to produce. Under `Index` nothing smeltr sent can conflict, so a 409
            // means something else is versioning the document.
            (409, Some("version_conflict_engine_exception")) if action == BulkAction::Create => {}
            (429 | 500..=599, _) => out.retryable.push(i),
            (_, Some(t))
                if t == "es_rejected_execution_exception"
                    || t == "circuit_breaking_exception"
                    || t == "cluster_block_exception" =>
            {
                out.retryable.push(i)
            }
            (_, Some(t)) => out.permanent.push((i, format!("{t}: {reason}"))),
            (s, None) => out.permanent.push((i, format!("status {s}: {reason}"))),
        }
    }
    // Every retryable item is the cluster saying it is busy.
    out.throttled = !out.retryable.is_empty();
    Ok((out, failure_stored))
}

/// What a bulk answer says of one document.
#[derive(Default)]
struct Answered {
    /// 0 where the answer gives none.
    status: u64,
    error_type: Option<String>,
    reason: Option<String>,
    /// A data stream's failure store took the document.
    failure_stored: bool,
}

/// What a bulk answer says of the whole request.
struct Bulk {
    /// Its `errors`, where it is true or false.
    errors: Option<bool>,
    /// Its `items`, where it is a list: each item's answer, or `None` for one that is no object holding one.
    items: Option<Vec<Option<Answered>>>,
}

/// Reads a bulk answer.
fn bulk(body: &[u8]) -> Result<Bulk, Malformed> {
    let mut r = Reader::new(body)?;
    let top = r.value()?;
    if top != Next::Object {
        return Err(Malformed);
    }
    let (mut errors, mut items) = (None, None);
    while let Some(key) = r.key()? {
        match &*key {
            "errors" => {
                let next = r.value()?;
                errors = match next {
                    Next::Bool(b) => Some(b),
                    _ => None,
                };
                close(&mut r, &next)?;
            }
            "items" => {
                let next = r.value()?;
                items = None;
                if next != Next::Array {
                    close(&mut r, &next)?;
                    continue;
                }
                let mut answers = Vec::new();
                while r.item()? {
                    answers.push(item(&mut r)?);
                }
                items = Some(answers);
            }
            _ => r.skip()?,
        }
    }
    match r.end() {
        true => Ok(Bulk { errors, items }),
        false => Err(Malformed),
    }
}

/// One bulk item, `{"<action>": {...}}`: the answer of its first action, whatever the action is named.
fn item(r: &mut Reader) -> Result<Option<Answered>, Malformed> {
    let next = r.value()?;
    if next != Next::Object {
        close(r, &next)?;
        return Ok(None);
    }
    if r.key()?.is_none() {
        return Ok(None);
    }
    let answered = answer(r)?;
    while r.key()?.is_some() {
        r.skip()?;
    }
    Ok(Some(answered))
}

/// One action's answer. One that is no object answers nothing, as an answer of no status does.
fn answer(r: &mut Reader) -> Result<Answered, Malformed> {
    let mut answered = Answered::default();
    let next = r.value()?;
    if next != Next::Object {
        close(r, &next)?;
        return Ok(answered);
    }
    while let Some(key) = r.key()? {
        let next = r.value()?;
        match (&*key, &next) {
            ("status", Next::Number(n)) => answered.status = n.parse().unwrap_or(0),
            ("failure_store", Next::Str(s)) => answered.failure_stored = s == "used",
            ("error", Next::Object) => {
                while let Some(key) = r.key()? {
                    let next = r.value()?;
                    match (&*key, next) {
                        ("type", Next::Str(t)) => answered.error_type = Some(t.into_owned()),
                        ("reason", Next::Str(t)) => answered.reason = Some(t.into_owned()),
                        (_, next) => close(r, &next)?,
                    }
                }
                continue;
            }
            _ => {}
        }
        close(r, &next)?;
    }
    Ok(answered)
}

/// The rest of the container `next` opened, skipped.
fn close(r: &mut Reader, next: &Next) -> Result<(), Malformed> {
    match next {
        Next::Object => {
            while r.key()?.is_some() {
                r.skip()?;
            }
        }
        Next::Array => {
            while r.item()? {
                r.skip()?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The Bulk API's request and answer. `default_index` takes a row with no `__destination.index`.
#[derive(Clone)]
pub struct Elastic {
    default_index: String,
    /// `Create` by default.
    action: BulkAction,
    /// Counts the documents a failure store took, where the destination reports on itself.
    unwritten: Option<Unwritten>,
    /// Creates the data streams the documents go to, where the destination does. Shared by every sender.
    templates: Option<Arc<Templates>>,
}

impl Elastic {
    pub fn new(default_index: impl Into<String>) -> Self {
        Elastic {
            default_index: default_index.into(),
            action: BulkAction::default(),
            unwritten: None,
            templates: None,
        }
    }

    pub(crate) fn with_templates(mut self, templates: Option<Arc<Templates>>) -> Self {
        self.templates = templates;
        self
    }

    pub fn with_unwritten(mut self, unwritten: Unwritten) -> Self {
        self.unwritten = Some(unwritten);
        self
    }

    pub fn with_action(mut self, action: BulkAction) -> Self {
        self.action = action;
        self
    }
}

impl Protocol for Elastic {
    type Item = Document;

    const COPIES: usize = 2;

    fn item_heap(&self, item: &Document) -> usize {
        let index = item
            .readied
            .as_ref()
            .map_or(0, |index| crate::core::buffer::allocated(index.len()));
        crate::core::buffer::allocated(item.bulk.capacity()) + index
    }

    fn name(&self) -> &'static str {
        "elasticsearch"
    }

    /// Only what `classify_response` reads. The full answer lists every item at length, and one past ureq's read limit
    /// would fail the request after the cluster had indexed it.
    fn path(&self) -> &str {
        "/_bulk?filter_path=errors,items.*.status,items.*.error.type,items.*.error.reason,items.*.failure_store"
    }

    /// The placement is the index name.
    fn item(&self, row: Sent<'_>) -> Result<Document, String> {
        let index = row.placement.unwrap_or(&self.default_index);
        // A null id leaves Elasticsearch to generate one.
        Ok(Document {
            bulk: bulk_item(self.action, index, row.doc_id, row.payload),
            readied: self.templates.is_some().then(|| index.into()),
            record_of: row.record_of,
        })
    }

    /// What the item for `row` holds, worked out without copying the document.
    fn held(&self, row: Sent<'_>) -> usize {
        let index = row.placement.unwrap_or(&self.default_index);
        let len = action_len(self.action, index, row.doc_id) + row.payload.len() + 1;
        let readied = match self.templates {
            Some(_) => crate::core::buffer::allocated(index.len()),
            None => 0,
        };
        http::held_bytes::<Document>(len, 0, Self::COPIES) + readied
    }

    fn size(&self, item: &Document, _previous: Option<&Document>) -> usize {
        item.bulk.len()
    }

    fn body(&self, items: &[Document]) -> Vec<u8> {
        let mut body = Vec::with_capacity(items.iter().map(|item| item.bulk.len()).sum());
        for item in items {
            body.extend_from_slice(&item.bulk);
        }
        body
    }

    /// Creates each data stream `items` go to that is missing, and adds the fields it lacks. The documents for one that
    /// cannot be created are refused: Elasticsearch would create it from the first of them, guessing each field's type.
    fn prepare(&self, items: &[Document], deadline: Instant) -> Result<Vec<(usize, IoError)>, IoError> {
        let Some(templates) = &self.templates else {
            return Ok(Vec::new());
        };
        let mut told: HashMap<(&str, Option<RecordOf>), Result<(), IoError>> = HashMap::new();
        let mut refused = Vec::new();
        for (i, item) in items.iter().enumerate() {
            let Some(index) = item.readied.as_deref() else { continue };
            let answer = match told.entry((index, item.record_of)) {
                Entry::Occupied(told) => told.into_mut(),
                Entry::Vacant(new) => new.insert(match templates.ready(index, item.record_of, deadline) {
                    Err(e) if !e.is_rejection() => return Err(e),
                    answered => answered,
                }),
            };
            if let Err(why) = answer {
                refused.push((i, why.clone()));
            }
        }
        Ok(refused)
    }

    /// Per-document failures live inside a 200 body. A 400 (a request the cluster could not read) or a 413 (one larger
    /// than it accepts) refuses the request whole, so it is split to find the documents at fault. Any other status
    /// fails the request, to be sent again: the cluster is busy or down, or the credential is wrong.
    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        let count = items.len();
        match response.status {
            200..300 => {
                let (outcome, failure_stored) = classify(&response.body, count, self.action)?;
                if let Some(unwritten) = self.unwritten.as_ref().filter(|_| failure_stored > 0) {
                    unwritten.note("document", failure_stored as u64, || {
                        format!("{failure_stored} document(s) went to their data stream's failure store")
                    });
                }
                Ok(outcome)
            }
            400 | 413 => Ok(Outcome {
                split: Some(response.describe()),
                ..Outcome::default()
            }),
            // The cluster is busy as a whole: every document goes again after a wait, as a busy item does.
            429 | 503 => Ok(Outcome {
                retryable: (0..count).collect(),
                throttled: true,
                ..Outcome::default()
            }),
            _ => Err(response.failure("the cluster")),
        }
    }
}

/// The `Authorization` header value the destination's credential stands for: the credential as it is when it names
/// its scheme (`ApiKey <base64>`, `Basic <base64>`), and `ApiKey <credential>` when it is the encoded key Elasticsearch
/// hands out. A credential holding a colon is the key's `id:api_key` pair, which is encoded first: an encoded key never
/// holds a colon.
fn authorization(credential: String) -> String {
    if credential.contains(' ') {
        credential
    } else if credential.contains(':') {
        format!("ApiKey {}", BytesForm::Base64.text(credential.as_bytes()))
    } else {
        format!("ApiKey {credential}")
    }
}

/// Calls to the cluster's own API, each on a connection of the shared agent.
pub(crate) struct Client {
    agent: ureq::Agent,
    /// A complete `Authorization` header value.
    auth: Option<String>,
}

impl Client {
    pub(crate) fn new(auth: Option<String>, config: &ureq::config::Config) -> Client {
        Client {
            agent: http::agent(config.clone()),
            auth,
        }
    }

    /// The answer to `method` of `url`, whatever its status, within `budget`.
    pub(crate) fn call(
        &self,
        method: Method,
        url: &str,
        body: Option<String>,
        budget: Duration,
    ) -> Result<Response, IoError> {
        let mut request = Request::builder().method(method).uri(url);
        if let Some(auth) = &self.auth {
            request = request.header("Authorization", auth);
        }
        if body.is_some() {
            request = request.header("Content-Type", "application/json");
        }
        let request = request
            .body(body.unwrap_or_default())
            .map_err(|e| IoError::rejected(format!("{url} is no address: {e}")))?;
        let request = (self.agent.configure_request(request))
            .timeout_global(Some(budget))
            .timeout_connect(Some(CONNECT_WITHIN))
            // The credential goes with the request, and must not follow a redirect to another host.
            .max_redirects(0)
            .http_status_as_error(false)
            .build();
        let answer = (self.agent.run(request)).map_err(|e| IoError::transient(format!("request failed: {e}")))?;
        http::answered(answer)
    }
}

/// A transport to the cluster at `url`, e.g. `https://es.internal:9200`. `auth` is a complete `Authorization` header
/// value (`authorization`), or `None` for a cluster with security disabled.
pub fn transport(url: &str, auth: Option<String>, config: &ureq::config::Config) -> HttpTransport {
    let headers = auth.map(|a| ("Authorization".to_string(), a)).into_iter().collect();
    // The Bulk API rejects `application/json`.
    HttpTransport::new(url, "application/x-ndjson", headers, config)
}

/// Opens destination `d` with its kind's settings `c`; it names itself `d` in its log lines and counts into `metrics`
/// as `d`.
pub(crate) fn open(
    c: &ElasticDestinationConfig,
    d: &DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: MetricsHandle,
    secrets: &HeldSecrets,
) -> Result<Box<dyn Destination>, IoError> {
    let name = d.name.as_str();
    // A credential this worker cannot obtain is an error, never a silent unauthenticated connection.
    let auth = match (&c.auth, &c.basic) {
        (Some(reference), _) => Some(authorization(http::credential(
            "elasticsearch destination",
            "auth",
            reference,
            secrets,
        )?)),
        (None, Some((user, password))) => Some(http::basic(
            "elasticsearch destination",
            "password",
            user,
            password,
            secrets,
        )?),
        (None, None) => None,
    };
    // What this destination presents and trusts, resolved once: every transport below shares it, so an
    // certificate is parsed once rather than once per sender.
    let config = http::agent_config(d.tls.as_ref(), secrets)?;
    let protocol = Elastic::new(c.default_index.clone())
        .with_action(c.action)
        .with_unwritten(Unwritten::new(metrics.clone(), d.id, name))
        .with_templates(
            (c.creates.as_ref())
                .map(|creates| Arc::new(Templates::new(c, creates, Client::new(auth.clone(), &config), name))),
        );
    let (url, gzip, made_auth, made_config) = (c.address.url.clone(), c.gzip, auth.clone(), config.clone());
    let make = move || transport(&url, made_auth.clone(), &made_config).compressing(gzip);
    Ok(match &c.sniff {
        Some(sniff) => {
            let nodes = Nodes::new(&c.address.url, sniff, auth.clone(), &config, name.to_string());
            let sniffing = move || Sniffing::new(nodes.clone(), make());
            sending(sniffing, protocol, c, d, account, metrics)
        }
        None => sending(make, protocol, c, d, account, metrics),
    })
}

/// The destination speaking `protocol` over the transports `make` makes, each with its own connection: one for the
/// requests it posts on its own thread, and one for each sender, up to `io::settings::MAX_SENDERS`. Delivery starts
/// with `in_flight` senders; every other sender is made only when delivery earns it, so an unearned sender holds nothing.
fn sending<T: Transport + 'static>(
    make: impl FnMut() -> T + Send + 'static,
    protocol: Elastic,
    c: &ElasticDestinationConfig,
    d: &DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: MetricsHandle,
) -> Box<dyn Destination> {
    Box::new(
        http::HttpDestinationBuilder::for_destination(protocol, d, metrics)
            .with_max_request_bytes(c.max_bulk_bytes)
            .with_senders_from(make, c.in_flight, account),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::settings::{Address, DataStreams};

    #[test]
    fn a_bare_key_or_its_id_and_key_is_sent_as_an_api_key_and_a_named_scheme_as_it_is() {
        assert_eq!(
            authorization("VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw==".into()),
            "ApiKey VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw=="
        );
        assert_eq!(
            authorization("VuaCfGcBCdbkQm-e5aOx:ui2lp2axTNmsyakw9tvNnw".into()),
            "ApiKey VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw==",
            "an `id:api_key` pair is sent as its encoded key"
        );
        assert_eq!(authorization("ApiKey abc".into()), "ApiKey abc");
        assert_eq!(authorization("Basic dXNlcjpwYXNz".into()), "Basic dXNlcjpwYXNz");
    }

    /// What `held` says a row holds is what its item holds, under either action, with or without a placement, and with
    /// an index or id that needs escaping.
    #[test]
    fn a_row_holds_what_its_item_holds() {
        let plain = |action| Elastic::new("logs").with_action(action);
        let creates = DataStreams {
            component_templates: Vec::new(),
            template_priority: DataStreams::DEFAULT_PRIORITY,
            mappings: Default::default(),
        };
        let config = ElasticDestinationConfig {
            address: Address::new("http://127.0.0.1:9"),
            sniff: None,
            default_index: "logs".into(),
            auth: None,
            basic: None,
            action: BulkAction::Create,
            gzip: None,
            id_field: None,
            in_flight: 1,
            max_bulk_bytes: 1024,
            creates: None,
        };
        let client = Client::new(None, &http::agent_config(None, &Default::default()).unwrap());
        let templates = Templates::new(&config, &creates, client, "logs");
        let creating = plain(BulkAction::Create).with_templates(Some(Arc::new(templates)));
        for elastic in [plain(BulkAction::Create), plain(BulkAction::Index), creating] {
            let creates = elastic.templates.is_some();
            for placement in [None, Some("other-index"), Some("we\"ird\\")] {
                for doc_id in [None, Some("id-1"), Some("a\u{1}b\tc")] {
                    let row = Sent {
                        payload: br#"{"a":1}"#,
                        placement,
                        doc_id,
                        record_of: None,
                    };
                    let measured = http::held_by_item(&elastic, row);
                    assert_eq!(elastic.held(row), measured, "{creates} {placement:?} {doc_id:?}");
                }
            }
        }
    }
}
