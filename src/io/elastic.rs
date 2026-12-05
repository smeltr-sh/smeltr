//! Elasticsearch as a protocol over the HTTP destination core: documents shipped through the Bulk API.
//!
//! The Bulk API returns `200` on partial failure, with the failures per item in the body. A retryable item (`429`,
//! `es_rejected_execution_exception`, a circuit breaker) is re-sent alone; a permanent one (a mapping conflict, a
//! malformed document) is a rejection.

use super::elastic_nodes::{Nodes, Sniffing};
use super::http::{self, HttpTransport, Outcome, Protocol, Response, Sent, Transport, Unwritten, push_json_string};
use super::{Destination, IoError};

use crate::format::json_scan::{Malformed, Next, Reader};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{BulkAction, DestinationConfig, ElasticDestinationConfig};
use crate::metrics::MetricsHandle;

/// One document waiting to be indexed, kept until the cluster confirms it. The bulk body is rebuilt from these on every
/// attempt, because a retry must contain only the documents that failed.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingDoc {
    pub index: String,
    /// The document's `_id`. `None` lets Elasticsearch generate one.
    pub id: Option<String>,
    pub body: Vec<u8>,
}

/// Builds the NDJSON body for `docs`: an action line and a document line each, newline-terminated.
///
/// Every `body` here holds no newline of its own: `Elastic::item` refuses one that does, since a line ending early
/// would pair every action after it with the wrong document.
///
/// Under `Create` a re-send of an id already present comes back as a `version_conflict_engine_exception`, which
/// `classify_response` counts as success.
pub fn bulk_body(docs: &[PendingDoc], action: BulkAction) -> Vec<u8> {
    let action: &[u8] = match action {
        BulkAction::Create => br#"{"create":{"_index":"#,
        BulkAction::Index => br#"{"index":{"_index":"#,
    };
    // Sized once, not grown by doubling, which at each step holds the old buffer and one twice its size. The size is
    // exact unless an index or id needs escaping.
    let id = br#","_id":"#.len() + 2;
    let mut out = Vec::with_capacity(docs.iter().map(|d| line(action, d, id) + d.body.len() + 1).sum());
    for d in docs {
        out.extend_from_slice(action);
        push_json_string(&mut out, &d.index);
        if let Some(id) = &d.id {
            out.extend_from_slice(br#","_id":"#);
            push_json_string(&mut out, id);
        }
        out.extend_from_slice(b"}}\n");
        out.extend_from_slice(&d.body);
        out.push(b'\n');
    }
    out
}

/// The length of `d`'s action line, its newline included, when its index and id need no escaping. `id` is the bytes an
/// id adds around its own.
fn line(action: &[u8], d: &PendingDoc, id: usize) -> usize {
    action.len() + d.index.len() + 2 + d.id.as_ref().map_or(0, |i| id + i.len()) + 3
}

/// Reads one bulk response body and says what to do with each document. An item that cannot be found or parsed is
/// permanent rather than assumed fine.
pub fn classify_response(body: &[u8], count: usize, action: BulkAction) -> Result<Outcome, IoError> {
    classify(body, count, action).map(|(outcome, _)| outcome)
}

/// [`classify_response`]'s outcome, and how many documents a data stream's failure store took: each answered as
/// written, though not to the index it was sent to.
fn classify(body: &[u8], count: usize, action: BulkAction) -> Result<(Outcome, usize), IoError> {
    let Bulk { errors, items } = bulk(body).map_err(|_| {
        IoError::transient(format!(
            "bulk response was not JSON: {}",
            String::from_utf8_lossy(&body[..body.len().min(200)])
        ))
    })?;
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
#[derive(Clone, Debug)]
pub struct Elastic {
    default_index: String,
    /// `Create` by default.
    action: BulkAction,
    /// Counts the documents a failure store took, where the destination reports on itself.
    unwritten: Option<Unwritten>,
}

impl Elastic {
    pub fn new(default_index: impl Into<String>) -> Self {
        Elastic {
            default_index: default_index.into(),
            action: BulkAction::default(),
            unwritten: None,
        }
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
    type Item = PendingDoc;

    const COPIES: usize = 2;

    fn item_heap(&self, doc: &PendingDoc) -> usize {
        let id = doc
            .id
            .as_ref()
            .map_or(0, |id| crate::core::buffer::allocated(id.capacity()));
        crate::core::buffer::allocated(doc.index.capacity()) + id + crate::core::buffer::allocated(doc.body.capacity())
    }

    fn name(&self) -> &'static str {
        "elasticsearch"
    }

    /// Only what `classify_response` reads. The full answer lists every item at length, and one past ureq's read limit
    /// would fail the request after the cluster had indexed it.
    fn path(&self) -> &str {
        "/_bulk?filter_path=errors,items.*.status,items.*.error.type,items.*.error.reason,items.*.failure_store"
    }

    /// The placement is the index name. The document is the record as transform's JSON writer wrote it, which
    /// escapes every line break, so it is one line of the newline-delimited bulk body.
    fn item(&self, row: Sent<'_>) -> Result<PendingDoc, String> {
        Ok(PendingDoc {
            index: row.placement.unwrap_or(&self.default_index).to_string(),
            // A null id leaves Elasticsearch to generate one.
            id: row.doc_id.map(str::to_string),
            body: row.payload.to_vec(),
        })
    }

    fn held(&self, row: Sent<'_>) -> usize {
        let index = row.placement.unwrap_or(&self.default_index).len();
        let id = row.doc_id.map_or(0, |id| crate::core::buffer::allocated(id.len()));
        let body = row.payload.len();
        2 * std::mem::size_of::<PendingDoc>()
            + crate::core::buffer::allocated(index)
            + id
            + crate::core::buffer::allocated(body)
            + Self::COPIES * body
    }

    fn size(&self, doc: &PendingDoc, _previous: Option<&PendingDoc>) -> usize {
        doc.body.len()
    }

    fn body(&self, docs: &[PendingDoc]) -> Vec<u8> {
        bulk_body(docs, self.action)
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
/// its scheme (`ApiKey <base64>`, `Basic <base64>`), and `ApiKey <credential>` when it is the bare key Elasticsearch
/// hands out.
fn authorization(credential: String) -> String {
    if credential.contains(' ') {
        credential
    } else {
        format!("ApiKey {credential}")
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
        .with_unwritten(Unwritten::new(metrics.clone(), d.id, name));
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
        http::HttpDestinationBuilder::new(protocol)
            .with_subject(&d.name)
            .with_metrics(metrics, d.id)
            .with_max_request_bytes(c.max_bulk_bytes)
            .with_stall_after(d.stall_after)
            .with_senders_from(make, c.in_flight, account),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bare_key_is_sent_as_an_api_key_and_a_named_scheme_as_it_is() {
        assert_eq!(
            authorization("VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw==".into()),
            "ApiKey VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeWFrdzl0dk5udw=="
        );
        assert_eq!(authorization("ApiKey abc".into()), "ApiKey abc");
        assert_eq!(authorization("Basic dXNlcjpwYXNz".into()), "Basic dXNlcjpwYXNz");
    }

    /// What `held` says a row holds is what its item holds, wherever it is filed.
    #[test]
    fn a_row_holds_what_its_item_holds() {
        let elastic = Elastic::new("logs");
        for placement in [None, Some("other-index")] {
            for doc_id in [None, Some("id-1")] {
                let row = Sent {
                    payload: br#"{"a":1}"#,
                    placement,
                    doc_id,
                };
                let measured = http::held_by_item(&elastic, row);
                assert_eq!(elastic.held(row), measured, "{placement:?} {doc_id:?}");
            }
        }
    }
}
