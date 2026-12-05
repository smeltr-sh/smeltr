//! The HTTP destination, as a [`Protocol`] over the HTTP core (`io::http`): each batch POSTed to one URL, its rows as
//! lines, as a JSON array, or one row per request, framed as the file destination frames them (`io::lines`). Bytes go
//! as they are one per request, and as base64 in a batch. Any 2xx delivers every row the request carried.
//!
//! What an answer means is fixed rather than configured, since nearly every intake means the same by it:
//!
//! | status | meaning |
//! |---|---|
//! | 2xx | landed |
//! | 408, 429, 500, 502, 503, 504 | retried, backing off |
//! | 400, 413, 422 | split until the row at fault is alone, which is refused |
//! | anything else | the destination stalls, naming the status |

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::http::{
    HttpDestination, HttpDestinationBuilder, HttpTransport, Outcome, Protocol, Response, push_json_string,
};
use super::lines::{Joiner, one_line};
use super::{IoError, OwnedRecord, Payload};
use crate::format::bytes_text::BytesForm;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    DestinationConfig, HttpDestinationConfig, LogAnalyticsDestinationConfig, Newlines, RequestBody,
};

/// One row as its request carries it.
#[derive(Clone, Debug)]
pub struct Item {
    /// Under [`RequestBody::Single`] each row's own, so no two share a request; otherwise 0.
    part: usize,
    bytes: Vec<u8>,
}

/// The request and the answer.
#[derive(Clone, Debug)]
pub struct Post {
    /// How rows make a request's body.
    shape: RequestBody,
    /// What is done with a text row holding a line break under [`RequestBody::Lines`]: it is escaped or refused.
    newlines: Newlines,
    /// The URL's trailing slashes, which the transport trims off its base address and this puts back.
    path: String,
    /// Where the next row's part is taken from under [`RequestBody::Single`]. Shared by every clone, though only the
    /// egress thread makes items.
    next_part: Arc<AtomicUsize>,
    /// Names the service in errors and refusals.
    name: &'static str,
}

impl Post {
    pub fn new(config: &HttpDestinationConfig) -> Post {
        let url = config.address.url.as_str();
        Post {
            name: "http",
            shape: config.body,
            newlines: config.newlines,
            path: url[url.trim_end_matches('/').len()..].to_string(),
            next_part: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Names the service `name` in errors and refusals, for a destination of its own built on this one.
    fn named(mut self, name: &'static str) -> Post {
        self.name = name;
        self
    }
}

/// Opens destination `d` with its kind's settings `c`; it names itself `d` in its log lines and counts into `metrics`
/// as `d`.
pub(crate) fn open(
    c: &HttpDestinationConfig,
    d: &DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let credentials = super::http::credential_headers("http destination", &c.credentials, secrets)?;
    let config = super::http::agent_config(d.tls.as_ref(), secrets)?;
    let made = c.clone();
    let make = move || transport(&made, &credentials, &config);
    Ok(Box::new(destination(c, d, make, "http", account, metrics)))
}

/// [`open`] for Log Analytics: the same posts, each with an Entra access token.
pub(crate) fn open_log_analytics(
    c: &LogAnalyticsDestinationConfig,
    d: &DestinationConfig,
    account: &std::sync::Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
    secrets: &HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let what = "Log Analytics destination";
    let resource = super::entra::monitor_resource(&c.http.address.url);
    let sign_in: super::http::SharedSignIn = Arc::new(crate::sync::Mutex::new(Box::new(super::entra::Entra::new(
        &c.sign_in, resource, secrets, what,
    )?)));
    let config = super::http::agent_config(d.tls.as_ref(), secrets)?;
    let made = c.http.clone();
    let make = move || transport(&made, &[], &config).signed_in(sign_in.clone());
    let posts = destination(&c.http, d, make, "logAnalytics", account, metrics);
    Ok(Box::new(posts))
}

/// Destination `d` posting to `config`'s URL: as `name` in what it says of itself and as `d` in its log lines, over
/// the transports `make` makes ([`transport`], signed in where the service asks), counting into `metrics` as `d`.
fn destination(
    config: &HttpDestinationConfig,
    d: &DestinationConfig,
    make: impl FnMut() -> HttpTransport + Send + 'static,
    name: &'static str,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
) -> HttpDestination<Post, HttpTransport> {
    destination_of(Post::new(config).named(name), config, d, make, account, metrics)
}

/// Destination `d` speaking `protocol` to `config`'s URL, as [`destination`] makes one.
pub(crate) fn destination_of<P: Protocol>(
    protocol: P,
    config: &HttpDestinationConfig,
    d: &DestinationConfig,
    make: impl FnMut() -> HttpTransport + Send + 'static,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    metrics: crate::metrics::MetricsHandle,
) -> HttpDestination<P, HttpTransport> {
    HttpDestinationBuilder::new(protocol)
        .with_subject(&d.name)
        .with_metrics(metrics, d.id)
        .with_max_request_bytes(config.max_request_bytes)
        .with_stall_after(d.stall_after)
        .with_senders_from(make, config.in_flight)
        .charging_senders(account)
}

/// A transport to `config.url`, carrying its committed headers and `credentials`, each a header's name and its
/// value as this worker resolved it. `agent` is [`super::http::agent_config`]'s answer for the destination.
pub fn transport(
    config: &HttpDestinationConfig,
    credentials: &[(String, String)],
    agent: &ureq::config::Config,
) -> HttpTransport {
    transport_as(config, content_type(config), credentials, agent)
}

/// [`transport`], its requests of `content_type`.
pub fn transport_as(
    config: &HttpDestinationConfig,
    content_type: &'static str,
    credentials: &[(String, String)],
    agent: &ureq::config::Config,
) -> HttpTransport {
    let headers: Vec<(String, String)> = config.headers.iter().chain(credentials).cloned().collect();
    // A redirect would land nothing: see `HttpTransport::without_redirects`. It would also carry the credential
    // headers to wherever it points.
    HttpTransport::new(&config.address.url, content_type, headers, agent)
        .without_redirects()
        .compressing(config.gzip)
}

fn content_type(config: &HttpDestinationConfig) -> &'static str {
    match (config.body, &config.payload) {
        (RequestBody::JsonArray, _) | (RequestBody::Single, Payload::Record) => "application/json",
        (RequestBody::Lines, Payload::Record) => "application/x-ndjson",
        (_, Payload::Text { .. }) => "text/plain; charset=utf-8",
        (
            RequestBody::Single,
            Payload::Bytes { .. }
            | Payload::Otlp { .. }
            | Payload::RemoteWrite
            | Payload::Avro { .. }
            | Payload::Csv { .. },
        ) => "application/octet-stream",
        // Base64 lines.
        (
            RequestBody::Lines,
            Payload::Bytes { .. }
            | Payload::Otlp { .. }
            | Payload::RemoteWrite
            | Payload::Avro { .. }
            | Payload::Csv { .. },
        ) => "text/plain",
    }
}

impl Protocol for Post {
    type Item = Item;

    const COPIES: usize = 2;

    fn item_heap(&self, item: &Item) -> usize {
        crate::core::buffer::allocated(item.bytes.capacity())
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn part(&self, item: &Item) -> usize {
        item.part
    }

    /// The record as JSON, or the text or bytes as they are. Under `lines` each line is one row, so text is kept to
    /// one line as `newlines` says. In a JSON array text is a JSON string. Bytes that share a request with other rows
    /// are base64, as JSON holds bytes: a JSON string in an array, a line of their own in `lines`.
    fn item(&self, row: &OwnedRecord) -> Result<Item, String> {
        let bytes = match (&row.payload, self.shape) {
            (Payload::Record, _) => row.value.trim_ascii().to_vec(),
            (
                Payload::Bytes { .. }
                | Payload::Otlp { .. }
                | Payload::RemoteWrite
                | Payload::Avro { .. }
                | Payload::Csv { .. },
                RequestBody::JsonArray,
            ) => {
                let mut out = Vec::with_capacity(row.value.len() * 4 / 3 + 6);
                out.push(b'"');
                BytesForm::Base64.write(&row.value, &mut out);
                out.push(b'"');
                out
            }
            (
                Payload::Bytes { .. }
                | Payload::Otlp { .. }
                | Payload::RemoteWrite
                | Payload::Avro { .. }
                | Payload::Csv { .. },
                RequestBody::Lines,
            ) => BytesForm::Base64.text(&row.value).into_bytes(),
            (Payload::Text { .. }, RequestBody::JsonArray) => {
                let mut out = Vec::with_capacity(row.value.len() + 2);
                push_json_string(&mut out, &String::from_utf8_lossy(&row.value));
                out
            }
            (Payload::Text { .. }, RequestBody::Lines) => one_line(&row.value, self.newlines)?,
            (_, RequestBody::Single) => row.value.clone(),
        };
        let part = match self.shape {
            RequestBody::Single => self.next_part.fetch_add(1, Ordering::Relaxed),
            RequestBody::Lines | RequestBody::JsonArray => 0,
        };
        Ok(Item { part, bytes })
    }

    /// The row and its separator.
    fn size(&self, item: &Item, _previous: Option<&Item>) -> usize {
        item.bytes.len() + 1
    }

    fn body(&self, items: &[Item]) -> Vec<u8> {
        let mut body = Vec::with_capacity(items.iter().map(|i| i.bytes.len() + 1).sum::<usize>() + 2);
        let joiner = match self.shape {
            RequestBody::Lines => Joiner::Lines,
            RequestBody::JsonArray => Joiner::JsonArray,
            // One item: a part of its own never shares a request.
            RequestBody::Single => {
                for item in items {
                    body.extend_from_slice(&item.bytes);
                }
                return body;
            }
        };
        for (index, item) in (0..).zip(items) {
            joiner.row(index, &item.bytes, |bytes| body.extend_from_slice(bytes));
        }
        joiner.end(items.len() as u64, |bytes| body.extend_from_slice(bytes));
        body
    }

    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        answered(response, items.len())
    }
}

/// What `response` says of the `count` items its request carried, as the module's table gives it.
pub(crate) fn answered(response: &Response, count: usize) -> Result<Outcome, IoError> {
    match response.status {
        200..=299 => Ok(Outcome::default()),
        // Every one of these says "not now", and a retry that does not back off would only say it louder.
        408 | 429 | 500 | 502 | 503 | 504 => Ok(Outcome {
            retryable: (0..count).collect(),
            throttled: true,
            ..Outcome::default()
        }),
        // The service took none of it and named no row: the halves find the one it will not take.
        400 | 413 | 422 => Ok(Outcome {
            split: Some(response.describe()),
            ..Outcome::default()
        }),
        401 | 403 => Err(IoError::transient(format!(
            "the service refused this destination's credentials: {}",
            response.describe()
        ))),
        _ => Err(IoError::transient(format!(
            "the service answered {}",
            response.describe()
        ))),
    }
}
