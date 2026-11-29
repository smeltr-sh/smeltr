//! The HTTP destination, as a [`Protocol`] over the HTTP core (`io::http`): each batch POSTed to one URL, its rows as
//! lines, as a JSON array, or one row per request. Bytes go as they are one per request, and as base64 in a batch. Any 2xx lands every row the request carried.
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
use super::{IoError, OwnedRecord, Payload};
use crate::format::bytes_text::BytesForm;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    Compression, GzipLevel, HttpDestinationConfig, IgzipLevel, LogAnalyticsDestinationConfig, RequestBody,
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
    gzip: Option<IgzipLevel>,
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
        let url = config.url.as_str();
        Post {
            name: "http",
            shape: config.body,
            gzip: igzip_level(config.compression),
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

/// Opens `c` as a live destination, named `name` in its log lines and counting into `metrics` as destination `id`.
pub(crate) fn open(
    c: &HttpDestinationConfig,
    id: crate::core::id::DestId,
    name: &str,
    metrics: crate::metrics::MetricsHandle,
    secrets: &HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let credentials = super::http::credential_headers("http destination", &c.credentials, secrets)?;
    let config = super::http::agent_config(c.tls.as_ref(), secrets)?;
    let make = || transport(c, &credentials, &config);
    Ok(Box::new(destination(c, make, "http", name, metrics, id)))
}

/// [`open`] for Log Analytics: the same posts, each with an Entra access token.
pub(crate) fn open_log_analytics(
    c: &LogAnalyticsDestinationConfig,
    id: crate::core::id::DestId,
    name: &str,
    metrics: crate::metrics::MetricsHandle,
    secrets: &HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let what = "Log Analytics destination";
    let resource = super::entra::monitor_resource(&c.http.url);
    let sign_in: super::http::SharedSignIn = Arc::new(crate::sync::Mutex::new(Box::new(super::entra::Entra::new(
        &c.sign_in, resource, secrets, what,
    )?)));
    let config = super::http::agent_config(c.http.tls.as_ref(), secrets)?;
    let make = || transport(&c.http, &[], &config).signed_in(sign_in.clone());
    Ok(Box::new(destination(&c.http, make, "logAnalytics", name, metrics, id)))
}

/// The destination posting to `config`'s URL: as `name` in what it says of itself and as `subject` in its log lines,
/// over the transports `make` makes ([`transport`], signed in where the service asks), counting into `metrics` as
/// destination `id`.
fn destination(
    config: &HttpDestinationConfig,
    make: impl Fn() -> HttpTransport,
    name: &'static str,
    subject: &str,
    metrics: crate::metrics::MetricsHandle,
    id: crate::core::id::DestId,
) -> HttpDestination<Post, HttpTransport> {
    destination_of(Post::new(config).named(name), config, make, subject, metrics, id)
}

/// The destination speaking `protocol` to `config`'s URL, as [`destination`] makes one.
pub(crate) fn destination_of<P: Protocol>(
    protocol: P,
    config: &HttpDestinationConfig,
    make: impl Fn() -> HttpTransport,
    subject: &str,
    metrics: crate::metrics::MetricsHandle,
    id: crate::core::id::DestId,
) -> HttpDestination<P, HttpTransport> {
    HttpDestinationBuilder::new(protocol)
        .with_subject(subject)
        .with_metrics(metrics, id)
        .with_max_request_bytes(config.max_request_bytes)
        .with_stall_after(config.stall_after)
        .with_senders_from(make, config.max_in_flight(), config.in_flight)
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
    let mut headers: Vec<(String, String)> = config.headers.iter().chain(credentials).cloned().collect();
    if matches!(config.compression, Compression::Gzip(_)) {
        headers.push(("Content-Encoding".to_string(), "gzip".to_string()));
    }
    // A redirect would land nothing: see `HttpTransport::without_redirects`. It would also carry the credential
    // headers to wherever it points.
    HttpTransport::new(&config.url, content_type, headers, agent).without_redirects()
}

fn content_type(config: &HttpDestinationConfig) -> &'static str {
    match (config.body, &config.payload) {
        (RequestBody::JsonArray, _) | (RequestBody::Single, Payload::Record) => "application/json",
        (RequestBody::Lines, Payload::Record) => "application/x-ndjson",
        (_, Payload::Text { .. }) => "text/plain; charset=utf-8",
        (RequestBody::Single, Payload::Bytes { .. } | Payload::Otlp { .. } | Payload::RemoteWrite) => {
            "application/octet-stream"
        }
        // Base64 lines.
        (RequestBody::Lines, Payload::Bytes { .. } | Payload::Otlp { .. } | Payload::RemoteWrite) => "text/plain",
    }
}

/// `text` with each line break written as the two characters `\n` or `\r`.
fn on_one_line(text: &[u8]) -> Vec<u8> {
    // Most text holds no line break, and is copied whole.
    if memchr::memchr2(b'\n', b'\r', text).is_none() {
        return text.to_vec();
    }
    let mut out = Vec::with_capacity(text.len());
    for &b in text {
        match b {
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            _ => out.push(b),
        }
    }
    out
}

impl Protocol for Post {
    type Item = Item;

    fn name(&self) -> &'static str {
        self.name
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn part(&self, item: &Item) -> usize {
        item.part
    }

    /// The record as JSON, or the text or bytes as they are. Under `lines` each line is one row, so a line break
    /// in text is written as the two characters `\n` (or `\r`). In a JSON array text is a JSON string. Bytes that
    /// share a request with other rows are base64, as JSON holds bytes: a JSON string in an array, a line of their
    /// own in `lines`.
    fn item(&self, row: &OwnedRecord) -> Result<Item, String> {
        let bytes = match (&row.payload, self.shape) {
            (Payload::Record, _) => row.value.trim_ascii().to_vec(),
            (Payload::Bytes { .. } | Payload::Otlp { .. } | Payload::RemoteWrite, RequestBody::JsonArray) => {
                let mut out = Vec::with_capacity(row.value.len() * 4 / 3 + 6);
                out.push(b'"');
                BytesForm::Base64.write(&row.value, &mut out);
                out.push(b'"');
                out
            }
            (Payload::Bytes { .. } | Payload::Otlp { .. } | Payload::RemoteWrite, RequestBody::Lines) => BytesForm::Base64.text(&row.value).into_bytes(),
            (Payload::Text { .. }, RequestBody::JsonArray) => {
                let mut out = Vec::with_capacity(row.value.len() + 2);
                push_json_string(&mut out, &String::from_utf8_lossy(&row.value));
                out
            }
            (Payload::Text { .. }, RequestBody::Lines) => on_one_line(&row.value),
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
        match self.shape {
            RequestBody::Lines => {
                for item in items {
                    body.extend_from_slice(&item.bytes);
                    body.push(b'\n');
                }
            }
            RequestBody::JsonArray => {
                body.push(b'[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        body.push(b',');
                    }
                    body.extend_from_slice(&item.bytes);
                }
                body.push(b']');
            }
            // One item: a part of its own never shares a request.
            RequestBody::Single => {
                for item in items {
                    body.extend_from_slice(&item.bytes);
                }
            }
        }
        compressed(body, self.gzip)
    }

    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError> {
        answered(response, items.len())
    }
}

/// The gzip level smeltr compresses this destination's bodies at, or `None` when it sends them as they are.
pub(crate) fn igzip_level(compression: Compression) -> Option<IgzipLevel> {
    match compression {
        Compression::Gzip(GzipLevel::Igzip(level)) => Some(level),
        Compression::None => None,
        other => unreachable!("this destination's compression is gzip or none, not {other:?}"),
    }
}

/// `body` gzipped at level `gzip`, or as it is when `gzip` is `None`.
pub(crate) fn compressed(body: Vec<u8>, gzip: Option<IgzipLevel>) -> Vec<u8> {
    let Some(level) = gzip else {
        return body;
    };
    super::gzip::gzip(&body, level)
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
