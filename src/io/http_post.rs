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

use super::http::{HttpDestination, HttpDestinationBuilder, HttpTransport, Outcome, Protocol, Response, Sent};
use super::lines::Joiner;
use super::{IoError, Payload};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{DestinationConfig, HttpDestinationConfig, LogAnalyticsDestinationConfig, RequestBody};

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
    let sign_in: super::http::SharedSignIn = Arc::new(crate::sync::Mutex::new(Box::new(
        super::client_credentials::Bearer::sent_by(super::entra::Entra::new(&c.sign_in, resource, secrets, what)?),
    )));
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
    HttpDestinationBuilder::for_destination(protocol, d, metrics)
        .with_max_request_bytes(config.max_request_bytes)
        .with_senders_from(make, config.in_flight, account)
}

/// A transport to `config.url`, carrying its committed headers and `credentials`, each a header's name and its
/// value as this worker resolved it. `agent` is [`super::http::agent_config`]'s answer for the destination.
pub fn transport(
    config: &HttpDestinationConfig,
    credentials: &[(String, String)],
    agent: &super::http::AgentConfig,
) -> HttpTransport {
    transport_as(config, content_type(config), credentials, agent)
}

/// [`transport`], its requests of `content_type`.
pub fn transport_as(
    config: &HttpDestinationConfig,
    content_type: &'static str,
    credentials: &[(String, String)],
    agent: &super::http::AgentConfig,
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
        (RequestBody::Single, _) => "application/octet-stream",
        // Base64 lines.
        (RequestBody::Lines, _) => "text/plain",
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

    /// The row as transform wrote it for this body (`HttpDestinationConfig::sent_payload`).
    fn item(&self, row: Sent<'_>) -> Result<Item, String> {
        let part = match self.shape {
            RequestBody::Single => self.next_part.fetch_add(1, Ordering::Relaxed),
            RequestBody::Lines | RequestBody::JsonArray => 0,
        };
        Ok(Item {
            part,
            bytes: row.payload.to_vec(),
        })
    }

    fn held(&self, row: Sent<'_>) -> usize {
        super::http::held_bytes::<Item>(row.payload.len(), 1, Self::COPIES)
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
        _ => Err(response.failure("the service")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::http::held_by_item;
    use crate::io::settings::{Address, Newlines};

    /// What `held` says a row holds is what its item holds, in every shape of body.
    #[test]
    fn a_row_holds_what_its_item_holds() {
        for body in [RequestBody::Lines, RequestBody::JsonArray, RequestBody::Single] {
            let post = Post::new(&HttpDestinationConfig {
                address: Address::new("http://collector/in"),
                body,
                payload: Payload::Record,
                newlines: Newlines::Escape,
                gzip: None,
                headers: Vec::new(),
                credentials: Vec::new(),
                in_flight: 1,
                max_request_bytes: 1024 * 1024,
            });
            for payload in [&b""[..], br#"{"a":1}"#, &[b'x'; 1000]] {
                let row = Sent {
                    payload,
                    placement: None,
                    doc_id: None,
                    record_of: None,
                };
                assert_eq!(post.held(row), held_by_item(&post, row), "{body:?} {}", payload.len());
            }
        }
    }
}
