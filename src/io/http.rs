//! The HTTP destination core: rows framed into request bodies by a [`Protocol`], posted over blocking HTTP (`ureq`),
//! pipelined through `io::pipelined::Pool`. Elasticsearch is one protocol over it.
//!
//! An answer may refuse some items and accept the rest, so the answer is the delivery receipt, not the status line.
//! A retryable item is re-sent alone at once; one the service asked to be sent less goes back to egress, which sends
//! it again after the answer's `Retry-After`; a permanent one is a rejection, since retrying it would stall the
//! stream.
//!
//! `stall_after` bounds total time -- connect, request, every retry -- so a service that stops answering is reported
//! as a stall rather than waited on.

use crate::sync::Mutex;
use std::collections::HashMap;
use std::io::{Read as _, Write as _};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use ureq::unversioned::transport::{
    Buffers, ConnectProxyConnector, ConnectionDetails, Connector, Either, LazyBuffers, NextTimeout, TcpConnector,
    Transport as Connection, TransportAdapter,
};

use super::pipelined::{self, Pool};
use super::{BatchCompletion, BatchId, Destination, IoError, OwnedRecord, RecordOf, Rejection, RejectionKind, Unsent};
use crate::core::FoldHashMap;
use crate::core::id::DestId;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{DestinationConfig, IgzipLevel, Tls};
use crate::metrics::MetricsHandle;

/// The most bytes of a service's answer that an error quotes.
const QUOTED: usize = 200;

/// The start of what a service sent, as one line of text for an error an operator reads: at most [`QUOTED`] bytes,
/// marked with `...` where it was cut.
pub(crate) fn said(body: &[u8]) -> String {
    let line: String = String::from_utf8_lossy(&body[..body.len().min(QUOTED)])
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let line = line.trim();
    if body.len() > QUOTED {
        format!("{line}...")
    } else {
        line.to_string()
    }
}

/// Total time one request's round may spend, retries included.
const DEFAULT_STALL_AFTER: Duration = Duration::from_secs(30);

/// How large a request may get before `send` posts it and starts the next.
const DEFAULT_MAX_REQUEST_BYTES: usize = 5 * 1024 * 1024;

/// What one answer says about the items it answered.
#[derive(Debug, Default, PartialEq)]
pub struct Outcome {
    /// Indices into the request's item list to send again.
    pub retryable: Vec<usize>,
    /// Indices that will never succeed, with the reason.
    pub permanent: Vec<(usize, String)>,
    /// The service refused the request as a whole, for this reason, without naming an item. The request is split
    /// until each part lands or is one item, which is then refused for it.
    pub(crate) split: Option<String>,
    /// The service asked to be sent less. The retryable items go back to egress, which sends them again after the
    /// answer's wait, and the pacing model hears it.
    pub throttled: bool,
}

impl Outcome {
    pub fn is_clean(&self) -> bool {
        self.retryable.is_empty() && self.permanent.is_empty() && self.split.is_none()
    }
}

/// What a store took and said it did not store as sent: counted in `smeltr_destination_unwritten_total` by the store's
/// own unit, and warned of at most once each [`crate::logs::RELOG_EVERY`], since a store may say it of every record.
/// Clones share the warning's clock, so a destination's senders warn once between them.
#[derive(Clone)]
pub struct Unwritten {
    metrics: MetricsHandle,
    /// The destination's id, the metric's label.
    destination: String,
    /// The destination as its author named it, for its lines.
    subject: String,
    warned: Arc<Mutex<crate::logs::Repeat>>,
}

impl std::fmt::Debug for Unwritten {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Unwritten")
            .field("destination", &self.destination)
            .finish()
    }
}

impl Unwritten {
    pub fn new(metrics: MetricsHandle, id: DestId, subject: &str) -> Unwritten {
        Unwritten {
            metrics,
            destination: id.to_string(),
            subject: subject.to_string(),
            warned: Arc::default(),
        }
    }

    /// The destination as its author named it.
    pub(crate) fn subject(&self) -> &str {
        &self.subject
    }

    /// Counts `count` of `kind` unwritten, and warns, saying what `why` makes, when no warning of this destination's is
    /// recent. `why` runs only for a warning, as most notes make none.
    pub(crate) fn note(&self, kind: &str, count: u64, why: impl FnOnce() -> String) {
        if count == 0 {
            return;
        }
        let labels = [("destination", self.destination.as_str()), ("kind", kind)];
        self.metrics.incr("smeltr_destination_unwritten_total", &labels, count);
        if !(self.warned.lock()).due() {
            return;
        }
        tracing::warn!(
            name: "unwritten", target: "destinations",
            destination = %self.subject,
            kind,
            count,
            error = why(),
            "a destination's store took a request, but its answer says it stored fewer rows than it was sent"
        );
    }
}

/// The most of an answer a transport holds. An answer is held whole until the protocol has read it, and a sender
/// holds one at a time, so this times the senders is what a service can make a destination hold. Past it the answer
/// is [`IoError::oversized`], and `send` halves the request, since half the request draws about half the answer.
///
/// Sized for the one answer that grows with the request: a bulk index answers a few hundred bytes per document, so
/// this holds the answer to any bulk an operator is likely to set, and only a misbehaving service draws it in full.
pub(crate) const MAX_ANSWER_BYTES: u64 = 50 * 1024 * 1024;

/// An answer, whatever its status: a protocol decides what a status means.
#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    pub status: u16,
    /// Each header's name, lowercase, and value, in the order they came.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    /// The value of the first header named `name`, which is lowercase.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        (self.headers.iter()).find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    /// How long the answer's `Retry-After` asks to wait, a date measured from the answer's own `Date`.
    fn asked_wait(&self) -> Option<Duration> {
        let now = (self.header("date"))
            .and_then(super::api::http_date)
            .unwrap_or_else(std::time::SystemTime::now);
        super::api::retry_after(self.header("retry-after")?, now)
    }

    /// The status and the start of the body, for an error an operator reads.
    pub(crate) fn describe(&self) -> String {
        format!("HTTP {}: {}", self.status, said(&self.body))
    }

    /// The error for an answer a protocol reads nothing more from, `who` naming the service that gave it.
    pub(crate) fn failure(&self, who: &str) -> IoError {
        let said = if matches!(self.status, 401 | 403) {
            "refused this destination's credentials:"
        } else {
            "answered"
        };
        IoError::of_status(self.status, format!("{who} {said} {}", self.describe()))
    }
}

/// Writes `s` as a JSON string. A value that can come from a pipeline expression (`__destination.topic`) is escaped as
/// data.
pub(crate) fn push_json_string(out: &mut Vec<u8>, s: &str) {
    crate::format::json::write_json_string(s.as_bytes(), out);
}

/// `value` as a query parameter's or form field's value, or as one path segment: every byte but RFC 3986's
/// unreserved ones percent-encoded.
pub fn percent_encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// What a service's requests and answers look like. `Clone` because every pool sender holds its own.
pub trait Protocol: Clone + Send + Sync + 'static {
    /// What one row becomes, kept until the service confirms it: a retry is rebuilt from the items that failed.
    type Item: Clone + Send + 'static;

    /// How many copies of its rows' bytes a request holds while it is in flight, beside its items: the body made of
    /// them, and what the body becomes on the way, compressed or framed. `tests/sender-memory-tests.rs` measures it.
    const COPIES: usize;

    /// What `row` holds while its request is in flight: its item, as allocated, and what it adds to each copy of the
    /// body. A row the service could never take holds nothing.
    ///
    /// A protocol whose item is costly to build may work out what its items hold without building them, to the same
    /// sum as `held_by_item`.
    fn held(&self, row: Sent<'_>) -> usize {
        held_by_item(self, row)
    }

    /// What `item` allocates beside itself, as the allocator takes it.
    fn item_heap(&self, item: &Self::Item) -> usize;

    /// Names the service in errors and refusals.
    fn name(&self) -> &'static str;

    /// Where a request goes, under the destination's URL.
    fn path(&self) -> &str;

    /// Where `item`'s request goes. Items with different routes never share a request.
    fn route<'a>(&'a self, _item: &'a Self::Item) -> &'a str {
        self.path()
    }

    /// Which body `item` can share: items of different parts never share a request, though they go to one route.
    fn part(&self, _item: &Self::Item) -> usize {
        0
    }

    /// The item for `row`, or why the service could never take it.
    fn item(&self, row: Sent<'_>) -> Result<Self::Item, String>;

    /// What `item` adds to a request body after `previous`, the item before it in the same request, or as the
    /// request's first item where `previous` is `None`. Counted against the request size limit, so never less than
    /// what it adds.
    fn size(&self, item: &Self::Item, previous: Option<&Self::Item>) -> usize;

    fn body(&self, items: &[Self::Item]) -> Vec<u8>;

    /// Readies the service to take `items`, before the request that carries them is first sent, by `deadline`. Each item
    /// the service cannot take is returned by position with why, and is refused. `Err` fails the whole request.
    fn prepare(&self, _items: &[Self::Item], _deadline: Instant) -> Result<Vec<(usize, IoError)>, IoError> {
        Ok(Vec::new())
    }

    /// Reads the answer to a request carrying `items`. `Err` fails the whole request.
    fn read(&self, response: &Response, items: &[Self::Item]) -> Result<Outcome, IoError>;

    /// Waits until what `response` accepted is durable, asking over `transport` if the service says so separately.
    /// Called when an answer lands an item. `Ok(true)` says the service asked to slow down on the way, as a throttled
    /// answer would, and `waited` gains each wait that asking cost, whether or not this succeeds. `Err` fails the
    /// whole request, which is sent again.
    fn confirm(
        &self,
        _response: &Response,
        _transport: &mut dyn Transport,
        _deadline: Instant,
        _waited: &mut Duration,
    ) -> Result<bool, IoError> {
        Ok(false)
    }
}

/// What a protocol is sent of one row: its payload as transform finished it, and the placement and identity it is
/// delivered under. A protocol frames the payload and reads nothing inside it.
#[derive(Clone, Copy, Debug)]
pub struct Sent<'a> {
    pub payload: &'a [u8],
    pub placement: Option<&'a str>,
    pub doc_id: Option<&'a str>,
    pub record_of: Option<RecordOf>,
}

impl<'a> Sent<'a> {
    pub fn of(row: &'a OwnedRecord) -> Sent<'a> {
        Sent {
            payload: &row.value,
            placement: row.placement.as_deref(),
            doc_id: row.doc_id.as_deref(),
            record_of: row.record_of,
        }
    }
}

/// What `row` holds while its request is in flight, worked out from its item as `protocol` builds it.
pub(crate) fn held_by_item<P: Protocol>(protocol: &P, row: Sent<'_>) -> usize {
    protocol.item(row).map_or(0, |item| {
        // Its slot in its request's list of items, which grows by doubling, so that list holds up to twice its items.
        2 * std::mem::size_of::<P::Item>() + protocol.item_heap(&item) + P::COPIES * protocol.size(&item, None)
    })
}

/// What a row whose item is `item_bytes` long holds while its request is in flight: its slot in its request's list of
/// items, which grows by doubling, the item as allocated, and each of `copies` of the body.
///
/// This is the sum for a protocol whose item is a `Vec` of those bytes, with `separator` after each in a body.
pub(crate) fn held_bytes<I>(item_bytes: usize, separator: usize, copies: usize) -> usize {
    2 * std::mem::size_of::<I>() + crate::core::buffer::allocated(item_bytes) + copies * (item_bytes + separator)
}

/// The HTTP round trip, behind a trait so the retry and accounting loop can be tested without a socket. `'static`
/// because each pool sender owns one on its own thread.
pub trait Transport: Send + 'static {
    /// POSTs one request body to `path` under the destination's URL. `Err` is a transport failure (no answer).
    fn post(&mut self, path: &str, body: &[u8], budget: Duration) -> Result<Response, IoError>;
}

/// A destination that POSTs each batch's requests through a pool of senders, each with its own transport. Built
/// with [`HttpDestinationBuilder`].
pub struct HttpDestination<P: Protocol, T: Transport> {
    protocol: P,
    max_request_bytes: usize,
    pool: Pool<HttpSender<P, T>>,
    /// Batches with nothing to send, answered at the next poll.
    ready: crate::sync::Mutex<Vec<BatchCompletion>>,
}

/// What an [`HttpDestination`]'s senders are built with, until [`HttpDestinationBuilder::with_senders`] builds it.
pub struct HttpDestinationBuilder<P: Protocol> {
    protocol: P,
    max_request_bytes: usize,
    stall_after: Duration,
    throttle: Option<Throttle>,
    /// The destination as its author named it, for its lines: the service's name for a builder made by
    /// [`HttpDestinationBuilder::new`].
    subject: Arc<str>,
    said: Arc<Said>,
}

/// When a destination last said at debug what goes on for as long as its service is under load, shared by its
/// senders. Each time is said at trace, and at debug once every [`crate::logs::RELOG_EVERY`].
#[derive(Default)]
struct Said {
    throttled: crate::sync::Mutex<crate::logs::Repeat>,
    halved: crate::sync::Mutex<crate::logs::Repeat>,
}

/// Where a destination counts the time it held its sends back because the service asked it to slow down, as
/// `smeltr_destination_throttled_seconds_total`: the same series Kafka's broker throttle time feeds.
#[derive(Clone)]
struct Throttle {
    metrics: crate::metrics::MetricsHandle,
    destination: String,
}

impl Throttle {
    fn note(throttle: &Option<Throttle>, waited: Duration) {
        if let Some(t) = throttle {
            t.metrics.incr_seconds(
                "smeltr_destination_throttled_seconds_total",
                &[("destination", t.destination.as_str())],
                waited.as_secs_f64(),
            );
        }
    }
}

impl<P: Protocol> HttpDestinationBuilder<P> {
    pub fn new(protocol: P) -> Self {
        let subject = Arc::from(protocol.name());
        HttpDestinationBuilder {
            protocol,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            stall_after: DEFAULT_STALL_AFTER,
            throttle: None,
            subject,
            said: Arc::default(),
        }
    }

    /// The builder of destination `d`: its lines name it as its author named it, its throttled time is counted into
    /// `metrics` under `d`'s id, and it is stalled after `d`'s stall time.
    pub(crate) fn for_destination(protocol: P, d: &DestinationConfig, metrics: MetricsHandle) -> Self {
        HttpDestinationBuilder {
            subject: Arc::from(d.name.as_str()),
            stall_after: d.stall_after,
            ..Self::new(protocol)
        }
        .with_metrics(metrics, d.id)
    }

    /// Count throttled time into `metrics` under `destination`.
    pub fn with_metrics(
        mut self,
        metrics: crate::metrics::MetricsHandle,
        destination: crate::core::id::DestId,
    ) -> Self {
        self.throttle = Some(Throttle {
            metrics,
            destination: destination.to_string(),
        });
        self
    }

    pub fn with_max_request_bytes(mut self, n: usize) -> Self {
        self.max_request_bytes = n;
        self
    }

    pub fn with_stall_after(mut self, d: Duration) -> Self {
        self.stall_after = d;
        self
    }

    /// The destination, delivering through up to `io::settings::MAX_SENDERS` senders, each over a transport `make`
    /// makes when the sender is first spawned. It starts with `start` senders; each spawned past those takes what it
    /// holds from `account` first.
    pub fn with_senders_from<T: Transport + 'static>(
        self,
        make: impl FnMut() -> T + Send + 'static,
        start: usize,
        account: &Arc<crate::memory_bank::MemoryAccount>,
    ) -> HttpDestination<P, T> {
        let mut d = self.with_senders_made(crate::io::settings::MAX_SENDERS, make, start);
        d.pool = d.pool.charging(account.clone(), crate::worker::SENDER_BYTES);
        d
    }

    /// The destination, delivering through `senders`, at least one. One connection per sender, so `senders.len()`
    /// is the most that can ever be outstanding; `start` is where the loop begins.
    pub fn with_senders<T: Transport + 'static>(self, senders: Vec<T>, start: usize) -> HttpDestination<P, T> {
        let most = senders.len();
        let mut senders = senders.into_iter();
        self.with_senders_made(
            most,
            move || senders.next().expect("no more are made than there are senders"),
            start,
        )
    }

    fn with_senders_made<T: Transport + 'static>(
        self,
        most: usize,
        mut make: impl FnMut() -> T + Send + 'static,
        start: usize,
    ) -> HttpDestination<P, T> {
        let (protocol, stall_after, throttle, subject, said) = (
            self.protocol.clone(),
            self.stall_after,
            self.throttle.clone(),
            self.subject.clone(),
            self.said.clone(),
        );
        let pool = Pool::made(
            most,
            move || HttpSender {
                protocol: protocol.clone(),
                transport: make(),
                stall_after,
                throttle: throttle.clone(),
                subject: subject.clone(),
                said: said.clone(),
            },
            start,
        );
        HttpDestination {
            protocol: self.protocol,
            max_request_bytes: self.max_request_bytes,
            pool,
            ready: Default::default(),
        }
    }
}

impl<P: Protocol, T: Transport> HttpDestination<P, T> {
    /// What `item` adds to `group` as its next item.
    fn sized(&self, group: &Group<P::Item>, item: &P::Item) -> usize {
        self.protocol.size(item, group.pending.last())
    }

    /// Whether `group` must go before an item of `size` joins it: a request stays within `max_request_bytes`, and an
    /// item larger than that goes alone.
    fn overflows(&self, group: &Group<P::Item>, size: usize) -> bool {
        !group.pending.is_empty() && group.bytes + size > self.max_request_bytes
    }
}

/// One request's round, its retries and halves included: its bounds, and what it has learned so far.
struct Round {
    /// How `deadline` was set, for the error.
    stall_after: Duration,
    /// Bounds the whole round, not one attempt.
    deadline: Instant,
    /// The service asked to be sent less.
    throttled: bool,
    /// The wait a throttled answer asked for, and what confirming the answer waited.
    waited: Duration,
    /// Refusals, as they are answered, so a failure keeps those already seen.
    rejections: Vec<Rejection>,
    /// The destination as its author named it, for the round's lines.
    subject: Arc<str>,
    said: Arc<Said>,
}

impl Round {
    /// Ends a request that failed with `e`, naming `service` here, so no transport has to know the service's name and no
    /// error carries a URL's credentials. A rejection refuses every item `group` holds, since the service answers alike
    /// however often they are sent, and leaves it empty; any other error fails the request, with `group` holding what is
    /// sent again.
    fn failed<I>(&mut self, service: &str, group: &mut Group<I>, mut e: IoError) -> Result<(), IoError> {
        e.message = format!("{service}: {}", e.message);
        if !e.is_rejection() {
            return Err(e);
        }
        // `group` holds items, not rows: egress holds the rows, so refusing the items is all that is done here.
        for doc in group.sent_index.drain(..) {
            self.refuse(doc, &e);
        }
        group.pending.clear();
        Ok(())
    }

    /// Refuses the item of row `doc` for `why`.
    fn refuse(&mut self, doc: usize, why: &IoError) {
        self.rejections.push(Rejection {
            kind: if why.sign_in_refused() {
                RejectionKind::SignInRefused
            } else {
                RejectionKind::Refused
            },
            ..Rejection::of(&[], doc, why.message.clone())
        });
    }

    fn new(stall_after: Duration, subject: Arc<str>, said: Arc<Said>) -> Round {
        Round {
            stall_after,
            deadline: Instant::now() + stall_after,
            throttled: false,
            waited: Duration::ZERO,
            rejections: Vec::new(),
            subject,
            said,
        }
    }
}

/// `group` delivered as two halves, for a request the service would not take whole or an answer the worker could not
/// hold whole. A group of one item has no halves: `None`, for the caller to refuse that item. On a failure `group`
/// holds what of both halves did not land.
fn in_halves<P: Protocol, T: Transport>(
    protocol: &P,
    transport: &mut T,
    group: &mut Group<P::Item>,
    round: &mut Round,
) -> Option<Result<(), IoError>> {
    if group.pending.len() < 2 {
        return None;
    }
    let half = group.pending.len() / 2;
    crate::debug_when!(round.said.halved.lock().due(), name: "request_halved", target: "destinations", destination = %round.subject, service = protocol.name(), items = group.pending.len(), "a request the service would not take whole is sent as two halves");
    let mut tail = Group {
        route: group.route.clone(),
        part: group.part,
        pending: group.pending.split_off(half),
        sent_index: group.sent_index.split_off(half),
        bytes: 0,
    };
    let delivered =
        deliver(protocol, transport, group, round).and_then(|()| deliver(protocol, transport, &mut tail, round));
    group.pending.append(&mut tail.pending);
    group.sent_index.append(&mut tail.sent_index);
    Some(delivered)
}

/// Readies the service for `group`, and refuses each item the service cannot take.
fn prepare<P: Protocol>(protocol: &P, group: &mut Group<P::Item>, round: &mut Round) -> Result<(), IoError> {
    let refused = match protocol.prepare(&group.pending, round.deadline) {
        Ok(refused) if refused.is_empty() => return Ok(()),
        Ok(refused) => refused,
        Err(e) => return round.failed(protocol.name(), group, e),
    };
    let mut taken = vec![true; group.pending.len()];
    for (i, why) in refused {
        taken[i] = false;
        round.refuse(group.sent_index[i], &why.prefixed(protocol.name()));
    }
    let kept: Vec<usize> = (0..taken.len()).filter(|&i| taken[i]).collect();
    group.keep(&kept);
    Ok(())
}

/// One round, with retries, against `group`. Free because [`HttpSender`] runs it on a pool thread with its own
/// transport. On a failure `group` holds exactly what did not land.
fn deliver<P: Protocol, T: Transport>(
    protocol: &P,
    transport: &mut T,
    group: &mut Group<P::Item>,
    round: &mut Round,
) -> Result<(), IoError> {
    let deadline = round.deadline;
    loop {
        if group.pending.is_empty() {
            return Ok(());
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(IoError::transient(format!(
                "{}: {} document(s) still undelivered after {:?}",
                protocol.name(),
                group.pending.len(),
                round.stall_after
            )));
        }

        let answered = (transport.post(&group.route, &protocol.body(&group.pending), budget))
            .and_then(|response| Ok((protocol.read(&response, &group.pending)?, response)));
        let (mut outcome, response) = match answered {
            Ok(answered) => answered,
            Err(e) if e.is_oversized() => {
                if let Some(halves) = in_halves(protocol, transport, group, round) {
                    return halves;
                }
                // One document whose answer alone is past the bound: refused, since asking again reads the same answer.
                tracing::debug!(name: "answer_too_large", target: "destinations", destination = %round.subject, service = protocol.name(), limit_mib = MAX_ANSWER_BYTES >> 20, "the answer to one document was larger than the worker holds, so the worker rejects the document and the destination's Refused answer decides what happens to it");
                let mib = MAX_ANSWER_BYTES >> 20;
                let why = format!("the answer to one document was larger than {mib} MiB");
                return round.failed(protocol.name(), group, IoError::rejected(why));
            }
            Err(e) => return round.failed(protocol.name(), group, e),
        };
        if let Some(why) = outcome.split.take() {
            if let Some(halves) = in_halves(protocol, transport, group, round) {
                return halves;
            }
            outcome.permanent.push((0, why));
        }
        if outcome.permanent.len() + outcome.retryable.len() < group.pending.len() {
            match protocol.confirm(&response, transport, deadline, &mut round.waited) {
                Ok(throttled) => round.throttled |= throttled,
                Err(e) => return round.failed(protocol.name(), group, e),
            }
        }

        // A row the service refused is not a failed request: it would fail identically forever, and failing the
        // request would leave the whole batch uncommitted behind it. It comes back as a rejection, for the
        // destination's answer to `Refused` to decide.
        for (i, why) in &outcome.permanent {
            let reason = format!("{} refused it: {why}", protocol.name());
            round.rejections.push(Rejection::of(&[], group.sent_index[*i], reason));
        }
        // Only the ones that failed; resending the rest would duplicate them.
        group.keep(&outcome.retryable);
        if group.pending.is_empty() {
            return Ok(());
        }
        // Reported rather than inferred from timing: a slow service and an overloaded one look the same from the
        // outside. A retry the service did not ask to slow down goes at once.
        if !outcome.throttled {
            continue;
        }
        // The round ends with them undelivered, so egress sends them again after the wait the service asked for and
        // the pacing model hears the throttle within the round trip that drew it, as TCP hears a loss.
        round.throttled = true;
        let wait = response.asked_wait().unwrap_or(Duration::ZERO);
        say_throttled(protocol, &response, round);
        round.waited += wait;
        return Err(IoError::throttled(
            format!(
                "{}: asked to be sent less, so {} document(s) go again",
                protocol.name(),
                group.pending.len()
            ),
            wait,
        ));
    }
}

/// Says, at debug once every [`crate::logs::RELOG_EVERY`], that the service asked to be sent less.
fn say_throttled<P: Protocol>(protocol: &P, response: &Response, round: &Round) {
    crate::debug_when!(round.said.throttled.lock().due(), name: "throttled", target: "destinations", destination = %round.subject, service = protocol.name(), status = response.status, asked_wait_secs = response.asked_wait().map(|w| w.as_secs()), "the service asked to be sent less, so the rows go back to egress to be sent again after its wait");
}

/// Items bound for one route, in one part.
struct Group<I> {
    route: String,
    part: usize,
    pending: Vec<I>,
    /// For each entry of `pending`, its position in the batch's rows: what a `Rejection` reports. Kept apart because
    /// `pending` is compacted on every retry.
    sent_index: Vec<usize>,
    /// What `pending` adds to a request body.
    bytes: usize,
}

impl<I: Clone> Group<I> {
    /// Keeps only the items at `kept`.
    fn keep(&mut self, kept: &[usize]) {
        self.pending = kept.iter().map(|&i| self.pending[i].clone()).collect();
        self.sent_index = kept.iter().map(|&i| self.sent_index[i]).collect();
    }

    /// What this group holds, as a request of its own; the group is left empty, to fill again.
    fn cut(&mut self) -> Group<I> {
        Group {
            route: self.route.clone(),
            part: self.part,
            pending: std::mem::take(&mut self.pending),
            sent_index: std::mem::take(&mut self.sent_index),
            bytes: std::mem::take(&mut self.bytes),
        }
    }
}

/// A [`pipelined::Sender`]: one request's round, on its own thread with its own transport.
struct HttpSender<P: Protocol, T: Transport> {
    protocol: P,
    transport: T,
    stall_after: Duration,
    throttle: Option<Throttle>,
    subject: Arc<str>,
    said: Arc<Said>,
}

impl<P: Protocol, T: Transport> pipelined::Sender for HttpSender<P, T> {
    /// One request.
    type Job = Group<P::Item>;

    fn send_one(&mut self, mut group: Group<P::Item>) -> pipelined::Delivered {
        let mut round = Round::new(self.stall_after, self.subject.clone(), self.said.clone());
        let delivered = prepare(&self.protocol, &mut group, &mut round)
            .and_then(|()| deliver(&self.protocol, &mut self.transport, &mut group, &mut round));
        Throttle::note(&self.throttle, round.waited);
        pipelined::Delivered {
            rejections: round.rejections,
            throttled: round.throttled,
            undelivered: delivered.err().map(|error| super::Undelivered {
                error,
                rows: group.sent_index,
            }),
        }
    }
}

impl<P: Protocol, T: Transport> Destination for HttpDestination<P, T> {
    /// Rows are grouped by route and cut into requests within `max_request_bytes`. Every request goes to the pool, each
    /// to a sender of its own, and the batch completes when the last is answered.
    fn send(&self, batch: BatchId, rows: &[OwnedRecord]) -> Result<Vec<Rejection>, Unsent> {
        let mut refused = Vec::new();
        let mut groups: Vec<Group<P::Item>> = Vec::new();
        let mut full: Vec<Group<P::Item>> = Vec::new();
        // Each route's groups, by part, so neither a batch spanning many routes nor a part per row is searched once
        // per row.
        let mut by_route: FoldHashMap<String, FoldHashMap<usize, usize>> = FoldHashMap::default();
        for (i, row) in rows.iter().enumerate() {
            if let Some(why) = &row.unfit {
                refused.push(Rejection::of(rows, i, why.clone()));
                continue;
            }
            let item = match self.protocol.item(Sent::of(row)) {
                Ok(item) => item,
                Err(why) => {
                    refused.push(Rejection::of(rows, i, why));
                    continue;
                }
            };
            let route = self.protocol.route(&item);
            let part = self.protocol.part(&item);
            let found = by_route.get(route).and_then(|at| at.get(&part)).copied();
            let at = match found {
                Some(at) => at,
                None => {
                    by_route
                        .entry(route.to_string())
                        .or_default()
                        .insert(part, groups.len());
                    groups.push(Group {
                        route: route.to_string(),
                        part,
                        pending: Vec::new(),
                        sent_index: Vec::new(),
                        bytes: 0,
                    });
                    groups.len() - 1
                }
            };
            let size = self.sized(&groups[at], &item);
            let size = match self.overflows(&groups[at], size) {
                true => {
                    full.push(groups[at].cut());
                    self.protocol.size(&item, None)
                }
                false => size,
            };
            let group = &mut groups[at];
            group.bytes += size;
            group.sent_index.push(i);
            group.pending.push(item);
        }
        full.extend(groups.into_iter().filter(|g| !g.pending.is_empty()));
        // A batch with nothing to send is answered at the next poll.
        if full.is_empty() {
            self.ready.lock().push(BatchCompletion::answered(batch, Vec::new()));
            return Ok(refused);
        }
        self.pool.submit(batch, full);
        Ok(refused)
    }

    /// Requests the pool has open.
    fn concurrency(&self) -> Option<usize> {
        Some(self.pool.outstanding())
    }

    fn senders_held(&self) -> usize {
        self.pool.senders_held()
    }

    /// The copies a request makes of its rows.
    fn sending_cost(&self) -> Option<crate::io::SendingCost> {
        let protocol = self.protocol.clone();
        Some(Arc::new(move |rows: &[OwnedRecord]| {
            rows.iter().map(|row| protocol.held(Sent::of(row))).sum::<usize>()
        }))
    }

    fn poll_completions(&self) -> Result<Vec<BatchCompletion>, IoError> {
        let mut done = std::mem::take(&mut *self.ready.lock());
        done.extend(self.pool.poll()?);
        Ok(done)
    }
}

/// The real transport: blocking HTTP POSTs under one base URL.
pub struct HttpTransport {
    agent: ureq::Agent,
    url: String,
    content_type: &'static str,
    headers: Vec<(String, String)>,
    /// What the service set with `Set-Cookie`, by name, sent back on every request. A load balancer keeps a client on
    /// one backend by cookie, and a HEC acknowledgement is only known to the indexer that took the request. One jar per
    /// transport, so each sender keeps its own backend.
    cookies: Vec<(String, String)>,
    /// Whether a 3xx is followed. ureq follows a POST's redirect as a GET with no body, so a service whose answer is
    /// read by its status alone would count that GET's 2xx as the rows landing.
    follow_redirects: bool,
    /// How long a connection may take to open, within a request's budget. Unbounded, a host that never answers
    /// takes the whole budget.
    connect_within: Option<Duration>,
    /// Signs every request in with a token. Shared by every sender of a destination, so they hold one token
    /// between them.
    sign_in: Option<SharedSignIn>,
    /// The gzip level every body is compressed at, or `None` to send each plain. The body and its `Content-Encoding`
    /// are both set from this one field, so they cannot disagree: a service refuses a plain body that says it is gzip.
    gzip: Option<IgzipLevel>,
}

/// One sign-in, shared by the transports that send with its token.
pub(crate) type SharedSignIn = Arc<Mutex<Box<dyn super::api::Authorize>>>;

/// The most cookies one transport keeps: a load balancer's affinity needs one or two, and a service that sets a new
/// name on every answer must not grow the jar without end.
const MAX_COOKIES: usize = 16;

impl HttpTransport {
    /// `url` is the service's base address; a request's path is appended to it. `headers` go on every request, an
    /// `Authorization` among them when the service asks for one. `config` is [`agent_config`]'s answer for this
    /// destination. Every transport it owns shares it and takes an agent, and so a connection, of its own.
    pub fn new(url: &str, content_type: &'static str, headers: Vec<(String, String)>, config: &AgentConfig) -> Self {
        HttpTransport {
            agent: config.agent(),
            url: url.trim_end_matches('/').to_string(),
            content_type,
            headers,
            cookies: Vec::new(),
            follow_redirects: true,
            connect_within: None,
            sign_in: None,
            gzip: None,
        }
    }

    /// Gzips every body at `gzip`'s level, or sends each plain when it is `None`.
    pub fn compressing(mut self, gzip: Option<IgzipLevel>) -> Self {
        self.gzip = gzip;
        self
    }

    /// Signs every request in with `sign_in`'s token. A request whose token is refused with a 401 is sent once more
    /// with a new token when `sign_in` says one is worth asking for.
    pub(crate) fn signed_in(mut self, sign_in: SharedSignIn) -> Self {
        self.sign_in = Some(sign_in);
        self
    }

    /// Sends later requests under `url`. A new address is another service, so the cookies the old one set go.
    pub(crate) fn rebase(&mut self, url: &str) {
        let url = url.trim_end_matches('/');
        if self.url != url {
            self.url = url.to_string();
            self.cookies.clear();
        }
    }

    /// Gives up on a connection that has not opened within `within`, so a request can move on to another address.
    pub(crate) fn with_connect_within(mut self, within: Duration) -> Self {
        self.connect_within = Some(within);
        self
    }

    /// Hands a 3xx to the protocol as the answer, rather than following it.
    pub(crate) fn without_redirects(mut self) -> Self {
        self.follow_redirects = false;
        self
    }
}

impl Transport for HttpTransport {
    fn post(&mut self, path: &str, body: &[u8], budget: Duration) -> Result<Response, IoError> {
        // Gzipped once, before the sign-in loop, so a second try with a new token sends the same bytes.
        let gzipped = self.gzip.map(|level| super::gzip::gzip(body, level));
        let body = gzipped.as_deref().unwrap_or(body);
        let Some(sign_in) = self.sign_in.clone() else {
            return self.send(path, body, budget, &[]);
        };
        let deadline = Instant::now() + budget;
        let left = || deadline.saturating_duration_since(Instant::now());
        let url = format!("{}{path}", self.url);
        let mut auth = sign_in
            .lock()
            .authorize(&self.agent, super::client_credentials::SIGN_IN_TIMEOUT, &url)?;
        let mut asked_again = false;
        loop {
            let answer = super::api::Answer::from(self.send(path, body, left(), &auth)?);
            let mut sign_in = sign_in.lock();
            if answer.status != 401 {
                sign_in.used(&answer);
                return Ok(answer.into());
            }
            if asked_again {
                return Ok(answer.into());
            }
            asked_again = true;
            // Another sender may have replaced the token this request carried: that one is not the token refused.
            let now = sign_in.authorize(&self.agent, super::client_credentials::SIGN_IN_TIMEOUT, &url)?;
            if now == auth && !sign_in.refused(&answer) {
                return Ok(answer.into());
            }
            auth = if now == auth {
                sign_in.authorize(&self.agent, super::client_credentials::SIGN_IN_TIMEOUT, &url)?
            } else {
                now
            };
            // A sign-in can spend what the request had left, and a request sent with no time cannot land.
            if left().is_zero() {
                return Ok(answer.into());
            }
        }
    }
}

impl HttpTransport {
    /// POSTs `body` to `path` with the transport's headers and `auth`.
    fn send(
        &mut self,
        path: &str,
        body: &[u8],
        budget: Duration,
        auth: &[(String, String)],
    ) -> Result<Response, IoError> {
        let mut config = self
            .agent
            .post(format!("{}{path}", self.url))
            .header("Content-Type", self.content_type)
            .config()
            .timeout_global(Some(budget))
            .timeout_connect(self.connect_within.map(|within| within.min(budget)))
            // The protocol reads every status; an error status still carries the answer that says why.
            .http_status_as_error(false);
        if !self.follow_redirects {
            config = config.max_redirects(0);
        }
        let mut req = config.build();
        for (name, value) in self.headers.iter().chain(auth) {
            req = req.header(name, value);
        }
        if self.gzip.is_some() {
            req = req.header("Content-Encoding", "gzip");
        }
        if !self.cookies.is_empty() {
            let jar: Vec<String> = self.cookies.iter().map(|(n, v)| format!("{n}={v}")).collect();
            req = req.header("Cookie", jar.join("; "));
        }
        let response = req
            .send(body)
            .map_err(|e| IoError::transient(format!("request failed: {e}")))?;
        for set in response.headers().get_all("set-cookie") {
            if let Ok(set) = set.to_str() {
                keep_cookie(&mut self.cookies, set);
            }
        }
        answered(response)
    }
}

/// Reads `response` whole, up to [`MAX_ANSWER_BYTES`].
pub(crate) fn answered(mut response: ureq::http::Response<ureq::Body>) -> Result<Response, IoError> {
    let status = response.status().as_u16();
    let headers = (response.headers().iter())
        .filter_map(|(name, value)| Some((name.as_str().to_string(), value.to_str().ok()?.to_string())))
        .collect();
    let body = response
        .body_mut()
        .with_config()
        .limit(MAX_ANSWER_BYTES)
        .read_to_vec()
        .map_err(|e| match e {
            // Only an answer to the request's items scales with them. An error page that large is a refusal
            // to retry whole, as it would be at any size, never a batch to halve.
            ureq::Error::BodyExceedsLimit(_) if (200..300).contains(&status) => {
                IoError::oversized(format!("the answer was larger than {} MiB", MAX_ANSWER_BYTES >> 20))
            }
            e => IoError::transient(format!("HTTP {status}: could not read the answer: {e}")),
        })?;
    Ok(Response { status, headers, body })
}

/// Takes one `Set-Cookie` value into `jar`: its name and value, which is all a client sends back. A cookie set to
/// expire now is removed; past [`MAX_COOKIES`] the oldest goes. Its other attributes scope it to a host and path, and a
/// transport talks to one service.
fn keep_cookie(jar: &mut Vec<(String, String)>, set: &str) {
    let mut parts = set.split(';');
    let Some((name, value)) = parts.next().and_then(|p| p.split_once('=')) else {
        return;
    };
    let (name, value) = (name.trim(), value.trim());
    if name.is_empty() {
        return;
    }
    jar.retain(|(n, _)| n != name);
    if parts.any(|a| a.trim().eq_ignore_ascii_case("max-age=0")) {
        return;
    }
    if jar.len() == MAX_COOKIES {
        jar.remove(0);
    }
    jar.push((name.to_string(), value.to_string()));
}

/// Each of `credentials`, a header's name and where its value lives, with the value this worker holds. `what` names
/// the connector for an operator reading the failure. A credential this worker cannot obtain is an error, never a
/// request sent without it.
pub fn credential_headers(
    what: &str,
    credentials: &[(String, crate::io::settings::SecretRef)],
    secrets: &HeldSecrets,
) -> Result<Vec<(String, String)>, IoError> {
    credentials
        .iter()
        .map(|(header, reference)| {
            Ok((
                header.clone(),
                credential(what, &format!("{header:?} header"), reference, secrets)?,
            ))
        })
        .collect()
}

/// The value of the credential `what` names `name`, refused as `credential_headers` refuses a header's.
pub(crate) fn credential(
    what: &str,
    name: &str,
    reference: &crate::io::settings::SecretRef,
    secrets: &HeldSecrets,
) -> Result<String, IoError> {
    let value = super::held(secrets, reference, what, name)?;
    // A header value cannot hold a line break, so one inside the value would fail every request, and only here can
    // the failure name the secret rather than the request.
    if value.chars().any(|c| c.is_control() && c != '\t') {
        return Err(IoError::transient(format!(
            "{what}'s {name} takes {}, whose value holds a line break or control character",
            reference.describe()
        )));
    }
    Ok(value)
}

/// The `Authorization` value signing in as `user` with the password the credential `what` names `password` holds,
/// refused as `credential` refuses one.
pub(crate) fn basic(
    what: &str,
    name: &str,
    user: &str,
    password: &crate::io::settings::SecretRef,
    secrets: &HeldSecrets,
) -> Result<String, IoError> {
    Ok(basic_authorization(user, &credential(what, name, password, secrets)?))
}

/// The `Authorization` value signing in as `user` with `password` (RFC 7617).
pub(crate) fn basic_authorization(user: &str, password: &str) -> String {
    format!(
        "Basic {}",
        crate::format::bytes_text::BytesForm::Base64.text(format!("{user}:{password}").as_bytes())
    )
}

/// How a connector's transports connect: `config`, and the TLS they speak in place of `config`'s own.
#[derive(Clone)]
pub struct AgentConfig {
    pub(crate) config: ureq::config::Config,
    tls: Arc<rustls::ClientConfig>,
}

impl AgentConfig {
    /// An agent that connects so, whose resolver names the host when it fails to resolve it. ureq's own TLS verifies
    /// a server by its roots alone, so [`SpeaksTls`] stands in for it.
    pub(crate) fn agent(&self) -> ureq::Agent {
        let connector = ConnectProxyConnector::default()
            .chain(TcpConnector::default())
            .chain(SpeaksTls(self.tls.clone()));
        ureq::Agent::with_parts(self.config.clone(), connector, Naming)
    }
}

#[cfg(test)]
impl AgentConfig {
    /// A client speaking no TLS of its own, straight to its service whatever proxy the environment names.
    pub(crate) fn direct() -> AgentConfig {
        AgentConfig {
            config: ureq::Agent::config_builder().proxy(None).build(),
            ..agent_config(None, &Default::default()).unwrap()
        }
    }
}

/// How a client's transports connect: the certificate they present, and what they verify the service against
/// (`io::trust`). Speaking no TLS of its own, no certificate.
///
/// A credential this worker cannot obtain is an error here, never a connection that silently falls back to
/// presenting nothing.
pub fn agent_config(tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<AgentConfig, IoError> {
    Ok(AgentConfig {
        config: Default::default(),
        tls: Arc::new(super::objects::client_config(tls, secrets)?),
    })
}

/// An agent on `config`, whose resolver names the host when it fails to resolve it. The leader's own clients and a
/// worker's to its leader are built here, on ureq's TLS.
pub(crate) fn agent(config: ureq::config::Config) -> ureq::Agent {
    ureq::Agent::with_parts(config, ureq::unversioned::transport::DefaultConnector::new(), Naming)
}

/// Speaks TLS as its configuration says over a connection to an `https` address, a proxy's among them.
#[derive(Debug)]
struct SpeaksTls(Arc<rustls::ClientConfig>);

impl<In: Connection> Connector<In> for SpeaksTls {
    type Out = Either<In, TlsTransport>;

    fn connect(&self, details: &ConnectionDetails, chained: Option<In>) -> Result<Option<Self::Out>, ureq::Error> {
        let Some(transport) = chained else { return Ok(None) };
        if !details.needs_tls() || transport.is_tls() {
            return Ok(Some(Either::A(transport)));
        }
        let host = details.uri.host().unwrap_or_default();
        let name = ServerName::try_from(host.trim_matches(['[', ']']).to_string())
            .map_err(|_| ureq::Error::Tls("the address names no host a certificate could"))?;
        let mut conn = rustls::ClientConnection::new(self.0.clone(), name)?;
        let mut sock = TransportAdapter::new(transport.boxed(), details.current_time.clone());
        sock.set_timeout(details.timeout);
        conn.complete_io(&mut sock)?;
        let config = details.config;
        Ok(Some(Either::B(TlsTransport {
            buffers: LazyBuffers::new(config.input_buffer_size(), config.output_buffer_size()),
            stream: rustls::StreamOwned::new(conn, sock),
        })))
    }
}

/// A connection [`SpeaksTls`] made.
struct TlsTransport {
    buffers: LazyBuffers,
    stream: rustls::StreamOwned<rustls::ClientConnection, TransportAdapter>,
}

impl std::fmt::Debug for TlsTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TlsTransport")
    }
}

impl Connection for TlsTransport {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        self.stream.sock.set_timeout(timeout);
        Ok(self.stream.write_all(&self.buffers.output()[..amount])?)
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        self.stream.sock.set_timeout(timeout);
        let read = self.stream.read(self.buffers.input_append_buf())?;
        self.buffers.input_appended(read);
        Ok(read > 0)
    }

    fn is_open(&mut self) -> bool {
        self.stream.sock.get_mut().is_open()
    }

    fn is_tls(&self) -> bool {
        true
    }
}

/// The platform's resolver, its failure naming the host. The platform's own error does not name the host, and can be
/// an error number that has nothing to do with names, such as "Device or resource busy".
#[derive(Debug)]
pub(crate) struct Naming;

impl ureq::unversioned::resolver::Resolver for Naming {
    fn resolve(
        &self,
        uri: &ureq::http::Uri,
        config: &ureq::config::Config,
        timeout: NextTimeout,
    ) -> Result<ureq::unversioned::resolver::ResolvedSocketAddrs, ureq::Error> {
        let host = uri.host().unwrap_or_default();
        let key = format!(
            "{:?} {host} {:?} {:?}",
            uri.scheme_str(),
            uri.port_u16(),
            config.ip_family()
        );
        if let Some((at, addrs)) = RESOLVED.lock().get(&key)
            && at.elapsed() < RESOLVED_FOR
        {
            return Ok(addrs.clone());
        }
        let addrs = ureq::unversioned::resolver::DefaultResolver::default()
            .resolve(uri, config, timeout)
            .map_err(|e| match e {
                ureq::Error::Io(e) => {
                    ureq::Error::Io(std::io::Error::new(e.kind(), format!("could not resolve {host}: {e}")))
                }
                e => e,
            })?;
        let mut resolved = RESOLVED.lock();
        resolved.retain(|_, (at, _)| at.elapsed() < RESOLVED_FOR);
        resolved.insert(key, (Instant::now(), addrs.clone()));
        Ok(addrs)
    }
}

/// How long a host's addresses are used before it is looked up again, so a host whose addresses change is reached at
/// the old ones for up to that long. Every request resolves its host, even an address, and ureq's lookup under a
/// timeout starts a thread for each.
const RESOLVED_FOR: Duration = Duration::from_secs(30);

/// Each host's addresses and when they were looked up, for every agent in the process. Failures are not kept.
static RESOLVED: std::sync::LazyLock<
    Mutex<HashMap<String, (Instant, ureq::unversioned::resolver::ResolvedSocketAddrs)>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    use super::*;
    use crate::io::api::{Answer, Authorize};

    #[test]
    fn said_quotes_the_start_of_a_body_on_one_line() {
        assert_eq!(said(b" not\r\nfound\n"), "not  found");
        let long = vec![b'a'; QUOTED + 1];
        assert_eq!(said(&long), format!("{}...", "a".repeat(QUOTED)));
    }

    /// A destination's builder takes its name, its id for the throttled time, and its stall time from the destination.
    #[test]
    fn a_destinations_builder_takes_what_the_destination_says() {
        use crate::io::settings::{Address, DestinationKind, HttpDestinationConfig, Newlines, RequestBody};
        let d = DestinationConfig {
            refused: Default::default(),
            id: DestId::new(7),
            name: "intake".into(),
            kind: DestinationKind::Http(HttpDestinationConfig {
                address: Address::new("http://collector/in"),
                body: RequestBody::Lines,
                payload: crate::plan::config::Payload::Record,
                newlines: Newlines::Escape,
                gzip: None,
                headers: Vec::new(),
                credentials: Vec::new(),
                in_flight: 1,
                max_request_bytes: 1024,
            }),
            on_reject: crate::plan::config::Answer::Block,
            tls: None,
            stall_after: Duration::from_secs(42),
        };
        let metrics = MetricsHandle::new(Arc::new(crate::metrics::Metrics::new()), "egress-7");
        let b = HttpDestinationBuilder::for_destination(crate::io::elastic::Elastic::new("logs"), &d, metrics);
        assert_eq!(&*b.subject, "intake");
        assert_eq!(b.stall_after, Duration::from_secs(42));
        assert_eq!(b.throttle.map(|t| t.destination), Some("7".to_string()));
    }

    /// A host that does not resolve is named in the error, whatever the platform says of it.
    #[test]
    fn a_host_that_does_not_resolve_is_named() {
        let agent = agent(ureq::Agent::config_builder().proxy(None).build());
        // The trailing dot keeps a resolver from trying the name under its search domains, where a wildcard answers.
        let e = agent.get("http://es.nowhere.invalid.:9200/").call().unwrap_err();
        assert!(e.to_string().contains("could not resolve es.nowhere.invalid"), "{e}");
    }

    /// Returns the addresses `Naming` resolves `url` to.
    fn named(url: &str) -> Result<Vec<std::net::SocketAddr>, ureq::Error> {
        let config = ureq::Agent::config_builder().build();
        let resolved =
            ureq::unversioned::resolver::Resolver::resolve(&Naming, &url.parse().unwrap(), &config, Default::default());
        resolved.map(|addrs| addrs.to_vec())
    }

    /// A host looked up within `RESOLVED_FOR` gets the addresses it got then, and one looked up longer ago is looked
    /// up again.
    #[test]
    fn a_host_is_looked_up_again_only_once_its_addresses_are_old() {
        let kept: ureq::unversioned::resolver::ResolvedSocketAddrs = {
            let mut addrs = ureq::unversioned::resolver::Resolver::empty(&Naming);
            addrs.push("192.0.2.7:9200".parse().unwrap());
            addrs
        };
        let key = |host: &str| {
            format!(
                "{:?} {host} {:?} {:?}",
                Some("http"),
                Some(9200),
                ureq::config::IpFamily::Any
            )
        };
        let mut resolved = RESOLVED.lock();
        resolved.insert(key("fresh.nowhere.invalid."), (Instant::now(), kept.clone()));
        resolved.insert(key("old.nowhere.invalid."), (Instant::now() - RESOLVED_FOR, kept));
        drop(resolved);
        assert_eq!(
            named("http://fresh.nowhere.invalid.:9200/").unwrap(),
            ["192.0.2.7:9200".parse().unwrap()]
        );
        let e = named("http://old.nowhere.invalid.:9200/").unwrap_err();
        assert!(e.to_string().contains("could not resolve old.nowhere.invalid"), "{e}");
    }

    /// One request as a service got it.
    #[derive(Debug, PartialEq)]
    struct Received {
        encoding: Option<String>,
        body: Vec<u8>,
    }

    /// A service on 127.0.0.1 answering 204 to one request, and handing it over.
    fn serve_one() -> (String, std::sync::mpsc::Receiver<Received>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (conn, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(conn);
            let (mut length, mut encoding) = (0, None);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap_or((line, ""));
                match name.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse().unwrap(),
                    "content-encoding" => encoding = Some(value.trim().to_string()),
                    _ => {}
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let _ = write!(
                reader.into_inner(),
                "HTTP/1.1 204 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            tx.send(Received { encoding, body }).unwrap();
        });
        (url, rx)
    }

    /// What gzipping at `gzip` makes of a posted body, as the service gets it.
    fn sent(gzip: Option<IgzipLevel>) -> Received {
        let (url, got) = serve_one();
        let config = AgentConfig::direct();
        let mut t = HttpTransport::new(&url, "application/json", Vec::new(), &config).compressing(gzip);
        assert_eq!(t.post("/x", b"[1,2,3]", Duration::from_secs(5)).unwrap().status, 204);
        got.recv_timeout(Duration::from_secs(5)).unwrap()
    }

    #[test]
    fn a_gzip_transport_sends_the_body_gzipped_and_says_so() {
        let got = sent(Some(IgzipLevel::DEFAULT));
        assert_eq!(got.encoding.as_deref(), Some("gzip"));
        let mut plain = Vec::new();
        flate2::read::GzDecoder::new(got.body.as_slice())
            .read_to_end(&mut plain)
            .unwrap();
        assert_eq!(plain, b"[1,2,3]");
    }

    #[test]
    fn a_transport_without_compression_sends_the_body_as_it_is() {
        assert_eq!(
            sent(None),
            Received {
                encoding: None,
                body: b"[1,2,3]".to_vec()
            }
        );
    }

    /// A sign-in handing out `token-1`, `token-2`, ... and saying a refused token is worth replacing when `replace`.
    struct Tokens {
        issued: usize,
        replace: bool,
        refusals: Arc<Mutex<usize>>,
    }

    impl Authorize for Tokens {
        fn authorize(&mut self, _: &ureq::Agent, _: Duration, _: &str) -> Result<Vec<(String, String)>, IoError> {
            if self.issued == 0 {
                self.issued = 1;
            }
            Ok(vec![("Authorization".into(), format!("Bearer token-{}", self.issued))])
        }

        fn refused(&mut self, _: &Answer) -> bool {
            *self.refusals.lock() += 1;
            self.issued += 1;
            self.replace
        }

        fn used(&mut self, _: &Answer) {}
    }

    /// A service on 127.0.0.1 answering 401 to every request whose token is not one of `good`, 204 to the rest, and
    /// keeping the token each request carried.
    fn serve(good: &'static [&'static str]) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut reader = BufReader::new(conn.unwrap());
                let (mut length, mut token) = (0, String::new());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some(v) = lower.strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                    if lower.starts_with("authorization: bearer ") {
                        token = line["authorization: bearer ".len()..].to_string();
                    }
                }
                let mut body = vec![0; length];
                let _ = reader.read_exact(&mut body);
                let status = if good.contains(&token.as_str()) { 204 } else { 401 };
                log.lock().push(token);
                let mut conn = reader.into_inner();
                let _ = write!(
                    conn,
                    "HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        });
        (url, seen)
    }

    fn transport(url: &str, replace: bool) -> (HttpTransport, Arc<Mutex<usize>>) {
        let refusals = Arc::new(Mutex::new(0));
        let sign_in: SharedSignIn = Arc::new(Mutex::new(Box::new(Tokens {
            issued: 0,
            replace,
            refusals: refusals.clone(),
        })));
        let config = AgentConfig::direct();
        (
            HttpTransport::new(url, "application/json", Vec::new(), &config).signed_in(sign_in),
            refusals,
        )
    }

    #[test]
    fn a_refused_token_worth_replacing_is_replaced_and_the_request_sent_once_more() {
        let (url, seen) = serve(&["token-2"]);
        let (mut t, refusals) = transport(&url, true);
        let response = t.post("/x", b"[]", Duration::from_secs(5)).unwrap();
        assert_eq!(response.status, 204);
        assert_eq!(*seen.lock(), ["token-1", "token-2"]);
        assert_eq!(*refusals.lock(), 1);
    }

    #[test]
    fn a_refused_token_not_worth_replacing_is_the_answer() {
        let (url, seen) = serve(&[]);
        let (mut t, _) = transport(&url, false);
        assert_eq!(t.post("/x", b"[]", Duration::from_secs(5)).unwrap().status, 401);
        assert_eq!(seen.lock().len(), 1);
    }

    #[test]
    fn a_request_is_sent_again_at_most_once() {
        let (url, seen) = serve(&[]);
        let (mut t, _) = transport(&url, true);
        assert_eq!(t.post("/x", b"[]", Duration::from_secs(5)).unwrap().status, 401);
        assert_eq!(*seen.lock(), ["token-1", "token-2"]);
    }

    #[test]
    fn a_token_another_sender_already_replaced_is_not_refused_again() {
        let (url, seen) = serve(&["token-2"]);
        let (mut a, refusals) = transport(&url, true);
        let mut b = HttpTransport::new(&url, "application/json", Vec::new(), &AgentConfig::direct())
            .signed_in(a.sign_in.clone().unwrap());
        // `b` carries token-1 to a service that refuses it, after `a` has already had it replaced.
        assert_eq!(a.post("/x", b"[]", Duration::from_secs(5)).unwrap().status, 204);
        let stale = vec![("Authorization".to_string(), "Bearer token-1".to_string())];
        assert_eq!(b.send("/x", b"[]", Duration::from_secs(5), &stale).unwrap().status, 401);
        assert_eq!(b.post("/x", b"[]", Duration::from_secs(5)).unwrap().status, 204);
        assert_eq!(*refusals.lock(), 1, "only the first refusal replaced the token");
        assert_eq!(*seen.lock(), ["token-1", "token-2", "token-1", "token-2"]);
    }

    /// A request whose sign-in was refused rejects each of its rows as `SignInRefused`, so egress names the credentials
    /// beside each.
    #[test]
    fn a_refused_sign_in_refuses_each_row_as_one() {
        let mut round = Round::new(Duration::from_secs(1), Arc::from("out"), Arc::default());
        let mut group = Group {
            route: String::new(),
            part: 0,
            pending: vec![(), ()],
            sent_index: vec![3, 5],
            bytes: 0,
        };
        round
            .failed("the cluster", &mut group, IoError::of_status(401, "HTTP 401".into()))
            .unwrap();
        let refused: Vec<_> = round.rejections.iter().map(|r| (r.doc, r.kind)).collect();
        assert_eq!(
            refused,
            [(3, RejectionKind::SignInRefused), (5, RejectionKind::SignInRefused)]
        );
        assert!(group.pending.is_empty());
    }
}
