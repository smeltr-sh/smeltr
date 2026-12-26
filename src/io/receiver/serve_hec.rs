//! How a receiver takes and answers the requests of Splunk's HTTP Event Collector (`io::hec`).

use super::*;
use crate::format::json::write_json_string;
use crate::format::json_scan::{Next, Reader};

/// A HEC answer: its text, and its code where HEC has one for it.
pub(super) fn hec_answer(status: StatusCode, code: Option<u16>, text: &str) -> Response {
    let mut body = match code {
        Some(code) => format!(r#"{{"code":{code},"text":"#).into_bytes(),
        None => br#"{"text":"#.to_vec(),
    };
    write_json_string(text.as_bytes(), &mut body);
    body.push(b'}');
    json(status, body)
}

/// A refused HEC body, naming the envelope at fault.
pub(super) fn hec_refused(invalid: hec::Invalid) -> Response {
    let mut body = format!(r#"{{"code":{},"#, invalid.code).into_bytes();
    if let Some(event) = invalid.event {
        body.extend_from_slice(format!(r#""invalid-event-number":{event},"#).as_bytes());
    }
    body.extend_from_slice(br#""text":"#);
    write_json_string(invalid.text.as_bytes(), &mut body);
    body.push(b'}');
    json(StatusCode::BAD_REQUEST, body)
}

pub(super) async fn hec_event(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let cut = |body, _: &mut Holding<'_>| {
        hec::Events::new(body)
            .map(Cutter::Events)
            .map_err(|invalid| Box::new(hec_refused(invalid)))
    };
    let named = hec_channel(&headers, &query);
    take_in(&server, peer, &headers, named, Incoming::Http(body), cut, |o| {
        server.answer(o)
    })
    .await
}

pub(super) async fn hec_raw(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let cut = |body: Vec<u8>, holding: &mut Holding<'_>| {
        if body.trim_ascii().is_empty() {
            return Err(Box::new(hec_refused(hec::Invalid::NO_DATA)));
        }
        let line_breaker = match (&server.speaks, query.get("sourcetype")) {
            (Speaks::Hec(sourcetypes), Some(sourcetype)) => sourcetypes.get(sourcetype),
            _ => None,
        };
        // An event per line where the sourcetype names no line breaker, as an indexer breaks one.
        let line_breaker = line_breaker.unwrap_or(LineBreaker::per_line()).clone();
        hold_framing(holding, &server, &body)?;
        // A body is at most `max_request_bytes`, so no event is longer than a frame may be and framing cannot fail.
        let framed = frame_whole(Framing::LineBreaker(line_breaker), server.max_request_bytes, body)
            .expect("a body within max_request_bytes");
        Ok(Cutter::Filed(framed, Arc::new(hec::raw_filed(&query))))
    };
    let named = hec_channel(&headers, &query);
    take_in(&server, peer, &headers, named, Incoming::Http(body), cut, |o| {
        server.answer(o)
    })
    .await
}

/// A forwarder's `httpout` request: S2S, compressed, its channels' streams ending with it. Answered once delivered,
/// as `httpout` asks after no `ackId`.
pub(super) async fn hec_s2s(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let Speaks::Hec(sourcetypes) = &server.speaks else {
        unreachable!("only a HEC receiver routes here")
    };
    let cut = |body: Vec<u8>, holding: &mut Holding<'_>| {
        let refused = |outcome| Box::new(server.answer(outcome));
        // What it holds past [`Server::decodes`] is never taken, so it is refused as too large rather than as busy.
        let hold = |bytes: usize| match bytes {
            bytes if bytes > server.decodes() => Err(Outcome::TooLarge),
            bytes => holding.hold(bytes),
        };
        let records = match s2s_receiver::httpout(&body, sourcetypes, server.max_request_bytes, hold) {
            Ok(records) => records,
            Err(s2s_receiver::HttpoutRefused::TooLarge) => return Err(refused(Outcome::TooLarge)),
            Err(s2s_receiver::HttpoutRefused::Malformed(why)) => return Err(refused(Outcome::Unreadable(why))),
            Err(s2s_receiver::HttpoutRefused::Held(outcome)) => return Err(refused(outcome)),
        };
        holding.counts(records.size());
        Ok(Cutter::Each(records))
    };
    take_in(&server, peer, &headers, Ok(None), Incoming::Httpout(body), cut, |o| {
        server.answer(o)
    })
    .await
}

/// The channel a HEC request names, or its refusal.
fn hec_channel(headers: &HeaderMap, query: &HashMap<String, String>) -> Result<Option<Arc<str>>, Box<Response>> {
    let header = headers.get("x-splunk-request-channel").map(HeaderValue::as_bytes);
    hec::channel(header, query.get("channel").map(String::as_str)).map_err(|invalid| Box::new(hec_refused(invalid)))
}

/// Whether each `ackId` a sender asks after on its channel is delivered. A sender whose token does not acknowledge
/// is told ACK is disabled, as Splunk tells it.
pub(super) async fn hec_ack(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    query: axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let answered = answer_ack(&server, query, headers, body).await;
    server.shared.answered(answered, peer)
}

/// [`hec_ack`]'s answer, before it is counted.
async fn answer_ack(
    server: &Server,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    match server.token(&headers) {
        Token::Admitted { acknowledges: true } => {}
        Token::Admitted { acknowledges: false } => {
            return hec_answer(StatusCode::BAD_REQUEST, Some(14), "ACK is disabled");
        }
        refused => return server.answer(Outcome::Refused(refused)),
    }
    let channel = match hec_channel(&headers, &query) {
        Ok(Some(channel)) => channel,
        Ok(None) => return hec_refused(hec::Invalid::NO_CHANNEL),
        Err(refused) => return *refused,
    };
    // Read as an event body is, within `maxRequestBytes` and the budget every request's reading shares.
    let encoding = headers.get(header::CONTENT_ENCODING).and_then(|v| v.to_str().ok());
    let (body, _reading) = match read_body(body, encoding, server).await {
        Ok(read) => read,
        Err(outcome) => return server.answer(outcome),
    };
    let Some(mut asked) = asked(&body) else {
        return hec_answer(StatusCode::BAD_REQUEST, Some(6), "Invalid data format");
    };
    // Each id once and sorted, before the lock is taken: the reader and every request wait on it.
    asked.sort_unstable();
    asked.dedup();
    let answered = server.shared.state.lock().acks.ask(&channel, &asked, Instant::now());
    // Sorted by the IDs' text, as HEC's answer lists them.
    let mut answered: Vec<(String, bool)> = (answered.into_iter())
        .map(|(id, done)| (id.to_string(), done))
        .collect();
    answered.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut body = br#"{"acks":{"#.to_vec();
    for (n, (id, done)) in answered.iter().enumerate() {
        let comma = if n > 0 { "," } else { "" };
        body.extend_from_slice(format!(r#"{comma}"{id}":{done}"#).as_bytes());
    }
    body.extend_from_slice(b"}}");
    json(StatusCode::OK, body)
}

/// The ids an ack poll asks after, `{"acks":[<id>, ...]}`, or `None` for a body that is not one.
fn asked(body: &[u8]) -> Option<Vec<u64>> {
    let mut r = Reader::new(body).ok()?;
    if r.value().ok()? != Next::Object {
        return None;
    }
    let mut acks = None;
    while let Some(key) = r.key().ok()? {
        if key != "acks" {
            r.skip().ok()?;
            continue;
        }
        if acks.is_some() || r.value().ok()? != Next::Array {
            return None;
        }
        let mut ids = Vec::new();
        while r.item().ok()? {
            match r.value().ok()? {
                Next::Number(id) => ids.push(id.parse().ok()?),
                _ => return None,
            }
        }
        acks = Some(ids);
    }
    if !r.end() {
        return None;
    }
    acks
}

#[cfg(test)]
mod tests {
    use super::super::tests::{server, with};
    use super::*;

    #[test]
    fn a_hec_receiver_takes_a_splunk_token() {
        let hec = server(Speaks::Hec(BTreeMap::new()), &["one"], INBOX_BYTES);
        assert_eq!(hec.token(&with("Splunk one")), Token::Admitted { acknowledges: false });
        assert_eq!(hec.token(&with("Bearer one")), Token::Malformed);
        assert_eq!(hec.token(&with("Splunk two")), Token::Unknown);
    }

    /// HEC answers in its own codes, which its clients read to decide whether to send again.
    #[tokio::test]
    async fn a_hec_receiver_answers_in_hecs_codes() {
        let hec = server(Speaks::Hec(BTreeMap::new()), &["one"], INBOX_BYTES);
        let read = |r: Response| async move {
            let status = r.status();
            let body = axum::body::to_bytes(r.into_body(), 1024).await.unwrap();
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
            (status.as_u16(), json["code"].as_i64())
        };
        assert_eq!(read(hec.answer(Outcome::Delivered)).await, (200, Some(0)));
        assert_eq!(read(hec.answer(Outcome::Refused(Token::Missing))).await, (401, Some(2)));
        assert_eq!(
            read(hec.answer(Outcome::Refused(Token::Malformed))).await,
            (401, Some(3))
        );
        assert_eq!(read(hec.answer(Outcome::Refused(Token::Unknown))).await, (403, Some(4)));
        assert_eq!(read(hec.answer(Outcome::Busy)).await, (503, Some(9)));
        assert_eq!(read(hec_refused(hec::Invalid::NO_DATA)).await, (400, Some(5)));
    }
}
