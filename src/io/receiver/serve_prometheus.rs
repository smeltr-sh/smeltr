//! How a receiver takes and answers Prometheus remote-write requests (`io::prometheus`).

use super::*;

/// A remote_write request: a snappy-compressed `WriteRequest` of 1.0 or 2.0, refused unread when it is sent as
/// anything else. Its payload is its decompressed body, which transform decodes, so it is answered 202. A 2.0 one is
/// answered with what it holds as the scan before it is taken counts it: Prometheus counts a 2.0 write answered with
/// no counts as failed, though the specification lets a 202 name none.
pub(super) async fn prometheus_write(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let named = |name| headers.get(name).and_then(|v: &HeaderValue| v.to_str().ok());
    let unsupported = |why| Err(Box::new(server.answer(Outcome::Unsupported(why))));
    let content_type = named(header::CONTENT_TYPE);
    let named = match prometheus::readable(content_type) {
        Err(why) => unsupported(why),
        Ok(_) if !prometheus::is_snappy(named(header::CONTENT_ENCODING)) => unsupported(format!(
            "a remote_write request is compressed as snappy, not as {}",
            named(header::CONTENT_ENCODING).unwrap_or("nothing")
        )),
        Ok(_) => Ok(None),
    };
    let written = std::sync::OnceLock::new();
    let cut = |body, holding: &mut Holding<'_>| {
        prometheus_cut(&server, body, holding, content_type.unwrap_or_default(), &written)
    };
    take_in(&server, peer, &headers, named, Incoming::Snappy(body), cut, |outcome| {
        let delivered = matches!(outcome, Outcome::Delivered | Outcome::Acked(_));
        let mut answer = server.answer(outcome);
        if let (true, Some(Some(counts))) = (delivered, written.get()) {
            for (header, n) in prometheus::WRITTEN.into_iter().zip(*counts) {
                answer.headers_mut().insert(header, n.into());
            }
        }
        answer
    })
    .await
}

/// A request decompressed within what the receiver takes, as one payload filed under its content type, refused with 413
/// where it would hold more decoded than a request decodes within. The snappy header says what decompressing holds
/// before it starts, so the read budget takes that first, and the inbox counts the request as its decompressed body.
/// What a 2.0 request holds goes in `written`.
fn prometheus_cut(
    server: &Server,
    body: Vec<u8>,
    holding: &mut Holding<'_>,
    content_type: &str,
    written: &std::sync::OnceLock<Option<prometheus::Written>>,
) -> Result<Cutter, Box<Response>> {
    let refused = |outcome| Box::new(server.answer(outcome));
    let len = prometheus::decompressed_len(&body).map_err(|why| refused(Outcome::Unreadable(why)))?;
    if body.len().saturating_add(len) > server.decodes() {
        let why = format!(
            "a request holds {len} bytes decompressed, and this receiver holds at most {}; lower \
             max_samples_per_send in this remote_write's queue_config",
            server.decodes()
        );
        return Err(Box::new(
            (StatusCode::PAYLOAD_TOO_LARGE, format!("{why}\n")).into_response(),
        ));
    }
    holding.hold(body.len() + len).map_err(refused)?;
    let body = prometheus::decompress(&body).map_err(|why| refused(Outcome::Unreadable(why)))?;
    // A request that does not read is taken, and decoding notes why.
    if let Ok(version) = prometheus::readable(Some(content_type)) {
        let taken = prometheus::taken(&body, version, server.decodes()).map_err(|why| {
            let why = format!("{why}; lower max_samples_per_send in this remote_write's queue_config");
            Box::new((StatusCode::PAYLOAD_TOO_LARGE, format!("{why}\n")).into_response())
        })?;
        written.get_or_init(|| taken);
    }
    holding.counts(body.len());
    Ok(payload(body, content_type))
}
