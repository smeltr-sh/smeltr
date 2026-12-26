//! How a receiver takes and answers the requests of Elasticsearch clients (`io::elastic_receiver`).

use super::*;

/// `body` as JSON, from a server that names itself Elasticsearch.
fn elastic_json(status: StatusCode, body: Vec<u8>) -> Response {
    elastic_named(json(status, body))
}

/// `answer`, from a server that names itself Elasticsearch, which a client checks before it reads any answer.
fn elastic_named(mut answer: Response) -> Response {
    answer
        .headers_mut()
        .insert("x-elastic-product", HeaderValue::from_static("Elasticsearch"));
    answer
}

pub(super) fn elastic_error(status: StatusCode, kind: &str, reason: &str) -> Response {
    elastic_json(status, elastic_receiver::error(status.as_u16(), kind, reason))
}

/// An answer's bytes and what they hold, until the answer is sent.
struct Answering(Vec<u8>, MemoryGrant);

impl AsRef<[u8]> for Answering {
    fn as_ref(&self) -> &[u8] {
        debug_assert!(self.1.bytes() >= self.0.capacity(), "an answer holds its room");
        &self.0
    }
}

impl From<elastic_receiver::Invalid> for Box<Response> {
    fn from(invalid: elastic_receiver::Invalid) -> Self {
        Box::new(elastic_error(StatusCode::BAD_REQUEST, invalid.kind, &invalid.reason))
    }
}

/// A sender refused for its credentials, told each scheme it may present them in.
pub(super) fn elastic_refused(reason: &str) -> Response {
    let mut refused = elastic_error(StatusCode::UNAUTHORIZED, "security_exception", reason);
    refused.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"security\", ApiKey, Bearer"),
    );
    refused
}

/// What a receiver says of the cluster it names itself as, to a sender with a token.
pub(super) async fn elastic_about(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    about: fn() -> Vec<u8>,
) -> Response {
    match server.token(&headers) {
        Token::Admitted { .. } => elastic_json(StatusCode::OK, about()),
        refused => server.shared.answered(server.answer(Outcome::Refused(refused)), peer),
    }
}

/// Any other path, to a sender with a token.
pub(super) async fn elastic_unknown(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    if let refused @ (Token::Missing | Token::Malformed | Token::Unknown) = server.token(&headers) {
        return server.shared.answered(server.answer(Outcome::Refused(refused)), peer);
    }
    let reason = format!("a receiver serves `/_bulk` and `/{{index}}/_bulk`, not {}", uri.path());
    server.shared.answered(
        elastic_error(StatusCode::NOT_FOUND, "resource_not_found_exception", &reason),
        peer,
    )
}

pub(super) async fn elastic_bulk(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    elastic_take(&server, peer, None, &query, &headers, body).await
}

pub(super) async fn elastic_bulk_into(
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    axum::extract::Path(index): axum::extract::Path<String>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    elastic_take(&server, peer, Some(&index), &query, &headers, body).await
}

/// A bulk request, its documents filed under the index its path names and the pipeline its query names where an
/// action names neither, answered with an item per action once its documents are delivered.
async fn elastic_take(
    server: &Server,
    peer: SocketAddr,
    index: Option<&str>,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
    body: axum::body::Body,
) -> Response {
    let started = Instant::now();
    // The answer `cut` writes as it reads each action, and what it holds, until it is sent once its documents are
    // delivered.
    let answered = Mutex::new(None);
    let defaults = elastic_receiver::Defaults {
        index: index.map(str::to_string),
        pipeline: query.get("pipeline").cloned(),
    };
    let filter = elastic_receiver::Filter::of(query.get("filter_path").map(String::as_str));
    let cut = |body: Vec<u8>, holding: &mut Holding<'_>| {
        let read = body.len();
        let hold = |room: usize| match read + room {
            all if all > server.decodes() => Err(Box::new(server.answer(Outcome::TooLarge))),
            all => holding.hold(all).map_err(|outcome| Box::new(server.answer(outcome))),
        };
        let (documents, answer) = elastic_receiver::read(body, defaults, &filter, hold)?;
        *answered.lock() = Some((holding.split(answer.items.capacity()), answer));
        Ok(Cutter::Documents(documents))
    };
    let answer = |outcome| match (outcome, answered.lock().take()) {
        (Outcome::Delivered, Some((held, answer))) => {
            let json = Answering(answer.json(started.elapsed()), held);
            let mut answer = Response::new(axum::body::Body::from(Bytes::from_owner(json)));
            answer
                .headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
            elastic_named(answer)
        }
        (outcome, _) => server.answer(outcome),
    };
    take_in(server, peer, headers, Ok(None), Incoming::Http(body), cut, answer).await
}
