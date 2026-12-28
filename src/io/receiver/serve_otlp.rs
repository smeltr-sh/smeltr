//! How a receiver takes and answers OTLP exports, over HTTP and gRPC (`io::otlp`), and shares one port between signals.

use super::*;

/// The OTLP receivers of one address: one server on its socket, which hands each export to the receiver of its
/// signal, as an exporter sends every signal to one port. It stops with the last of them.
pub(super) struct OtlpPort {
    receivers: Arc<OtlpReceivers>,
    /// Dropped with the port, which ends its server.
    _serving: Serving,
}

/// The receivers of a port, by the signal each takes, and `None` for one that is not open.
#[derive(Default)]
pub(super) struct OtlpReceivers(pub(super) Mutex<HashMap<Signal, Option<Arc<Server>>>>);

impl OtlpReceivers {
    fn of(&self, signal: Signal) -> Option<Arc<Server>> {
        self.0.lock().get(&signal).cloned().flatten()
    }

    fn servers(&self) -> Vec<Arc<Server>> {
        self.0.lock().values().flatten().cloned().collect()
    }

    /// Answers an export of `signal`, which no open receiver takes. 503 has the exporter retry until the signal's
    /// receiver opens. A signal without a receiver is answered 404, which gRPC calls UNIMPLEMENTED, as an OpenTelemetry
    /// Collector answers a signal it has no pipeline for, and the exporter drops the export.
    fn not_taken(&self, signal: Signal, wire: Wire) -> Response {
        let signal_name = signal.name();
        let (status, why) = if self.0.lock().contains_key(&signal) {
            let why = format!("the receiver that takes {signal_name} is not open; send the export again");
            (StatusCode::SERVICE_UNAVAILABLE, why)
        } else {
            let why = format!("no receiver on this port takes {signal_name}");
            (StatusCode::NOT_FOUND, why)
        };
        otlp_refused(status, &why, wire)
    }
}

/// What arrives at an OTLP port is offered to the receiver of each signal it serves: a read is not yet an export of
/// any one signal.
impl RawTap for OtlpReceivers {
    fn watching(&self) -> bool {
        self.servers().iter().any(|s| s.shared.watching())
    }

    fn offer(&self, read: RawRead<'_>) {
        for server in self.servers() {
            server.shared.offer(read);
        }
    }
}

/// The OTLP receivers of each address, and the port that serves them once one is open.
type OtlpPorts = HashMap<SocketAddr, (Arc<OtlpReceivers>, Weak<OtlpPort>)>;

/// The addresses this process has OTLP receivers on.
pub(super) fn otlp_ports() -> &'static Mutex<OtlpPorts> {
    static PORTS: OnceLock<Mutex<OtlpPorts>> = OnceLock::new();
    PORTS.get_or_init(Default::default)
}

impl OtlpPort {
    /// `server`, a receiver of `signal`, on `config`'s address: on the port another signal's receiver serves there,
    /// or on one it starts. A port is served as the receiver that started it says, since the config plane holds the
    /// receivers of one port to one address, certificate and connection limits.
    pub(super) fn join(
        config: &ReceiverConfig,
        signal: Signal,
        server: Arc<Server>,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
    ) -> Result<Joined, IoError> {
        let mut ports = otlp_ports().lock();
        let (receivers, serving) = ports.entry(config.listen).or_default();
        let port = match serving.upgrade() {
            Some(port) => port,
            None => {
                let port = Arc::new(OtlpPort::serve(config, receivers.clone(), tls, secrets)?);
                *serving = Arc::downgrade(&port);
                port
            }
        };
        let mut receivers = port.receivers.0.lock();
        if receivers.get(&signal).is_some_and(Option::is_some) {
            return Err(IoError::transient(format!(
                "another receiver takes {} on {} still",
                signal.name(),
                config.listen
            )));
        }
        receivers.insert(signal, Some(server.clone()));
        drop(receivers);
        Ok(Joined { port, signal, server })
    }

    fn serve(
        config: &ReceiverConfig,
        receivers: Arc<OtlpReceivers>,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
    ) -> Result<OtlpPort, IoError> {
        use axum::routing::{get, post};

        let listener = TcpListener::from(bound(config.listens())?);
        let tls = http_tls(tls, secrets)?;
        let mut router = axum::Router::new().route(HEALTH_PATH, get(otlp_health));
        for signal in [Signal::Logs, Signal::Metrics, Signal::Traces] {
            router = router
                .route(
                    otlp::http_path(signal),
                    post(move |State(receivers), peer, headers, body| {
                        otlp_export(signal, receivers, peer, headers, body)
                    }),
                )
                .route(
                    otlp::grpc_path(signal),
                    post(move |State(receivers), peer, headers, body| {
                        otlp_grpc(signal, receivers, peer, headers, body)
                    }),
                );
        }
        let server = serve_router(
            listener,
            tls,
            router.with_state(receivers.clone()),
            config.listen,
            "receiver",
            Some(receivers.clone()),
            config.connections,
        )?;
        Ok(OtlpPort {
            receivers,
            _serving: Serving::Server(server),
        })
    }
}

/// A receiver's place on its OTLP port, given up when the receiver stops.
pub(super) struct Joined {
    port: Arc<OtlpPort>,
    signal: Signal,
    server: Arc<Server>,
}

impl Drop for Joined {
    fn drop(&mut self) {
        let mut receivers = self.port.receivers.0.lock();
        if receivers
            .get(&self.signal)
            .is_some_and(|s| s.as_ref().is_some_and(|s| Arc::ptr_eq(s, &self.server)))
        {
            receivers.insert(self.signal, None);
        }
    }
}

/// An OTLP/HTTP export of `signal`, read in the encoding its `Content-Type` names and answered in it.
async fn otlp_export(
    signal: Signal,
    receivers: Arc<OtlpReceivers>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    let encoding = otlp::Encoding::of(content_type);
    let wire = Wire::Http(encoding.unwrap_or_default());
    let Some(server) = receivers.of(signal) else {
        return receivers.not_taken(signal, wire);
    };
    // OTLP names no channel; a body in an encoding it does not have is refused unread.
    let named = match encoding {
        Some(_) => Ok(None),
        None => Err(Box::new(otlp_answer(
            &server,
            Outcome::Unsupported(format!(
                "an export is sent as application/x-protobuf or application/json, not as {}",
                content_type.unwrap_or("nothing")
            )),
            wire,
        ))),
    };
    take_in(
        &server,
        peer,
        &headers,
        named,
        Incoming::Http(body),
        |body, _| otlp_cut(&server, signal, body, wire),
        |outcome| otlp_answer(&server, outcome, wire),
    )
    .await
}

/// An OTLP/gRPC export of `signal`: one `Export*ServiceRequest`, its status answered in gRPC's trailers.
async fn otlp_grpc(
    signal: Signal,
    receivers: Arc<OtlpReceivers>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    // gRPC answers a request it did not frame with HTTP's own status, since its sender reads no trailers.
    if !otlp::is_grpc(content_type) {
        let why = format!(
            "a gRPC export is sent as {}, not as {}",
            otlp::GRPC_CONTENT_TYPE,
            content_type.unwrap_or("nothing")
        );
        let refused = (StatusCode::UNSUPPORTED_MEDIA_TYPE, why).into_response();
        return match receivers.of(signal) {
            Some(server) => server.shared.answered(refused, peer),
            None => refused,
        };
    }
    let Some(server) = receivers.of(signal) else {
        return receivers.not_taken(signal, Wire::Grpc);
    };
    take_in(
        &server,
        peer,
        &headers,
        Ok(None),
        Incoming::Grpc(body),
        |body, _| otlp_cut(&server, signal, body, Wire::Grpc),
        |outcome| otlp_answer(&server, outcome, Wire::Grpc),
    )
    .await
}

/// An export as one payload, refused with 413 where it would hold more while it is decoded than a request decodes
/// within, which its wire form says before it is taken. One that does not read is taken, and decoding notes why.
fn otlp_cut(server: &Server, signal: Signal, body: Vec<u8>, wire: Wire) -> Result<Cutter, Box<Response>> {
    if let Some(why) = otlp::too_large(signal, wire.encoding(), &body, server.decodes()) {
        let why = format!("{why}; send it in smaller exports");
        return Err(Box::new(otlp_refused(StatusCode::PAYLOAD_TOO_LARGE, &why, wire)));
    }
    Ok(payload(body, wire.encoding().content_type()))
}

/// Whether every open receiver on an OTLP port takes exports, as [`health`] answers for one.
async fn otlp_health(State(receivers): State<Arc<OtlpReceivers>>) -> Response {
    let servers = receivers.servers();
    match servers.iter().find(|s| !s.shared.ready()) {
        Some(busy) => busy.answer(Outcome::Busy),
        None if servers.is_empty() => otlp_refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "stopping",
            Wire::Http(otlp::Encoding::Protobuf),
        ),
        None => StatusCode::OK.into_response(),
    }
}

/// How an OTLP export arrived, and so how it is answered.
#[derive(Clone, Copy)]
pub(super) enum Wire {
    /// OTLP/HTTP, in this encoding.
    Http(otlp::Encoding),
    /// OTLP/gRPC, whose messages are protobuf.
    Grpc,
}

impl Wire {
    fn encoding(self) -> otlp::Encoding {
        match self {
            Wire::Http(encoding) => encoding,
            Wire::Grpc => otlp::Encoding::Protobuf,
        }
    }
}

/// An OTLP answer, as `wire` answers: an empty partial success once delivered, and otherwise a `Status` naming why,
/// which the spec has every 4xx and 5xx carry. 503 is one an exporter retries; 400 one it drops.
pub(super) fn otlp_answer(server: &Server, outcome: Outcome, wire: Wire) -> Response {
    let (status, why) = match outcome {
        Outcome::Delivered | Outcome::Acked(_) => {
            return match wire {
                Wire::Http(encoding) => encoded(StatusCode::OK, encoding, otlp::delivered(encoding)),
                Wire::Grpc => grpc_answer(
                    0,
                    "",
                    Some(otlp::grpc_framed(&otlp::delivered(otlp::Encoding::Protobuf))),
                ),
            };
        }
        Outcome::Refused(_) => (StatusCode::UNAUTHORIZED, "a receiver token is required".to_string()),
        Outcome::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, server.too_large()),
        // An exporter drops an export answered anything but 429, 502, 503 or 504, and one sent too slowly was never
        // taken.
        Outcome::Late => (StatusCode::SERVICE_UNAVAILABLE, late()),
        Outcome::Unreadable(why) => (StatusCode::BAD_REQUEST, why),
        Outcome::Unsupported(why) => (StatusCode::UNSUPPORTED_MEDIA_TYPE, why),
        Outcome::Busy => (StatusCode::SERVICE_UNAVAILABLE, "busy; send it again".to_string()),
    };
    otlp_refused(status, &why, wire)
}

/// An OTLP refusal with `status`, or over gRPC the code nearest it, naming `why`.
fn otlp_refused(status: StatusCode, why: &str, wire: Wire) -> Response {
    let encoding = match wire {
        Wire::Http(encoding) => encoding,
        // A `grpc-encoding` gRPC does not have is UNIMPLEMENTED, as gRPC names it.
        Wire::Grpc if status == StatusCode::UNSUPPORTED_MEDIA_TYPE => return grpc_answer(12, why, None),
        Wire::Grpc => return grpc_answer(otlp::code(status.as_u16()), why, None),
    };
    let answer = encoded(status, encoding, otlp::status(status.as_u16(), why, encoding));
    match status {
        StatusCode::SERVICE_UNAVAILABLE => retry_after(answer),
        StatusCode::UNAUTHORIZED => bearer(answer),
        _ => answer,
    }
}

fn encoded(status: StatusCode, encoding: otlp::Encoding, body: Vec<u8>) -> Response {
    let content_type = HeaderValue::from_static(encoding.content_type());
    (status, [(header::CONTENT_TYPE, content_type)], body).into_response()
}

/// A gRPC answer: HTTP 200, `message` where there is one, and `grpc-status` `code` naming `why`. With no message the
/// status is in the headers, which gRPC calls trailers-only; with one it follows the message as trailers.
pub(super) fn grpc_answer(code: i32, why: &str, message: Option<Vec<u8>>) -> Response {
    let mut status = HeaderMap::new();
    status.insert("grpc-status", HeaderValue::from(code));
    if !why.is_empty() {
        let why = HeaderValue::from_str(&grpc_message(why)).expect("percent-encoded text is a header value");
        status.insert("grpc-message", why);
    }
    let content_type = HeaderValue::from_static(otlp::GRPC_CONTENT_TYPE);
    let Some(message) = message else {
        let mut answer = (StatusCode::OK, [(header::CONTENT_TYPE, content_type)]).into_response();
        answer.headers_mut().extend(status);
        return answer;
    };
    let body = GrpcBody {
        message: Some(message.into()),
        trailers: Some(status),
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, content_type)],
        axum::body::Body::new(body),
    )
        .into_response()
}

/// `why` as `grpc-message` carries it: each byte outside printable ASCII, and `%`, percent-encoded.
fn grpc_message(why: &str) -> String {
    let mut encoded = String::with_capacity(why.len());
    for byte in why.bytes() {
        match byte {
            b' '..=b'~' if byte != b'%' => encoded.push(char::from(byte)),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// A gRPC answer's body: its one message, then the trailers that carry its status.
struct GrpcBody {
    message: Option<axum::body::Bytes>,
    trailers: Option<HeaderMap>,
}

impl axum::body::HttpBody for GrpcBody {
    type Data = axum::body::Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let frame = match this.message.take() {
            Some(message) => Some(http_body::Frame::data(message)),
            None => this.trailers.take().map(http_body::Frame::trailers),
        };
        std::task::Poll::Ready(frame.map(Ok))
    }
}

/// A gRPC request's one message, inflated where its prefix marks it compressed and its `grpc-encoding` is gzip, and
/// held as [`read_body`] holds a body.
pub(super) async fn read_grpc(
    body: axum::body::Body,
    headers: &HeaderMap,
    server: &Server,
) -> Result<(Vec<u8>, GrowingGrant), Outcome> {
    let named = headers.get("grpc-encoding").and_then(|v| v.to_str().ok());
    let header_says_gzip = gzip_named(named, "a gRPC message")?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(BODY_READ_SECS);
    let mut chunks = body.into_data_stream();
    let mut prefix = Vec::with_capacity(otlp::GRPC_PREFIX);
    let mut rest = Bytes::new();
    while prefix.len() < otlp::GRPC_PREFIX {
        let Some(mut chunk) = next_chunk(&mut chunks, deadline).await? else {
            return Err(Outcome::Unreadable(
                "a gRPC request carries one whole message".to_string(),
            ));
        };
        let wanted = (otlp::GRPC_PREFIX - prefix.len()).min(chunk.len());
        prefix.extend_from_slice(&chunk.split_to(wanted));
        rest = chunk;
    }
    let gzip = match prefix[0] {
        0 => false,
        1 if header_says_gzip => true,
        1 => {
            let why = "a gRPC message marked compressed names no grpc-encoding".to_string();
            return Err(Outcome::Unreadable(why));
        }
        other => {
            let why = format!("a gRPC message's prefix starts with {other}, which is neither 0 nor 1");
            return Err(Outcome::Unreadable(why));
        }
    };
    let length = u32::from_be_bytes([prefix[1], prefix[2], prefix[3], prefix[4]]) as usize;
    if length > server.max_request_bytes {
        return Err(Outcome::TooLarge);
    }
    read_into(chunks, rest, gzip, Some(length), Some(length), deadline, server).await
}

#[cfg(test)]
mod tests {
    use super::super::tests::http_config;
    use super::*;
    use crate::port::free_loopback;

    /// A receiver that cannot open leaves the OTLP port it shares to the others, and its own exporters retry.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_otlp_receiver_that_cannot_open_leaves_its_port_to_the_others() {
        let address = free_loopback();
        let of = |signal| ReceiverConfig {
            receiver: Receiver::Otlp(signal),
            listen: address,
            ..http_config(1024)
        };
        let (logs, metrics) = (of(Signal::Logs), of(Signal::Metrics));
        let open = |config: &ReceiverConfig| {
            super::super::open(
                config,
                None,
                &HeldSecrets::default(),
                &MemoryBank::new(INBOX_BYTES),
                Saved::new(&std::env::temp_dir(), "r"),
            )
            .unwrap()
        };
        let sent = |signal| {
            ureq::post(format!("http://{address}{}", otlp::http_path(signal)))
                .config()
                .http_status_as_error(false)
                .build()
                .content_type("application/json")
                .send("{}")
                .unwrap()
                .status()
                .as_u16()
        };
        inherited().lock().insert(logs.listens(), bind(logs.listens()).unwrap());
        refuse_senders(&metrics);
        let _logs = open(&logs);
        for _ in 0..2 {
            assert_eq!(sent(Signal::Logs), 200);
            assert_eq!(sent(Signal::Metrics), 503, "an exporter sends it again");
            refuse_senders(&metrics);
        }
        assert_eq!(sent(Signal::Traces), 404, "no receiver takes it");
        let _metrics = open(&metrics);
        assert_eq!(sent(Signal::Metrics), 200);
        inherited().lock().retain(|listen, _| listen.address != address);
    }
}
