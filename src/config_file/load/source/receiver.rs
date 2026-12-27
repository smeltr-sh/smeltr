use super::super::shared::*;
use super::SourceSpec;
use crate::io::settings::Receiver;
use serde::{Deserialize, Serialize};

/// A source that listens for senders as `Kind` says, on the port, connection limits and TLS every receiver has, and
/// cuts a stream into records as `Framing` says.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReceiverSourceDto<Kind, Framing> {
    #[serde(flatten)]
    pub(crate) listener: ReceiverSettingsDto,
    #[serde(flatten)]
    pub(crate) connections: ConnectionLimitsDto,
    #[serde(flatten)]
    pub(crate) tls: ServedTlsDto,
    #[serde(flatten)]
    pub(crate) kind: Kind,
    #[serde(flatten)]
    pub(crate) framing: Framing,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

/// The framing of a receiver whose protocol marks where a record ends.
#[derive(Clone, Debug, Default, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoFramingDto {}

/// What one kind of receiver adds to the listener every receiver has.
pub(in super::super) trait ReceiverKindDto {
    type Framing;

    fn meta(&self) -> SourceMeta;
    fn receiver(&self, framing: &Self::Framing) -> Receiver;
    /// Checks only its own settings; whom it admits is checked before, by its tokens or its networks.
    fn check(&self, _: &SourceDto, _: &str, _: &ReceiverSettingsDto, _: &Self::Framing, _: &mut ItemErrors<'_>) {}
    fn answer_after_delivery(&self) -> bool {
        false
    }
    /// Each token's name, with the credential that holds it.
    fn tokens(&self) -> Vec<(&String, &SecretRefDto)> {
        Vec::new()
    }
    fn tokens_mut(&mut self) -> Vec<&mut SecretRefDto> {
        Vec::new()
    }
    /// The networks it admits senders from, for a kind whose senders present no token.
    fn allow_from(&self) -> Option<&[String]> {
        None
    }
    fn transport(&self) -> Transport {
        Transport::Tcp
    }
    fn encoding(&self) -> Encoding {
        Encoding::Fixed(encoding_rs::UTF_8)
    }
}

impl<Kind: ReceiverKindDto> SourceSpec for ReceiverSourceDto<Kind, Kind::Framing> {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let Self {
            listener,
            connections,
            tls,
            kind,
            framing,
            unknown: _,
        } = self;
        let what = format!("source {:?}", s.id);
        let transport = kind.transport();
        match kind.allow_from() {
            Some(networks) => check_socket_receiver(&what, listener, tls, networks, transport, errors),
            None => {
                let names: Vec<&String> = kind.tokens().into_iter().map(|(name, _)| name).collect();
                check_receiver(&what, listener, tls, &names, errors);
            }
        }
        check_connection_limits(&what, connections, transport == Transport::Tcp, errors);
        kind.check(s, &what, listener, framing, errors);
    }

    fn to_kind(&self) -> SourceKind {
        receiver_config(
            self.kind.receiver(&self.framing),
            self.kind.answer_after_delivery(),
            &self.listener,
            self.kind.tokens().into_iter(),
            to_connection_limits(&self.connections),
        )
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.kind.tokens().into_iter().map(|(_, r)| ("tokens", r)).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.kind.tokens_mut()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.tls())
    }

    fn loaded_tls(&self, of: &str) -> Option<Tls> {
        to_tls(&self.tls.tls(), of, Side::Server).map(|served| Tls {
            senders: to_senders(&self.tls),
            ..served
        })
    }

    fn receiver_port(&self) -> Option<u16> {
        Some(self.listener.port)
    }

    fn receiver_transport(&self) -> Transport {
        self.kind.transport()
    }

    fn declared_meta(&self) -> SourceMeta {
        self.kind.meta()
    }

    fn encoding(&self) -> Encoding {
        self.kind.encoding()
    }
}

/// A receiver speaking `receiver`, with what every receiver takes. It listens on `port` at every address of the host,
/// IPv4 and IPv6: `[::]`, which the receiver opens dual-stack. The worker that runs it narrows that to the address its
/// own startup settings name (`startup_config::worker_listen_address`), since an address is a fact about one host.
fn receiver_config<'a>(
    receiver: crate::io::settings::Receiver,
    answer_after_delivery: bool,
    listener: &ReceiverSettingsDto,
    tokens: impl Iterator<Item = (&'a String, &'a SecretRefDto)>,
    connections: crate::io::settings::ConnectionLimits,
) -> SourceKind {
    SourceKind::Receiver(crate::io::settings::ReceiverConfig {
        receiver,
        listen: std::net::SocketAddr::new(std::net::Ipv6Addr::UNSPECIFIED.into(), listener.port),
        tokens: tokens.map(|(k, r)| (k.clone(), to_secret_ref(r))).collect(),
        max_request_bytes: usize::try_from(listener.max_request_bytes.0).unwrap_or(usize::MAX),
        answer_after_delivery,
        connections,
    })
}

/// Whom a receiver admits by a sender's certificate besides its authorities. What does not read was refused at save.
fn to_senders(tls: &ServedTlsDto) -> crate::io::settings::Senders {
    crate::io::settings::Senders {
        fingerprints: tls
            .sender_fingerprints
            .iter()
            .filter_map(|f| crate::io::senders::Fingerprint::parse(f).ok())
            .collect(),
        names: tls.sender_names.iter().map(|n| n.trim().to_string()).collect(),
    }
}

/// What a receiver must be before it can listen: a port, an address that is one, a certificate to serve, and someone
/// it admits. With no token, authorities or sender fingerprints to admit a sender by, anyone who can reach the port
/// could send.
fn check_receiver(
    what: &str,
    listener: &ReceiverSettingsDto,
    tls: &ServedTlsDto,
    tokens: &[&String],
    errors: &mut ItemErrors<'_>,
) {
    let vouches = check_listener(what, listener, tls, errors);
    if tokens.is_empty() && !vouches {
        errors.at("tokens").push(format!(
            "{what} admits anyone who can reach its port; give it a token, trusted authorities a sender's certificate \
             must chain to, or fingerprints of the certificates it admits"
        ));
    }
    for name in tokens {
        if name.trim().is_empty() {
            errors
                .at("tokens")
                .push(format!("{what} names a token by a blank name"));
        }
    }
}

/// A receiver's connection limits. Only a receiver whose transport is `tcp` reads them.
fn check_connection_limits(what: &str, connections: &ConnectionLimitsDto, tcp: bool, errors: &mut ItemErrors<'_>) {
    let ConnectionLimitsDto {
        max_connections,
        max_connections_per_sender,
        idle_timeout_secs,
    } = connections;
    let set = [
        ("maxConnections", "max connections", max_connections.is_some()),
        (
            "maxConnectionsPerSender",
            "max connections per sender",
            max_connections_per_sender.is_some(),
        ),
        ("idleTimeoutSecs", "idle timeout seconds", idle_timeout_secs.is_some()),
    ];
    for (field, label, set) in set {
        if set && !tcp {
            errors.at(field).push(format!(
                "{what} sets `{label}`, which only TCP reads: over UDP no connection is held open"
            ));
        }
    }
    let most = ConnectionLimits::MOST as u64;
    if let Some(n) = max_connections
        && !(1..=most).contains(n)
    {
        errors.at("maxConnections").push(format!(
            "{what} holds up to {n} connections; `max connections` is between 1 and {most}"
        ));
    }
    if let Some(n) = max_connections_per_sender
        && !(1..=max_connections.unwrap_or(most)).contains(n)
    {
        errors.at("maxConnectionsPerSender").push(match max_connections {
            Some(max) => format!(
                "{what} holds up to {n} connections from one sender; `max connections per sender` is between 1 and its \
                 `max connections`, {max}"
            ),
            None => format!(
                "{what} holds up to {n} connections from one sender; `max connections per sender` is between 1 and {most}"
            ),
        });
    }
    if *idle_timeout_secs == Some(0) {
        errors.at("idleTimeoutSecs").push(format!(
            "{what} closes a connection idle for 0 seconds; `idle timeout seconds` is at least 1"
        ));
    }
}

/// Checks a socket receiver as [`check_receiver`] checks any receiver, except that the networks it admits senders
/// from stand in for tokens, since its senders present none. Over UDP it serves no TLS, so only its networks can admit
/// a sender.
fn check_socket_receiver(
    what: &str,
    listener: &ReceiverSettingsDto,
    tls: &ServedTlsDto,
    allow_from: &[String],
    transport: Transport,
    errors: &mut ItemErrors<'_>,
) {
    let vouches = check_listener(what, listener, tls, errors);
    if transport == Transport::Udp && tls.is_set() {
        errors.at("certificate").push(format!(
            "{what} takes UDP, which it serves without TLS; remove its TLS settings, or switch it to TCP to serve TLS"
        ));
    }
    let vouches = vouches && transport == Transport::Tcp;
    if allow_from.is_empty() && !vouches {
        errors.at("allowFrom").push(format!(
            "{what} admits anyone who can reach its port; give it the networks its senders connect from, trusted \
             authorities a sender's certificate must chain to, or fingerprints of the certificates it admits"
        ));
    }
    for block in allow_from {
        if block.trim().parse::<ipnetwork::IpNetwork>().is_err() {
            errors.at("allowFrom").push(format!(
                "{what} admits senders from {block:?}, which is not a network; give an address or a CIDR block, as \
                 10.0.0.0/8"
            ));
        }
    }
}

/// What every receiver's listener must be: a port, and a certificate to serve where it serves TLS. Whether its
/// authorities or sender fingerprints vouch for a sender, which then needs nothing else to be admitted.
fn check_listener(what: &str, listener: &ReceiverSettingsDto, tls: &ServedTlsDto, errors: &mut ItemErrors<'_>) -> bool {
    let ReceiverSettingsDto {
        port,
        max_request_bytes,
    } = listener;
    let blank = |v: &str| v.trim().is_empty();
    if *port == 0 {
        errors
            .at("port")
            .push(format!("{what} listens on port 0; give the `port` senders connect to"));
    }
    if tls.is_set() && tls.certificate.is_none() {
        errors.at("certificate").push(format!(
            "{what} serves TLS and names no certificate; a receiver serves one to every sender. Choose one from \
             the list"
        ));
    }
    if max_request_bytes.0 < MaxRequestBytes::MIN {
        errors.at("maxRequestBytes").push(format!(
            "{what} reads requests of up to {} bytes; `request size` is at least {}",
            max_request_bytes.0,
            MaxRequestBytes::MIN
        ));
    }
    for fingerprint in &tls.sender_fingerprints {
        if let Err(why) = crate::io::senders::Fingerprint::parse(fingerprint) {
            errors.at("senderFingerprints").push(format!(
                "{what} admits a sender by {fingerprint:?}, which is not a fingerprint: {why}. Write one as \
                 sha-256:AB:CD:…"
            ));
        }
    }
    for name in &tls.sender_names {
        if !crate::io::senders::is_host(name.trim()) {
            errors.at("senderNames").push(format!(
                "{what} admits senders named {name:?}, which is not a host name; give one as host.example.com, or \
                 *.example.com for any host in it"
            ));
        }
    }
    let authorities = tls.trusted_authorities.as_deref().is_some_and(|a| !blank(a));
    let vouches = authorities || !tls.sender_fingerprints.is_empty();
    if !tls.sender_names.is_empty() && !vouches {
        errors.at("senderNames").push(format!(
            "{what} names its senders' hosts and trusts no authority or fingerprint, so it would admit none of them; \
             give the authorities that issued their certificates, or their certificates' fingerprints"
        ));
    }
    vouches
}
