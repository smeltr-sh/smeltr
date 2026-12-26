//! URLs, headers and delivery over HTTP.

use super::*;

/// `url` as a whole http:// or https:// URL, the one shape every URL field takes; `None` when it is not one.
pub(crate) fn web_url(url: &str) -> Option<reqwest::Url> {
    reqwest::Url::parse(url.trim())
        .ok()
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.has_host())
}

/// Refuses `url` at `field` unless it is a whole http:// or https:// URL. A blank one is left to the check that
/// says what the field needs. `what` names the connector.
pub(super) fn check_web_url(url: &str, field: &'static str, what: &str, errors: &mut ItemErrors<'_>) {
    if !url.trim().is_empty() && web_url(url).is_none() {
        errors.at(field).push(format!(
            "{what} has {url:?}, which is not a whole http:// or https:// URL"
        ));
    }
}

/// Refuses a Basic sign-in where it does not hold: a username without a password or the other way round, and a blank
/// username. `fields` names the username's and the password's; `whom` says what signs in, as the message's subject.
pub(in super::super) fn check_basic(
    username: &Option<String>,
    password: &Option<crate::config_file::dto::SecretRefDto>,
    fields: (&'static str, &'static str),
    whom: &str,
    errors: &mut ItemErrors<'_>,
) {
    match (username, password) {
        (Some(_), None) => errors
            .at(fields.1)
            .push(format!("{whom} with a username but no password")),
        (None, Some(_)) => errors
            .at(fields.0)
            .push(format!("{whom} with a password but no username")),
        (Some(u), Some(_)) if u.trim().is_empty() => errors.at(fields.0).push(format!("{whom} as a blank username")),
        _ => {}
    }
}

/// Whether `url` names this host: `localhost` or a loopback address. `url` may be a bare `host:port`.
pub(crate) fn on_loopback(url: &str) -> bool {
    let url = url.trim();
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    crate::startup_config::split_authority(rest.split(['/', '?', '#']).next().unwrap_or_default())
        .is_some_and(|(host, _)| crate::startup_config::is_loopback(&host))
}

/// Whether `url` is plain http:// to a host other than this one: what a credential or a payload may never cross.
pub(crate) fn plain_off_this_host(url: &str) -> bool {
    let url = url.trim();
    url.get(..7)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
        && !on_loopback(url)
}

/// `url` as parsed, so what goes on the wire is percent-encoded as the save checked it.
fn as_parsed(url: &str) -> String {
    reqwest::Url::parse(url.trim()).map_or_else(|_| url.trim().to_string(), String::from)
}

impl AddressDto {
    /// The addresses a worker may send to, each as parsed ([`as_parsed`]).
    pub(in super::super) fn to_address(&self) -> Address {
        Address {
            url: as_parsed(&self.url),
            zone_urls: (self.zone_urls.iter())
                .map(|(zone, url)| (zone.clone(), as_parsed(url)))
                .collect(),
        }
    }

    /// `url` and each zone's address, each with the name of the field it came from.
    pub(in super::super) fn urls(&self) -> impl Iterator<Item = (&'static str, &str)> {
        std::iter::once(("url", self.url.as_str())).chain(self.zone_urls.values().map(|u| ("zoneUrls", u.as_str())))
    }

    /// Refuses a zone with a blank name, and a zone with no address.
    fn check_zones(&self, id: &str, errors: &mut ItemErrors<'_>) {
        for (zone, url) in &self.zone_urls {
            if zone.trim().is_empty() {
                errors
                    .at("zoneUrls")
                    .push(format!("destination {id:?} names a zone by a blank name"));
            } else if url.trim().is_empty() {
                errors
                    .at("zoneUrls")
                    .push(format!("destination {id:?} has no URL for the zone {zone:?}"));
            }
        }
    }
}

/// Where a destination over `io::http` sends, as its file states it.
pub(in super::super) enum Addressed<'a> {
    /// `url`, and each zone's own address.
    Zoned(&'a AddressDto),
    /// One address, in the field the file names.
    One { field: &'static str, url: &'a str },
}

impl Addressed<'_> {
    /// The address every zone without its own sends to, with the name of the field it came from.
    fn url(&self) -> (&'static str, &str) {
        match self {
            Addressed::Zoned(address) => ("url", address.url.as_str()),
            Addressed::One { field, url } => (*field, *url),
        }
    }

    /// Each address, with the name of the field it came from.
    fn urls(&self) -> Vec<(&'static str, &str)> {
        match self {
            Addressed::Zoned(address) => address.urls().collect(),
            Addressed::One { field, url } => vec![(*field, *url)],
        }
    }
}

/// The delivery settings every destination over `io::http` shares, and the words its own limits are stated in.
pub(in super::super) struct HttpDelivery<'a> {
    pub(in super::super) id: &'a str,
    pub(in super::super) address: Addressed<'a>,
    /// The name the file gives `request_bytes`.
    pub(in super::super) request_field: &'static str,
    pub(in super::super) tls: &'a TlsDto,
    /// Requests the destination starts with outstanding; `None` checks none.
    pub(in super::super) in_flight: Option<InFlight>,
    pub(in super::super) request_bytes: usize,
    pub(in super::super) request_limits: (usize, usize),
    pub(in super::super) request_what: &'a str,
    pub(in super::super) limit_why: &'a str,
    pub(in super::super) stall_after: StallAfter,
}

pub(in super::super) fn check_http_delivery(d: &HttpDelivery<'_>, errors: &mut ItemErrors<'_>) {
    let id = d.id;
    let (field, url) = d.address.url();
    if url.trim().is_empty() {
        errors.at(field).push(format!("destination {id:?} has no URL"));
    }
    if let Addressed::Zoned(address) = d.address {
        address.check_zones(id, errors);
    }
    // http:// never negotiates TLS, so TLS settings on one are configuration nothing reads.
    for (field, url) in d.address.urls() {
        check_tls_reaches(d.tls, &[(field, url)], &format!("destination {id:?}"), errors);
    }
    check_stall_after(d.stall_after, id, errors);
    let (min, max) = d.request_limits;
    if d.request_bytes < min || d.request_bytes > max {
        errors.at(d.request_field).push(format!(
            "destination {id:?} sets {} of {}; it must be between {} and {}. {}",
            d.request_what,
            bytes::exact(d.request_bytes),
            bytes::exact(min),
            bytes::exact(max),
            d.limit_why
        ));
    }
    if let Some(in_flight) = d.in_flight {
        check_in_flight(d.id, in_flight, errors);
    }
}

/// Refuses a destination that starts at no senders, or more than it may have.
pub(in super::super) fn check_in_flight(id: &str, in_flight: InFlight, errors: &mut ItemErrors<'_>) {
    if in_flight.0 == 0 || in_flight.0 > crate::io::settings::MAX_SENDERS {
        errors.at("inFlight").push(format!(
            "destination {id:?} starts at {} concurrent requests; it must be between 1 and \
             {}. Each one is a sender thread holding its own connection, and egress runs \
             one thread per destination, so this is what one worker shows the service",
            in_flight.0,
            crate::io::settings::MAX_SENDERS
        ));
    }
}

/// What every API source's address and schedule must be: a URL at `field`, TLS settings only where TLS would use
/// them, and a poll interval of at least a second. The URL, when it is a whole http:// or https:// one.
pub(in super::super) fn check_api_source(
    what: &str,
    (field, url): (&'static str, &str),
    tls: &TlsDto,
    poll_interval: PollIntervalSecs,
    errors: &mut ItemErrors<'_>,
) -> Option<reqwest::Url> {
    check_tls_reaches(tls, &[(field, url)], what, errors);
    if poll_interval.0 == 0 {
        errors.at("pollIntervalSecs").push(format!(
            "{what} asks every 0 seconds; `poll interval seconds` is at least 1"
        ));
    }
    if url.trim().is_empty() {
        errors.at(field).push(format!("{what} names no {field}"));
        return None;
    }
    // The source's URLs are refused once, with every other URL field's.
    let parsed = web_url(url)?;
    Some(parsed)
}

/// Headers smeltr sets on every request an HTTP destination sends, by their lowercase names: a second value would
/// contradict it.
pub(in super::super) const DESTINATION_HEADERS: &[&str] = &[
    "content-type",
    "content-encoding",
    "content-length",
    "transfer-encoding",
    "host",
    "cookie",
];

/// An HTTP item's headers: each a name HTTP allows, set once across both maps, none of the `owned` ones smeltr sets
/// itself `owned_why`, a committed value holding no line break.
pub(in super::super) fn check_http_headers(
    what: &str,
    headers: &BTreeMap<String, String>,
    credentials: &BTreeMap<String, SecretRefDto>,
    owned: &[&str],
    owned_why: &str,
    errors: &mut ItemErrors<'_>,
) {
    let names = (headers.keys().map(|k| ("headers", k))).chain(credentials.keys().map(|k| ("credentials", k)));
    let mut seen: HashSet<String> = HashSet::new();
    for (map, name) in names {
        let lower = name.to_ascii_lowercase();
        if name.is_empty() || !name.bytes().all(is_token_byte) {
            errors.at(map).push(format!(
                "{what} names the header {name:?}, which is not a header name: letters, digits and \
                 !#$%&'*+-.^_`|~ only"
            ));
        } else if owned.contains(&lower.as_str()) {
            errors.at(map).push(format!(
                "{what} sets the header {name:?}, which smeltr sets itself {owned_why}"
            ));
        } else if !seen.insert(lower) {
            // Header names are case-insensitive, so two spellings are one header with two values.
            errors
                .at(map)
                .push(format!("{what} sets the header {name:?} twice; give it one value"));
        }
    }
    for (name, value) in headers {
        if value.chars().any(|c| c.is_control() && c != '\t') {
            errors.at("headers").push(format!(
                "{what} gives the header {name:?} a value with a line break or control character"
            ));
        }
    }
}

/// A byte RFC 9110 allows in a header name.
fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

/// A destination over the HTTP core, sending to `address` with no headers, at most `max_request_bytes` to a request, and
/// starting with `in_flight` requests outstanding. Each kind sets what it sends on top of it.
pub(in super::super) fn to_http_core(
    address: Address,
    in_flight: &InFlight,
    max_request_bytes: usize,
) -> HttpDestinationConfig {
    HttpDestinationConfig {
        address,
        body: RequestBody::default(),
        payload: Payload::Record,
        newlines: Newlines::Escape,
        gzip: None,
        headers: Vec::new(),
        credentials: Vec::new(),
        in_flight: in_flight.0,
        max_request_bytes,
    }
}
