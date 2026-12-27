//! Kafka settings, topics and Avro schemas, as a source and a destination both read them.

use super::*;

pub(in super::super) fn to_start(start: StartPositionDto) -> StartPosition {
    match start {
        StartPositionDto::Earliest {} => StartPosition::Earliest,
        StartPositionDto::Latest {} => StartPosition::Latest,
        StartPositionDto::Timestamp { millis } => StartPosition::Timestamp(millis),
    }
}

pub(in super::super) fn to_stop(stop: StopPositionDto) -> StopPosition {
    match stop {
        StopPositionDto::Timestamp { millis } => StopPosition::Timestamp(millis),
    }
}

/// The consumer group a Kafka source that names none reads as outside any worker group.
pub(in super::super) const DEFAULT_GROUP_ID: &str = "smeltr";

/// Properties smeltr sets itself, with the reason it owns each, which `/api/system` serves to the GUI. Both spellings
/// of an aliased property appear: librdkafka resolves either to the same setting, and operator properties are applied
/// after smeltr's.
pub(crate) const RESERVED_KAFKA_PROPS: &[(&str, &str)] = &[
    ("bootstrap.servers", "set from the `brokers` field"),
    // librdkafka would run it through system() on every worker. A bundle may not carry a shell command, and smeltr gets
    // the ticket itself from the keytab and principal a bundle names.
    (
        "sasl.kerberos.kinit.cmd",
        "it runs a shell command on every worker, and a config may not carry one",
    ),
    // At 0 librdkafka runs no `kinit`; smeltr gets and renews the ticket from the keytab itself (`io::kafka::kerberos`).
    (
        "sasl.kerberos.min.time.before.relogin",
        "smeltr renews the Kerberos ticket itself, from the keytab",
    ),
    (
        "metadata.broker.list",
        "another name for bootstrap.servers, which is set from the `brokers` field",
    ),
    ("group.id", "set from this source's `group id` field"),
    ("client.rack", "each worker sets it from its zone"),
    ("group.instance.id", "each worker sets it from its own id"),
    // smeltr commits explicitly once a batch's destinations have acknowledged it; letting librdkafka auto-commit would
    // acknowledge offsets for rows that have not been delivered, silently breaking at-least-once.
    (
        "enable.auto.commit",
        "smeltr commits only once a batch is delivered, and auto-commit would mark rows done before they are",
    ),
    // A deprecated topic-level property for librdkafka's legacy simple consumer, which the high-level consumer smeltr
    // runs ignores; setting it reads as a way to control auto-commit and does nothing at all, where
    // `enable.auto.commit` is the global property smeltr pins off and reserves.
    (
        "auto.commit.enable",
        "it does nothing on the consumer smeltr runs, and smeltr keeps auto-commit off",
    ),
    ("auto.offset.reset", "set from this source's `start at` field"),
    // That field offers exactly the codecs this build can produce.
    ("compression.type", "set from this destination's `compression` field"),
    (
        "compression.codec",
        "another name for compression.type, which is set from this destination's `compression` field",
    ),
    ("acks", "set from this destination's `acks` field"),
    (
        "request.required.acks",
        "another name for acks, which is set from this destination's `acks` field",
    ),
    // The worker sizes a reader's queue to its memory (`worker::memory::fit`).
    ("queued.max.messages.kbytes", "sized to the worker's memory"),
    ("queued.min.messages", "sized to the worker's memory"),
    // The worker sizes the producer's queue to its memory.
    ("queue.buffering.max.kbytes", "sized to the worker's memory"),
    // smeltr reports librdkafka's own statistics as `smeltr_destination_throttled_seconds_total` and
    // `smeltr_destination_buffered_bytes`, which is the only way broker-enforced quota throttling is visible at all;
    // setting it to 0 would switch those series off with nothing to say they had stopped.
    (
        "statistics.interval.ms",
        "smeltr needs it on to report destination throttling and buffer size",
    ),
    (
        "queue.buffering.max.messages",
        "set to its maximum, so the worker's memory bounds the queue",
    ),
    // Each broker's fetch is sized so what it holds once it arrives stays within the source's share of the worker's
    // memory (`io::kafka::ClientSizing`).
    ("fetch.max.bytes", "sized to the worker's memory"),
    // librdkafka refuses a fetch larger than the message that carries it.
    (
        "receive.message.max.bytes",
        "kept above the fetch size, as librdkafka requires; the fetch size follows the worker's memory",
    ),
    // The same as `fetch.max.bytes`, so one hot partition may fill a fetch.
    ("fetch.message.max.bytes", "sized to the worker's memory"),
    ("enable.idempotence", "set from this destination's `idempotent` field"),
    (
        "transactional.id",
        "smeltr never begins a transaction, and a transactional producer refuses records sent outside one",
    ),
    // Cooperative and eager members must not share a consumer group.
    (
        "partition.assignment.strategy",
        "smeltr uses cooperative rebalancing, and one member on another strategy breaks the group for every worker",
    ),
];

/// Whether a librdkafka property's value is a credential, and so may only be named through `credentials`.
/// Classified by shape rather than listed: librdkafka gains properties with each release, and an unrecognized key that
/// says `password` must still be refused. A path to key material is not a credential.
pub(in super::super) fn is_credential_valued(key: &str) -> bool {
    const CREDENTIAL_WORDS: &[&str] = &["password", "passphrase", "secret"];
    /// Keys carrying a private key *inline*, as opposed to a path to one.
    const INLINE_PRIVATE_KEYS: &[&str] = &["ssl.key.pem", "sasl.oauthbearer.assertion.private.key.pem"];
    let lower = key.to_ascii_lowercase();
    CREDENTIAL_WORDS.iter().any(|w| lower.contains(w)) || INLINE_PRIVATE_KEYS.contains(&lower.as_str())
}

/// PEM key material, whatever the property is called.
fn looks_like_key_material(value: &str) -> bool {
    value.contains("-----BEGIN")
}

/// Infallible; [`validate_kafka_props`] has already run.
pub(in super::super) fn to_kafka_props(
    dto: &crate::config_file::dto::KafkaPropsDto,
) -> crate::io::settings::KafkaProps {
    crate::io::settings::KafkaProps {
        literal: dto.properties.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        credentials: dto
            .credentials
            .iter()
            .map(|(k, r)| (k.clone(), to_secret_ref(r)))
            .collect(),
    }
}

/// How a Kafka or Event Hubs destination writes Avro, where its format is Avro: the registry it registers its schemas
/// in, and its other keys.
pub(in super::super) fn avro_write(
    format: FormatDto,
    registry: &Option<crate::config_file::dto::SchemaRegistryDto>,
    other_keys: OtherKeys,
) -> Option<crate::io::settings::AvroWrite> {
    let registry = registry.as_ref().filter(|_| format == FormatDto::Avro)?;
    Some(crate::io::settings::AvroWrite {
        registry: to_registry(registry),
        other_keys,
    })
}

pub(in super::super) fn to_registry(
    dto: &crate::config_file::dto::SchemaRegistryDto,
) -> crate::io::settings::SchemaRegistry {
    crate::io::settings::SchemaRegistry {
        url: dto.url.clone(),
        // Validation refused a username without a password, and a password without a username.
        basic: dto.username.clone().zip(dto.password.as_ref().map(to_secret_ref)),
    }
}

/// Every key a Kafka client sets, with the map that sets it.
fn kafka_keys(props: &KafkaPropsDto) -> impl Iterator<Item = (&'static str, &String)> {
    (props.properties.keys().map(|k| ("properties", k))).chain(props.credentials.keys().map(|k| ("credentials", k)))
}

/// Checks one Kafka client's operator-supplied properties.
pub(in super::super) fn validate_kafka_props(dto: &KafkaPropsDto, what: &str, errors: &mut ItemErrors<'_>) {
    for (map, key) in kafka_keys(dto) {
        if let Some((_, why)) = RESERVED_KAFKA_PROPS.iter().find(|(k, _)| k == key) {
            errors.at(map).push(format!(
                "{what} sets the librdkafka property {key:?}, which smeltr owns: {why}"
            ));
        }
    }
    for (key, value) in dto.properties.iter() {
        if is_credential_valued(key) {
            errors.at("properties").push(format!(
                "{what} puts {key:?} in `properties`, whose values are committed to the \
                 config repository and read in review. Move it to `credentials` and name \
                 where the value lives instead"
            ));
        } else if looks_like_key_material(value) {
            errors.at("properties").push(format!(
                "{what} puts what looks like PEM key material in `properties` under {key:?}, \
                 and those values are committed to the config repository and read in review. \
                 Move it to `credentials` and name where the value lives, or point at it \
                 with a `*.location` path instead"
            ));
        }
    }
    // Which mechanism is selected decides which provider librdkafka must have linked, and `validate_literal_props` can
    // only ask about a value it can see. It is never a credential, so naming it here would hide the one question that
    // has to be answered before a deploy rather than after.
    for key in dto.credentials.keys() {
        if matches!(key.as_str(), "sasl.mechanism" | "sasl.mechanisms") {
            errors.at("credentials").push(format!(
                "{what} names {key:?} in `credentials`, whose value is not knowable at \
                 save time. It holds no secret, so put it in `properties` and let the build \
                 be asked whether it carries that mechanism"
            ));
        }
    }

    // A property in both maps has two answers and no rule for picking one.
    for key in dto.credentials.keys() {
        if dto.properties.contains_key(key) {
            errors.at("credentials").push(format!(
                "{what} sets {key:?} in both `properties` and `credentials`; \
                 give it one value or the other"
            ));
        }
    }

    // librdkafka checks the rest: a misspelled name or an out-of-range value is refused at save, not at deploy. Keys
    // already refused above are left out so one mistake gets one error.
    let remaining = crate::io::settings::KafkaProps {
        literal: dto
            .properties
            .iter()
            .filter(|(k, _)| !RESERVED_KAFKA_PROPS.iter().any(|(r, _)| r == k) && !is_credential_valued(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        credentials: Vec::new(),
    };
    let mut refused = Vec::new();
    crate::io::kafka::validate_literal_props(&remaining, what, &mut refused);
    for message in refused {
        errors.at("properties").push(message);
    }
    check_sasl_mechanism_case(dto, what, errors);
    check_sasl_login(dto, what, errors);
}

/// Refuses a mechanism librdkafka knows written in another case: it matches names case-sensitively, so it would refuse
/// the mechanism only once a worker builds the client.
fn check_sasl_mechanism_case(dto: &KafkaPropsDto, what: &str, errors: &mut ItemErrors<'_>) {
    const MECHANISMS: [&str; 5] = ["GSSAPI", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"];
    for key in ["sasl.mechanism", "sasl.mechanisms"] {
        let Some(mechanism) = dto.properties.get(key) else {
            continue;
        };
        if let Some(name) = MECHANISMS
            .iter()
            .find(|m| m.eq_ignore_ascii_case(mechanism) && *m != mechanism)
        {
            errors.at("properties").push(format!(
                "{what} sets {key:?} to {mechanism:?}, which librdkafka does not know: it names mechanisms \
                 case-sensitively. Write {name:?}"
            ));
        }
    }
}

/// Refuses a PLAIN or SCRAM login without both its username and its password, which librdkafka would refuse only once
/// a worker builds the client.
fn check_sasl_login(dto: &KafkaPropsDto, what: &str, errors: &mut ItemErrors<'_>) {
    // A protocol named in `credentials` is not knowable at save time, so it may be SASL.
    let sasl = dto.credentials.contains_key("security.protocol")
        || (dto.properties.get("security.protocol")).is_some_and(|p| p.to_ascii_uppercase().starts_with("SASL_"));
    // Either spelling may be the one librdkafka takes, and it names mechanisms case-sensitively.
    let Some(mechanism) = ["sasl.mechanism", "sasl.mechanisms"]
        .into_iter()
        .filter_map(|k| dto.properties.get(k))
        .find(|m| matches!(m.as_str(), "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"))
    else {
        return;
    };
    if !sasl {
        return;
    }
    let keys = [
        ("sasl.username", "`properties`, or in `credentials` if it is secret"),
        ("sasl.password", "`credentials`"),
    ];
    for (key, where_) in keys {
        if !dto.properties.contains_key(key) && !dto.credentials.contains_key(key) {
            errors.at("properties").push(format!(
                "{what} signs in with SASL {mechanism} and does not set {key:?}, which it needs. Set it in {where_}"
            ));
        }
    }
}

/// librdkafka property names that answer the same question a connector's TLS settings answer: what this client
/// presents, and what it trusts. A connector setting TLS and one of these has two answers to one question, and
/// librdkafka would silently take whichever was set last. `/api/system` serves them to the GUI.
pub(crate) const TLS_KAFKA_PROPS: &[&str] = &[
    "ssl.certificate.pem",
    "ssl.certificate.location",
    "ssl.key.pem",
    "ssl.key.location",
    "ssl.ca.pem",
    "ssl.ca.location",
    // PKCS#12: the same certificate and key, in one file, under other names.
    "ssl.keystore.location",
    "ssl.keystore.password",
    // Not material, but the one thing that would make a certificate's key mean different things to two
    // connectors: librdkafka decrypts a passphrase-protected key and ureq cannot, so a connector holding this
    // beside a certificate is a deployment that works on Kafka and fails on Elasticsearch. The value is a credential
    // and may be worker-local, so save time cannot look at the key and answer this any other way.
    "ssl.key.password",
    // Naming authorities is naming what a far end is verified against; a connector that also turns verification
    // off is not doing that at all. Elasticsearch has no equivalent knob, so the authorities would verify on one
    // connector and not the other -- the same asymmetry `ssl.key.password` is refused for.
    "enable.ssl.certificate.verification",
    // A different half of the same question: the chain can check out under the connector's own authorities while
    // this decides whether the certificate is also checked against the broker's own name. "none" is what turns
    // that off -- any certificate the authorities ever issued, for any host, then answers for this one.
    "ssl.endpoint.identification.algorithm",
];

/// The librdkafka security protocols that negotiate TLS. Under any other, nothing a connector's TLS settings say is
/// used, and librdkafka's own default is `plaintext`.
const TLS_PROTOCOLS: &[&str] = &["SSL", "SASL_SSL"];

/// Refuses a Kafka client whose own properties disagree with its TLS settings.
pub(in super::super) fn check_kafka_tls(tls: &TlsDto, props: &KafkaPropsDto, what: &str, errors: &mut ItemErrors<'_>) {
    if !tls.is_set() {
        return;
    }
    check_no_fingerprints(tls, what, errors);

    for (map, key) in kafka_keys(props) {
        if TLS_KAFKA_PROPS.contains(&key.to_ascii_lowercase().as_str()) {
            errors.at(map).push(format!(
                "{what} sets TLS and also sets {key:?}, which names the same material. Take one of them out, so \
                 there is one place it can come from"
            ));
        }
    }

    // librdkafka defaults this to plaintext, so absent is as wrong as a plaintext value: the TLS settings would be
    // configuration nothing reads.
    match props.properties.get("security.protocol") {
        Some(protocol) if TLS_PROTOCOLS.contains(&protocol.to_ascii_uppercase().as_str()) => {}
        Some(protocol) => errors.at("properties.security.protocol").push(format!(
            "{what} sets TLS and sets \"security.protocol\" to {protocol:?}, which does not negotiate TLS, so \
             nothing its certificate or trusted authorities say would be used. Set {} or {}, or take them off it",
            TLS_PROTOCOLS[0], TLS_PROTOCOLS[1]
        )),
        None => errors.at("properties.security.protocol").push(format!(
            "{what} sets TLS and does not set \"security.protocol\", which librdkafka defaults to plaintext, so \
             nothing its certificate or trusted authorities say would be used. Set it to {} or {} in `properties`, or take \
             them off it",
            TLS_PROTOCOLS[0], TLS_PROTOCOLS[1]
        )),
    }
}

/// Two sources reading one topic under one consumer group on one cluster are one group member each, so the group
/// splits the topic's partitions between them and each pipeline sees part of it. Refused on the later source.
pub(super) fn check_group_topics(file: &FileConfig, attributed: &mut Vec<ValidationError>) {
    /// A source reading a topic: its brokers, and its id.
    type Reader<'a> = (HashSet<String>, &'a str);
    // Every source reading each (group, topic) so far.
    let mut readers: HashMap<(&str, &str), Vec<Reader<'_>>> = HashMap::new();
    for s in &file.sources {
        let (brokers, group, topics, field) = match &s.kind {
            SourceKindDto::Kafka(KafkaSourceDto {
                brokers,
                group_id,
                topics,
                ..
            }) => (brokers.clone(), group_id, topics, "topics"),
            SourceKindDto::EventHubs(EventHubsSourceDto {
                namespace,
                consumer_group,
                event_hubs,
                ..
            }) => (event_hubs_brokers(namespace), consumer_group, event_hubs, "eventHubs"),
            _ => continue,
        };
        let cluster = cluster_of(&brokers);
        // Blank is each worker group's own, filled at the merge, so `shared/` checked alone cannot say which.
        if group.trim().is_empty() {
            continue;
        }
        let errors = &mut ItemErrors::new(attributed, "sources", &s.id);
        for topic in topics.iter().filter(|t| !t.trim().is_empty()) {
            let seen = readers.entry((group.as_str(), topic.trim())).or_default();
            let first = seen
                .iter()
                .find(|(other, id)| *id != s.id && !other.is_disjoint(&cluster))
                .map(|(_, id)| *id);
            seen.push((cluster.clone(), &s.id));
            if let Some(first) = first {
                errors.at(field).push(format!(
                    "source {:?} reads {topic:?} in consumer group {group:?} on the same brokers as source {first:?}, \
                     so the group would split its partitions between them and each would see part of it. Read it \
                     from one source, or give one of them its own group",
                    s.id
                ));
            }
        }
    }
}

/// The brokers a list names. Two lists that share a broker name one cluster, however much else each lists: a broker
/// belongs to one.
pub(in super::super) fn cluster_of(brokers: &str) -> HashSet<String> {
    brokers
        .split(',')
        .map(|b| b.trim().to_ascii_lowercase())
        .filter(|b| !b.is_empty())
        .collect()
}

/// Refuses a registry with no address, and a sign-in `check_basic` refuses.
pub(super) fn check_registry(
    dto: &crate::config_file::dto::SchemaRegistryDto,
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    if dto.url.trim().is_empty() {
        errors
            .at("schemaRegistry.url")
            .push(format!("{what} names a schema registry but not its address"));
    }
    check_basic(
        &dto.username,
        &dto.password,
        ("schemaRegistry.username", "schemaRegistry.password"),
        &format!("{what} signs in to its schema registry"),
        errors,
    );
}

/// Refuses a stream destination's Avro without a registry, and a registry where it writes no Avro.
pub(in super::super) fn check_stream_avro(
    format: FormatDto,
    registry: &Option<crate::config_file::dto::SchemaRegistryDto>,
    id: &str,
    errors: &mut ItemErrors<'_>,
) {
    let what = format!("destination {id:?}");
    match (format == FormatDto::Avro, registry) {
        (true, None) => errors.at("schemaRegistry.url").push(format!(
            "{what} writes Avro, which a stream frames with its schema's id in a schema registry, but names none"
        )),
        (false, Some(_)) => errors.at("schemaRegistry").push(format!(
            "{what} names a schema registry but writes no Avro; set format to \"avro\""
        )),
        (true, Some(registry)) => check_registry(registry, &what, errors),
        (false, None) => {}
    }
}

/// Refuses Avro from a destination whose requests carry text, not a stream's records or an object's file.
pub(in super::super) fn refuse_avro(format: FormatDto, id: &str, errors: &mut ItemErrors<'_>) {
    if format == FormatDto::Avro {
        errors.at("format").push(format!(
            "destination {id:?} writes `format` \"avro\", which only a stream or an object destination writes"
        ));
    }
}
