//! A certificate against a *real* broker that serves TLS and demands a client certificate.
//!
//! `config_file`'s tests establish that TLS settings are refused where they disagree with themselves, and
//! `elastic-tls-tests` proves the handshake for the connector whose TLS this code configures directly. Neither can
//! reach what actually breaks here: whether librdkafka accepts the inline PEM properties the TLS settings synthesize,
//! reads a key out of a string rather than a file, and completes the handshake. A build whose librdkafka was
//! compiled without `ssl.certificate.pem` passes every other test in the suite and fails this one.
//!
//! `tests/tls/up.sh` provides the broker. Under `SMELTR_LIVE_TESTS=required` a missing one fails rather than skips
//! -- see `tests/live/mod.rs`.

use crate::harness::{fake, wait_for, wait_until};
use crate::live;

use std::sync::Arc;
use std::time::Duration;

use smeltr::io::kafka::KafkaSource;
use smeltr::io::secrets::HeldSecrets;
use smeltr::io::settings::{
    DestinationConfig, DestinationKind, KafkaDestinationConfig, KafkaProps, KafkaSourceConfig, StartPosition, Tls,
};
use smeltr::io::{Destination, OutgoingRecord, OwnedRecord, Source};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, DefaultConsumerContext};

/// How long a source may take to be assigned its partitions, or to report that the broker refused it.
const ASSIGNED_WITHIN: Duration = Duration::from_secs(60);
/// How long one poll of a source waits for records.
const POLL: Duration = Duration::from_millis(100);

/// Hand `rows` to `dest` as one batch.
fn hand(dest: &mut dyn Destination, rows: &[OutgoingRecord<'_>]) {
    let rows: Vec<OwnedRecord> = rows.iter().map(OwnedRecord::from).collect();
    dest.send(0, &rows).unwrap();
}

/// The name the certificate is held under.
const CERTIFICATE: &str = "smeltr-tls-client";

/// What `up.sh` wrote, as TLS settings and the secrets a worker would hold for them.
///
/// `None` when the rig is not up, which `live::service` has already decided is a skip or a failure.
fn rig(test_name: &str) -> Option<(String, Tls, HeldSecrets)> {
    let brokers = live::service(test_name, "KAFKA_TLS_BROKERS", "a TLS Kafka broker (`just tls-up`)")?;
    let read = |var: &str| {
        let path = live::service(test_name, var, "a certificate from `just tls-up`")?;
        Some(std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}")))
    };
    let certificate = read("KAFKA_TLS_CLIENT_CERT")?;
    let key = read("KAFKA_TLS_CLIENT_KEY")?;
    let authorities = read("KAFKA_TLS_CA")?;

    let mut secrets = HeldSecrets::default();
    secrets.take([smeltr::heartbeat::SecretDelivery {
        name: CERTIFICATE.to_string(),
        version: 1,
        value: key,
        chain: Some(certificate),
    }]);
    let tls = Tls {
        of: "source \"acme\"".into(),
        certificate: Some(CERTIFICATE.to_string()),
        authorities: Some(authorities),
        trust_public: true,
        side: smeltr::io::trust::Side::Client,
        senders: Default::default(),
    };
    Some((brokers, tls, secrets))
}

fn metrics() -> smeltr::metrics::MetricsHandle {
    smeltr::metrics::MetricsHandle::new(Arc::new(smeltr::metrics::Metrics::new()), "tls-test")
}

fn topic() -> String {
    std::env::var("KAFKA_TLS_TOPIC").unwrap_or_else(|_| "smeltr-tls-tests".to_string())
}

/// `security.protocol` is the operator's: the TLS settings say what this client presents and trusts, never
/// whether SASL is also in play. Save-time validation refuses them without it.
fn tls_props() -> KafkaProps {
    KafkaProps {
        literal: vec![("security.protocol".into(), "SSL".into())],
        credentials: Vec::new(),
    }
}

fn source(brokers: &str) -> KafkaSourceConfig {
    KafkaSourceConfig {
        service: smeltr::io::settings::KafkaService::Kafka,
        fetch_bytes: smeltr::io::settings::LEAST_FETCH_BYTES,
        brokers: brokers.to_string(),
        topics: vec![topic()],
        group_id: "smeltr-tls-tests".to_string(),
        start: StartPosition::Earliest,
        stop: None,
        deployed_at: 0,
        member: None,
        rack: None,
        props: tls_props(),
        avro: None,
    }
}

/// Through smeltr's own path, not a hand-built client: a regression that dropped the TLS settings from the source's
/// client would connect without TLS while a test that assembled its own `ClientConfig` still passed.
#[test]
fn a_source_under_a_certificate_connects_through_the_paths_deploy_uses() {
    let name = "a_source_under_a_certificate_connects_through_the_paths_deploy_uses";
    let Some((brokers, tls, secrets)) = rig(name) else {
        return;
    };
    let config = source(&brokers);

    let mut source = KafkaSource::new(&config, Some(&tls), &secrets).expect("open a source under a certificate");
    // `up.sh` gave the topic two partitions, and an auto-created topic would have one: being assigned both needs a
    // completed mutual-TLS handshake.
    wait_until(
        "the source to be assigned the topic's two partitions",
        ASSIGNED_WITHIN,
        || {
            fake::poll(&mut source, 1, 1 << 20, POLL).unwrap();
            source.assigned_partitions().len() == 2
        },
    );
}

/// The producer is the other call site that configures a client, and the reason both go through one function. A
/// destination builds even when the broker never answers, so only a delivered record proves the handshake.
#[test]
fn a_destination_under_a_certificate_delivers_to_a_broker_that_demands_one() {
    let name = "a_destination_under_a_certificate_delivers_to_a_broker_that_demands_one";
    let Some((brokers, tls, secrets)) = rig(name) else {
        return;
    };
    let config = KafkaDestinationConfig {
        payload: smeltr::plan::config::Payload::Record,
        brokers,
        props: tls_props(),
        default_topic: topic(),
        service: smeltr::io::settings::KafkaService::Kafka,
        compression: smeltr::io::settings::Compression::None,
        delivery: smeltr::io::settings::KafkaDelivery::Acks(smeltr::io::settings::Acks::All),
        avro: None,
    };
    let destination = DestinationConfig {
        tls: Some(tls),
        ..crate::harness::destination(DestinationKind::Kafka(config))
    };
    let mut dest = smeltr::io::kafka::KafkaDestination::new(
        &destination,
        crate::harness::tick::QUEUE_BYTES,
        metrics(),
        &secrets,
        None,
    )
    .expect("open a destination");
    hand(&mut dest, &[OutgoingRecord::new(b"under-a-certificate")]);
    let done = crate::harness::fake::answered(&dest, 1).expect("the destination answers");
    assert!(
        done[0].undelivered.is_none(),
        "delivering a record needs a completed mutual-TLS handshake: {:?}",
        done[0].undelivered
    );
}

/// Without this the test above could pass against a broker that asked for no certificate, which is the one way a
/// mutual-TLS suite quietly stops testing what it is named for. The client still trusts the broker's authority, so
/// what it lacks is only the certificate to present.
#[test]
fn a_client_presenting_no_certificate_is_refused() {
    let name = "a_client_presenting_no_certificate_is_refused";
    let Some((brokers, tls, _)) = rig(name) else {
        return;
    };

    let consumer: BaseConsumer<DefaultConsumerContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", "smeltr-tls-tests-anon")
        .set("security.protocol", "SSL")
        .set("ssl.ca.pem", tls.authorities.as_deref().unwrap_or_default())
        .create()
        .expect("build a client that presents nothing");

    assert!(
        consumer.fetch_metadata(None, Duration::from_secs(10)).is_err(),
        "a client presenting no certificate reached a broker that is supposed to demand one"
    );
}

/// TLS settings that present nothing are a real configuration -- a far end asking for no certificate needs only the
/// authorities -- and this broker is not that far end. Through smeltr's own path, so what is refused is the
/// deployment's own way of connecting rather than a hand-built client's.
#[test]
fn trust_alone_is_refused_by_a_broker_that_demands_a_certificate() {
    let name = "trust_alone_is_refused_by_a_broker_that_demands_a_certificate";
    let Some((brokers, tls, _)) = rig(name) else {
        return;
    };
    let trust_only = Tls {
        of: "source \"trust-only\"".into(),
        certificate: None,
        authorities: tls.authorities,
        trust_public: true,
        side: smeltr::io::trust::Side::Client,
        senders: Default::default(),
    };

    let mut source =
        KafkaSource::new(&source(&brokers), Some(&trust_only), &HeldSecrets::default()).expect("open the source");
    let refused = wait_for("the broker to refuse the source", ASSIGNED_WITHIN, || {
        let _ = fake::poll(&mut source, 1, 1 << 20, POLL);
        source.connection_error()
    })
    .unwrap();
    assert!(
        source.assigned_partitions().is_empty(),
        "a client presenting no certificate was assigned partitions on a broker that demands one: {refused}"
    );
}
