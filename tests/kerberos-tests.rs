//! Kerberos against a *real* KDC and a broker that demands GSSAPI.
//!
//! `io::kafka`'s unit tests establish that this build reports
//! `sasl_gssapi` and that the config surface agrees with it. Neither can
//! reach what actually breaks: whether librdkafka selects a provider,
//! gets a ticket from the keytab without spawning `kinit`, and completes
//! the handshake. A build that failed to link Cyrus passes every other
//! test in the suite and fails here.
//!
//! `tests/kerberos/up.sh` provides the services. Under
//! `SMELTR_LIVE_TESTS=required` a missing one fails rather than skips --
//! see `tests/live/mod.rs`.

use crate::harness::wait_assigned;
use crate::live;

use smeltr::io::kafka::KafkaSource;
use smeltr::io::settings::{KafkaProps, KafkaSourceConfig, StartPosition};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, DefaultConsumerContext};
use std::time::Duration;

/// Every SASL property a Kerberized source needs, as an operator would
/// write them: passthrough properties on the source, not something smeltr
/// sets. smeltr gets the ticket from the keytab itself.
fn gssapi_props(keytab: &str) -> KafkaProps {
    KafkaProps {
        literal: vec![
            ("security.protocol".into(), "SASL_PLAINTEXT".into()),
            ("sasl.mechanism".into(), "GSSAPI".into()),
            ("sasl.kerberos.service.name".into(), "kafka".into()),
            ("sasl.kerberos.principal".into(), "smeltrclient".into()),
            ("sasl.kerberos.keytab".into(), keytab.into()),
            ("debug".into(), "security,broker,cgrp,topic,metadata,consumer".into()),
        ],
        credentials: Vec::new(),
    }
}

/// Through smeltr's own path, not a hand-built client: a regression that
/// dropped a `sasl.*` key from the source's client would leave it
/// unauthenticated while a test that assembled its own `ClientConfig` still
/// passed.
#[test]
fn a_gssapi_source_authenticates_through_the_paths_deploy_uses() {
    let name = "a_gssapi_source_authenticates_through_the_paths_deploy_uses";
    let Some(brokers) = live::service(
        name,
        "KAFKA_GSSAPI_BROKERS",
        "a Kerberized Kafka broker (`just kerberos-up`)",
    ) else {
        return;
    };
    let Some(keytab) = live::service(name, "KAFKA_GSSAPI_KEYTAB", "a client keytab (`just kerberos-up`)") else {
        return;
    };
    let Some(log) = live::service(name, "KAFKA_CLIENT_LOG", "where to log (`just kerberos-up`)") else {
        return;
    };
    // `just check-kerberos` prints it when the test fails: a source that waits says nothing of what it waits for.
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(std::sync::Arc::new(std::fs::File::create(log).unwrap()))
        .init();

    let config = KafkaSourceConfig {
        service: smeltr::io::settings::KafkaService::Kafka,
        // The least a config may ask for. A fetch is half of it, and librdkafka refuses a fetch cap below its
        // message cap.
        fetch_bytes: 4 * 1024 * 1024,
        brokers,
        topics: vec!["smeltr-kerberos-tests".to_string()],
        group_id: "smeltr-kerberos-tests".to_string(),
        start: StartPosition::Earliest,
        stop: None,
        deployed_at: 0,
        member: None,
        rack: None,
        props: gssapi_props(&keytab),
        avro: None,
    };

    let mut source = KafkaSource::new(&config, None, &Default::default()).expect("open a Kerberized source");
    // `up.sh` gave the topic two partitions: being assigned both needs an
    // authenticated session with the broker.
    wait_assigned(&mut source, 2);

    // `just check-kerberos` puts a `kinit` that records it ran first on PATH, and starts the cache empty: the image
    // has no `kinit` and no shell, so the ticket must be smeltr's own.
    let Some(ran) = live::service(
        name,
        "SMELTR_KINIT_RAN",
        "the marker a spawned kinit leaves (`just check-kerberos`)",
    ) else {
        return;
    };
    assert!(
        !std::path::Path::new(&ran).exists(),
        "something ran kinit, which the image does not carry"
    );
}

/// The other direction, as far as a plaintext client can take it: the
/// listener must not accept a connection that never authenticates.
/// Without this, a broker that had come up without SASL would make the
/// test above pass for the wrong reason. It does not prove a *wrong*
/// principal is refused; that needs a second keytab the KDC rejects.
#[test]
fn a_client_with_no_credentials_is_refused() {
    let name = "a_client_with_no_credentials_is_refused";
    let Some(brokers) = live::service(
        name,
        "KAFKA_GSSAPI_BROKERS",
        "a Kerberized Kafka broker (`just kerberos-up`)",
    ) else {
        return;
    };

    let consumer: BaseConsumer<DefaultConsumerContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", "smeltr-kerberos-tests-anon")
        .set("security.protocol", "PLAINTEXT")
        .create()
        .expect("build a plaintext consumer");

    assert!(
        consumer.fetch_metadata(None, Duration::from_secs(10)).is_err(),
        "an unauthenticated client reached a broker that is supposed to demand GSSAPI"
    );
}
