//! The provider this process offers, and what it holds to.
//!
//! One provider, installed once at startup, taken from there by everything that opens a connection: the leader's
//! server, a worker's heartbeat, the Elasticsearch transport and the git fetch inside curl. Kafka is not among
//! them: librdkafka speaks its own TLS, over the same AWS-LC module, and [`KAFKA_TLS`] holds it to the same suites
//! and groups, unless a connector's properties replace them.
//!
//! Every suite and group in it sits inside the linked module's validation boundary, because `rustls`'s `fips`
//! feature leaves nothing else to offer. There is one set, so nothing selects between sets and no deployment
//! answers for a choice it did not make.

use std::sync::Arc;
use std::time::Duration;

use rustls::crypto::CryptoProvider;

/// The librdkafka properties that hold Kafka's TLS to what the provider offers, in AWS-LC's names. The signature
/// algorithms are the provider's, except those that AWS-LC's OpenSSL API cannot name.
pub(crate) const KAFKA_TLS: [(&str, &str); 3] = [
    (
        "ssl.cipher.suites",
        "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256:\
         ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-ECDSA-AES128-GCM-SHA256:\
         ECDHE-RSA-AES256-GCM-SHA384:ECDHE-RSA-AES128-GCM-SHA256",
    ),
    ("ssl.curves.list", "X25519MLKEM768:P-256:P-384"),
    (
        "ssl.sigalgs.list",
        "ecdsa_secp256r1_sha256:ecdsa_secp384r1_sha384:ecdsa_secp521r1_sha512:ed25519:\
         rsa_pss_rsae_sha256:rsa_pss_rsae_sha384:rsa_pss_rsae_sha512:\
         rsa_pkcs1_sha256:rsa_pkcs1_sha384:rsa_pkcs1_sha512",
    ),
];

/// The provider this process is using.
///
/// `main` installs one before any role is told apart, so that is what a running smeltr takes. Building one here
/// is for a test that calls into this crate without standing a process up, which would otherwise have to install
/// a process-wide default to ask an ordinary question about a certificate.
pub fn in_use() -> Arc<CryptoProvider> {
    match CryptoProvider::get_default() {
        Some(installed) => installed.clone(),
        None => Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    }
}

/// The suites and groups this process offers, for the startup line that records them.
///
/// Read from the installed provider rather than named here, so what is logged is what a peer is given.
pub fn offered() -> (Vec<String>, Vec<String>) {
    let provider = in_use();
    (
        provider
            .cipher_suites
            .iter()
            .map(|suite| format!("{:?}", suite.suite()))
            .collect(),
        provider
            .kx_groups
            .iter()
            .map(|group| format!("{:?}", group.name()))
            .collect(),
    )
}

/// `n` bytes nobody can guess, from AWS-LC's generator. Use it for every token, id, salt and nonce. It panics when
/// the operating system has no randomness to give.
pub(crate) fn random_bytes(n: usize) -> Vec<u8> {
    use aws_lc_rs::rand::SecureRandom;

    let mut bytes = vec![0u8; n];
    aws_lc_rs::rand::SystemRandom::new()
        .fill(&mut bytes)
        .expect("the OS random number generator");
    bytes
}

/// A random time from zero to `most`. Processes that would otherwise act at the same moment each wait one, so they act
/// at different moments.
pub(crate) fn random_up_to(most: Duration) -> Duration {
    let drawn = u32::from_le_bytes(random_bytes(4).try_into().expect("asked for 4 bytes"));
    most.mul_f64(f64::from(drawn) / f64::from(u32::MAX))
}

#[cfg(test)]
mod tests {
    /// Everything offered is inside the boundary, which is what `fips()` reports.
    ///
    /// The module performing an operation and its validation covering that operation are two facts, and only the
    /// second is what an audit asks about. This is the second.
    #[test]
    fn the_offer_is_what_the_validation_covers() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        assert!(
            provider.fips(),
            "a suite or group outside the validation boundary is on offer"
        );
    }

    /// What is left still completes a handshake, and still has somewhere post-quantum to go.
    ///
    /// `TLS13_AES_128_GCM_SHA256` is mandatory for a TLS 1.3 peer, so a narrowed offer meets any of them; the
    /// hybrid group is what a harvest-now-decrypt-later recording does not get.
    #[test]
    fn the_offer_still_reaches_any_peer() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();

        let suites: Vec<_> = provider
            .cipher_suites
            .iter()
            .map(|s| format!("{:?}", s.suite()))
            .collect();
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| format!("{:?}", g.name())).collect();

        assert!(
            suites.iter().any(|name| name == "TLS13_AES_128_GCM_SHA256"),
            "the suite every TLS 1.3 peer must implement is not offered: {suites:?}"
        );
        assert!(
            groups.iter().any(|name| name.contains("MLKEM")),
            "no post-quantum group is offered: {groups:?}"
        );
    }
}
