//! What every client smeltr opens verifies its far end against: Mozilla's roots and the host's own store, with the
//! connector's authorities added, or the authorities alone when the connector does not trust public roots.
//!
//! ```mermaid
//! flowchart LR
//!   M[Mozilla's roots] --> P[public]
//!   H[the host's store] --> P
//!   P -->|unless trustPublic is false| R[what a client trusts]
//!   A[the connector's authorities] --> R
//! ```
//!
//! A receiver never takes these: whom it admits is its own authorities and fingerprints alone (`io::receiver`), and a
//! peer trusted by its own certificate is checked in `io::peers`. What a connector
//! presents, a client's certificate or a receiver's, is read here too ([`presented`]), so every connector says the
//! same thing about a certificate or a key it cannot use.

use std::sync::{Arc, OnceLock};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use x509_parser::certificate::X509Certificate;

use super::IoError;
use crate::io::peers::{Fingerprint, Hash};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{Peers, Tls};

/// Mozilla's roots and the host's, read once per process. A host store that will not read, wholly or in part, is
/// logged and left out, so the public roots still verify what Mozilla's alone would.
pub fn public() -> &'static [CertificateDer<'static>] {
    static PUBLIC: OnceLock<Vec<CertificateDer<'static>>> = OnceLock::new();
    PUBLIC.get_or_init(|| {
        let host = rustls_native_certs::load_native_certs();
        for error in &host.errors {
            tracing::warn!(name: "host_trust_unreadable", target: "certificates", %error, "a certificate in the host's trust store could not be read");
        }
        let mut seen = std::collections::HashSet::new();
        webpki_root_certs::TLS_SERVER_ROOT_CERTS
            .iter()
            .cloned()
            .chain(host.certs)
            .filter(|c| seen.insert(c.as_ref().to_vec()))
            .collect()
    })
}

/// Every root a client speaking `tls` trusts. Speaking none of its own, the public roots.
pub(crate) fn roots(tls: Option<&Tls>) -> Result<Vec<CertificateDer<'static>>, IoError> {
    let Some(tls) = tls else {
        return Ok(public().to_vec());
    };
    let authorities = match &tls.authorities {
        Some(pem) => certificates(&tls.of, pem, "what it trusts")?,
        None => Vec::new(),
    };
    Ok(trusting(authorities, tls.trust_public))
}

/// What a client given `authorities` trusts: those, and the public roots too when `trust_public`. A connector's rule,
/// for a client that holds its authorities without one: a worker's, for its leader.
pub(crate) fn trusting(authorities: Vec<CertificateDer<'static>>, trust_public: bool) -> Vec<CertificateDer<'static>> {
    let public = if trust_public { public() } else { &[] };
    public.iter().cloned().chain(authorities).collect()
}

/// The peers `tls` names: by fingerprint, and by each certificate it trusts, which may be a peer's own.
pub(crate) fn peers(tls: &Tls) -> Result<Peers, IoError> {
    let mut peers = tls.peers.clone();
    if let Some(pem) = &tls.authorities {
        let trusted = certificates(&tls.of, pem, "what it trusts")?;
        (peers.fingerprints).extend(trusted.iter().map(|der| Fingerprint::of(Hash::Sha256, der)));
    }
    Ok(peers)
}

/// A ureq client's TLS speaking none of its own: the public roots, and no certificate.
pub(crate) fn public_tls() -> ureq::tls::TlsConfig {
    let roots = public()
        .iter()
        .map(|der| ureq::tls::Certificate::from_der(der.as_ref()).to_owned())
        .collect();
    ureq::tls::TlsConfig::builder()
        .root_certs(ureq::tls::RootCerts::Specific(Arc::new(roots)))
        .build()
}

/// `roots`, as the store a rustls client is built on. A host certificate rustls cannot use is skipped, as the
/// platform's own clients skip it; a connector's authorities are checked when its bundle is saved.
pub(crate) fn store(tls: Option<&Tls>) -> Result<Arc<rustls::RootCertStore>, IoError> {
    let mut store = rustls::RootCertStore::empty();
    store.add_parsable_certificates(roots(tls)?);
    Ok(Arc::new(store))
}

/// `roots`, as PEM, for a client that reads its roots from a string (librdkafka's `ssl.ca.pem`).
pub(crate) fn pem(tls: Option<&Tls>) -> Result<String, IoError> {
    Ok(pem_of(&roots(tls)?))
}

/// `roots` as PEM, one block each, in order.
fn pem_of(roots: &[CertificateDer<'static>]) -> String {
    use base64::Engine as _;
    let mut out = String::new();
    for root in roots {
        let body = base64::engine::general_purpose::STANDARD.encode(root.as_ref());
        out.push_str("-----BEGIN CERTIFICATE-----\n");
        for line in body.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
            out.push('\n');
        }
        out.push_str("-----END CERTIFICATE-----\n");
    }
    out
}

/// `roots` as a PEM file at `path`, for a client that names its roots only by a file: curl, under gix. Written
/// beside and renamed over, so a fetch reading it on another thread never sees half of it.
pub fn write_pem_file(roots: &[CertificateDer<'static>], path: &std::path::Path) -> Result<(), String> {
    crate::disk::write_whole(path, pem_of(roots).as_bytes(), crate::disk::Readers::Anyone)
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// The certificate a connector presents, and the key it signs with.
pub(crate) struct Presented {
    /// Leaf first, with any intermediates after it.
    pub(crate) chain: Vec<CertificateDer<'static>>,
    pub(crate) key: PrivateKeyDer<'static>,
    /// `chain` as the certificate entry holds it, for a client that reads PEM.
    pub(crate) chain_pem: String,
    /// `key` as the certificate entry holds it, for a client that reads PEM.
    pub(crate) key_pem: String,
}

/// What `tls` presents, or `None` when it names no certificate. A certificate this worker cannot obtain is an
/// error here, never a connection that silently falls back to presenting nothing. So is one that cannot authenticate
/// from `tls`'s side, which the far end would refuse at the handshake.
pub(crate) fn presented(tls: &Tls, secrets: &HeldSecrets) -> Result<Option<Presented>, IoError> {
    tls.certificate
        .as_deref()
        .map(|name| {
            let presented = held_certificate(&tls.of, name, secrets)?;
            refuse_unless_usable(&presented.chain_pem, tls.side).map_err(|why| {
                let verb = if tls.side == Side::Server { "serves" } else { "presents" };
                IoError::transient(format!("{} {verb} a certificate {why}", tls.of))
            })?;
            Ok(presented)
        })
        .transpose()
}

/// The certificate `name` from Admin -> Certificates, as this worker holds it. `of` names the connector presenting
/// it, as `source "in"`, for an operator reading the failure.
pub(crate) fn held_certificate(of: &str, name: &str, secrets: &HeldSecrets) -> Result<Presented, IoError> {
    let named = |what: &str| IoError::transient(format!("{of}: {what}"));
    let (chain_pem, key_pem) = secrets.certificate(name).ok_or_else(|| {
        named(&format!(
            "it presents the certificate {name:?}, which this worker does not have"
        ))
    })?;
    let chain = certificates(of, &chain_pem, "its certificate")?;
    // Every accepted key format is unencrypted PEM: an encrypted one reaches here as a parse failure, and saying so
    // is the difference between a fixable message and a handshake nobody can explain.
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|e| named(&format!("its private key is not an unencrypted PEM private key: {e}")))?;
    Ok(Presented {
        chain,
        key,
        chain_pem,
        key_pem,
    })
}

/// Every certificate in `pem`, one of the certificate fields of the connector `of` names, in the order it was written.
/// `what` names the field for an operator reading the failure.
pub(crate) fn certificates(of: &str, pem: &str, what: &str) -> Result<Vec<CertificateDer<'static>>, IoError> {
    let named = |why: String| IoError::transient(format!("{of}: {what} {why}"));
    let all = CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| named(format!("is not a certificate: {e}")))?;
    if all.is_empty() {
        return Err(named("holds no certificate".to_string()));
    }
    Ok(all)
}

/// Every certificate in the PEM file at `path`, in the order it was written. An error names the file.
pub(crate) fn certificates_file(path: &std::path::Path) -> Result<Vec<CertificateDer<'static>>, String> {
    CertificateDer::pem_file_iter(path)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// The unencrypted PEM private key in the file at `path`. An error names the file.
pub(crate) fn key_file(path: &std::path::Path) -> Result<PrivateKeyDer<'static>, String> {
    PrivateKeyDer::from_pem_file(path).map_err(|e| format!("{}: {e}", path.display()))
}

/// Which side of a TLS handshake a certificate is presented from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// By a connector connecting out.
    Client,
    /// By a Kafka connector connecting out, through librdkafka's TLS.
    Kafka,
    /// By a receiver, to its senders.
    Server,
}

/// Why a certificate cannot authenticate from a side of the handshake.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Unusable {
    /// Its Extended Key Usage leaves out the purpose of that side. A Kafka connector checks a client's Extended Key
    /// Usage, so that case is `NotFor(Side::Client)`. `NotFor(Side::Kafka)` means its key is ML-DSA, which
    /// librdkafka's TLS cannot sign a handshake with.
    NotFor(Side),
    /// Its Key Usage names permissions that leave out the signature either side makes.
    NoSignature,
    /// It could not be read, and why.
    Unreadable(String),
}

/// Whether a presented certificate can authenticate from `side`. Read with the same library the connectors build
/// their TLS configs against: a deploy must not accept what a handshake would go on to refuse. Either extension
/// absent entirely rules nothing out -- RFC 5280's own default -- so only one naming purposes or permissions and
/// excluding what this needs is refused.
pub(crate) fn usable(pem: &str, side: Side) -> Result<(), Unusable> {
    let leaf = leaf(pem)?;
    let cert = parsed(&leaf)?;
    match (cert.extended_key_usage(), side) {
        (Ok(Some(eku)), Side::Client | Side::Kafka) if !eku.value.client_auth => {
            return Err(Unusable::NotFor(Side::Client));
        }
        (Ok(Some(eku)), Side::Server) if !eku.value.server_auth => return Err(Unusable::NotFor(side)),
        (Ok(_), _) => {}
        (Err(e), _) => {
            return Err(Unusable::Unreadable(format!(
                "whose Extended Key Usage could not be read: {e}"
            )));
        }
    }
    if side == Side::Kafka && ML_DSA.contains(&cert.public_key().algorithm.algorithm.to_id_string().as_str()) {
        return Err(Unusable::NotFor(Side::Kafka));
    }
    // Either end signs the handshake, which is what digitalSignature names permission for: rustls offers only
    // ephemeral key exchange, so no end encrypts with its certificate's key. Present but false is a certificate
    // meant for key exchange, not signing -- the Extended Key Usage names the purpose, this the means, and a far
    // end enforcing KeyUsage checks both.
    Ok(may_sign(&cert)?)
}

/// The algorithm identifiers of ML-DSA-44, -65 and -87, in that order. Each names both a key of that parameter set
/// and a signature made with one.
pub(crate) const ML_DSA: [&str; 3] = [
    "2.16.840.1.101.3.4.3.17",
    "2.16.840.1.101.3.4.3.18",
    "2.16.840.1.101.3.4.3.19",
];

/// Whether the first certificate in `pem` may sign, as [`may_sign`] decides.
pub(crate) fn signs(pem: &str) -> Result<(), Unusable> {
    Ok(may_sign(&parsed(&leaf(pem)?)?)?)
}

/// Why a certificate's key may not sign.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Unsigned {
    /// Its Key Usage leaves out a digital signature.
    NotPermitted,
    /// Its Key Usage could not be read; this says why.
    Unreadable(String),
}

impl From<Unsigned> for Unusable {
    fn from(why: Unsigned) -> Unusable {
        match why {
            Unsigned::NotPermitted => Unusable::NoSignature,
            Unsigned::Unreadable(e) => Unusable::Unreadable(format!("whose Key Usage could not be read: {e}")),
        }
    }
}

/// Whether `cert`'s Key Usage permits a digital signature. A certificate with no Key Usage permits it.
pub(crate) fn may_sign(cert: &X509Certificate<'_>) -> Result<(), Unsigned> {
    match cert.key_usage() {
        Ok(Some(usage)) if !usage.value.digital_signature() => Err(Unsigned::NotPermitted),
        Ok(_) => Ok(()),
        Err(e) => Err(Unsigned::Unreadable(e.to_string())),
    }
}

/// The first certificate in `pem`, which is the end-entity certificate.
fn leaf(pem: &str) -> Result<CertificateDer<'static>, Unusable> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .next()
        .ok_or_else(|| Unusable::Unreadable("it holds no certificate".to_string()))?
        .map_err(|e| Unusable::Unreadable(format!("{e}")))
}

fn parsed<'a>(leaf: &'a CertificateDer<'_>) -> Result<X509Certificate<'a>, Unusable> {
    let (_, cert) = x509_parser::parse_x509_certificate(leaf.as_ref())
        .map_err(|e| Unusable::Unreadable(format!("that is not a certificate this can read: {e}")))?;
    Ok(cert)
}

/// Refuses a presented certificate that cannot authenticate from `side` ([`usable`]), saying why as the clause
/// after "a certificate", for a connector presenting it.
pub(crate) fn refuse_unless_usable(pem: &str, side: Side) -> Result<(), String> {
    usable(pem, side).map_err(|why| match why {
        Unusable::NotFor(Side::Client) => "whose Extended Key Usage does not permit client authentication, so a far \
             end enforcing it refuses this certificate at the handshake: a connector connecting out presents it as \
             a client certificate. Choose a certificate issued for clients"
            .to_string(),
        Unusable::NotFor(Side::Server) => "whose Extended Key Usage does not permit server authentication, so a \
             sender refuses this certificate at the handshake: a receiver serves it as a server certificate. Choose \
             a certificate issued for servers"
            .to_string(),
        Unusable::NoSignature => "whose Key Usage does not permit a digital signature, so it cannot sign the \
             handshake a far end enforcing it requires"
            .to_string(),
        Unusable::NotFor(Side::Kafka) => {
            "whose key is ML-DSA, which a Kafka connector cannot sign the handshake with. Choose a \
             certificate with another key type"
                .to_string()
        }
        Unusable::Unreadable(why) => why,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn speaking(authorities: Option<&str>, trust_public: bool) -> Tls {
        Tls {
            of: "source \"in\"".to_string(),
            certificate: None,
            authorities: authorities.map(str::to_string),
            trust_public,
            side: Side::Client,
            peers: Default::default(),
        }
    }

    fn authority() -> String {
        rcgen::generate_simple_self_signed(vec!["ca.acme.test".to_string()])
            .unwrap()
            .cert
            .pem()
    }

    #[test]
    fn a_client_speaking_no_tls_of_its_own_trusts_mozillas_roots() {
        let roots = roots(None).unwrap();
        assert!(roots.len() >= webpki_root_certs::TLS_SERVER_ROOT_CERTS.len());
        assert!(
            webpki_root_certs::TLS_SERVER_ROOT_CERTS
                .iter()
                .all(|r| roots.contains(r))
        );
    }

    #[test]
    fn a_connectors_authorities_are_added_to_the_public_roots() {
        let ca = authority();
        let roots = roots(Some(&speaking(Some(&ca), true))).unwrap();
        assert_eq!(roots.len(), public().len() + 1);
    }

    #[test]
    fn a_connector_that_does_not_trust_public_roots_trusts_its_authorities_alone() {
        let ca = authority();
        let roots = roots(Some(&speaking(Some(&ca), false))).unwrap();
        assert_eq!(roots.len(), 1);
    }

    #[test]
    fn the_pem_reads_back_as_the_same_roots() {
        let ca = authority();
        let id = speaking(Some(&ca), true);
        let back = CertificateDer::pem_slice_iter(pem(Some(&id)).unwrap().as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(back, roots(Some(&id)).unwrap());
    }

    #[test]
    fn the_pem_file_reads_back_as_the_same_roots() {
        let path = std::env::temp_dir().join(format!("smeltr-trust-pem-file-{}.pem", std::process::id()));
        write_pem_file(public(), &path).unwrap();
        assert_eq!(certificates_file(&path).unwrap(), public());
        std::fs::remove_file(&path).ok();
    }

    /// A certificate whose Key Usage leaves out a digital signature cannot sign, whatever it is used for; one with
    /// no Key Usage at all can.
    #[test]
    fn a_certificate_signs_only_where_its_key_usage_permits() {
        use rcgen::KeyUsagePurpose::{DigitalSignature, KeyEncipherment};
        let with = |usages| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
            params.key_usages = usages;
            params.self_signed(&key).unwrap().pem()
        };
        assert_eq!(signs(&with(vec![DigitalSignature])), Ok(()));
        assert_eq!(signs(&with(Vec::new())), Ok(()));
        assert_eq!(signs(&with(vec![KeyEncipherment])), Err(Unusable::NoSignature));
        assert_eq!(
            usable(&with(vec![KeyEncipherment]), Side::Client),
            Err(Unusable::NoSignature)
        );
    }

    /// A Kafka connector presents a certificate as a client, through librdkafka's TLS, which cannot sign with an
    /// ML-DSA key of any size. Every other connector signs with any key this leader makes.
    #[test]
    fn a_kafka_connector_refuses_only_an_ml_dsa_key() {
        let rsa = rcgen::KeyPair::generate_rsa_for(&rcgen::PKCS_RSA_SHA384, rcgen::RsaKeySize::_3072).unwrap();
        let keys = [
            (rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_44).unwrap(), true),
            (rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_65).unwrap(), true),
            (rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap(), true),
            (
                rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap(),
                false,
            ),
            (
                rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap(),
                false,
            ),
            (rsa, false),
        ];
        for (key, ml_dsa) in keys {
            let params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
            let pem = params.self_signed(&key).unwrap().pem();
            assert_eq!(usable(&pem, Side::Client), Ok(()));
            assert_eq!(usable(&pem, Side::Server), Ok(()));
            let expected = if ml_dsa {
                Err(Unusable::NotFor(Side::Kafka))
            } else {
                Ok(())
            };
            assert_eq!(usable(&pem, Side::Kafka), expected, "{:?}", key.algorithm());
        }
    }

    /// Fails when the AWS-LC module librdkafka is built against moves past 4.x. Its TLS has no ML-DSA signature
    /// in 4.x; 5.0 adds it (aws/aws-lc#2905). Then lift the Kafka refusal of an ML-DSA key, and test a Kafka
    /// connector presenting one to a broker.
    #[test]
    fn librdkafka_is_built_against_an_aws_lc_whose_tls_signs_with_no_ml_dsa() {
        let version = std::ffi::CStr::from_bytes_with_nul(openssl_sys::AWSLC_VERSION_NUMBER_STRING).unwrap();
        assert!(
            version.to_str().unwrap().starts_with("4."),
            "AWS-LC is now {version:?}, past 4.x. Check whether its TLS signs with ML-DSA, then lift Side::Kafka's \
             refusal of an ML-DSA key (Unusable::NotFor(Side::Kafka)) and test a Kafka connector presenting one"
        );
    }

    /// A Kafka connector presents its certificate as a client: one not for clients is refused as a client's is.
    #[test]
    fn a_kafka_connector_refuses_a_certificate_not_for_clients() {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let pem = params.self_signed(&key).unwrap().pem();
        assert_eq!(usable(&pem, Side::Kafka), Err(Unusable::NotFor(Side::Client)));
        assert!(
            refuse_unless_usable(&pem, Side::Kafka)
                .unwrap_err()
                .contains("client authentication")
        );
    }

    #[test]
    fn authorities_that_are_not_certificates_are_refused() {
        let error = roots(Some(&speaking(Some("not a certificate"), true))).unwrap_err();
        assert!(error.to_string().contains("holds no certificate"), "{error}");
    }
}
