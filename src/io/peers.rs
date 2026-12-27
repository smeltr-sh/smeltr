//! Whether a connector admits its peer by the certificate the peer presents: a sender to a receiver (RFC 5425, 5), or
//! the server a source or destination connects to. A refused peer gets an alert in the handshake.
//!
//! ```mermaid
//! flowchart TD
//!   C[a peer's certificate] --> F{it is one the connector names,<br/>by fingerprint or whole}
//!   F -->|yes| D{its dates hold}
//!   F -->|no| V{it chains to a root the connector trusts}
//!   D -->|no| R[refused]
//!   V -->|no| R
//!   D -->|yes| N{it is issued to the server's host,<br/>or to a sender name if any are set}
//!   V -->|yes| N
//!   N -->|yes| A[admitted]
//!   N -->|no| R
//! ```

use std::fmt;
use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{CertificateError, DigitallySignedStruct, DistinguishedName, Error, RootCertStore, SignatureScheme};

use crate::format::bytes_text::BytesForm;
use crate::io::settings::Peers;

/// A hash a fingerprint is taken with, by the label RFC 4572 gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hash {
    /// RFC 5425 (4.2.1) has every implementation take it.
    Sha1,
    Sha256,
}

impl Hash {
    fn label(self) -> &'static str {
        match self {
            Hash::Sha1 => "sha-1",
            Hash::Sha256 => "sha-256",
        }
    }

    fn algorithm(self) -> &'static aws_lc_rs::digest::Algorithm {
        match self {
            Hash::Sha1 => &aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY,
            Hash::Sha256 => &aws_lc_rs::digest::SHA256,
        }
    }
}

/// A certificate's fingerprint: a hash of its DER. Shown as RFC 5425 (4.2.1) writes one, `sha-256:AB:CD:…`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fingerprint {
    hash: Hash,
    digest: Vec<u8>,
}

impl Fingerprint {
    /// `der`'s, taken with `hash`.
    pub fn of(hash: Hash, der: &[u8]) -> Fingerprint {
        Fingerprint {
            hash,
            digest: aws_lc_rs::digest::digest(hash.algorithm(), der).as_ref().to_vec(),
        }
    }

    /// One as RFC 5425 (4.2.1) writes it: a label, `sha-1` or `sha-256`, a colon, then the hash's bytes in hex. Its
    /// case, and the colons between bytes, are the writer's choice. `Err` says what is wrong with it.
    pub fn parse(text: &str) -> Result<Fingerprint, String> {
        let (label, hex) = text.trim().split_once(':').ok_or("it has no label, as sha-256:")?;
        let hash = match label.to_ascii_lowercase().as_str() {
            "sha-1" => Hash::Sha1,
            "sha-256" => Hash::Sha256,
            _ => return Err(format!("{label:?} is not sha-1 or sha-256")),
        };
        let hex: String = hex.chars().filter(|&c| c != ':').collect();
        let digest = BytesForm::Hex
            .bytes(hex.as_bytes())
            .ok_or("its hash is not hexadecimal bytes")?;
        let length = hash.algorithm().output_len();
        if digest.len() != length {
            return Err(format!(
                "a {} hash is {length} bytes, and it holds {}",
                hash.label(),
                digest.len()
            ));
        }
        Ok(Fingerprint { hash, digest })
    }

    /// Whether it is `der`'s.
    fn is_of(&self, der: &[u8]) -> bool {
        *self == Fingerprint::of(self.hash, der)
    }
}

impl fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.hash.label())?;
        for byte in &self.digest {
            write!(f, ":{byte:02X}")?;
        }
        Ok(())
    }
}

/// Whether `host`, a name a receiver admits, is a host name, its left-most label `*` where it stands for any one.
pub(crate) fn is_host(host: &str) -> bool {
    let host = host.strip_prefix("*.").unwrap_or(host);
    let label = |l: &str| {
        (1..=63).contains(&l.len())
            && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && !l.starts_with('-')
            && !l.ends_with('-')
    };
    host.len() <= 253 && host.split('.').all(label)
}

/// Whether `host`, a name a receiver admits, matches `named`, one a sender's certificate holds. Either may begin with
/// `*.`, which stands for any one left-most label (RFC 5425, 5.2), so `*.example.com` matches `a.example.com` and
/// neither `example.com` nor `a.b.example.com`. Case does not count.
fn matches(host: &str, named: &str) -> bool {
    let (host, named) = (host.to_ascii_lowercase(), named.to_ascii_lowercase());
    let within = |domain: &str, name: &str| {
        name.split_once('.')
            .is_some_and(|(label, rest)| !label.is_empty() && label != "*" && rest == domain)
    };
    match (host.strip_prefix("*."), named.strip_prefix("*.")) {
        (Some(domain), None) => within(domain, &named),
        (None, Some(domain)) => within(domain, &host),
        _ => host == named,
    }
}

/// The host names `der` is issued to: its subjectAltName's dNSNames, or, where it has no subjectAltName names at all,
/// its subject's common name, which RFC 6125 (6.4.4) has a client read only then.
fn hosts(der: &[u8]) -> Vec<String> {
    let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) else {
        return Vec::new();
    };
    if let Ok(Some(san)) = cert.subject_alternative_name()
        && !san.value.general_names.is_empty()
    {
        return (san.value.general_names.iter())
            .filter_map(|name| match name {
                x509_parser::extensions::GeneralName::DNSName(n) => Some((*n).to_string()),
                _ => None,
            })
            .collect();
    }
    cert.subject()
        .iter_common_name()
        .filter_map(|cn| cn.as_str().ok().map(str::to_string))
        .collect()
}

/// What checks a sender's certificate: `authorities` for one that chains to them, and `peers` for the rest. `Err`
/// says why it cannot be built.
pub(crate) fn of_senders(
    authorities: &[CertificateDer<'static>],
    peers: &Peers,
    provider: Arc<CryptoProvider>,
) -> Result<Arc<dyn ClientCertVerifier>, String> {
    let mut roots = RootCertStore::empty();
    for authority in authorities {
        roots.add(authority.clone()).map_err(|e| e.to_string())?;
    }
    let chained = (!roots.is_empty())
        .then(|| rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone()).build())
        .transpose()
        .map_err(|e| e.to_string())?;
    // A sender with several certificates picks one the hinted authorities issued. Anyone may have issued one named by
    // its fingerprint, so the authorities are a hint only where every fingerprint is an authority's own.
    let is_authority = |der: &&CertificateDer<'_>| {
        x509_parser::parse_x509_certificate(der.as_ref()).is_ok_and(|(_, certificate)| certificate.is_ca())
    };
    let hinted = (peers.fingerprints.iter()).all(|f| {
        authorities
            .iter()
            .filter(is_authority)
            .any(|authority| f.is_of(authority))
    });
    Ok(Arc::new(PeerVerifier {
        hints: (chained.as_ref().filter(|_| hinted))
            .map(|chained| chained.root_hint_subjects().to_vec())
            .unwrap_or_default(),
        peers: peers.clone(),
        chained,
        algorithms: provider.signature_verification_algorithms,
    }))
}

/// What checks a server's certificate: `roots` for one that chains to them, and `peers` for the rest. `Err` says why
/// it cannot be built.
pub(crate) fn of_servers(
    roots: Arc<RootCertStore>,
    peers: Peers,
    provider: Arc<CryptoProvider>,
) -> Result<Arc<dyn ServerCertVerifier>, String> {
    let chained = (!roots.is_empty())
        .then(|| WebPkiServerVerifier::builder_with_provider(roots, provider.clone()).build())
        .transpose()
        .map_err(|e| e.to_string())?;
    Ok(Arc::new(PeerVerifier {
        hints: Vec::new(),
        peers,
        chained: chained.map(|chained| chained as Arc<dyn ServerCertVerifier>),
        algorithms: provider.signature_verification_algorithms,
    }))
}

/// A peer's certificate checked as the module says, `chained` checking one that is not named.
#[derive(Debug)]
struct PeerVerifier<Chained: ?Sized> {
    peers: Peers,
    chained: Option<Arc<Chained>>,
    /// The issuers a sender is told of. A server is told of none.
    hints: Vec<DistinguishedName>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl<Chained: ?Sized> PeerVerifier<Chained> {
    /// Whether the connector names `der` itself. `Err` when it does and `now` is outside its dates.
    fn names(&self, der: &CertificateDer<'_>, now: UnixTime) -> Result<bool, Error> {
        if !self.peers.fingerprints.iter().any(|f| f.is_of(der)) {
            return Ok(false);
        }
        let (_, certificate) =
            x509_parser::parse_x509_certificate(der).map_err(|_| Error::from(CertificateError::BadEncoding))?;
        let (now, validity) = (i128::from(now.as_secs()), certificate.validity());
        if now < i128::from(validity.not_before.timestamp()) {
            return Err(CertificateError::NotValidYet.into());
        }
        if now > i128::from(validity.not_after.timestamp()) {
            return Err(CertificateError::Expired.into());
        }
        Ok(true)
    }

    /// `chained`, or the refusal of a peer that is not named where the connector trusts no root.
    fn chained(&self) -> Result<&Chained, Error> {
        self.chained.as_deref().ok_or_else(refused)
    }
}

/// The alert a refused peer is sent: access_denied.
fn refused() -> Error {
    CertificateError::ApplicationVerificationFailure.into()
}

impl ClientCertVerifier for PeerVerifier<dyn ClientCertVerifier> {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &self.hints
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        if !self.names(end_entity, now)? {
            self.chained()?.verify_client_cert(end_entity, intermediates, now)?;
        }
        let issued_to = |name: &String| hosts(end_entity).iter().any(|host| matches(name, host));
        match self.peers.sender_names.is_empty() || self.peers.sender_names.iter().any(issued_to) {
            true => Ok(ClientCertVerified::assertion()),
            false => Err(refused()),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

impl ServerCertVerifier for PeerVerifier<dyn ServerCertVerifier> {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if !self.names(end_entity, now)? {
            return (self.chained()?).verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now);
        }
        rustls::client::verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fingerprint_reads_as_rfc_5425_writes_it_and_shows_so() {
        let der = b"a certificate";
        let sha256 = Fingerprint::of(Hash::Sha256, der);
        let shown = sha256.to_string();
        assert!(shown.starts_with("sha-256:"), "{shown}");
        assert_eq!(shown.len(), "sha-256".len() + 32 * 3);
        assert_eq!(Fingerprint::parse(&shown), Ok(sha256.clone()));
        // Its label in any case, its hex in either, its colons left out.
        let loose = format!(
            "SHA-256:{}",
            shown["sha-256:".len()..].replace(':', "").to_ascii_lowercase()
        );
        assert_eq!(Fingerprint::parse(&loose), Ok(sha256));
        let sha1 = Fingerprint::of(Hash::Sha1, der);
        assert_eq!(sha1.to_string().len(), 65, "RFC 5425 (4.2.1)");
        assert_eq!(Fingerprint::parse(&sha1.to_string()), Ok(sha1));
        assert!(Fingerprint::parse(&shown[..shown.len() - 3]).is_err());
        assert!(Fingerprint::parse("md5:AB").is_err());
        assert!(Fingerprint::parse("ABCD").is_err());
        assert!(Fingerprint::parse("sha-1:zz").is_err());
        assert!(Fingerprint::parse("sha-256:é").is_err());
        assert!(Fingerprint::parse(&format!("sha-1{}", ":+F".repeat(20))).is_err());
    }

    #[test]
    fn a_host_matches_by_its_name_or_one_left_most_wildcard() {
        assert!(matches("a.example.com", "A.Example.com"));
        assert!(matches("*.example.com", "a.example.com"));
        assert!(matches("a.example.com", "*.example.com"));
        assert!(matches("*.example.com", "*.example.com"));
        for name in ["example.com", "a.b.example.com", "a.example.org", "*"] {
            assert!(!matches("*.example.com", name), "{name}");
            assert!(!matches(name, "*.example.com"), "{name}");
        }
        assert!(!matches("a.example.com", "b.example.com"));
    }

    #[test]
    fn a_host_is_labels_its_left_most_maybe_a_wildcard() {
        for host in ["example.com", "*.example.com", "a-b.c", "localhost"] {
            assert!(is_host(host), "{host}");
        }
        for host in ["", "a..b", "-a.b", "a.*.b", "*", "a b", "a.b.", &"a".repeat(64)] {
            assert!(!is_host(host), "{host}");
        }
    }

    /// Seconds since the epoch at the first instant of `year`.
    fn at(year: i32) -> UnixTime {
        let secs = rcgen::date_time_ymd(year, 1, 1).unix_timestamp();
        UnixTime::since_unix_epoch(std::time::Duration::from_secs(secs.try_into().unwrap()))
    }

    /// A certificate for `peer.test`, valid from 2020 to 2030, marked an authority or not, and issued by itself or by
    /// `issuer`.
    fn certificate(authority: bool, issuer: Option<&rcgen::Issuer<'_, rcgen::KeyPair>>) -> CertificateDer<'static> {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["peer.test".to_string()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2020, 1, 1);
        params.not_after = rcgen::date_time_ymd(2030, 1, 1);
        if authority {
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        }
        match issuer {
            Some(issuer) => params.signed_by(&key, issuer),
            None => params.self_signed(&key),
        }
        .unwrap()
        .der()
        .clone()
    }

    /// Every shape a peer's own certificate takes: self-signed, self-signed and marked an authority, and issued by an
    /// authority the connector does not hold.
    fn own_certificates() -> [CertificateDer<'static>; 3] {
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let issuer = rcgen::Issuer::new(params, rcgen::KeyPair::generate().unwrap());
        [
            certificate(false, None),
            certificate(true, None),
            certificate(false, Some(&issuer)),
        ]
    }

    fn naming(der: &CertificateDer<'_>, sender_names: &[&str]) -> Peers {
        Peers {
            fingerprints: vec![Fingerprint::of(Hash::Sha256, der)],
            sender_names: sender_names.iter().map(|n| n.to_string()).collect(),
        }
    }

    fn provider() -> Arc<CryptoProvider> {
        Arc::new(rustls::crypto::aws_lc_rs::default_provider())
    }

    const EXPIRED: Error = Error::InvalidCertificate(CertificateError::Expired);
    const NOT_YET: Error = Error::InvalidCertificate(CertificateError::NotValidYet);

    #[test]
    fn a_named_server_is_admitted_within_its_dates_and_under_its_name() {
        let stranger = certificate(false, None);
        for der in own_certificates() {
            let verifier = of_servers(Arc::new(RootCertStore::empty()), naming(&der, &[]), provider()).unwrap();
            let verify = |der: &CertificateDer<'_>, host: &'static str, year| {
                let host = ServerName::try_from(host).unwrap();
                verifier.verify_server_cert(der, &[], &host, &[], at(year)).map(|_| ())
            };
            assert_eq!(verify(&der, "peer.test", 2025), Ok(()));
            assert_eq!(verify(&der, "peer.test", 2031), Err(EXPIRED));
            assert_eq!(verify(&der, "peer.test", 2019), Err(NOT_YET));
            assert!(matches!(
                verify(&der, "other.test", 2025),
                Err(Error::InvalidCertificate(
                    CertificateError::NotValidForNameContext { .. }
                ))
            ));
            assert_eq!(verify(&stranger, "peer.test", 2025), Err(refused()));
        }
    }

    #[test]
    fn a_named_sender_is_admitted_within_its_dates_and_under_a_sender_name() {
        let stranger = certificate(false, None);
        for der in own_certificates() {
            let verify = |names: &[&str], der_shown: &CertificateDer<'_>, year| {
                let verifier = of_senders(&[], &naming(&der, names), provider()).unwrap();
                verifier.verify_client_cert(der_shown, &[], at(year)).map(|_| ())
            };
            assert_eq!(verify(&[], &der, 2025), Ok(()));
            assert_eq!(verify(&["*.test"], &der, 2025), Ok(()));
            assert_eq!(verify(&["other.test"], &der, 2025), Err(refused()));
            assert_eq!(verify(&[], &der, 2031), Err(EXPIRED));
            assert_eq!(verify(&[], &der, 2019), Err(NOT_YET));
            assert_eq!(verify(&[], &stranger, 2025), Err(refused()));
        }
    }

    /// A sender may pick the certificate it presents by the issuers it is told of, so it is told of the authorities
    /// only where no other issuer's certificate would do.
    #[test]
    fn a_sender_is_told_of_the_authorities_only_where_they_issued_every_certificate_admitted() {
        let [own, authority, issued] = own_certificates();
        let hints = |authorities: &[CertificateDer<'static>], named: &CertificateDer<'_>| {
            let verifier = of_senders(authorities, &naming(named, &[]), provider()).unwrap();
            verifier.root_hint_subjects().len()
        };
        assert_eq!(hints(std::slice::from_ref(&authority), &authority), 1);
        assert_eq!(hints(std::slice::from_ref(&authority), &own), 0);
        assert_eq!(hints(std::slice::from_ref(&issued), &issued), 0);
    }
}
