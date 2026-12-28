//! IAM Roles Anywhere: a role's credentials for a worker with no AWS identity of its own, obtained by signing a
//! CreateSession request with a certificate's private key in place of an access key
//! (<https://docs.aws.amazon.com/rolesanywhere/latest/userguide/authentication-sign-process.html>).
//!
//! The request is signed as Signature Version 4 is, but with an X.509 algorithm: the certificate travels in the
//! request, its serial number stands where an access key's ID would, and the string to sign is signed with the
//! certificate's key: over SHA-256 for an RSA or ECDSA key, and as ML-DSA signs for an ML-DSA one.

use std::time::{Duration, SystemTime};

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::error::Unspecified;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{
    EcdsaCurve, EcdsaKeyPair, EcdsaSignatureFormat, EcdsaSigningAlgorithm, ML_DSA_44_SIGNING, ML_DSA_65_SIGNING,
    ML_DSA_87_SIGNING, PqdsaKeyPair, RSA_PKCS1_SHA256, RsaKeyPair,
};
use base64::Engine;
use object_store::aws::AwsCredential;
use object_store::client::HttpRequestBody;

use super::IoError;
use super::secrets::HeldSecrets;
use super::trust::Unsigned;
use crate::format::bytes_text::BytesForm;

/// How long a session is asked to last, as for a role assumed through STS.
const SESSION: Duration = Duration::from_secs(3600);

/// A certificate from Admin -> Certificates, ready to sign CreateSession requests.
pub(crate) struct Certificate {
    /// The leaf, base64 DER, as `X-Amz-X509` carries it.
    leaf: String,
    /// The intermediates, each base64 DER, comma-separated, as `X-Amz-X509-Chain` carries them.
    intermediates: Option<String>,
    /// The leaf's serial number, in decimal.
    serial: String,
    key: Key,
}

impl std::fmt::Debug for Certificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Certificate")
            .field("serial", &self.serial)
            .finish_non_exhaustive()
    }
}

impl Certificate {
    /// The certificate `name`, as this worker holds it. `of` names the connector, for an operator reading the
    /// failure.
    pub(crate) fn held(of: &str, name: &str, secrets: &HeldSecrets) -> Result<Certificate, IoError> {
        let presented = super::trust::held_certificate(of, name, secrets)?;
        let refused = |why: String| IoError::transient(format!("{of}: the certificate {name:?} {why}"));
        let key = Key::read(presented.key.secret_der()).ok_or_else(|| {
            refused(
                "has a key that is not RSA (2048 to 8192 bits), ECDSA (P-256, P-384 or P-521) or ML-DSA; use a \
                 certificate with one of these keys"
                    .to_string(),
            )
        })?;
        let (leaf, intermediates) = presented
            .chain
            .split_first()
            .expect("`held_certificate` refuses a chain with no certificate");
        let (_, parsed) = x509_parser::parse_x509_certificate(leaf.as_ref())
            .map_err(|e| refused(format!("is not a certificate: {e}")))?;
        // Roles Anywhere requires the end-entity certificate's Key Usage to include Digital Signature
        // (<https://docs.aws.amazon.com/rolesanywhere/latest/userguide/trust-model.html#signature-validation>).
        super::trust::may_sign(&parsed).map_err(|why| {
            refused(match why {
                Unsigned::NotPermitted => {
                    "has a Key Usage that does not permit a digital signature, which IAM Roles Anywhere requires"
                        .to_string()
                }
                Unsigned::Unreadable(e) => format!("has a Key Usage that could not be read: {e}"),
            })
        })?;
        let base64 = |der: &[u8]| base64::engine::general_purpose::STANDARD.encode(der);
        Ok(Certificate {
            leaf: base64(leaf.as_ref()),
            intermediates: (!intermediates.is_empty()).then(|| {
                intermediates
                    .iter()
                    .map(|c| base64(c.as_ref()))
                    .collect::<Vec<_>>()
                    .join(",")
            }),
            serial: parsed.tbs_certificate.serial.to_string(),
            key,
        })
    }

    /// The CreateSession request for `role`, sent to `endpoint` in `region` at `now`, signed.
    pub(crate) fn session_request(
        &self,
        endpoint: &str,
        region: &str,
        role: &SessionFor<'_>,
        now: SystemTime,
    ) -> Result<http::Request<HttpRequestBody>, String> {
        let body = serde_json::json!({
            "durationSeconds": SESSION.as_secs(),
            "profileArn": role.profile_arn,
            "roleArn": role.role_arn,
            "trustAnchorArn": role.trust_anchor_arn,
        })
        .to_string();
        let uri: http::Uri = format!("{}/sessions", endpoint.trim_end_matches('/'))
            .parse()
            .map_err(|e| format!("{endpoint} is no address: {e}"))?;
        let host = uri.authority().map(|a| a.as_str().to_string()).unwrap_or_default();
        let (date, stamp) = amz_date(now);
        let mut headers = vec![
            ("content-type", "application/json".to_string()),
            ("host", host),
            ("x-amz-date", stamp.clone()),
            ("x-amz-x509", self.leaf.clone()),
        ];
        headers.extend(self.intermediates.clone().map(|chain| ("x-amz-x509-chain", chain)));
        // Sorted by name, as the canonical request lists them.
        let signed = headers.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(";");
        let canonical_headers: String = headers
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect();
        let canonical = format!(
            "POST\n{}\n\n{canonical_headers}\n{signed}\n{}",
            uri.path(),
            sha256_hex(body.as_bytes())
        );
        let scope = format!("{date}/{region}/rolesanywhere/aws4_request");
        let algorithm = self.key.algorithm();
        let to_sign = format!("{algorithm}\n{stamp}\n{scope}\n{}", sha256_hex(canonical.as_bytes()));
        let signature = self
            .key
            .sign(to_sign.as_bytes())
            .map_err(|_| "signing: AWS-LC refused to sign".to_string())?;
        let authorization = format!(
            "{algorithm} Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
            self.serial,
            BytesForm::Hex.text(&signature)
        );
        let mut request = http::Request::builder().method(http::Method::POST).uri(uri);
        // Every signed header goes out as signed, `host` included: left to the HTTP client, a `host` that names the
        // default port could be sent without it, and the signature would not match.
        for (name, value) in &headers {
            request = request.header(*name, value);
        }
        request
            .header(http::header::AUTHORIZATION, authorization)
            .body(HttpRequestBody::from(body))
            .map_err(|e| e.to_string())
    }
}

/// A private key of a type Roles Anywhere accepts.
enum Key {
    Rsa(RsaKeyPair),
    Ecdsa(EcdsaKeyPair),
    MlDsa(PqdsaKeyPair),
}

impl Key {
    /// The key `der` holds, PKCS#8, SEC1 or PKCS#1. `None` for a key of a type Roles Anywhere does not name, for RSA
    /// outside 2048 to 8192 bits, and for ECDSA on any curve except P-256, P-384 and P-521, the three a live test found
    /// Roles Anywhere accepting.
    fn read(der: &[u8]) -> Option<Key> {
        let rsa = || RsaKeyPair::from_pkcs8(der).or_else(|_| RsaKeyPair::from_der(der)).ok();
        // SHA-256 on every curve: a live probe found Roles Anywhere refusing a P-384 signature over SHA-384.
        let ecdsa = || {
            [EcdsaCurve::P256, EcdsaCurve::P384, EcdsaCurve::P521]
                .into_iter()
                .filter_map(|curve| EcdsaSigningAlgorithm::get(curve, &SHA256, EcdsaSignatureFormat::ASN1))
                .find_map(|algorithm| EcdsaKeyPair::from_private_key_der(algorithm, der).ok())
        };
        let ml_dsa = || {
            [&ML_DSA_44_SIGNING, &ML_DSA_65_SIGNING, &ML_DSA_87_SIGNING]
                .into_iter()
                .find_map(|algorithm| PqdsaKeyPair::from_pkcs8(algorithm, der).ok())
        };
        let key = rsa()
            .map(Key::Rsa)
            .or_else(|| ecdsa().map(Key::Ecdsa))
            .or_else(|| ml_dsa().map(Key::MlDsa));
        // SAFETY: this empties only this thread's error queue. aws-lc-rs leaves an error there for each key type it
        // tries that does not match `der`.
        unsafe { openssl_sys::ERR_clear_error() };
        key
    }

    /// The name Roles Anywhere gives the algorithm the key signs with
    /// (<https://docs.aws.amazon.com/rolesanywhere/latest/userguide/authentication-sign-process.html>).
    fn algorithm(&self) -> &'static str {
        match self {
            Key::Rsa(_) => "AWS4-X509-RSA-SHA256",
            Key::Ecdsa(_) => "AWS4-X509-ECDSA-SHA256",
            Key::MlDsa(_) => "AWS4-X509-MLDSA",
        }
    }

    /// Signs `message`, which is hashed with SHA-256 first for RSA and ECDSA, and not hashed for ML-DSA. An ECDSA
    /// signature is DER-encoded.
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, Unspecified> {
        let random = SystemRandom::new();
        match self {
            Key::Rsa(key) => {
                let mut signature = vec![0; key.public_modulus_len()];
                key.sign(&RSA_PKCS1_SHA256, &random, message, &mut signature)?;
                Ok(signature)
            }
            Key::Ecdsa(key) => Ok(key.sign(&random, message)?.as_ref().to_vec()),
            Key::MlDsa(key) => {
                let mut signature = vec![0; key.algorithm().signature_len()];
                key.sign(message, &mut signature)?;
                Ok(signature)
            }
        }
    }
}

/// What a Roles Anywhere ARN names.
#[derive(Clone, Copy)]
pub(crate) enum Resource {
    TrustAnchor,
    Profile,
}

impl Resource {
    /// The resource type, as an ARN spells it.
    fn kind(self) -> &'static str {
        match self {
            Resource::TrustAnchor => "trust-anchor",
            Resource::Profile => "profile",
        }
    }
}

/// The region `arn` names, when `arn` names a resource of the kind `of`, by its ID or by an alias. A trust anchor's
/// region is where Roles Anywhere is asked for its sessions.
pub(crate) fn region_of(arn: &str, of: Resource) -> Option<&str> {
    let arn = super::arn::Arn::read(arn.trim())?;
    let named = arn.resource.strip_prefix("alias/").unwrap_or(arn.resource);
    let id = named.strip_prefix(of.kind()).and_then(|rest| rest.strip_prefix('/'));
    let is_of = id.is_some_and(|id| !id.is_empty());
    (arn.service == "rolesanywhere" && !arn.region.is_empty() && is_of).then_some(arn.region)
}

/// What a session is asked for.
pub(crate) struct SessionFor<'a> {
    pub(crate) role_arn: &'a str,
    pub(crate) trust_anchor_arn: &'a str,
    pub(crate) profile_arn: &'a str,
}

/// The credentials and their expiry out of a CreateSession answer.
pub(crate) fn read_session(body: &str) -> Result<(AwsCredential, SystemTime), String> {
    let answer: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("Roles Anywhere's answer is not JSON: {e}"))?;
    let credentials = &answer["credentialSet"][0]["credentials"];
    let field = |name: &str| -> Result<String, String> {
        credentials[name]
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| format!("Roles Anywhere's answer has no {name}"))
    };
    let expiration = field("expiration")?;
    let micros = crate::ops::timeparse::parse_auto(&expiration)
        .ok_or_else(|| format!("Roles Anywhere's expiration {expiration:?} is no time"))?;
    Ok((
        AwsCredential {
            key_id: field("accessKeyId")?,
            secret_key: field("secretAccessKey")?,
            token: Some(field("sessionToken")?),
        },
        // A time before the epoch is one long past.
        SystemTime::UNIX_EPOCH + Duration::from_micros(u64::try_from(micros).unwrap_or(0)),
    ))
}

/// `now` as a request's scope dates it, `20261206`, and as `X-Amz-Date` stamps it, `20261206T120000Z`.
fn amz_date(now: SystemTime) -> (String, String) {
    let at = time::OffsetDateTime::from(now);
    let date = format!("{:04}{:02}{:02}", at.year(), u8::from(at.month()), at.day());
    let stamp = format!("{date}T{:02}{:02}{:02}Z", at.hour(), at.minute(), at.second());
    (date, stamp)
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    BytesForm::Hex.text(digest(&SHA256, bytes).as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::secrets::tests::holding_certificate;
    use aws_lc_rs::signature::{
        ECDSA_P256_SHA256_ASN1, ECDSA_P384_SHA256_ASN1, ECDSA_P521_SHA256_ASN1, RSA_PKCS1_2048_8192_SHA256,
        UnparsedPublicKey,
    };

    /// A 1024-bit RSA key, PKCS#8 PEM, which `Key::read` refuses as too short.
    const RSA_1024: &str = "-----BEGIN PRIVATE KEY-----\nMIICeAIBADANBgkqhkiG9w0BAQEFAASCAmIwggJeAgEAAoGBAN3dOZLFkNxIRd4A\nwN2z8oGGMSQuBMaeiqybMAIv3TJjrYJi4rS7lq+FQe9+4RfQOnYiD+meviEmSE5a\nwidzf+2T/TSSaYbiDTXnlh05E592ePqycdFOdBLkRT33DoAADPTbK4vHZz4sdI5J\nBZqpeDGCJRliJtbOS0BeUiadrGcPAgMBAAECgYEAhXrkeYY9ehpNVpxzbK8ntn+K\nry60lt6ppeEUCCzN0tQffrOJm5zEssLkgXd/azlPAuXJVw+3afBDTkjSSLP3gVRA\nwC3kGg/ZXrqTGzrv+GrbB7Vs1sqwVRUYp6MZGzduqzurwwCuG1DMIzohG98ikcPw\nR5cTpEOseK8l2jh7Y6ECQQD14BRxEDZFK5DzFMgeeBm6VsK1KmKEi9qsr5yI3RAO\n2bwa5Y5FZF/OEC0ImkomkITxOyUvszV0vgkdmIdNpGBxAkEA5wAHa+O56VYh3+sA\niv6a3PvWODdPXf93AvaHdG8q6+V0Wgh8uP2TvhC6XlQssIuxYV4fwRGGC8izEHR6\nthD/fwJBAPIHohep3cI5IHYn/tX/Y1QKE6BCGLhg8uEJ/Qy8jxIPQxs23NVx+Nzf\nD3Voa5WKrVLI5dIOlpBUgKShgI7tQAECQEsutTumKJILGIdaYxjZ+OlHhddSGSDM\nzp1GQ5vfuqaATbgn3wAOeBF6PE4LM2habubzzX33CBu5vJ30ayPqsF0CQQC0GcCG\nUVf5Hj9+Wc7oniVkp04iJ3KWZN9lK2FxDRVk+X0poxrwYPj55SM+NG1B/m5iAbVf\n9uxpOrkae0yBONO1\n-----END PRIVATE KEY-----\n";

    const ROLE: SessionFor<'static> = SessionFor {
        role_arn: "arn:aws:iam::123456789012:role/writer",
        trust_anchor_arn: "arn:aws:rolesanywhere:eu-west-2:123456789012:trust-anchor/ta-1",
        profile_arn: "arn:aws:rolesanywhere:eu-west-2:123456789012:profile/p-1",
    };

    /// Noon on 2026-12-06, UTC.
    fn noon() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_796_558_400)
    }

    /// The request body that asks for a session for `ROLE`.
    fn session_body() -> String {
        serde_json::json!({
            "durationSeconds": 3600,
            "profileArn": ROLE.profile_arn,
            "roleArn": ROLE.role_arn,
            "trustAnchorArn": ROLE.trust_anchor_arn,
        })
        .to_string()
    }

    /// A self-signed certificate under a fresh `algorithm` key, with serial number `serial`, held as `acme`.
    fn holding(algorithm: &'static rcgen::SignatureAlgorithm, serial: u64) -> (HeldSecrets, Vec<u8>) {
        let key = rcgen::KeyPair::generate_for(algorithm).unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
        params.serial_number = Some(rcgen::SerialNumber::from(serial));
        let certificate = params.self_signed(&key).unwrap();
        let public = key.public_key_raw().to_vec();
        (holding_certificate(certificate.pem(), key.serialize_pem()), public)
    }

    /// `pkcs8` as a PEM private key, for a key rcgen does not make.
    fn private_key_pem(pkcs8: &[u8]) -> String {
        let base64 = base64::engine::general_purpose::STANDARD.encode(pkcs8);
        format!("-----BEGIN PRIVATE KEY-----\n{base64}\n-----END PRIVATE KEY-----\n")
    }

    /// The credential, the string to sign and the signature that `request` names. The string is rebuilt from what
    /// `request` carries, apart from the code that built it, and the signature is unhexed.
    fn signed_over(request: &http::Request<HttpRequestBody>, body: &str) -> (String, String, Vec<u8>) {
        let authorization = request.headers()["authorization"].to_str().unwrap();
        let (algorithm, rest) = authorization.split_once(' ').unwrap();
        let parts: Vec<&str> = rest.split(", ").collect();
        let credential = parts[0].strip_prefix("Credential=").unwrap();
        let signed = parts[1].strip_prefix("SignedHeaders=").unwrap();
        let signature = parts[2].strip_prefix("Signature=").unwrap();
        let header = |name: &str| match name {
            "host" => request.uri().authority().unwrap().to_string(),
            _ => request.headers()[name].to_str().unwrap().to_string(),
        };
        let canonical_headers: String = signed.split(';').map(|n| format!("{n}:{}\n", header(n))).collect();
        let canonical = format!(
            "POST\n{}\n\n{canonical_headers}\n{signed}\n{}",
            request.uri().path(),
            sha256_hex(body.as_bytes())
        );
        let (_, scope) = credential.split_once('/').unwrap();
        let to_sign = format!(
            "{algorithm}\n{}\n{scope}\n{}",
            header("x-amz-date"),
            sha256_hex(canonical.as_bytes())
        );
        let bytes = BytesForm::Hex.bytes(signature.as_bytes()).unwrap();
        (credential.to_string(), to_sign, bytes)
    }

    /// The request is signed with the certificate's key over SHA-256, whatever the curve of an ECDSA key. It is
    /// signed in the algorithm its key type names. It names the certificate by its serial number in decimal.
    #[test]
    fn a_session_request_is_signed_with_the_certificate_s_key() {
        let now = noon();
        let body = session_body();
        for (algorithm, verify, named) in [
            (
                &rcgen::PKCS_ECDSA_P256_SHA256,
                &ECDSA_P256_SHA256_ASN1 as &dyn aws_lc_rs::signature::VerificationAlgorithm,
                "AWS4-X509-ECDSA-SHA256",
            ),
            (
                &rcgen::PKCS_ECDSA_P384_SHA384,
                &ECDSA_P384_SHA256_ASN1,
                "AWS4-X509-ECDSA-SHA256",
            ),
            (
                &rcgen::PKCS_ECDSA_P521_SHA512,
                &ECDSA_P521_SHA256_ASN1,
                "AWS4-X509-ECDSA-SHA256",
            ),
            (
                &rcgen::PKCS_RSA_SHA256,
                &RSA_PKCS1_2048_8192_SHA256,
                "AWS4-X509-RSA-SHA256",
            ),
        ] {
            let (held, public) = holding(algorithm, 0x0102_0304);
            let certificate = Certificate::held("source \"in\"", "acme", &held).unwrap();
            let request = certificate
                .session_request("https://rolesanywhere.eu-west-2.amazonaws.com", "eu-west-2", &ROLE, now)
                .unwrap();
            assert_eq!(request.uri().path(), "/sessions");
            assert_eq!(request.headers()["x-amz-date"], "20261206T120000Z");
            assert!(request.headers()["authorization"].to_str().unwrap().starts_with(named));
            assert!(
                !request.headers().contains_key("x-amz-x509-chain"),
                "a lone certificate has no chain"
            );
            let (credential, to_sign, signature) = signed_over(&request, &body);
            assert_eq!(credential, "16909060/20261206/eu-west-2/rolesanywhere/aws4_request");
            UnparsedPublicKey::new(verify, &public)
                .verify(to_sign.as_bytes(), &signature)
                .unwrap_or_else(|_| panic!("{named} verifies"));
        }
    }

    /// An ML-DSA key signs the string to sign as it is, under `AWS4-X509-MLDSA`, the one algorithm Roles Anywhere
    /// names for all three ML-DSA parameter sets.
    #[test]
    fn an_ml_dsa_key_signs_the_string_to_sign() {
        use aws_lc_rs::signature::{ML_DSA_44, ML_DSA_65, ML_DSA_87};

        for (algorithm, verify) in [
            (&rcgen::PKCS_ML_DSA_44, &ML_DSA_44),
            (&rcgen::PKCS_ML_DSA_65, &ML_DSA_65),
            (&rcgen::PKCS_ML_DSA_87, &ML_DSA_87),
        ] {
            let (held, public) = holding(algorithm, 7);
            let certificate = Certificate::held("source \"in\"", "acme", &held).unwrap();
            let request = certificate
                .session_request(
                    "https://rolesanywhere.eu-west-2.amazonaws.com",
                    "eu-west-2",
                    &ROLE,
                    noon(),
                )
                .unwrap();
            assert!(
                request.headers()["authorization"]
                    .to_str()
                    .unwrap()
                    .starts_with("AWS4-X509-MLDSA Credential=7/")
            );
            let (_, to_sign, signature) = signed_over(&request, &session_body());
            UnparsedPublicKey::new(verify, &public)
                .verify(to_sign.as_bytes(), &signature)
                .expect("ML-DSA verifies");
        }
    }

    #[test]
    fn a_key_of_a_type_roles_anywhere_does_not_name_is_refused() {
        let (held, _) = holding(&rcgen::PKCS_ED25519, 1);
        let e = Certificate::held("source \"in\"", "acme", &held).unwrap_err();
        assert!(
            e.message
                .contains("not RSA (2048 to 8192 bits), ECDSA (P-256, P-384 or P-521) or ML-DSA; use a certificate"),
            "{}",
            e.message
        );
    }

    /// An ECDSA key written as SEC1, `-----BEGIN EC PRIVATE KEY-----`, signs as its PKCS#8 form does.
    #[test]
    fn a_sec1_ecdsa_key_signs() {
        use aws_lc_rs::encoding::AsDer;
        use aws_lc_rs::signature::{ECDSA_P384_SHA384_ASN1_SIGNING, EcdsaKeyPair};

        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P384_SHA384_ASN1_SIGNING, &key.serialize_der()).unwrap();
        let sec1 = pair.private_key().as_der().unwrap();
        let base64 = base64::engine::general_purpose::STANDARD.encode(sec1.as_ref());
        let key_pem = format!("-----BEGIN EC PRIVATE KEY-----\n{base64}\n-----END EC PRIVATE KEY-----\n");
        let chain = rcgen::CertificateParams::new(vec!["worker-1".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap()
            .pem();
        let certificate = Certificate::held("source \"in\"", "acme", &holding_certificate(chain, key_pem)).unwrap();
        let request = certificate
            .session_request(
                "https://rolesanywhere.eu-west-2.amazonaws.com",
                "eu-west-2",
                &ROLE,
                noon(),
            )
            .unwrap();
        let (_, to_sign, signature) = signed_over(&request, &session_body());
        UnparsedPublicKey::new(&ECDSA_P384_SHA256_ASN1, key.public_key_raw())
            .verify(to_sign.as_bytes(), &signature)
            .expect("a SEC1 key verifies");
    }

    /// An RSA key shorter than 2048 bits is refused.
    #[test]
    fn a_short_rsa_key_is_refused() {
        let (leaf, _) = holding(&rcgen::PKCS_ECDSA_P256_SHA256, 1);
        let (chain, _) = leaf.certificate("acme").unwrap();
        let e = Certificate::held(
            "source \"in\"",
            "acme",
            &holding_certificate(chain, RSA_1024.to_string()),
        )
        .unwrap_err();
        assert!(e.message.contains("is not RSA (2048 to 8192 bits)"), "{}", e.message);
    }

    /// Reading a key leaves no error on AWS-LC's error queue for this thread, whatever the key's format and whether it is
    /// taken or refused. Other code that reads the queue would take such an error for its own.
    #[test]
    fn reading_a_key_leaves_no_error() {
        use aws_lc_rs::encoding::AsDer;
        use aws_lc_rs::signature::{
            ECDSA_P256K1_SHA256_ASN1_SIGNING, ECDSA_P384_SHA384_ASN1_SIGNING, EcdsaKeyPair, ML_DSA_87_SIGNING,
            PqdsaKeyPair,
        };
        use rustls::pki_types::pem::PemObject;

        let rsa_1024 = rustls::pki_types::PrivateKeyDer::from_pem_slice(RSA_1024.as_bytes())
            .unwrap()
            .secret_der()
            .to_vec();
        let rsa = rcgen::KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256)
            .unwrap()
            .serialize_der();
        // The PKCS#8 form of a 2048-bit RSA key is 26 bytes of header and then the key's PKCS#1 form.
        let pkcs1 = rsa[26..].to_vec();
        let p384 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384)
            .unwrap()
            .serialize_der();
        let sec1 = EcdsaKeyPair::from_pkcs8(&ECDSA_P384_SHA384_ASN1_SIGNING, &p384)
            .unwrap()
            .private_key()
            .as_der()
            .unwrap()
            .as_ref()
            .to_vec();
        let secp256k1 = EcdsaKeyPair::generate(&ECDSA_P256K1_SHA256_ASN1_SIGNING)
            .unwrap()
            .to_pkcs8v1()
            .unwrap()
            .as_ref()
            .to_vec();
        let ml_dsa = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING)
            .unwrap()
            .to_pkcs8v1()
            .unwrap()
            .as_ref()
            .to_vec();
        for (what, der, taken) in [
            ("PKCS#8 RSA", rsa, true),
            ("PKCS#1 RSA", pkcs1, true),
            ("PKCS#8 P-384", p384, true),
            ("SEC1 P-384", sec1, true),
            ("ML-DSA-87", ml_dsa, true),
            ("secp256k1", secp256k1, false),
            ("1024-bit RSA", rsa_1024, false),
            ("not a key", b"not a key".to_vec(), false),
        ] {
            // SAFETY: both calls only touch this thread's error queue.
            unsafe { openssl_sys::ERR_clear_error() };
            assert_eq!(Key::read(&der).is_some(), taken, "{what}");
            // SAFETY: as above.
            let left = unsafe { openssl_sys::ERR_peek_error() };
            assert_eq!(left, 0, "{what}");
        }
    }

    /// An ECDSA key on a curve outside P-256, P-384 and P-521 is refused.
    #[test]
    fn an_ecdsa_key_on_another_curve_is_refused() {
        use aws_lc_rs::signature::{ECDSA_P256K1_SHA256_ASN1_SIGNING, EcdsaKeyPair};

        let pkcs8 = EcdsaKeyPair::generate(&ECDSA_P256K1_SHA256_ASN1_SIGNING)
            .unwrap()
            .to_pkcs8v1()
            .unwrap();
        let (leaf, _) = holding(&rcgen::PKCS_ECDSA_P256_SHA256, 1);
        let (chain, _) = leaf.certificate("acme").unwrap();
        let held = holding_certificate(chain, private_key_pem(pkcs8.as_ref()));
        let e = Certificate::held("source \"in\"", "acme", &held).unwrap_err();
        assert!(
            e.message
                .contains("is not RSA (2048 to 8192 bits), ECDSA (P-256, P-384 or P-521) or ML-DSA"),
            "{}",
            e.message
        );
    }

    /// A certificate's Extended Key Usage does not matter to Roles Anywhere, but its Key Usage must permit signing.
    #[test]
    fn a_certificate_whose_key_usage_leaves_out_signing_is_refused() {
        use rcgen::KeyUsagePurpose::{DigitalSignature, KeyEncipherment};
        let held = |usages| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            params.key_usages = usages;
            holding_certificate(params.self_signed(&key).unwrap().pem(), key.serialize_pem())
        };
        Certificate::held("source \"in\"", "acme", &held(vec![DigitalSignature])).expect("signs");
        let e = Certificate::held("source \"in\"", "acme", &held(vec![KeyEncipherment])).unwrap_err();
        assert!(
            e.message.contains("does not permit a digital signature"),
            "{}",
            e.message
        );
    }

    #[test]
    fn a_certificate_this_worker_does_not_hold_is_refused() {
        let e = Certificate::held("source \"in\"", "acme", &HeldSecrets::default()).unwrap_err();
        assert!(e.message.contains("which this worker does not have"), "{}", e.message);
    }

    #[test]
    fn a_session_answer_is_read() {
        let body = r#"{"credentialSet":[{"credentials":{"accessKeyId":"ASIA","secretAccessKey":"s/k+",
            "sessionToken":"tok","expiration":"2026-10-04T16:00:00Z"}}],"subjectArn":"x"}"#;
        let (credential, expires) = read_session(body).unwrap();
        assert_eq!(
            (credential.key_id.as_str(), credential.secret_key.as_str()),
            ("ASIA", "s/k+")
        );
        assert_eq!(credential.token.as_deref(), Some("tok"));
        assert_eq!(expires, SystemTime::UNIX_EPOCH + Duration::from_secs(1_791_129_600));
        assert!(read_session(r#"{"message":"denied"}"#).is_err());
        assert!(read_session("denied").is_err());
    }

    #[test]
    fn a_trust_anchor_or_a_profile_names_its_region() {
        use Resource::{Profile, TrustAnchor};
        for (arn, of, region) in [
            (ROLE.trust_anchor_arn, TrustAnchor, Some("eu-west-2")),
            (
                "arn:aws-us-gov:rolesanywhere:us-gov-west-1:1:trust-anchor/x",
                TrustAnchor,
                Some("us-gov-west-1"),
            ),
            (
                " arn:aws:rolesanywhere:us-east-1:1:trust-anchor/x ",
                TrustAnchor,
                Some("us-east-1"),
            ),
            ("arn:aws:rolesanywhere::1:trust-anchor/x", TrustAnchor, None),
            (
                "arn:aws:rolesanywhere:us-east-1:1:alias/trust-anchor/production-ca",
                TrustAnchor,
                Some("us-east-1"),
            ),
            ("arn:aws:rolesanywhere:us-east-1:1:alias/profile/p", TrustAnchor, None),
            ("arn:aws:rolesanywhere:us-east-1:1:trust-anchors/x", TrustAnchor, None),
            ("arn:aws:rolesanywhere:us-east-1:1:trust-anchor/", TrustAnchor, None),
            ("arn:aws:rolesanywhere:us-east-1:1:alias/profile/", Profile, None),
            (ROLE.profile_arn, TrustAnchor, None),
            (ROLE.profile_arn, Profile, Some("eu-west-2")),
            (
                "arn:aws:rolesanywhere:us-east-1:1:alias/profile/p",
                Profile,
                Some("us-east-1"),
            ),
            ("arn:aws:rolesanywhere::1:profile/p", Profile, None),
            (ROLE.trust_anchor_arn, Profile, None),
            ("arn:aws:iam::1:role/writer", Profile, None),
            ("ta-1", TrustAnchor, None),
        ] {
            assert_eq!(region_of(arn, of), region, "{arn}");
        }
    }
}
