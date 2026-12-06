//! IAM Roles Anywhere: a role's credentials for a worker with no AWS identity of its own, obtained by signing a
//! CreateSession request with a certificate's private key in place of an access key
//! (<https://docs.aws.amazon.com/rolesanywhere/latest/userguide/authentication-sign-process.html>).
//!
//! The request is signed as Signature Version 4 is, but with an X.509 algorithm: the certificate travels in the
//! request, its serial number stands where an access key's ID would, and the string to sign is signed with the
//! certificate's key: over SHA-256 for an RSA or ECDSA key, and as ML-DSA signs for an ML-DSA one.

use std::time::{Duration, SystemTime};

use aws_lc_rs::digest::{SHA256, digest};
use base64::Engine;
use object_store::aws::AwsCredential;
use object_store::client::HttpRequestBody;
use rustls::SignatureScheme;
use rustls::sign::Signer;

use super::IoError;
use super::secrets::HeldSecrets;
use super::trust::Unsigned;
use crate::ops::hashops::to_hex;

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
    signer: Box<dyn Signer>,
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
        let key = rustls::crypto::aws_lc_rs::sign::any_supported_type(&presented.key)
            .map_err(|e| refused(format!("has a key that cannot sign: {e}")))?;
        // The schemes Roles Anywhere names: RSA over SHA-256, ECDSA over SHA-256, which is P-256 only, and ML-DSA.
        let signer = key
            .choose_scheme(&[
                SignatureScheme::RSA_PKCS1_SHA256,
                SignatureScheme::ECDSA_NISTP256_SHA256,
                SignatureScheme::ML_DSA_44,
                SignatureScheme::ML_DSA_65,
                SignatureScheme::ML_DSA_87,
            ])
            .ok_or_else(|| refused("has a key that is not RSA, ECDSA P-256 or ML-DSA".to_string()))?;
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
            signer,
        })
    }

    /// The name Roles Anywhere gives the algorithm this key signs with
    /// (<https://docs.aws.amazon.com/rolesanywhere/latest/userguide/authentication-sign-process.html>).
    fn algorithm(&self) -> &'static str {
        match self.signer.scheme() {
            SignatureScheme::RSA_PKCS1_SHA256 => "AWS4-X509-RSA-SHA256",
            SignatureScheme::ECDSA_NISTP256_SHA256 => "AWS4-X509-ECDSA-SHA256",
            SignatureScheme::ML_DSA_44 | SignatureScheme::ML_DSA_65 | SignatureScheme::ML_DSA_87 => "AWS4-X509-MLDSA",
            other => unreachable!("`held` chose {other:?}, which it does not offer"),
        }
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
        let algorithm = self.algorithm();
        let to_sign = format!("{algorithm}\n{stamp}\n{scope}\n{}", sha256_hex(canonical.as_bytes()));
        let signature = self
            .signer
            .sign(to_sign.as_bytes())
            .map_err(|e| format!("signing: {e}"))?;
        let mut hex = Vec::new();
        to_hex(&signature, &mut hex);
        let authorization = format!(
            "{algorithm} Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
            self.serial,
            String::from_utf8(hex).expect("hex is ASCII")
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

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hex = Vec::new();
    to_hex(digest(&SHA256, bytes).as_ref(), &mut hex);
    String::from_utf8(hex).expect("hex is ASCII")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::secrets::tests::holding_certificate;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_ASN1, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};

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
        let bytes = (0..signature.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).unwrap())
            .collect();
        (credential.to_string(), to_sign, bytes)
    }

    /// The request is signed with the certificate's key over SHA-256, in the algorithm its key type names, and
    /// names the certificate by its serial number in decimal.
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
    /// names for all three ML-DSA parameter sets. It does not cover loading an ML-DSA certificate: rcgen issues none
    /// without an unstable feature, so the certificate beside the key is P-256.
    #[test]
    fn an_ml_dsa_key_signs_the_string_to_sign() {
        use aws_lc_rs::signature::{KeyPair, ML_DSA_65, ML_DSA_65_SIGNING, PqdsaKeyPair};

        let pair = PqdsaKeyPair::generate(&ML_DSA_65_SIGNING).unwrap();
        let pkcs8 = pair.to_pkcs8v1().unwrap().as_ref().to_vec();
        // rcgen issues no certificate for an ML-DSA key without an unstable feature, so the test pairs the key with a
        // P-256 certificate: what is signed, and how, depends on the key alone.
        let leaf = rcgen::CertificateParams::new(vec!["worker-1".to_string()])
            .map(|mut params| {
                params.serial_number = Some(rcgen::SerialNumber::from(7u64));
                params
            })
            .unwrap()
            .self_signed(&rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap())
            .unwrap();
        let key_pem = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
            base64::engine::general_purpose::STANDARD.encode(&pkcs8)
        );
        let held = holding_certificate(leaf.pem(), key_pem);
        let certificate = Certificate::held("source \"in\"", "acme", &held).unwrap();
        let now = noon();
        let request = certificate
            .session_request("https://rolesanywhere.eu-west-2.amazonaws.com", "eu-west-2", &ROLE, now)
            .unwrap();
        let body = session_body();
        assert!(
            request.headers()["authorization"]
                .to_str()
                .unwrap()
                .starts_with("AWS4-X509-MLDSA Credential=7/")
        );
        let (_, to_sign, signature) = signed_over(&request, &body);
        UnparsedPublicKey::new(&ML_DSA_65, pair.public_key().as_ref())
            .verify(to_sign.as_bytes(), &signature)
            .expect("ML-DSA verifies");
    }

    #[test]
    fn a_key_of_a_type_roles_anywhere_does_not_name_is_refused() {
        let (held, _) = holding(&rcgen::PKCS_ECDSA_P384_SHA384, 1);
        let e = Certificate::held("source \"in\"", "acme", &held).unwrap_err();
        assert!(e.message.contains("not RSA, ECDSA P-256 or ML-DSA"), "{}", e.message);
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
