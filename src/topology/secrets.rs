//! The credentials a bundle names, and which of them this worker holds. Each is identified by its name and version.

use crate::io::settings::{SecretRef, Tls};
use crate::topology::TopologyConfig;

/// One credential a bundle names but does not carry: where its value lives, and what needs it.
#[derive(Clone, Debug)]
pub struct NamedSecret {
    pub reference: SecretRef,
    /// What to say when it is missing, e.g. `source "in": credentials`.
    pub what: String,
}

/// One certificate a bundle names but does not carry: the entry of the leader's list, and the connector presenting
/// it. The worker runs the entry's newest version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedCertificate {
    pub name: String,
    /// What to say when it is missing, e.g. `source "in"`.
    pub(crate) what: String,
}

/// A variable set to the empty string counts as unset, matching `startup_config`: that is what an unset
/// docker-compose variable expands to, and an empty credential authenticates as nobody.
fn usable(read: Option<String>) -> Option<String> {
    read.filter(|v| !v.is_empty())
}

/// The credentials a worker can obtain: its own environment, plus what the leader has sent it. Secrets are keyed by
/// name *and* version, because a rotation in flight means holding the version that is running alongside the one a
/// bundle is about to quote. Certificates are keyed by name: a worker runs the newest version the leader has sent.
#[derive(Clone, Default)]
pub struct HeldSecrets {
    stored: std::collections::BTreeMap<(String, i64), String>,
    certificates: std::collections::BTreeMap<String, HeldCertificate>,
}

/// The newest version of a certificate entry the leader has sent: its chain, PEM, and its private key.
#[derive(Clone)]
struct HeldCertificate {
    version: i64,
    chain: String,
    key: String,
}

/// Names and versions, never values. This holds every credential the deployment uses, so one `{:?}` reaching a
/// panic message or a log line would be all of them at once -- the reason `leader::secrets::EncryptionKey` derives
/// nothing at all.
impl std::fmt::Debug for HeldSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldSecrets").field("holds", &self.versions()).finish()
    }
}

impl HeldSecrets {
    /// Replaces what the leader has sent with plain values: each entry is a name, a version, and that version's value.
    pub fn set_stored(&mut self, values: impl IntoIterator<Item = (String, i64, String)>) {
        self.stored = values.into_iter().map(|(n, v, value)| ((n, v), value)).collect();
    }

    /// Every credential in `wanted` and every certificate in `presented` that this worker holds, for handing to the
    /// process that will use them. The one place a value is read back out: it crosses to a runtime on a private
    /// pipe and nowhere else, and a runtime is given what its own bundle quotes rather than everything this worker
    /// has ever been sent.
    pub(crate) fn deliveries_for(
        &self,
        wanted: &[NamedSecret],
        presented: &[NamedCertificate],
    ) -> Vec<crate::heartbeat::SecretDelivery> {
        let secrets = self
            .stored
            .iter()
            .filter(|((name, version), _)| {
                wanted.iter().any(|s| {
                    matches!(&s.reference, SecretRef::LeaderStored { name: n, version: v } if n == name && v == version)
                })
            })
            .map(|((name, version), value)| crate::heartbeat::SecretDelivery {
                name: name.clone(),
                version: *version,
                value: value.clone(),
                chain: None,
            });
        let certificates = self
            .certificates
            .iter()
            .filter(|(name, _)| presented.iter().any(|c| &c.name == *name))
            .map(|(name, held)| crate::heartbeat::SecretDelivery {
                name: name.clone(),
                version: held.version,
                value: held.key.clone(),
                chain: Some(held.chain.clone()),
            });
        secrets.chain(certificates).collect()
    }

    /// Adds what the leader has just sent, keeping everything else. The leader answers with what this worker lacks,
    /// so an empty delivery means nothing changed rather than that nothing is held. A delivery with a chain is a
    /// certificate, kept by name at its newest version; the names whose version this replaced are answered, since
    /// what presents them has to be built again.
    pub fn take(&mut self, delivered: impl IntoIterator<Item = crate::heartbeat::SecretDelivery>) -> Vec<String> {
        let mut replaced = Vec::new();
        for d in delivered {
            let Some(chain) = d.chain else {
                self.stored.insert((d.name, d.version), d.value);
                continue;
            };
            let version = self.certificates.get(&d.name).map(|c| c.version);
            if version.is_some_and(|v| v >= d.version) {
                continue;
            }
            if version.is_some() {
                replaced.push(d.name.clone());
            }
            self.certificates.insert(
                d.name,
                HeldCertificate {
                    version: d.version,
                    chain,
                    key: d.value,
                },
            );
        }
        replaced
    }

    /// Drops everything `wanted` and `presented` do not name -- what a worker does once a deployment has loaded, so
    /// the versions it carries are the ones something runs on rather than every one it has ever been sent.
    pub(crate) fn keep_only(&mut self, wanted: &[NamedSecret], presented: &[NamedCertificate]) {
        self.stored.retain(|(name, version), _| {
            wanted.iter().any(|s| {
                matches!(&s.reference, SecretRef::LeaderStored { name: n, version: v } if n == name && v == version)
            })
        });
        self.certificates
            .retain(|name, _| presented.iter().any(|c| &c.name == name));
    }

    /// Every `(name, version)` held, certificates included, which is what a worker tells the leader so it is sent
    /// only what it lacks.
    pub(crate) fn versions(&self) -> Vec<(String, i64)> {
        let certificates = self.certificates.iter().map(|(n, c)| (n.clone(), c.version));
        self.stored.keys().cloned().chain(certificates).collect()
    }

    /// The value, or `None` when this worker cannot obtain it. A leader-stored reference matches one version and no
    /// other: a bundle quoting version 7 runs on version 7, never on whatever arrived since.
    pub fn value(&self, reference: &SecretRef) -> Option<String> {
        match reference {
            SecretRef::WorkerLocal(var) => usable(std::env::var(var).ok()),
            SecretRef::LeaderStored { name, version } => self.stored.get(&(name.clone(), *version)).cloned(),
        }
    }

    /// The version of the certificate `name` this holder has, which is its newest.
    pub(crate) fn certificate_version(&self, name: &str) -> Option<i64> {
        self.certificates.get(name).map(|held| held.version)
    }

    /// The chain and private key of the certificate `name`, PEM both, at the newest version this worker holds.
    pub(crate) fn certificate(&self, name: &str) -> Option<(String, String)> {
        let held = self.certificates.get(name)?;
        Some((held.chain.clone(), held.key.clone()))
    }
}

/// Why `tls`'s certificate cannot be presented from the side its bundle presents it, once the worker holds it.
/// `None` when there is nothing to check yet: no certificate named, or one this holder does not have at all, which
/// is [`TopologyConfig::missing_secrets`]' concern.
///
/// A free function rather than a method, so [`crate::worker::capture`]'s cold path -- which builds one source and
/// never has a whole [`TopologyConfig`] to ask -- can run the same check on the one it has.
pub(crate) fn certificate_error(tls: &Tls, held: &HeldSecrets) -> Option<String> {
    let (chain, _) = held.certificate(tls.certificate.as_ref()?)?;
    crate::io::trust::refuse_unless_usable(&chain, tls.side)
        .err()
        .map(|why| {
            let verb = if tls.side == crate::io::trust::Side::Server {
                "serves"
            } else {
                "presents"
            };
            format!("{} {verb} a certificate {why}", tls.of)
        })
}

impl TopologyConfig {
    /// The TLS every connector of this bundle speaks, where it speaks any of its own.
    fn tls(&self) -> impl Iterator<Item = &Tls> {
        let sources = self.sources.iter().filter_map(|s| s.kind.tls());
        let destinations = self.destinations.iter().filter_map(|d| d.kind.tls());
        sources.chain(destinations)
    }

    /// The named credentials and certificates this worker cannot obtain, as ready-to-print lines. Empty means the
    /// bundle can be deployed here.
    pub(crate) fn missing_secrets(&self, held: &HeldSecrets) -> Vec<String> {
        let secrets = self
            .named_secrets
            .iter()
            .filter(|s| held.value(&s.reference).is_none())
            .map(|s| {
                format!(
                    "{} names {}, which this worker does not have",
                    s.what,
                    s.reference.describe()
                )
            });
        let certificates = self
            .named_certificates
            .iter()
            .filter(|c| held.certificate(&c.name).is_none())
            .map(|c| {
                format!(
                    "{} names the certificate {:?}, which this worker does not have",
                    c.what, c.name
                )
            });
        secrets.chain(certificates).collect()
    }

    /// Every connector whose certificate cannot be presented the way it presents it, among the certificates this
    /// worker holds. Checked wherever a commit is about to run, so a certificate a far end would refuse is refused
    /// before anything is torn down rather than discovered at the handshake, after it already has been.
    pub(crate) fn certificate_errors(&self, held: &HeldSecrets) -> Vec<String> {
        self.tls().filter_map(|tls| certificate_error(tls, held)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::settings::{SecretRef, Tls};
    use crate::topology::TopologyConfig;

    fn local(var: &str) -> SecretRef {
        SecretRef::WorkerLocal(var.to_string())
    }

    fn stored(name: &str, version: i64) -> SecretRef {
        SecretRef::LeaderStored {
            name: name.to_string(),
            version,
        }
    }

    fn held(values: &[(&str, i64, &str)]) -> HeldSecrets {
        let mut h = HeldSecrets::default();
        h.set_stored(
            values
                .iter()
                .map(|(n, v, value)| (n.to_string(), *v, (*value).to_string())),
        );
        h
    }

    /// A bundle naming `reference` for `what`.
    fn naming(what: &str, reference: SecretRef) -> TopologyConfig {
        TopologyConfig {
            named_secrets: vec![NamedSecret {
                reference,
                what: what.to_string(),
            }],
            ..Default::default()
        }
    }

    /// The message has to name the credential *and* what wanted it. An operator reading it is being asked to supply
    /// something, and "a secret is missing" does not say which secret or on whose behalf.
    #[test]
    fn a_missing_secret_is_reported_with_its_credential_and_owner() {
        let t = naming(
            r#"destination "prod-es": auth"#,
            local("SMELTR_TEST_DEFINITELY_UNSET_AUTH"),
        );
        let missing = t.missing_secrets(&HeldSecrets::default());
        assert_eq!(missing.len(), 1, "{missing:?}");
        assert!(missing[0].contains("prod-es"), "{missing:?}");
        assert!(missing[0].contains("auth"), "{missing:?}");
        assert!(missing[0].contains("SMELTR_TEST_DEFINITELY_UNSET_AUTH"), "{missing:?}");
    }

    /// A certificate and its key, its Extended Key Usage naming `purposes` where any are given.
    fn certificate_and_key(purposes: Vec<rcgen::ExtendedKeyUsagePurpose>) -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["smeltr-test".to_string()]).unwrap();
        params.extended_key_usages = purposes;
        (params.self_signed(&key).unwrap().pem(), key.serialize_pem())
    }

    /// A connector presenting `acme`'s certificate from `side`.
    fn presenting(side: crate::io::trust::Side) -> Tls {
        Tls {
            of: "source \"in\"".to_string(),
            certificate: Some("acme".to_string()),
            authorities: None,
            trust_public: true,
            side,
            senders: Default::default(),
        }
    }

    /// What a worker holds once the leader has sent it the certificate `acme` at version 1.
    fn holding_certificate(chain: String, key: String) -> HeldSecrets {
        let mut h = HeldSecrets::default();
        h.take([crate::heartbeat::SecretDelivery {
            name: "acme".to_string(),
            version: 1,
            value: key,
            chain: Some(chain),
        }]);
        h
    }

    /// A certificate whose Extended Key Usage leaves out the side it is presented from is refused before anything
    /// is torn down, rather than at the handshake.
    #[test]
    fn a_certificate_is_held_to_the_side_its_bundle_presents_it_from() {
        use crate::io::trust::Side;
        let (chain, key) = certificate_and_key(vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth]);
        let held = holding_certificate(chain, key);
        let error =
            certificate_error(&presenting(Side::Client), &held).expect("a server certificate presented by a client");
        assert!(
            error.contains("source \"in\"") && error.contains("client authentication"),
            "{error}"
        );
        assert!(certificate_error(&presenting(Side::Server), &held).is_none());
    }

    #[test]
    fn a_certificate_with_no_extended_key_usage_is_presented_from_either_side() {
        use crate::io::trust::Side;
        let (chain, key) = certificate_and_key(Vec::new());
        let held = holding_certificate(chain, key);
        assert!(certificate_error(&presenting(Side::Client), &held).is_none());
        assert!(certificate_error(&presenting(Side::Server), &held).is_none());
    }

    /// A certificate this worker does not have yet is `missing_secrets`' concern.
    #[test]
    fn a_certificate_this_worker_lacks_is_not_this_checks_concern() {
        assert!(certificate_error(&presenting(crate::io::trust::Side::Client), &HeldSecrets::default()).is_none());
        let t = TopologyConfig {
            named_certificates: vec![NamedCertificate {
                name: "acme".to_string(),
                what: "source \"in\"".to_string(),
            }],
            ..Default::default()
        };
        let missing = t.missing_secrets(&HeldSecrets::default());
        assert_eq!(missing.len(), 1, "{missing:?}");
        assert!(missing[0].contains("certificate \"acme\""), "{missing:?}");
        assert!(
            t.missing_secrets(&holding_certificate("chain".into(), "key".into()))
                .is_empty()
        );
    }

    /// The chain travels with its key, and both reach the runtime; the newest version is the one held, and a
    /// version replacing an older one is said, since what presents it has to be built again.
    #[test]
    fn a_certificate_is_held_at_its_newest_version_with_its_chain() {
        let mut held = holding_certificate("chain".into(), "key".into());
        assert_eq!(held.certificate("acme"), Some(("chain".to_string(), "key".to_string())));
        let presented = [NamedCertificate {
            name: "acme".to_string(),
            what: "source \"in\"".to_string(),
        }];
        let handed = held.deliveries_for(&[], &presented);
        assert_eq!(handed.len(), 1);
        assert_eq!(handed[0].chain.as_deref(), Some("chain"));
        assert_eq!(handed[0].version, 1);

        let newer = |version: i64| crate::heartbeat::SecretDelivery {
            name: "acme".to_string(),
            version,
            value: format!("key{version}"),
            chain: Some(format!("chain{version}")),
        };
        assert_eq!(held.take([newer(2)]), vec!["acme".to_string()]);
        assert_eq!(
            held.certificate("acme"),
            Some(("chain2".to_string(), "key2".to_string()))
        );
        assert!(
            held.take([newer(1)]).is_empty(),
            "an older version does not replace the newest"
        );
        assert_eq!(held.versions(), vec![("acme".to_string(), 2)]);
        held.keep_only(&[], &[]);
        assert_eq!(held.certificate("acme"), None);
    }

    /// A deployment runs the version its bundle quotes or it does not run. Neither an older value nor a newer one
    /// stands in: storing a value is staging it, and the commit quoting the number is what deploys it.
    #[test]
    fn a_bundle_runs_the_version_it_quotes_and_no_other() {
        let t = naming(r#"destination "prod-es": auth"#, stored("es-auth", 7));
        assert!(t.missing_secrets(&held(&[("es-auth", 7, "ApiKey abc")])).is_empty());
        assert_eq!(
            t.missing_secrets(&held(&[("es-auth", 8, "ApiKey abc")])).len(),
            1,
            "a newer value is not what this bundle was built for"
        );
        assert_eq!(t.missing_secrets(&held(&[("es-auth", 6, "ApiKey abc")])).len(), 1);
        assert_eq!(t.missing_secrets(&held(&[("other", 7, "x")])).len(), 1);
        assert_eq!(t.missing_secrets(&HeldSecrets::default()).len(), 1);
    }

    /// Holding both is the ordinary state mid-rotation: the version that is running, and the one the next commit
    /// will quote.
    #[test]
    fn two_versions_of_one_name_are_held_apart() {
        let h = held(&[("es-auth", 7, "old"), ("es-auth", 8, "new")]);
        assert_eq!(h.value(&stored("es-auth", 7)).as_deref(), Some("old"));
        assert_eq!(h.value(&stored("es-auth", 8)).as_deref(), Some("new"));
        assert_eq!(h.value(&stored("es-auth", 9)), None);
    }

    /// What a deployment does not name is dropped, so a worker carries the credentials something runs on rather
    /// than every one it has ever been sent.
    #[test]
    fn keeping_only_what_a_deployment_names_drops_the_rest() {
        let mut h = held(&[("es-auth", 7, "old"), ("es-auth", 8, "new"), ("gone", 1, "x")]);
        let t = naming(r#"destination "prod-es": auth"#, stored("es-auth", 8));
        h.keep_only(&t.named_secrets, &[]);
        assert_eq!(h.versions(), vec![("es-auth".to_string(), 8)]);
    }

    #[test]
    fn a_variable_set_to_nothing_is_a_credential_this_worker_does_not_have() {
        assert_eq!(usable(Some("hunter2".to_string())), Some("hunter2".to_string()));
        assert_eq!(usable(Some(String::new())), None);
        assert_eq!(usable(None), None);
    }

    /// The leader answers with what this worker lacks, so an empty delivery has to mean "nothing changed" rather
    /// than "hold nothing".
    #[test]
    fn taking_a_delivery_keeps_what_it_does_not_mention() {
        use crate::heartbeat::SecretDelivery;

        let mut h = held(&[("a", 1, "one"), ("b", 2, "two")]);
        h.take([SecretDelivery {
            name: "b".to_string(),
            version: 3,
            value: "three".to_string(),
            chain: None,
        }]);
        assert_eq!(h.value(&stored("a", 1)).as_deref(), Some("one"));
        assert_eq!(
            h.value(&stored("b", 2)).as_deref(),
            Some("two"),
            "the running one stays"
        );
        assert_eq!(h.value(&stored("b", 3)).as_deref(), Some("three"));

        h.take([]);
        assert_eq!(
            h.versions(),
            vec![("a".to_string(), 1), ("b".to_string(), 2), ("b".to_string(), 3)],
            "a delivery adds; forgetting is what a deploy does"
        );
    }

    /// The type holds every credential a deployment uses, so its own `Debug` must not be the way they escape.
    #[test]
    fn debug_shows_what_is_held_and_never_a_value() {
        let shown = format!("{:?}", held(&[("es-auth", 7, "ApiKey-SECRET")]));
        assert!(shown.contains("es-auth"), "{shown}");
        assert!(shown.contains('7'), "{shown}");
        assert!(!shown.contains("ApiKey-SECRET"), "{shown}");
    }
}
