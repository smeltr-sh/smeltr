//! The credentials a bundle names, and which of them this worker holds. Each is identified by its name and version.

use crate::io::settings::{SecretRef, Tls};

/// One credential a bundle names but does not carry: where its value lives, and what needs it.
#[derive(Clone, Debug)]
pub struct NamedSecret {
    pub reference: SecretRef,
    pub owner: Owner,
    /// The name of the owner's field that names the secret, e.g. `credentials`.
    pub field: &'static str,
}

/// The connector that names a secret, by the name its author gave it. It displays as `source "in"` or
/// `destination "out"`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Owner {
    Source(String),
    Destination(String),
}

impl std::fmt::Display for Owner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Owner::Source(name) => write!(f, "source {name:?}"),
            Owner::Destination(name) => write!(f, "destination {name:?}"),
        }
    }
}

/// One certificate a bundle names but does not carry: the entry of the leader's list, and the connector presenting
/// it. The worker runs the entry's newest version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedCertificate {
    pub name: String,
    /// What to say when it is missing, e.g. `source "in"`.
    pub(crate) what: String,
}

/// Returns `read` without the whitespace around it, which a pasted credential brings, or `None` when `read` is `None`
/// or is then empty. An empty value counts as unset, matching `startup_config`: an unset docker-compose variable
/// expands to it, and an empty credential authenticates as nobody.
fn usable(read: Option<&str>) -> Option<String> {
    read.map(str::trim).filter(|v| !v.is_empty()).map(str::to_string)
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

    /// The value without the whitespace around it, or `None` when this worker cannot obtain it. A leader-stored
    /// reference matches one version and no other: a bundle quoting version 7 runs on version 7, never on whatever
    /// arrived since.
    pub fn value(&self, reference: &SecretRef) -> Option<String> {
        match reference {
            SecretRef::WorkerLocal(var) => usable(std::env::var(var).ok().as_deref()),
            SecretRef::LeaderStored { name, version } => {
                usable(self.stored.get(&(name.clone(), *version)).map(String::as_str))
            }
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
/// is [`crate::topology::TopologyConfig::missing_secrets`]' concern.
///
/// A free function rather than a method, so [`crate::worker::capture`]'s cold path -- which builds one source and
/// never has a whole [`crate::topology::TopologyConfig`] to ask -- can run the same check on the one it has.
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::io::settings::{SecretRef, Tls};

    pub(crate) fn local(var: &str) -> SecretRef {
        SecretRef::WorkerLocal(var.to_string())
    }

    pub(crate) fn stored(name: &str, version: i64) -> SecretRef {
        SecretRef::LeaderStored {
            name: name.to_string(),
            version,
        }
    }

    pub(crate) fn held(values: &[(&str, i64, &str)]) -> HeldSecrets {
        let mut h = HeldSecrets::default();
        h.set_stored(
            values
                .iter()
                .map(|(n, v, value)| (n.to_string(), *v, (*value).to_string())),
        );
        h
    }

    /// A certificate and its key, its Extended Key Usage naming `purposes` where any are given.
    fn certificate_and_key(purposes: Vec<rcgen::ExtendedKeyUsagePurpose>) -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["smeltr-test".to_string()]).unwrap();
        params.extended_key_usages = purposes;
        (params.self_signed(&key).unwrap().pem(), key.serialize_pem())
    }

    /// A connector presenting `acme`'s certificate from `side`.
    pub(crate) fn presenting(side: crate::io::trust::Side) -> Tls {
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
    pub(crate) fn holding_certificate(chain: String, key: String) -> HeldSecrets {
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

    /// Holding both is the ordinary state mid-rotation: the version that is running, and the one the next commit
    /// will quote.
    #[test]
    fn two_versions_of_one_name_are_held_apart() {
        let h = held(&[("es-auth", 7, "old"), ("es-auth", 8, "new")]);
        assert_eq!(h.value(&stored("es-auth", 7)).as_deref(), Some("old"));
        assert_eq!(h.value(&stored("es-auth", 8)).as_deref(), Some("new"));
        assert_eq!(h.value(&stored("es-auth", 9)), None);
    }

    #[test]
    fn a_variable_set_to_nothing_is_a_credential_this_worker_does_not_have() {
        assert_eq!(usable(Some("hunter2")), Some("hunter2".to_string()));
        assert_eq!(usable(Some("")), None);
        assert_eq!(usable(Some(" \n")), None);
        assert_eq!(usable(None), None);
    }

    /// A value pasted with the newline that ends its file, or a space either side, is the value without them.
    #[test]
    fn a_value_is_held_without_the_whitespace_around_it() {
        assert_eq!(usable(Some("  hunter2\r\n")), Some("hunter2".to_string()));
        let h = held(&[("es-auth", 7, "ApiKey abc\n"), ("blank", 1, "\n")]);
        assert_eq!(h.value(&stored("es-auth", 7)).as_deref(), Some("ApiKey abc"));
        assert_eq!(h.value(&stored("blank", 1)), None, "only whitespace is no credential");
        assert!(
            crate::io::held(&h, &stored("blank", 1), "the receiver", "token \"t\"").is_err(),
            "a blank receiver token admits nobody, rather than anyone"
        );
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
