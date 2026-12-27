//! The credentials a bundle names, and which of them this worker holds. Each is identified by its name and version.

use crate::io::settings::SecretRef;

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
}

/// The credentials and certificates one bundle names.
#[derive(Clone, Debug, Default)]
pub(crate) struct Named {
    pub(crate) secrets: Vec<NamedSecret>,
    pub(crate) certificates: Vec<NamedCertificate>,
}

impl Named {
    /// Whether a connector names version `version` of the leader's secret `name`.
    pub(crate) fn secret(&self, name: &str, version: i64) -> bool {
        (self.secrets.iter()).any(
            |s| matches!(&s.reference, SecretRef::LeaderStored { name: n, version: v } if n == name && *v == version),
        )
    }

    pub(crate) fn certificate(&self, name: &str) -> bool {
        self.certificates.iter().any(|c| c.name == name)
    }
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

    /// Every credential and certificate `named` that this worker holds, for handing to the process that will use them.
    /// The one place a value is read back out: it crosses to a runtime on a private pipe and nowhere else, and a
    /// runtime is given what its own bundle quotes rather than everything this worker has ever been sent.
    pub(crate) fn deliveries_for(&self, named: &Named) -> Vec<crate::heartbeat::SecretDelivery> {
        let secrets = (self.stored.iter())
            .filter(|((name, version), _)| named.secret(name, *version))
            .map(|((name, version), value)| crate::heartbeat::SecretDelivery {
                name: name.clone(),
                version: *version,
                value: value.clone(),
                chain: None,
            });
        let certificates = (self.certificates.iter())
            .filter(|(name, _)| named.certificate(name))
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
    /// certificate, kept by name at its newest version. Answers the name and version of each it did not already
    /// have, since what runs without it has to be built again.
    pub fn take(
        &mut self,
        delivered: impl IntoIterator<Item = crate::heartbeat::SecretDelivery>,
    ) -> Vec<(String, i64)> {
        let mut arrived = Vec::new();
        for d in delivered {
            let held = match d.chain {
                None => self.stored.contains_key(&(d.name.clone(), d.version)),
                Some(_) => self
                    .certificates
                    .get(&d.name)
                    .is_some_and(|held| held.version >= d.version),
            };
            if held {
                continue;
            }
            arrived.push((d.name.clone(), d.version));
            match d.chain {
                None => {
                    self.stored.insert((d.name, d.version), d.value);
                }
                Some(chain) => {
                    let held = HeldCertificate {
                        version: d.version,
                        chain,
                        key: d.value,
                    };
                    self.certificates.insert(d.name, held);
                }
            }
        }
        arrived
    }

    /// Drops everything `named` leaves out -- what a worker does once a deployment has loaded, so the versions it
    /// carries are the ones something runs on rather than every one it has ever been sent.
    pub(crate) fn keep_only(&mut self, named: &Named) {
        self.stored.retain(|(name, version), _| named.secret(name, *version));
        self.certificates.retain(|name, _| named.certificate(name));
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

    /// The chain and private key of the certificate `name`, PEM both, at the newest version this worker holds.
    pub(crate) fn certificate(&self, name: &str) -> Option<(String, String)> {
        let held = self.certificates.get(name)?;
        Some((held.chain.clone(), held.key.clone()))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::io::settings::{SecretRef, Tls};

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

    /// A certificate whose Extended Key Usage leaves out the side it is presented from is refused as its
    /// connector opens, rather than at the handshake.
    #[test]
    fn a_certificate_is_held_to_the_side_its_bundle_presents_it_from() {
        use crate::io::trust::{Side, presented};
        let (chain, key) = certificate_and_key(vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth]);
        let held = holding_certificate(chain, key);
        let error = presented(&presenting(Side::Client), &held)
            .err()
            .expect("a server certificate presented by a client")
            .to_string();
        assert!(
            error.contains("source \"in\"") && error.contains("client authentication"),
            "{error}"
        );
        assert!(presented(&presenting(Side::Server), &held).is_ok());
    }

    #[test]
    fn a_certificate_with_no_extended_key_usage_is_presented_from_either_side() {
        use crate::io::trust::{Side, presented};
        let (chain, key) = certificate_and_key(Vec::new());
        let held = holding_certificate(chain, key);
        assert!(presented(&presenting(Side::Client), &held).is_ok());
        assert!(presented(&presenting(Side::Server), &held).is_ok());
    }

    /// The chain travels with its key, and both reach the runtime; the newest version is the one held, and a
    /// version replacing an older one is said, since what presents it has to be built again.
    #[test]
    fn a_certificate_is_held_at_its_newest_version_with_its_chain() {
        let mut held = holding_certificate("chain".into(), "key".into());
        assert_eq!(held.certificate("acme"), Some(("chain".to_string(), "key".to_string())));
        let named = Named {
            certificates: vec![NamedCertificate {
                name: "acme".to_string(),
            }],
            ..Default::default()
        };
        let handed = held.deliveries_for(&named);
        assert_eq!(handed.len(), 1);
        assert_eq!(handed[0].chain.as_deref(), Some("chain"));
        assert_eq!(handed[0].version, 1);

        let newer = |version: i64| crate::heartbeat::SecretDelivery {
            name: "acme".to_string(),
            version,
            value: format!("key{version}"),
            chain: Some(format!("chain{version}")),
        };
        assert_eq!(held.take([newer(2)]), vec![("acme".to_string(), 2)]);
        assert_eq!(
            held.certificate("acme"),
            Some(("chain2".to_string(), "key2".to_string()))
        );
        assert!(
            held.take([newer(1)]).is_empty(),
            "an older version does not replace the newest"
        );
        assert_eq!(held.versions(), vec![("acme".to_string(), 2)]);
        held.keep_only(&Named::default());
        assert_eq!(held.certificate("acme"), None);
    }

    /// A bundle runs the version it quotes and no other, so only that one is handed to the runtime and kept.
    #[test]
    fn a_deployment_is_handed_and_kept_what_it_names_and_nothing_else() {
        let named = Named {
            secrets: vec![NamedSecret {
                reference: stored("es-auth", 8),
                owner: Owner::Destination("prod-es".to_string()),
                field: "auth",
            }],
            ..Default::default()
        };
        let mut h = held(&[("es-auth", 7, "old"), ("es-auth", 8, "new"), ("gone", 1, "x")]);
        let handed: Vec<_> = h
            .deliveries_for(&named)
            .into_iter()
            .map(|d| (d.name, d.version))
            .collect();
        assert_eq!(handed, vec![("es-auth".to_string(), 8)]);
        h.keep_only(&named);
        assert_eq!(h.versions(), vec![("es-auth".to_string(), 8)]);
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
