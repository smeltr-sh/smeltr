//! A certificate is a secret that holds its private key, sealed, versioned, retained and delivered as every secret is,
//! with its public chain kept beside each version. This module lists certificates, adds or issues one, replaces one,
//! renews an issued one once due, and checks a certificate's purpose.

use axum::Json;
use axum::extract::{Path, State};

use super::envelope::{ANY, Envelope, Refusal};
use super::secrets::{SecretOut, SecretVersionOut, is_certificate, store_value};
use super::store::{Issued, Kept, Store, StoreError};
use super::{AppState, accounts, asked_by, blocking, run_store, store, tls, warnings};

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct CertificateOut {
    name: String,
    description: String,
    /// Every version still held, oldest first.
    versions: Vec<SecretVersionOut>,
    /// The newest version's chain, leaf first. Empty where this leader cannot open it.
    chain: Vec<tls::Described>,
    /// Whether the leader serves a copy of it.
    served: bool,
    /// Whether the newest version can be served, to a client enforcing its Extended Key Usage and Key Usage.
    for_servers: bool,
    /// Whether the newest version can be presented by a client, to a server enforcing them.
    for_clients: bool,
    /// Whether the newest version can be presented by a Kafka connector, as `for_clients`, and with a key its TLS
    /// can sign with.
    for_kafka: bool,
    /// Whether the newest version's key may sign, as its Key Usage permits.
    for_signing: bool,
    /// How this leader keeps it up to date, `issued` or `acme`, where it does.
    #[serde(skip_serializing_if = "Option::is_none")]
    kept: Option<&'static str>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CertificateRequest {
    /// PEM: the certificate, then any intermediates, then optionally the root.
    pub certificate: String,
    /// PEM, unencrypted.
    pub private_key: String,
}

/// Whether `certificate` reads as one and `private_key` is its key.
fn check_pair(certificate: &str, private_key: &str) -> Result<(), String> {
    tls::describe_each(certificate.as_bytes(), "the certificate")?;
    tls::is_pair(certificate.as_bytes(), private_key.as_bytes())
}

/// The newest version of the certificate `name` and its chain, `None` where it is no certificate.
pub(crate) fn newest_chain(store: &Store, name: &str) -> Result<Option<(i64, String)>, StoreError> {
    let newest = (store.list_secrets()?.into_iter())
        .find(|r| r.name == name && r.certificate)
        .and_then(|r| r.current().map(|v| v.version));
    let Some(version) = newest else {
        return Ok(None);
    };
    Ok(store.certificate_chain(name, version)?.map(|chain| (version, chain)))
}

/// The newest version of the certificate `name`, with its chain and private key, `None` where it has none this leader
/// can open.
pub fn newest_certificate(store: &Store, name: &str) -> Result<Option<(i64, String, String)>, StoreError> {
    let Some((version, chain)) = newest_chain(store, name)? else {
        return Ok(None);
    };
    let opened = store.secrets_for_delivery(&[(name.to_string(), version)], &[])?;
    Ok(opened.into_iter().next().map(|d| (version, chain, d.value)))
}

/// The list entries the leader serves, or is rotating to, each at the version it serves. None where it serves plain
/// HTTP or holds no TLS folder.
pub(crate) fn served_entries(tls_dir: &std::path::Path) -> Result<Vec<tls::Entry>, String> {
    if !crate::startup_config::leader_tls_enabled() || !tls_dir.exists() {
        return Ok(Vec::new());
    }
    let rotating = tls::rotation(tls_dir)?.and_then(|rotation| rotation.entry);
    Ok(tls::served(tls_dir)?.into_iter().chain(rotating).collect())
}

/// The names of [`served_entries`].
pub fn served_names(tls_dir: &std::path::Path) -> Result<Vec<String>, String> {
    Ok(served_entries(tls_dir)?.into_iter().map(|entry| entry.name).collect())
}

pub async fn list_certificates<const CODES: u16>(
    State(state): State<AppState>,
) -> Result<Envelope<CertificateList>, Refusal<CODES>> {
    let data_dir = state.data_dir.clone();
    run_store(state.store, move |s| {
        // Only a badge, so a TLS folder that cannot be read shows none rather than hiding the list. Deleting refuses.
        let served = served_names(&tls::dir_of(&data_dir)).unwrap_or_default();
        let mut kept = s.kept_certificates()?;
        let mut out = Vec::new();
        for r in s.list_secrets()?.into_iter().filter(|r| r.certificate) {
            let pem = newest_chain(s, &r.name)?.map(|(_, chain)| chain).unwrap_or_default();
            let chain = tls::describe_each(pem.as_bytes(), "the certificate").unwrap_or_default();
            let usable = |side| !chain.is_empty() && crate::io::trust::refuse_unless_usable(&pem, side).is_ok();
            let (for_servers, for_clients, for_kafka) = (
                usable(crate::io::trust::Side::Server),
                usable(crate::io::trust::Side::Client),
                usable(crate::io::trust::Side::Kafka),
            );
            let for_signing = !chain.is_empty() && crate::io::trust::signs(&pem).is_ok();
            let SecretOut {
                name,
                description,
                versions,
                ..
            } = SecretOut::from(r);
            let served = served.contains(&name);
            let kept = kept.remove(&name).map(|k| match k {
                Kept::Issued(_) => "issued",
                Kept::Acme => "acme",
            });
            out.push(CertificateOut {
                name,
                description,
                versions,
                chain,
                served,
                for_servers,
                for_clients,
                for_kafka,
                for_signing,
                kept,
            });
        }
        Ok(out)
    })
    .await
    .map(|certificates| Envelope::ok(CertificateList { certificates }))
    .map_err(Refusal::from)
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct CertificateList {
    certificates: Vec<CertificateOut>,
}

/// What `POST /api/certificates` lists: a certificate supplied with its key, or one this leader's authority issues.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum NewCertificate {
    Supplied(SupplyRequest),
    Issued(IssueRequest),
}

pub async fn create_certificate<const CODES: u16>(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Json(req): Json<NewCertificate>,
) -> Result<Envelope, Refusal<CODES>> {
    let actor = asked_by(actor);
    match req {
        NewCertificate::Supplied(req) => add_supplied(state, &actor, req).await,
        NewCertificate::Issued(req) => issue_certificate(state, &actor, req).await,
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SupplyRequest {
    name: String,
    #[serde(default)]
    description: String,
    /// As in [`CertificateRequest`], like the key.
    certificate: String,
    private_key: String,
}

async fn add_supplied<const CODES: u16>(
    state: AppState,
    actor: &store::Actor,
    req: SupplyRequest,
) -> Result<Envelope, Refusal<CODES>> {
    let event = accounts::event_for(actor, "certificate-create", &req.name, "ok");
    check_pair(&req.certificate, &req.private_key).map_err(Refusal::invalid)?;
    run_store(state.store, move |s| {
        s.create_certificate(
            &req.name,
            &req.description,
            &req.certificate,
            &req.private_key,
            Some(&event),
        )
    })
    .await?;
    Ok(Envelope::done())
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IssueRequest {
    name: String,
    #[serde(default)]
    description: String,
    /// The DNS names and IP addresses it is issued for.
    names: Vec<String>,
    /// How long each version is valid, at most until the leader's authority expires.
    #[serde(default = "a_year")]
    validity_days: i64,
    #[serde(default)]
    key_type: tls::KeyType,
}

fn a_year() -> i64 {
    365
}

/// Lists a certificate this leader's own authority issues for the names asked.
async fn issue_certificate<const CODES: u16>(
    state: AppState,
    actor: &store::Actor,
    req: IssueRequest,
) -> Result<Envelope, Refusal<CODES>> {
    let event = accounts::event_for(actor, "certificate-issue", &req.name, "ok");
    let names: Vec<String> = (req.names.iter().map(|n| n.trim().to_string()))
        .filter(|n| !n.is_empty())
        .collect();
    if names.is_empty() {
        return Err(Refusal::invalid(
            "An issued certificate needs at least one DNS name or IP address",
        ));
    }
    if req.validity_days < 1 {
        return Err(Refusal::invalid("a certificate must be valid for at least a day"));
    }
    let issued = Issued {
        names,
        validity_days: req.validity_days,
        key_type: req.key_type,
    };
    let (chain, key) = sign_under_authority(&state, &issued).await?;
    run_store(state.store, move |s| {
        s.create_kept_certificate(
            &req.name,
            &req.description,
            &Kept::Issued(issued),
            &chain,
            &key,
            Some(&event),
        )
    })
    .await?;
    Ok(Envelope::done())
}

/// A new version of a certificate this leader issues: a chain under its authority for `issued`, and the key.
async fn sign_under_authority<const CODES: u16>(
    state: &AppState,
    issued: &Issued,
) -> Result<(String, String), Refusal<CODES>> {
    let dir = tls::dir_of(&state.data_dir);
    if !crate::startup_config::leader_tls_enabled() || !dir.exists() {
        return Err(Refusal::conflict(
            "this leader serves plain HTTP, so it cannot issue certificates. Set leader.tls.enabled = true and \
                    restart it first",
        ));
    }
    let issued = issued.clone();
    blocking(move || {
        let validity = issued.validity();
        tls::issue(&dir, issued.names, validity, issued.key_type)
    })
    .await
    .map_err(Refusal::internal)
}

/// The signing root and each certificate this leader issued, with its newest chain described: empty where that
/// cannot be read. `None` where the leader signs nothing, or its authority cannot be read: its own warnings say that.
fn issued_chains(s: &Store, dir: &std::path::Path) -> Result<Option<(String, Vec<warnings::IssuedChain>)>, StoreError> {
    let Some(signing) = dir.exists().then(|| tls::signing_root_fingerprint(dir).ok()).flatten() else {
        return Ok(None);
    };
    let mut issued = Vec::new();
    for (name, kept) in s.kept_certificates()? {
        let Kept::Issued(how) = kept else { continue };
        let chain = newest_chain(s, &name)?
            .and_then(|(_, chain)| tls::describe_each(chain.as_bytes(), "the certificate").ok())
            .unwrap_or_default();
        issued.push((name, how, chain));
    }
    Ok(Some((signing, issued)))
}

/// The certificates this leader should have renewed and has not, as warnings
/// ([`warnings::issued_certificates_not_renewed`]).
pub(crate) async fn issued_certificates_not_renewed(
    state: &AppState,
    now_ms: i64,
) -> Result<Vec<warnings::Warning>, StoreError> {
    let dir = tls::dir_of(&state.data_dir);
    run_store(state.store.clone(), move |s| {
        let Some((signing, issued)) = issued_chains(s, &dir)? else {
            return Ok(Vec::new());
        };
        Ok(warnings::issued_certificates_not_renewed(&issued, &signing, now_ms))
    })
    .await
}

/// Asks the renewal pass to run now rather than at its next hour: a regenerated encryption key leaves every
/// certificate this leader issued unopenable, its own among them.
pub static RENEW_NOW: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Issues the next version of each certificate this leader issued that is due ([`warnings::issued_due`]), or whose
/// newest version a regenerated encryption key cannot open, for the names and lifetime it was issued with. What the
/// leader does on its own; moving what names one to the new version is an admin's. Answers each it tried, and how
/// that went.
pub async fn renew_issued(state: &AppState, now_ms: i64) -> Result<Vec<(String, Result<(), String>)>, StoreError> {
    let dir = tls::dir_of(&state.data_dir);
    let due = run_store(state.store.clone(), move |s| {
        let Some((signing, issued)) = issued_chains(s, &dir)? else {
            return Ok(Vec::new());
        };
        let unopenable = s.key_standing()?.unopenable;
        Ok(issued
            .into_iter()
            .filter(|(name, _, chain)| {
                warnings::issued_due(chain, &signing, now_ms).is_some()
                    || unopenable.contains(&store::Unopenable::Certificate(name.clone()))
            })
            .map(|(name, how, _)| (name, how))
            .collect::<Vec<_>>())
    })
    .await?;
    let mut out = Vec::new();
    for (name, how) in due {
        let renewed = match sign_under_authority::<ANY>(state, &how).await {
            Ok((chain, key)) => {
                let wanted = name.clone();
                run_store(state.store.clone(), move |s| {
                    s.add_certificate_version(&wanted, &chain, &key, None)
                })
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
            }
            Err(e) => Err(e.message()),
        };
        out.push((name, renewed));
    }
    Ok(out)
}

/// How this leader keeps `name` up to date, or `None` where it does not.
async fn kept_as(state: &AppState, name: &str) -> Result<Option<Kept>, StoreError> {
    let name = name.to_string();
    run_store(state.store.clone(), move |s| Ok(s.kept_certificates()?.remove(&name))).await
}

/// Stores a new version of a certificate. The route is in `api::certificates`, which also serves the new version when
/// the leader serves that certificate; a worker gets it from its next heartbeat.
///
/// `actor` is optional for the reason [`create_certificate`]'s is: a router composed without the gate.
pub async fn replace_certificate<const CODES: u16>(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(name): Path<String>,
    Json(req): Json<CertificateRequest>,
) -> Result<Envelope, Refusal<CODES>> {
    check_pair(&req.certificate, &req.private_key).map_err(Refusal::invalid)?;
    let how = match kept_as(&state, &name).await? {
        Some(Kept::Issued(_)) => "issues",
        Some(Kept::Acme) => "orders over ACME",
        None => "",
    };
    if !how.is_empty() {
        return Err(Refusal::conflict(format!(
            "this leader {how} {name:?} and renews it itself, so it cannot be replaced. To use your own \
             certificate, add one under another name and choose it where this one is used"
        )));
    }
    match is_certificate(&state, &name).await? {
        true => {
            let (wanted, chain) = (name.clone(), req.certificate.clone());
            let lost = run_store(state.store.clone(), move |s| purposes_lost(s, &wanted, &chain)).await?;
            if !lost.is_empty() {
                return Err(Refusal::conflict(format!(
                    "{name:?} is usable {}, and this version is not. To use this certificate, \
                     add it under another name",
                    lost.join(" and ")
                )));
            }
            store_value(state, &asked_by(actor), name, req.private_key, Some(req.certificate)).await
        }
        false => Err(Refusal::not_found(format!("no certificate named {name:?}"))),
    }
}

/// A use of a certificate, and whether a chain is fit for it.
struct Purpose {
    /// The use, as the words after "usable" in a refusal.
    name: &'static str,
    /// Whether the chain is fit for the use.
    fits: fn(&str) -> bool,
}

/// The purposes the newest version of the certificate `name` has that `chain` lacks. A connector that names `name`
/// presents it as a server's or a client's, or signs with it. A worker refuses a restart onto a version that cannot be
/// used the way the connector uses it, and keeps running the old one; so a new version keeps every purpose the newest
/// has.
fn purposes_lost(store: &Store, name: &str, chain: &str) -> Result<Vec<&'static str>, StoreError> {
    use crate::io::trust::{Side, signs, usable};
    let Some((_, newest)) = newest_chain(store, name)? else {
        return Ok(Vec::new());
    };
    let purposes = [
        Purpose {
            name: "as a server certificate",
            fits: |pem| usable(pem, Side::Server).is_ok(),
        },
        Purpose {
            name: "as a client certificate",
            fits: |pem| usable(pem, Side::Client).is_ok(),
        },
        Purpose {
            name: "by a Kafka connector",
            fits: |pem| usable(pem, Side::Kafka).is_ok(),
        },
        Purpose {
            name: "for signing",
            fits: |pem| signs(pem).is_ok(),
        },
    ];
    Ok(purposes
        .into_iter()
        .filter(|p| (p.fits)(&newest) && !(p.fits)(chain))
        .map(|p| p.name)
        .collect())
}

#[cfg(test)]
mod certificate_list_tests {
    use super::*;
    use crate::core::time::now_millis;
    use crate::leader::api::secrets::{delete_secret, forget_secret_version, regenerate_encryption_key};
    use crate::leader::{certificate_versions, git};
    use std::time::Duration;

    const A_YEAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);

    fn names() -> Vec<String> {
        vec!["localhost".to_string(), "127.0.0.1".to_string()]
    }

    /// A leader's TLS directory serving its own authority's certificate.
    fn own(tag: &str) -> std::path::PathBuf {
        let tls_dir = tls::tests::scratch(&format!("certificate-list-{tag}"));
        tls::ensure(&tls_dir, names(), A_YEAR, &[]).expect("an authority");
        tls_dir
    }

    /// The entry served is the one chosen, and the leader's own once it goes back to it.
    #[test]
    fn the_leader_serves_the_entry_chosen_by_name() {
        let dir = own("chosen");
        let theirs_dir = own("chosen-theirs");
        let theirs = tls::current(&theirs_dir).unwrap();
        let (chain, key) = tls::to_serve(&theirs_dir).unwrap();

        tls::tests::install(&dir, &chain, &key, &theirs.ca_pem, &names(), &[]).unwrap();
        assert_eq!(served_names(&dir).unwrap(), ["supplied"]);

        tls::tests::give_back(&dir).unwrap();
        assert_eq!(served_names(&dir).unwrap(), [tls::OWN_ENTRY]);
    }

    /// Regenerating the key asks the renewal pass to run now: everything this leader issued, its own among them, is
    /// unopenable until it does.
    #[tokio::test]
    async fn regenerating_the_key_renews_at_once() {
        let state = issuing("regenerate-renews");
        std::fs::remove_file(state.data_dir.with_extension("key")).unwrap();
        let regenerated = regenerate_encryption_key(State(state.clone()), axum::Extension(store::Actor::system()))
            .await
            .unwrap();
        assert!(regenerated.succeeded(), "{:?}", regenerated.errors);
        tokio::time::timeout(Duration::from_secs(1), RENEW_NOW.notified())
            .await
            .expect("the renewal pass was not asked to run");
        let renewed: Vec<String> = renew_issued(&state, now_millis())
            .await
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert!(renewed.contains(&tls::OWN_ENTRY.to_string()), "{renewed:?}");
    }

    /// The leader's own entry keeps its newest version, served or not: switching back serves it.
    #[tokio::test]
    async fn the_leaders_own_newest_version_is_not_forgotten() {
        let state = issuing("own-newest");
        let mut more = names();
        more.push("leader.example.com".to_string());
        tls::ensure(&tls::dir_of(&state.data_dir), more, A_YEAR, &[]).expect("a version for the new names");
        let newest = certificate_versions(state.store.as_ref()).unwrap()[tls::OWN_ENTRY];
        assert_eq!(newest, 2);

        assert!(
            forget_secret_version(State(state.clone()), None, Path((tls::OWN_ENTRY.to_string(), 2)))
                .await
                .is_err(),
            "the newest version of the leader's own was forgotten"
        );
        let forgotten = forget_secret_version(State(state.clone()), None, Path((tls::OWN_ENTRY.to_string(), 1)))
            .await
            .unwrap();
        assert!(forgotten.succeeded(), "{:?}", forgotten.errors);
    }

    /// The version the leader serves stays in the list until another is served: not deleted, not forgotten, and
    /// not pruned however many come after it.
    #[tokio::test]
    async fn the_version_served_is_kept() {
        let state = crate::leader::secrets_delivery_tests::state("served-version");
        let dir = tls::dir_of(&state.data_dir);
        tls::read_list(&dir, state.store.clone());
        let own = tls::ensure(&dir, names(), A_YEAR, &[]).unwrap();
        let (chain, key) = tls::to_serve(&dir).unwrap();
        let (chain, key) = (String::from_utf8(chain).unwrap(), String::from_utf8(key).unwrap());
        state
            .store
            .create_certificate("chosen", "", &chain, &key, None)
            .unwrap();
        let entry = tls::Entry {
            name: "chosen".to_string(),
            version: 1,
            ca: String::from_utf8(own.ca_pem).unwrap(),
        };
        tls::serve(&dir, &entry, &names(), &[]).unwrap();

        assert!(
            delete_secret(State(state.clone()), None, Path("chosen".to_string()))
                .await
                .is_err(),
            "the served entry was deleted"
        );
        assert!(
            forget_secret_version(State(state.clone()), None, Path(("chosen".to_string(), 1)))
                .await
                .is_err(),
            "the served version was forgotten"
        );
        assert!(
            delete_secret(State(state.clone()), None, Path(tls::OWN_ENTRY.to_string()))
                .await
                .is_err(),
            "the leader's own entry was deleted while another was served"
        );

        for _ in 0..crate::startup_config::leader_secret_versions() + 1 {
            let stored = store_value::<ANY>(
                state.clone(),
                &store::Actor::system(),
                "chosen".to_string(),
                key.clone(),
                Some(chain.clone()),
            )
            .await
            .unwrap();
            assert!(stored.succeeded(), "{:?}", stored.errors);
        }
        assert!(
            state.store.certificate_chain("chosen", 1).unwrap().is_some(),
            "the served version was pruned"
        );
        assert!(
            state.store.certificate_chain("chosen", 2).unwrap().is_none(),
            "nothing was pruned"
        );
    }

    // -- certificates this leader issues ----------------------------------

    /// A leader with an authority and a bundle whose receiver presents the certificate `acme`.
    fn issuing(label: &str) -> AppState {
        let state = crate::leader::secrets_delivery_tests::state(label);
        tls::read_list(&tls::dir_of(&state.data_dir), state.store.clone());
        tls::ensure(&tls::dir_of(&state.data_dir), names(), A_YEAR, &[]).expect("an authority");
        let repo = git::repo_path(&state.data_dir);
        let head = git::main_head(&repo).unwrap();
        let edits = [
            git::FileEdit {
                path: "groups/g/system.json".to_string(),
                content: Some(br#"{"version":1}"#.to_vec()),
            },
            git::FileEdit {
                path: "groups/g/sources.json".to_string(),
                content: Some(
                    br#"[{"id":"receiver","type":"hecReceiver","port":8088,"certificate":"acme","tokens":{"t":{"token":"HEC_TOKEN"}}}]"#.to_vec(),
                ),
            },
        ];
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &head,
            Some(&head),
            &edits,
            "a receiver",
            &store::Actor::system(),
        )
        .unwrap();
        state
    }

    async fn issue<const CODES: u16>(state: &AppState, name: &str, names: &[&str]) -> Result<Envelope, Refusal<CODES>> {
        issue_lasting(state, name, names, 365).await
    }

    async fn issue_lasting<const CODES: u16>(
        state: &AppState,
        name: &str,
        names: &[&str],
        validity_days: i64,
    ) -> Result<Envelope, Refusal<CODES>> {
        issue_certificate(
            state.clone(),
            &store::Actor::system(),
            IssueRequest {
                name: name.to_string(),
                description: String::new(),
                names: names.iter().map(|n| n.to_string()).collect(),
                validity_days,
                key_type: tls::KeyType::default(),
            },
        )
        .await
    }

    /// What the list says of `name`.
    async fn listed(state: &AppState, name: &str) -> CertificateOut {
        let all = list_certificates::<ANY>(State(state.clone())).await.expect("the list reads");
        all.body
            .certificates
            .into_iter()
            .find(|c| c.name == name)
            .expect("listed")
    }

    /// An issued certificate is an entry like an upload: its chain carries the names asked, ends at the leader's
    /// root, may be presented either way, and its key is its key.
    #[tokio::test]
    async fn the_leader_issues_a_certificate_for_the_names_asked() {
        let state = issuing("issue");
        let out = issue::<ANY>(&state, "acme", &["receiver.example.com", "10.0.0.7"])
            .await
            .unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);

        let entry = listed(&state, "acme").await;
        assert_eq!(entry.kept, Some("issued"));
        assert_eq!(entry.chain[0].names, ["receiver.example.com", "10.0.0.7"]);
        let signing = tls::signing_root_fingerprint(&tls::dir_of(&state.data_dir)).unwrap();
        assert_eq!(entry.chain.last().unwrap().fingerprint, signing);

        let (_, chain, key) = newest_certificate(state.store.as_ref(), "acme").unwrap().unwrap();
        tls::is_pair(chain.as_bytes(), key.as_bytes()).expect("the key is the certificate's");
        crate::io::trust::refuse_unless_usable(&chain, crate::io::trust::Side::Server).expect("serves");
        crate::io::trust::refuse_unless_usable(&chain, crate::io::trust::Side::Client).expect("presents as a client");
    }

    #[tokio::test]
    async fn issuing_for_no_names_or_no_time_is_refused() {
        let state = issuing("issue-no-names");
        assert!(issue::<ANY>(&state, "acme", &[" "]).await.is_err());
        assert!(issue_lasting::<ANY>(&state, "acme", &["a.example.com"], 0).await.is_err());
        assert_eq!(listed_names(&state).await, [tls::OWN_ENTRY]);
    }

    async fn listed_names(state: &AppState) -> Vec<String> {
        let all = list_certificates::<ANY>(State(state.clone())).await.expect("the list reads");
        all.body.certificates.into_iter().map(|c| c.name).collect()
    }

    /// The leader holds its key and issues each version, so nobody else's certificate takes its place under its name.
    #[tokio::test]
    async fn an_issued_certificate_is_not_replaced() {
        let state = issuing("issue-replace");
        assert!(
            issue::<ANY>(&state, "acme", &["receiver.example.com"])
                .await
                .unwrap()
                .succeeded()
        );
        let (_, chain, key) = newest_certificate(state.store.as_ref(), "acme").unwrap().unwrap();
        let out: Refusal = replace_certificate(
            State(state.clone()),
            None,
            Path("acme".to_string()),
            Json(CertificateRequest {
                certificate: chain,
                private_key: key,
            }),
        )
        .await
        .unwrap_err();
        assert!(
            out.errors[0]
                .message
                .contains("renews it itself, so it cannot be replaced"),
            "{:?}",
            out.errors
        );
    }

    fn supplied(name: &str, pair: CertificateRequest) -> NewCertificate {
        NewCertificate::Supplied(SupplyRequest {
            name: name.to_string(),
            description: String::new(),
            certificate: pair.certificate,
            private_key: pair.private_key,
        })
    }

    /// A self-signed certificate and its key, its Extended Key Usage naming `purposes` where any are given.
    fn for_purposes(purposes: Vec<rcgen::ExtendedKeyUsagePurpose>) -> CertificateRequest {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["receiver.example.com".to_string()]).unwrap();
        params.extended_key_usages = purposes;
        CertificateRequest {
            certificate: params.self_signed(&key).unwrap().pem(),
            private_key: key.serialize_pem(),
        }
    }

    /// A key may sign whatever its Extended Key Usage names, and only where its Key Usage permits a digital signature.
    #[tokio::test]
    async fn the_list_says_whether_a_certificate_may_sign() {
        use rcgen::KeyUsagePurpose::{DigitalSignature, KeyEncipherment};
        let state = issuing("list-signing");
        for (name, usages) in [("signs", vec![DigitalSignature]), ("encrypts", vec![KeyEncipherment])] {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["receiver.example.com".to_string()]).unwrap();
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
            params.key_usages = usages;
            let request = CertificateRequest {
                certificate: params.self_signed(&key).unwrap().pem(),
                private_key: key.serialize_pem(),
            };
            let out = create_certificate::<ANY>(State(state.clone()), None, Json(supplied(name, request)))
                .await
                .unwrap();
            assert!(out.succeeded(), "{:?}", out.errors);
        }
        let signs = listed(&state, "signs").await;
        assert!(
            signs.for_signing && !signs.for_clients,
            "signs without client authentication"
        );
        assert!(!listed(&state, "encrypts").await.for_signing);
    }

    /// A certificate that is neither a server's nor a client's but signs, as one for IAM Roles Anywhere may be, is
    /// refused a new version that cannot sign.
    #[tokio::test]
    async fn a_version_that_no_longer_signs_is_refused() {
        use rcgen::KeyUsagePurpose::{DigitalSignature, KeyEncipherment};
        let state = issuing("replace-signing");
        let only_signing = |usages| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
            params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::CodeSigning];
            params.key_usages = usages;
            CertificateRequest {
                certificate: params.self_signed(&key).unwrap().pem(),
                private_key: key.serialize_pem(),
            }
        };
        let first = only_signing(vec![DigitalSignature]);
        let created = create_certificate::<ANY>(State(state.clone()), None, Json(supplied("acme", first)))
            .await
            .unwrap();
        assert!(created.succeeded(), "{:?}", created.errors);
        let replace = |req| replace_certificate(State(state.clone()), None, Path("acme".to_string()), Json(req));
        let refused: Refusal = replace(only_signing(vec![KeyEncipherment])).await.unwrap_err();
        assert!(refused.errors[0].message.contains("usable for signing"), "{refused:?}");
        assert!(replace(only_signing(vec![DigitalSignature])).await.unwrap().succeeded());
    }

    /// The kind says which fields a new certificate has, and a field the kind does not have is refused.
    #[test]
    fn a_new_certificate_is_supplied_or_issued() {
        use serde_json::json;
        let parse = |body: serde_json::Value| serde_json::from_value::<NewCertificate>(body);
        let supplied = json!({"kind": "supplied", "name": "a", "certificate": "c", "privateKey": "k"});
        assert!(matches!(parse(supplied), Ok(NewCertificate::Supplied(_))));
        let issued = json!({"kind": "issued", "name": "a", "names": ["localhost"]});
        assert!(matches!(parse(issued), Ok(NewCertificate::Issued(r)) if r.validity_days == 365));
        assert!(parse(json!({"kind": "issued", "name": "a", "names": [], "privateKey": "k"})).is_err());
        assert!(parse(json!({"name": "a", "certificate": "c", "privateKey": "k"})).is_err());
        assert!(parse(json!({"kind": "supplied", "certificate": "c", "privateKey": "k"})).is_err());
    }

    /// A connector naming a certificate may present it from any side it is usable from, so a new version keeps every
    /// purpose the newest has, and may add one.
    #[tokio::test]
    async fn a_version_without_a_purpose_the_newest_has_is_refused() {
        use rcgen::ExtendedKeyUsagePurpose::{ClientAuth, ServerAuth};
        let state = issuing("replace-purpose");
        assert!(
            create_certificate::<ANY>(
                State(state.clone()),
                None,
                Json(supplied("acme", for_purposes(vec![ServerAuth])))
            )
            .await
            .unwrap()
            .succeeded()
        );
        let replace = |req| replace_certificate(State(state.clone()), None, Path("acme".to_string()), Json(req));
        let newest = || newest_chain(state.store.as_ref(), "acme").unwrap().unwrap().0;

        let refused: Refusal = replace(for_purposes(vec![ClientAuth])).await.unwrap_err();
        assert!(
            refused.errors[0].message.contains("usable as a server certificate"),
            "{refused:?}"
        );
        assert_eq!(newest(), 1, "nothing was stored");

        assert!(
            replace(for_purposes(Vec::new())).await.unwrap().succeeded(),
            "no Extended Key Usage permits both"
        );
        assert_eq!(newest(), 2);
        let refused = replace(for_purposes(vec![ServerAuth])).await.unwrap_err();
        assert!(
            refused.errors[0].message.contains("usable as a client certificate"),
            "{refused:?}"
        );
        assert!(
            replace(for_purposes(vec![ServerAuth, ClientAuth]))
                .await
                .unwrap()
                .succeeded()
        );
    }

    async fn renewed(state: &AppState, now_ms: i64) -> Vec<String> {
        let tried = renew_issued(state, now_ms).await.unwrap();
        for (name, outcome) in &tried {
            assert!(outcome.is_ok(), "{name}: {outcome:?}");
        }
        tried.into_iter().map(|(name, _)| name).collect()
    }

    /// Not yet due, nothing is renewed; two thirds of the way through, the leader issues the next version on its
    /// own, for the same names and as long as the first, and only warns where it could not.
    #[tokio::test]
    async fn a_due_certificate_is_renewed_unattended() {
        let state = issuing("renew");
        assert!(
            issue_lasting::<ANY>(&state, "acme", &["receiver.example.com"], 90)
                .await
                .unwrap()
                .succeeded()
        );
        let leaf = listed(&state, "acme").await.chain[0].clone();
        let lifetime = |c: &tls::Described| (c.not_after_millis - c.not_before_millis) / (24 * 60 * 60 * 1000);
        assert_eq!(lifetime(&leaf), 90);

        assert!(renewed(&state, leaf.not_before_millis + 1).await.is_empty());
        let due = leaf.not_before_millis + (leaf.not_after_millis - leaf.not_before_millis) * 2 / 3;
        let late = due + 2 * 24 * 60 * 60 * 1000;
        let said = issued_certificates_not_renewed(&state, late).await.unwrap();
        assert_eq!(said.len(), 1, "a day past due and not renewed is a warning");
        assert_eq!(said[0].condition, warnings::Condition::IssuedCertificateNotRenewed);
        assert_eq!(said[0].since_millis, Some(due));
        assert!(
            issued_certificates_not_renewed(&state, due + 1)
                .await
                .unwrap()
                .is_empty(),
            "not within the day the renewal has to run"
        );

        assert_eq!(renewed(&state, due).await, ["acme"]);
        let renewed_entry = listed(&state, "acme").await;
        assert_eq!(renewed_entry.versions.len(), 2);
        assert_ne!(renewed_entry.chain[0].fingerprint, leaf.fingerprint);
        assert_eq!(renewed_entry.chain[0].names, ["receiver.example.com"]);
        assert_eq!(lifetime(&renewed_entry.chain[0]), 90);
        let now = renewed_entry.chain[0].not_before_millis + 1;
        assert!(renewed(&state, now).await.is_empty());
        assert!(issued_certificates_not_renewed(&state, now).await.unwrap().is_empty());
    }

    /// A certificate issued with a key type keeps it at each renewal. The list tells an ML-DSA one apart, because a
    /// Kafka connector cannot present it.
    #[tokio::test]
    async fn a_renewal_keeps_the_key_type_it_was_issued_with() {
        let state = issuing("renew-key-type");
        let request = IssueRequest {
            name: "pq".to_string(),
            description: String::new(),
            names: vec!["receiver.example.com".to_string()],
            validity_days: 90,
            key_type: tls::KeyType::MlDsa87,
        };
        let out = issue_certificate::<ANY>(state.clone(), &store::Actor::system(), request)
            .await
            .unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        let leaf = listed(&state, "pq").await;
        assert!(leaf.for_clients && leaf.for_servers && !leaf.for_kafka);

        let due = leaf.chain[0].not_before_millis
            + (leaf.chain[0].not_after_millis - leaf.chain[0].not_before_millis) * 2 / 3;
        assert_eq!(renewed(&state, due).await, ["pq"]);
        let renewal = listed(&state, "pq").await;
        assert_eq!(renewal.versions.len(), 2);
        assert!(renewal.for_clients && !renewal.for_kafka, "the renewal is ML-DSA too");
    }

    /// A renewal needs nothing the old version sealed: after the key is regenerated, the leader issues a new key on
    /// its own, and the certificate is no longer one to enter again.
    #[tokio::test]
    async fn a_certificate_a_regenerated_key_cannot_open_is_renewed() {
        let state = issuing("renew-regenerated");
        assert!(
            issue::<ANY>(&state, "acme", &["receiver.example.com"])
                .await
                .unwrap()
                .succeeded()
        );
        let leaf = listed(&state, "acme").await.chain[0].clone();
        std::fs::remove_file(state.data_dir.with_extension("key")).unwrap();
        let event = crate::leader::accounts::event_for(&store::Actor::system(), "key-regenerate", "", "ok");
        let acme = store::Unopenable::Certificate("acme".to_string());
        assert!(state.store.regenerate_key(&event).unwrap().unopenable.contains(&acme));

        // The leader's own too: its key was sealed by the same key.
        assert_eq!(
            renewed(&state, leaf.not_before_millis + 1).await,
            ["acme", tls::OWN_ENTRY]
        );
        assert!(!state.store.key_standing().unwrap().unopenable.contains(&acme));
        let (_, chain, key) = newest_certificate(state.store.as_ref(), "acme").unwrap().unwrap();
        tls::is_pair(chain.as_bytes(), key.as_bytes()).expect("the new key is the new certificate's");
    }

    /// Only what the leader issued is renewed: an upload is the admin's to replace.
    #[tokio::test]
    async fn only_an_issued_certificate_is_renewed() {
        let state = issuing("renew-not-issued");
        let (chain, key) = tls::issue(
            &tls::dir_of(&state.data_dir),
            vec!["a.example.com".to_string()],
            A_YEAR,
            tls::KeyType::default(),
        )
        .unwrap();
        state
            .store
            .create_certificate("uploaded", "", &chain, &key, None)
            .unwrap();
        assert_eq!(renewed(&state, i64::MAX / 2).await, [tls::OWN_ENTRY]);
    }

    /// One issued under a root the leader no longer signs with is due at once, whatever its age, and so is one
    /// whose chain cannot be read. Neither warns: the next renewal, within the hour, issues it again.
    #[test]
    fn a_certificate_under_another_root_is_due() {
        let dir = own("renew-root");
        let (chain, _) = tls::issue(&dir, vec!["a.example.com".to_string()], A_YEAR, tls::KeyType::default()).unwrap();
        let chain = tls::describe_each(chain.as_bytes(), "c").unwrap();
        let signing = tls::signing_root_fingerprint(&dir).unwrap();
        let now = chain[0].not_before_millis + 1;
        assert_eq!(warnings::issued_due(&chain, &signing, now), None);
        assert_eq!(
            warnings::issued_due(&chain, "another root", now),
            Some(warnings::Due::OtherRoot)
        );
        assert_eq!(
            warnings::issued_due(&[], &signing, now),
            Some(warnings::Due::Unreadable)
        );
        let how = Issued {
            names: vec!["a.example.com".to_string()],
            validity_days: 365,
            key_type: tls::KeyType::default(),
        };
        let issued = [("acme".to_string(), how, chain)];
        assert!(warnings::issued_certificates_not_renewed(&issued, "another root", i64::MAX / 2).is_empty());
    }
}
