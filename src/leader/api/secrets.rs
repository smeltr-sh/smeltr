//! Secrets: storing, verifying, pointing a credential at a secret and forgetting a version, and the key that seals them.

use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::certificates::{RENEW_NOW, served_entries, served_names};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::secrets::{SecretOut, not_a_certificate, point_secret_references, store_value, users_of};
use crate::leader::store::StoredSettings;
use crate::leader::{
    AppState, accounts, alerts, asked_by, blocking, certificate_versions, deployed_versions, git, run_store,
    running_deployments, store, tls, warnings,
};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;

/// Why a value cannot be stored while the secrets encryption key is missing or wrong.
pub(crate) const KEY_IS_BROKEN: &str =
    "The leader's encryption key is missing or does not match. Check it with `GET /api/settings/encryption-key`.";
const ROTATING_TO_IT: &str =
    "The leader is rotating to this certificate. Abandon the rotation with `DELETE /api/settings/tls/rotation` first.";
const IS_A_CERTIFICATE: &str = "This is a certificate. Replace it with `PUT /api/certificates/{name}`.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/secrets",
            Methods::new()
                .get(
                    "List the secrets, their versions and where each is used",
                    "The answer never has a secret's value. For a `leader-stored` secret, \
                     `deployed` lists each worker group that runs it, with the version it runs. For \
                     a `worker-local` secret, `deployed` is always empty. If a version's `usable` \
                     is false, the leader cannot read its value, and you must store the value again \
                     as a new version. Certificates are listed in `GET /api/certificates`.",
                    list_secrets,
                )
                .post(
                    "Create a secret",
                    "Set `custody` to `leader-stored` to give the leader the value, and send it as \
                     `value`. Set it to `worker-local` to keep the value in each worker's \
                     environment, and leave out `value`. You cannot change `custody` later.",
                    refusing! { create_secret,
                        409 => "A secret or a certificate already has this name. Choose another. A `leader-stored` \
                            secret takes a new value with `POST /api/secrets/{name}/versions`.",
                        409 => KEY_IS_BROKEN,
                    },
                ),
        )
        .route(
            "/api/secrets/{name}",
            Methods::new().delete(
                "Delete a secret or a certificate",
                "You cannot undo this. Before you delete a `worker-local` secret, check that \
                     nothing uses it, because the leader does not check.",
                refusing! { delete_secret,
                    404 => "There is no secret or certificate with this name. Look it up in `GET /api/secrets` or \
                        `GET /api/certificates`.",
                    409 => "Main or a deployed worker group uses it. Remove each use and deploy that change first.",
                    409 => "The leader serves this certificate. Choose another with `PUT /api/settings/tls` first.",
                    409 => ROTATING_TO_IT,
                    409 => "The certificate `leader` can never be deleted.",
                },
            ),
        )
        .route(
            "/api/secrets/{name}/versions",
            Methods::new().post(
                "Store a new value for a secret",
                "Only leader-stored secrets take a value here. The new value is a new version. \
                 Sources and destinations keep the version they name until you move them with \
                 `POST /api/secrets/{name}/references`. The leader keeps the 5 newest versions, \
                 or as specified by `SMELTR_LEADER_SECRET_VERSIONS`, and each version that is \
                 still in use.",
                refusing! { store_secret_value,
                    404 => "There is no `leader-stored` secret with this name. Look it up in `GET /api/secrets`.",
                    409 => IS_A_CERTIFICATE,
                    409 => KEY_IS_BROKEN,
                },
            ),
        )
        .route(
            "/api/secrets/{name}/versions/{version}",
            Methods::new().delete(
                "Delete one version of a secret",
                "Use this after a value has leaked. You cannot undo it. First move every use \
                 to another version and deploy that change.",
                refusing! { forget_secret_version,
                    404 => "There is no such version. Look it up in `GET /api/secrets` or `GET /api/certificates`.",
                    409 => "Main or a deployed worker group uses this version of the secret. Move each use with `POST \
                        /api/secrets/{name}/references`, and deploy that change first.",
                    409 => "Main or a deployed worker group uses this certificate, and this is its newest version. Send \
                        a new version with `PUT /api/certificates/{name}` first.",
                    409 => "The leader serves this version of the certificate. Choose another certificate with `PUT \
                        /api/settings/tls` first.",
                    409 => ROTATING_TO_IT,
                    409 => "The newest version of `leader` can never be deleted.",
                },
            ),
        )
        .route(
            "/api/secrets/{name}/verify",
            Methods::new().post(
                "Check whether a value is the one that a secret has",
                "`matches` is also false if the leader cannot decrypt that version. For the \
                 newest version, check whether `unopenable` in `GET \
                 /api/settings/encryption-key` lists the secret. The leader cannot decrypt an \
                 older version if the encryption key was replaced after that version was \
                 stored. You can check each secret 5 times a minute.",
                refusing! { verify_secret,
                    404 => "There is no `leader-stored` secret with this name and version. Look it up in `GET \
                        /api/secrets`.",
                    409 => "This is a certificate, and only a secret can be checked.",
                    429 => "This secret was checked 5 times in the last minute. Wait a minute.",
                },
            ),
        )
        .route(
            "/api/secrets/{name}/references",
            Methods::new().post(
                "Move every use of a secret to one version",
                "This saves the change to `branch` and opens it for review. If the branch \
                 does not exist, it is created. `branch` cannot be main. If `commit` is null, \
                 every use already has that version, and nothing was saved. Otherwise, deploy \
                 the change with `POST /api/branches/{name}/deploy`.",
                refusing! { point_secret,
                    404 => "The secret has no such version. Look up its versions in `GET /api/secrets`.",
                    409 => "The branch changed while the leader moved the uses. Send the request again. If it is \
                        refused again, choose another branch name.",
                    422 => "`branch` is main, or is not a valid branch name.",
                },
            ),
        )
        .route(
            "/api/settings/encryption-key",
            Methods::new().get(
                "Check the key that encrypts the stored secrets",
                "`state` is `held` if the key works. It is `absent` if nothing is encrypted \
                 yet, so there is no key. It is `missing` if the key file is gone, and \
                 `mismatched` if the key file is not the one that encrypted the secrets.\n\n\
                 If `state` is `missing` or `mismatched`, put the right key file back at `path` \
                 and restart the leader. `unopenable` lists each value that the key cannot \
                 decrypt.",
                encryption_key,
            ),
        )
        .route(
            "/api/settings/encryption-key/regenerate",
            Methods::new().post(
                "Replace a lost encryption key",
                "Try to restore the key file from a backup first. After this, re-enter every \
                 value in `unopenable`, because the new key cannot decrypt them. For secrets, \
                 this stores a new version; update their references using `POST \
                 /api/secrets/{name}/references` and deploy.",
                refusing! { regenerate_encryption_key,
                    409 => "There is nothing to replace. `state` in `GET /api/settings/encryption-key` must be \
                        `missing` or `mismatched`.",
                },
            ),
        )
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CreateSecretRequest {
    name: String,
    custody: store::Custody,
    #[serde(default)]
    description: String,
    /// Required for leader-stored custody, refused for worker-local.
    #[serde(default)]
    value: Option<String>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SecretValueRequest {
    value: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifySecretRequest {
    /// Which version to ask about. An admin checking whether a credential needs rotating usually means the one the
    /// fleet is running, which is not always the newest.
    version: i64,
    candidate: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct VerifySecretResponse {
    matches: bool,
}

async fn list_secrets(State(state): State<AppState>) -> Result<Envelope<SecretList>, Refusal> {
    let data_dir = state.data_dir.clone();
    let entitlements = state.entitlements.clone();
    let running = running_deployments(&state).await;
    // What the catalog shows; a bundle it cannot read leaves the Running column empty rather than the page.
    let store = state.store.clone();
    let mut deployed =
        blocking(move || deployed_versions(&data_dir, &entitlements, &running, &certificate_versions(&store)?))
            .await
            .unwrap_or_default();
    let rows = run_store(state.store, |s| s.list_secrets()).await?;
    Ok(Envelope::ok(SecretList {
        secrets: rows
            .into_iter()
            // Listed on their own page, and changed only through it.
            .filter(|r| !r.certificate)
            .map(|r| {
                let mut out = SecretOut::from(r);
                out.deployed = deployed.remove(&out.name).unwrap_or_default();
                out
            })
            .collect(),
    }))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct SecretList {
    secrets: Vec<SecretOut>,
}

pub(crate) async fn create_secret(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Json(req): Json<CreateSecretRequest>,
) -> Result<Envelope, Refusal> {
    let event = accounts::event_for(&asked_by(actor), "secret-create", &req.name, "ok");
    let result = run_store(state.store, move |s| {
        s.create_secret(
            &req.name,
            req.custody,
            &req.description,
            req.value.as_deref(),
            Some(&event),
        )
    })
    .await;
    result?;
    Ok(Envelope::done())
}

/// Where the secrets encryption key stands, as the Secrets page shows it.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct EncryptionKeyOut {
    /// `absent`, `held`, `missing` or `mismatched` (`store::KeyState`).
    state: String,
    /// The key's id, where there is a key file.
    key_id: Option<String>,
    path: String,
    /// Each value whose newest copy the key cannot open.
    unopenable: Vec<UnopenableOut>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct UnopenableOut {
    /// `secret`, `certificate` or `setting`.
    kind: &'static str,
    /// A secret's or certificate's name, or a setting's key.
    name: String,
    /// What a person calls it: a secret's or certificate's name, or what the setting is.
    label: String,
}

impl EncryptionKeyOut {
    /// `channels` are the alert channels, whose secrets are named for them.
    fn new(standing: store::KeyStanding, channels: &[alerts::Channel]) -> EncryptionKeyOut {
        let (state, key_id) = match standing.key {
            store::KeyState::Absent => ("absent", None),
            store::KeyState::Held { key_id } => ("held", Some(key_id)),
            store::KeyState::Missing => ("missing", None),
            store::KeyState::Mismatched { key_id } => ("mismatched", Some(key_id)),
        };
        EncryptionKeyOut {
            state: state.to_string(),
            key_id,
            path: standing.path.display().to_string(),
            unopenable: standing
                .unopenable
                .into_iter()
                .map(|u| match u {
                    store::Unopenable::Secret(name) => UnopenableOut {
                        kind: "secret",
                        label: name.clone(),
                        name,
                    },
                    store::Unopenable::Certificate(name) => UnopenableOut {
                        kind: "certificate",
                        label: name.clone(),
                        name,
                    },
                    store::Unopenable::Setting(name) => UnopenableOut {
                        kind: "setting",
                        label: warnings::sealed_setting_place(&name, channels).0.into_owned(),
                        name,
                    },
                })
                .collect(),
        }
    }
}

async fn encryption_key(State(state): State<AppState>) -> Result<Envelope<EncryptionKeyOut>, Refusal> {
    let standing = run_store(state.store, |s| {
        Ok(EncryptionKeyOut::new(
            s.key_standing()?,
            &Vec::<alerts::Channel>::read(s)?,
        ))
    });
    Ok(Envelope::ok(standing.await?))
}

pub(crate) async fn regenerate_encryption_key(
    State(state): State<AppState>,
    // Inserted by the operator gate: who regenerated it is what its security event says.
    axum::Extension(actor): axum::Extension<store::Actor>,
) -> Result<Envelope<EncryptionKeyOut>, Refusal> {
    let event = accounts::event_for(&actor, "key-regenerate", "", "ok");
    let regenerated = run_store(state.store, move |s| {
        let channels = Vec::<alerts::Channel>::read(s)?;
        Ok(EncryptionKeyOut::new(s.regenerate_key(&event)?, &channels))
    })
    .await?;
    RENEW_NOW.notify_one();
    Ok(Envelope::ok(regenerated))
}

/// Stores a new value and forgets what retention no longer keeps.
///
/// Adding and forgetting are two store calls rather than one, because what may be forgotten depends on what the
/// fleet is running -- which the store cannot see and this handler can.
pub(crate) async fn store_secret_value(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(name): Path<String>,
    Json(req): Json<SecretValueRequest>,
) -> Result<Envelope, Refusal> {
    not_a_certificate(&state, &name).await?;
    store_value(state, &asked_by(actor), name, req.value, None).await
}

/// Deleting a credential the fleet runs, or would run once released, would strand the groups that use it, with no way
/// back: the value is gone. So the one case that cannot be undone is refused, and everything else deletes. The
/// certificate the leader serves is refused too, whichever route asks: the leader would serve one the list no longer
/// shows. The leader's own entry is refused always: switching back to it must find it.
pub(crate) async fn delete_secret(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(name): Path<String>,
) -> Result<Envelope, Refusal> {
    let event = accounts::event_for(&asked_by(actor), "secret-delete", &name, "ok");
    if name == tls::OWN_ENTRY {
        return Err(Refusal::conflict(format!(
            "this leader renews the certificate {name:?} on its own, so it cannot be deleted"
        )));
    }
    match served_names(&tls::dir_of(&state.data_dir)) {
        Ok(served) if served.contains(&name) => {
            return Err(Refusal::conflict(format!(
                "the leader serves {name:?}; choose another certificate under Admin → System → Leader certificate \
                 first"
            )));
        }
        Ok(_) => {}
        Err(e) => return Err(Refusal::internal(e)),
    }
    let users = users_of(&state, &name).await.map_err(Refusal::internal)?;
    if !users.is_empty() {
        return Err(Refusal::conflict(format!(
            "{name:?} is named by the deployed bundle or by main's head; take the reference out first, or the \
             workers that run it lose a credential they cannot get back"
        )));
    }
    match run_store(state.store, move |s| s.delete_secret(&name, Some(&event))).await? {
        true => Ok(Envelope::done()),
        false => Err(Refusal::not_found("no such secret")),
    }
}

/// Whether a candidate is the stored value -- what tells an admin a credential still needs rotating without showing
/// it to them. Every check of a version the leader holds is logged, whatever the answer. The rate is bounded (see
/// [`VerifyLimiter`]).
pub(crate) async fn verify_secret(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(name): Path<String>,
    Json(req): Json<VerifySecretRequest>,
) -> Result<Envelope<VerifySecretResponse>, Refusal> {
    if !state.verify_limiter.allow(&name, std::time::Instant::now()) {
        tracing::warn!(
            name: "verify_refused", target: "secrets",
            subject = %name,
            "refused a secret verification: too many attempts"
        );
        return Err(Refusal::new(
            StatusCode::TOO_MANY_REQUESTS,
            format!(
                "{name:?} has been asked about {} times in the last {} seconds",
                crate::leader::throttle::PER_SECRET_VERIFY,
                crate::leader::throttle::WINDOW.as_secs()
            ),
        ));
    }
    not_a_certificate(&state, &name).await?;
    let asked = name.clone();
    let version = req.version;
    // Who asked, and what it answered: a run of misses against one secret is someone guessing at it.
    let (actor, target) = (asked_by(actor), format!("{name} version {version}"));
    let matches = run_store(state.store, move |s| {
        let matches = s.verify_secret(&name, version, &req.candidate)?;
        let answered = if matches { "matched" } else { "did-not-match" };
        accounts::record(s, &actor, "secret-verify", &target, answered);
        Ok(matches)
    })
    .await?;
    // Two sites, so an outcome is never folded into its opposite or lost among the other's count.
    if matches {
        tracing::info!(name: "verified", target: "secrets", subject = %asked, version, "a secret verification matched");
    } else {
        tracing::info!(
            name: "verify_failed", target: "secrets",
            subject = %asked,
            version,
            "a secret verification did not match"
        );
    }
    Ok(Envelope::ok(VerifySecretResponse { matches }))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PointSecretRequest {
    /// Which version every reference should name. Any the leader holds -- naming an older one is how a credential
    /// is rolled back, as a reviewed change rather than as a side effect of reverting a commit.
    pub(crate) version: i64,
    /// Where the change is drafted. Created off `main` when it does not exist; `main` itself is refused.
    pub(crate) branch: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PointedSecret {
    pub(crate) commit: Option<String>,
    /// What was rewritten, so the page can say the blast radius without opening the diff.
    pub(crate) files: Vec<String>,
    pub(crate) groups: Vec<String>,
    pub(crate) references: usize,
    /// Whether this call opened the change, or joined one already open on that branch.
    pub(crate) opened_change: bool,
}

/// Drafts the change that points a secret's references at one version.
///
/// Two steps in one call, because they are useless apart: a commit nobody opened a change over is work sitting on
/// a branch, and `git::open_change` refuses a branch that changes nothing. A branch that already carries an open
/// change keeps its own title -- this joins it rather than renaming somebody's work.
pub(crate) async fn point_secret(
    State(state): State<AppState>,
    // Inserted by the operator gate. A person is pointing a bundle at a different credential version, and the
    // branch and the change this opens are theirs.
    axum::Extension(actor): axum::Extension<store::Actor>,
    Path(name): Path<String>,
    Json(req): Json<PointSecretRequest>,
) -> Result<Envelope<PointedSecret>, Refusal> {
    let held = {
        let wanted = name.clone();
        let version = req.version;
        run_store(state.store.clone(), move |s| {
            Ok(s.list_secrets()?
                .into_iter()
                .any(|r| r.name == wanted && r.versions.iter().any(|v| v.version == version)))
        })
        .await
    };
    // Never write a reference to a value the leader cannot produce: that is a bundle the fleet would refuse.
    match held? {
        true => {}
        false => return Err(Refusal::not_found(format!("{name:?} has no version {}", req.version))),
    }

    let data_dir = state.data_dir.clone();
    let (done, opened_change) = blocking(move || {
        let done = point_secret_references(&data_dir, &req.branch, &name, req.version, &actor)?;
        // Nothing moved, so there is no change to open.
        if done.commit.is_none() {
            return Ok((done, false));
        }
        let repo = git::repo_path(&data_dir);
        let already_open = git::read_change(&repo, &req.branch)?.is_some_and(|c| c.state == git::ChangeState::Open);
        if !already_open {
            let title = format!("Point {name} at version {}", req.version);
            let description = format!(
                "{} reference{} across {}.",
                done.references,
                if done.references == 1 { "" } else { "s" },
                done.groups.join(", ")
            );
            git::open_change(&repo, &req.branch, &title, &description, &actor)?;
        }
        Ok::<_, Refusal>((done, !already_open))
    })
    .await?;
    Ok(Envelope::ok(PointedSecret {
        commit: done.commit,
        files: done.files,
        groups: done.groups,
        references: done.references,
        opened_change,
    }))
}

/// Forgets one version on purpose -- what answers a leak, rather than waiting for retention to reach it.
///
/// Refused while the deployed bundle or `main`'s head quotes that version, for the same reason deleting a whole
/// secret is: the workers that run it would be left with a credential they cannot get back.
pub(crate) async fn forget_secret_version(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path((name, version)): Path<(String, i64)>,
) -> Result<Envelope, Refusal> {
    let target = format!("{name} version {version}");
    let event = accounts::event_for(&asked_by(actor), "secret-version-forget", &target, "ok");
    if name == tls::OWN_ENTRY {
        // Its newest is what a switch back serves, and what the socket presents when the chosen entry cannot be.
        let store = state.store.clone();
        match run_store(store, |s| certificate_versions(s).map_err(store::StoreError::failed)).await? {
            newest if newest.get(tls::OWN_ENTRY) == Some(&version) => {
                return Err(Refusal::conflict(format!(
                    "this leader keeps the newest version of its own certificate {name:?}, so v{version} cannot be \
                     forgotten"
                )));
            }
            _ => {}
        }
    }
    match served_entries(&tls::dir_of(&state.data_dir)) {
        Ok(served)
            if served
                .iter()
                .any(|entry| entry.name == name && entry.version == version) =>
        {
            return Err(Refusal::conflict(format!(
                "the leader serves {name:?} v{version}; choose another certificate under Admin → System → Leader \
                 certificate first"
            )));
        }
        Ok(_) => {}
        Err(e) => return Err(Refusal::internal(e)),
    }
    let users = users_of(&state, &name).await.map_err(Refusal::internal)?;
    if users.iter().any(|(_, v)| *v == version) {
        return Err(Refusal::conflict(format!(
            "{name:?} v{version} is named by the deployed bundle or by main's head; point it at another version first"
        )));
    }
    match run_store(state.store, move |s| {
        s.delete_secret_version(&name, version, Some(&event))
    })
    .await?
    {
        true => Ok(Envelope::done()),
        false => Err(Refusal::not_found("no such version")),
    }
}
