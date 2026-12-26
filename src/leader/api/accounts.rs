//! Managing accounts: the roster, creating one, disabling one, and putting somebody back in when they are locked
//! out.
//!
//! Behind the gate, so every handler has an [`Actor`] the server built. Who is acting is taken from that and
//! never from the body: a caller naming themselves in JSON is naming nothing.
//!
//! An account signs in with a password, through an OpenID provider, or with a key (`api::key_accounts`). A local
//! account holds the roles it is given here. An OIDC account holds the roles its provider's groups give it
//! (`api::roles`), which the roster reports beside it. A key account holds the roles it is given here, or
//! everything when it is made an administrator.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;

use crate::config_file::NoUnknownKeys;
use crate::leader::access::{Access, Role, given_by};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::{
    AccountChange, AccountError, Actor, AuthSource, NewLocalUser, Store, StoreError, StoredSettings, UserRecord,
};
use crate::leader::{accounts, blocking, sessions};

use crate::leader::api;
use crate::leader::api::gate::{AccessDto, Auth, store_unavailable_because};
use crate::leader::api::key_accounts::KeyDto;
use crate::leader::api::route_list::{Methods, Routes, refusing};

const NO_ACCOUNT: &str = "There is no account with this ID. Look it up in `GET /api/accounts`.";

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/accounts",
            Methods::new()
                .get(
                    "List the accounts",
                    "The answer has every account, disabled ones too. For a key account, `keys` \
                     lists the keys that are not revoked, including expired ones. A key itself is \
                     never in the answer. `access` is what the account's roles let it do.",
                    list_accounts,
                )
                .post(
                    "Create an account",
                    "For a script, create an account with `authSource` set to `key`, then create a \
                     key for it with `POST /api/accounts/{id}/keys`. For a person who signs in with \
                     a password, set `authSource` to `local`. The answer then has a \
                     `temporaryPassword`. Save it, because the leader does not show it again. The \
                     person chooses a new password at the first sign-in.\n\n\
                     The account can do only what its `roles` allow. Send names from `GET \
                     /api/roles`. Give a person at least one role, because a person with no role \
                     cannot sign in. An account for a person who signs in through your OpenID \
                     provider is created at the first sign-in, so you cannot create one here.\n\n\
                     The status of the answer is 201.",
                    refusing! { create_account,
                        409 => "Another account already has this username, perhaps a disabled one. Choose another.",
                    },
                )
                .succeeds(201),
        )
        .route(
            "/api/accounts/{id}",
            Methods::new()
                .patch(
                    "Change an account's name, roles or enabled state",
                    "Send only the fields to change, and at least one. If one change is refused, \
                     none is saved. `roles` replaces the whole list.\n\n\
                     If you set `enabled` to false, the account's sessions end and all its keys are \
                     revoked. If you enable it again, a key account needs new keys.",
                    refusing! { patch_account,
                        404 => NO_ACCOUNT,
                        409 => "This change would leave no enabled administrator who signs in with a password. First \
                            give the role `administrator` to another enabled account with `authSource` set to \
                            `local`.",
                        409 => "You sent `roles`, but the groups at the OpenID provider decide this account's roles. \
                            Leave `roles` out, and change its groups there.",
                    },
                )
                .delete(
                    "Delete a disabled account",
                    "You cannot undo this. The account's keys and AI agent conversations are \
                     deleted too.\n\n\
                     Disable the account first with `PATCH /api/accounts/{id}`.",
                    refusing! { delete_account,
                        404 => NO_ACCOUNT,
                        409 => "The account is enabled. Disable it with `PATCH /api/accounts/{id}` first.",
                        409 => "The account with the username `admin` can never be deleted.",
                    },
                ),
        )
        .route(
            "/api/accounts/{id}/reset-password",
            Methods::new().post(
                "Give an account a new temporary password",
                "The old password stops working and the account's sessions end. Save the \
                     `temporaryPassword` in the answer, because the leader does not show it again. \
                     The person chooses a new password at the next sign-in.",
                refusing! { reset_password,
                    404 => NO_ACCOUNT,
                    409 => "The account has no password, because its `authSource` is not `local`. For a key account, \
                        create a new key with `POST /api/accounts/{id}/keys`.",
                },
            ),
        )
        .route(
            "/api/accounts/{id}/revoke-sessions",
            Methods::new().post(
                "End an account's sessions",
                "The person must sign in again. `ended` in the answer is the number of sessions \
                     that ended.\n\n\
                     An account with `authSource` set to `key` has no sessions. To stop one of its \
                     keys, send `DELETE /api/accounts/{id}/keys/{key}`.",
                refusing!(revoke_sessions, 404 => NO_ACCOUNT),
            ),
        )
        .route(
            "/api/settings/sessions",
            Methods::new()
                .get(
                    "Read how long a session lasts",
                    "A session ends after `idleSeconds` without activity, and after \
                     `absoluteSeconds` in any case. `minSeconds` and `maxSeconds` are the limits \
                     for both.",
                    get_session_settings,
                )
                .put(
                    "Set how long a session lasts",
                    "A session ends after `idleSeconds` without activity, and after \
                     `absoluteSeconds` in any case. Set both between the `minSeconds` and \
                     `maxSeconds` of `GET /api/settings/sessions`. `idleSeconds` cannot be longer \
                     than `absoluteSeconds`. The new times also apply to sessions that are already \
                     open. These times do not apply to an account's key.",
                    put_session_settings,
                ),
        )
}

/// An account as the roster shows it. No verifier, no password state beyond whether one must be changed, and
/// never a key or its hash.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AccountDto {
    pub id: String,
    pub username: Option<String>,
    pub display_name: String,
    pub enabled: bool,
    pub auth_source: String,
    /// What the provider last called an OIDC account, since its display name may not tell two people apart.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_login: Option<String>,
    /// The roles this account holds: an OIDC account's are those its provider groups give, as of its last sign-in;
    /// a local or key account's are those an administrator gave it.
    pub roles: Vec<String>,
    /// Every group the provider named at this account's last sign-in or refresh, a role's or not, exactly as it
    /// named them: what a role's groups must name to reach this person. Empty for any other account.
    pub groups: Vec<String>,
    pub access: AccessDto,
    /// A key account's keys in force. Absent for any other account.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<KeyDto>>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl AccountDto {
    /// `user` as the roster shows it, given every role there is.
    pub fn of(store: &Store, user: UserRecord, roles: &[Role]) -> Result<AccountDto, StoreError> {
        let username = store.username_of(&user.id)?;
        let identity = match user.auth_source {
            AuthSource::Oidc => store.oidc_identity_of(&user.id)?,
            AuthSource::Local | AuthSource::Key => None,
        };
        let groups = identity.as_ref().map(|i| i.groups.clone()).unwrap_or_default();
        let held = match user.auth_source {
            AuthSource::Oidc => given_by(roles, &groups),
            AuthSource::Local | AuthSource::Key => store.given_roles(&user.id)?,
        };
        let keys = match user.auth_source {
            AuthSource::Key => Some(store.api_keys_of(&user.id)?.into_iter().map(KeyDto::from).collect()),
            AuthSource::Local | AuthSource::Oidc => None,
        };
        let access = Access::of(&held, roles);
        Ok(AccountDto {
            id: user.id,
            username,
            display_name: user.display_name,
            enabled: user.enabled,
            auth_source: user.auth_source.as_str().to_string(),
            provider_login: identity.and_then(|identity| identity.login),
            roles: held,
            groups,
            access: AccessDto::from(&access),
            keys,
            created_at: user.created_at,
            updated_at: user.updated_at,
        })
    }
}

/// What the provider last called `user`, if an OpenID provider signs it in.
pub fn provider_login_of(store: &Store, user: &UserRecord) -> Result<Option<String>, StoreError> {
    if user.auth_source != AuthSource::Oidc {
        return Ok(None);
    }
    Ok(store.oidc_identity_of(&user.id)?.and_then(|identity| identity.login))
}

/// A refused account operation, answered with the status that describes it.
impl From<AccountError> for Refusal {
    fn from(e: AccountError) -> Self {
        let status = match e {
            AccountError::NoSuchUser => StatusCode::NOT_FOUND,
            AccountError::UsernameTaken
            | AccountError::LastAdministrator
            | AccountError::HeldByProvider
            | AccountError::Disabled
            | AccountError::WrongAuthSource
            | AccountError::Superseded
            | AccountError::Enabled
            | AccountError::Recovery => StatusCode::CONFLICT,
        };
        Refusal::new(status, e.to_string())
    }
}

pub(crate) fn unavailable(e: StoreError) -> Refusal {
    store_unavailable_because("an account operation could not be completed", &e)
}

/// A store call on the pool, however it fails answered as unavailable.
pub async fn store_call<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, Refusal> {
    blocking(f).await.map_err(unavailable)
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Roster {
    accounts: Vec<AccountDto>,
}

/// `GET /api/accounts`: every account, however it signs in, oldest first.
async fn list_accounts(State(auth): State<Auth>) -> Result<Envelope<Roster>, Refusal> {
    let store = auth.store.clone();
    let accounts = store_call(move || {
        let roles = store.list_roles()?;
        store
            .list_users()?
            .into_iter()
            .map(|user| AccountDto::of(store.as_ref(), user, &roles))
            .collect()
    })
    .await?;
    Ok(Envelope::ok(Roster { accounts }))
}

/// A new account, by how it signs in. An OIDC account is made at its first sign-in, never here.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "authSource", rename_all = "lowercase", deny_unknown_fields)]
pub enum CreateRequest {
    #[serde(rename_all = "camelCase")]
    Local {
        username: String,
        display_name: String,
        #[serde(default)]
        roles: Vec<String>,
    },
    #[serde(rename_all = "camelCase")]
    Key {
        display_name: String,
        #[serde(default)]
        roles: Vec<String>,
    },
}

/// A created account: a local one's temporary password, or a key account as the roster shows it.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
struct Created {
    #[serde(flatten)]
    local: Option<TemporaryPasswordDto>,
    #[serde(flatten)]
    key: Option<AccountDto>,
}

/// `POST /api/accounts`: a local account, answered with its temporary password, or an enabled key account holding
/// no key yet, answered as the roster shows it. Each holds the roles it is given.
async fn create_account(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Json(request): Json<CreateRequest>,
) -> Result<Envelope<Created>, Refusal> {
    let mut created = Created::default();
    match request {
        CreateRequest::Local {
            username,
            display_name,
            roles,
        } => created.local = Some(create_user(&auth, &actor, &username, &display_name, roles).await?),
        CreateRequest::Key { display_name, roles } => {
            created.key = Some(api::key_accounts::create_key_account(&auth, &actor, &display_name, roles).await?);
        }
    }
    Ok(Envelope::with(created, StatusCode::CREATED, vec![]))
}

/// What a created or reset account is handed over as: a password to pass on once, and never again.
#[derive(Clone, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TemporaryPasswordDto {
    pub user_id: String,
    pub username: String,
    pub temporary_password: String,
}

/// A local account with a temporary password.
async fn create_user(
    auth: &Auth,
    actor: &Actor,
    username: &str,
    display_name: &str,
    roles: Vec<String>,
) -> Result<TemporaryPasswordDto, Refusal> {
    let username = accounts::canonical_username(username).ok_or_else(|| {
        Refusal::invalid("a username starts with a letter and holds letters, digits, dots, dashes and underscores")
    })?;
    let display_name = self::display_name(display_name).map_err(Refusal::invalid)?;
    let roles = known_roles(auth, roles).await?;

    let id = accounts::generate_user_id();
    // Written with the account, in one transaction: an administrator who exists with no record of who created
    // them is the one case an audit is for.
    let event = accounts::event_for(actor, "account-create", &id, "ok");
    let created = TemporaryPasswordDto {
        user_id: id,
        username,
        temporary_password: accounts::generate_password(),
    };
    // The permit bounds how many hashes run at once, here as on every sign-in: a script creating many accounts
    // would otherwise fill the blocking pool with jobs each holding Argon2's memory.
    let _permit = auth.hashes.acquire().await.map_err(|_| shutting_down())?;
    let store = auth.store.clone();
    let user = created.clone();
    let outcome = store_call(move || {
        let hash = accounts::hash_password(&user.temporary_password)?;
        store.create_local_user(
            NewLocalUser {
                id: &user.user_id,
                username: &user.username,
                display_name: &display_name,
                password_hash: &hash,
                must_change: true,
            },
            &roles,
            &event,
        )
    })
    .await?;
    if outcome.is_err() {
        accounts::record_async(
            auth.store.clone(),
            actor,
            "account-create",
            &created.username,
            "refused",
        )
        .await;
    }
    outcome?;
    Ok(created)
}

pub(crate) fn shutting_down() -> Refusal {
    Refusal::unavailable("the leader is shutting down")
}

/// `roles`, each named once, if every one is a role that exists.
pub async fn known_roles(auth: &Auth, mut roles: Vec<String>) -> Result<Vec<String>, Refusal> {
    roles.sort();
    roles.dedup();
    let store = auth.store.clone();
    let existing = store_call(move || store.list_roles()).await?;
    let unknown = roles
        .iter()
        .find(|name| !existing.iter().any(|role| &role.name == *name));
    match unknown {
        Some(unknown) => Err(Refusal::invalid(format!("there is no role named {unknown:?}"))),
        None => Ok(roles),
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PatchRequest {
    pub display_name: Option<String>,
    pub enabled: Option<bool>,
    pub roles: Option<Vec<String>>,
}

/// `PATCH /api/accounts/{id}`: change any of an account's display name, roles and enabled state, all of them or, when
/// one is refused, none.
///
/// Roles are given to a local or key account. An OIDC account's roles are its provider's groups'.
async fn patch_account(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
    Json(request): Json<PatchRequest>,
) -> Result<Envelope<AccountDto>, Refusal> {
    let mut changes = Vec::new();
    if let Some(name) = &request.display_name {
        let name = display_name(name).map_err(Refusal::invalid)?;
        changes.push(AccountChange::DisplayName(name));
    }
    if let Some(roles) = request.roles {
        changes.push(AccountChange::Roles(known_roles(&auth, roles).await?));
    }
    changes.extend(request.enabled.map(AccountChange::Enabled));
    if changes.is_empty() {
        return Err(Refusal::invalid("give at least one of displayName, enabled or roles"));
    }

    let changes: Vec<_> = changes
        .into_iter()
        .map(|change| {
            let event = accounts::event_for(&actor, change.action(), &id, "ok");
            (change, event)
        })
        .collect();
    let store = auth.store.clone();
    let target = id.clone();
    store_call(move || {
        let outcome = store.change_account(&target, &changes)?;
        if outcome.is_err() {
            for (change, _) in &changes {
                accounts::record(&store, &actor, change.action(), &target, "refused");
            }
        }
        Ok(outcome)
    })
    .await??;
    // Disabling moved the generation, so no session issued before it is admitted again -- not even after the
    // account is re-enabled. This frees what the process is still holding for them.
    if request.enabled == Some(false) {
        auth.sessions.remove_all_for(&id);
    }

    Ok(Envelope::ok(current_account(&auth, &id).await?))
}

/// The account as it stands, for a caller that just changed it. With its username, since a client replacing its
/// roster entry with this would otherwise lose the login name.
pub async fn current_account(auth: &Auth, id: &str) -> Result<AccountDto, Refusal> {
    let store = auth.store.clone();
    let target = id.to_string();
    let account = store_call(move || {
        let roles = store.list_roles()?;
        let user = store.get_user(&target)?;
        user.map(|user| AccountDto::of(store.as_ref(), user, &roles))
            .transpose()
    })
    .await?;
    Ok(account.ok_or(AccountError::NoSuchUser)?)
}

/// `POST /api/accounts/{id}/reset-password`: give an account a temporary password and end every session it holds.
async fn reset_password(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Envelope<TemporaryPasswordDto>, Refusal> {
    let password = accounts::generate_password();
    let store = auth.store.clone();
    let target = id.clone();
    let chosen = password.clone();
    let event = accounts::event_for(&actor, "password-reset", &id, "ok");
    let _permit = auth.hashes.acquire().await.map_err(|_| shutting_down())?;
    store_call(move || {
        let hash = accounts::hash_password(&chosen)?;
        store.set_local_password(&target, &hash, true, None, Some(&event))
    })
    .await??;
    auth.sessions.remove_all_for(&id);

    let store = auth.store.clone();
    let target = id.clone();
    let username = store_call(move || store.username_of(&target)).await?;
    Ok(Envelope::ok(TemporaryPasswordDto {
        user_id: id,
        username: username.unwrap_or_default(),
        temporary_password: password,
    }))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct EndedSessions {
    ended: usize,
}

/// `POST /api/accounts/{id}/revoke-sessions`: end every session an account holds, without touching its password.
async fn revoke_sessions(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Envelope<EndedSessions>, Refusal> {
    let event = accounts::event_for(&actor, "revoke-sessions", &id, "ok");
    let store = auth.store.clone();
    let target = id.clone();
    store_call(move || store.revoke_sessions(&target, &event)).await??;
    let ended = auth.sessions.remove_all_for(&id);
    Ok(Envelope::ok(EndedSessions { ended }))
}

/// `DELETE /api/accounts/{id}`: delete a disabled account for good (`Store::delete_user`).
async fn delete_account(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Envelope, Refusal> {
    let event = accounts::event_for(&actor, "account-delete", &id, "ok");
    let store = auth.store.clone();
    let target = id.clone();
    store_call(move || store.delete_user(&target, &event)).await??;
    // A disabled account holds no session; this is for one issued in the instant before it was disabled.
    auth.sessions.remove_all_for(&id);
    Ok(Envelope::done())
}

/// A display name, checked. `Err` carries the sentence to answer with.
///
/// Unicode is fine -- it is what a person is called. What delimits a git author line is not: a name reaches
/// history through one, and a name git cannot hold is a name history would report as something else.
pub fn display_name(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 128 {
        return Err("a display name is between 1 and 128 characters");
    }
    if trimmed.chars().any(unprintable) {
        return Err("a display name holds no control or invisible characters");
    }
    if trimmed.contains(['<', '>']) {
        return Err("a display name holds no angle brackets");
    }
    Ok(trimmed.to_string())
}

/// A character that shows nothing of its own: a control, or one that only steers how the text around it is laid
/// out. A right-to-left override in a name would make the roster show something other than it holds.
pub(crate) fn unprintable(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{061C}' | '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2060}'..='\u{2069}' | '\u{FEFF}')
}

#[cfg(test)]
pub(crate) mod fuzz;

// -- system settings --------------------------------------------------------

/// The Sessions tab of Admin -> System. Seconds on the wire, because a unit in the value is a second thing to
/// parse; the form converts to the minutes and hours a person thinks in.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct SessionSettingsDto {
    #[serde(flatten)]
    lifetimes: sessions::Lifetimes,
    /// What the form may offer, so the bounds live in one place rather than being restated in the GUI and drifting.
    min_seconds: u64,
    max_seconds: u64,
}

impl From<sessions::Lifetimes> for SessionSettingsDto {
    fn from(l: sessions::Lifetimes) -> SessionSettingsDto {
        SessionSettingsDto {
            lifetimes: l,
            min_seconds: sessions::MIN_LIFETIME.as_secs(),
            max_seconds: sessions::MAX_LIFETIME.as_secs(),
        }
    }
}

/// `GET /api/settings/sessions`: the deadlines in force.
async fn get_session_settings(State(auth): State<Auth>) -> Envelope<SessionSettingsDto> {
    Envelope::ok(auth.sessions.lifetimes().into())
}

/// The lifetimes as a request sends them, where an unknown field is refused.
#[derive(serde::Deserialize, schemars::JsonSchema)]
struct PutSessionSettings {
    #[serde(flatten)]
    lifetimes: sessions::Lifetimes,
    #[serde(flatten)]
    _unknown: NoUnknownKeys,
}

/// `PUT /api/settings/sessions`.
async fn put_session_settings(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Json(PutSessionSettings { lifetimes, .. }): Json<PutSessionSettings>,
) -> Result<Envelope<SessionSettingsDto>, Refusal> {
    let lifetimes = sessions::Lifetimes::new(lifetimes.idle, lifetimes.absolute).map_err(Refusal::invalid)?;

    // One writer at a time, across the durable write and the in-memory install together. SQLite serializes the
    // two commits on its own, but the tasks awaiting them can resume in the other order -- so the leader would
    // enforce one pair while the store, and the next restart, held the other.
    let _ordered = auth.settings_writes.lock().await;

    // Durable first, with its security event logged once the write commits: a leader that enforced a deadline it
    // would forget on restart is the outcome worth avoiding, and a change to how long a session lives must not land
    // without a line saying who made it.
    let event = accounts::event_for(
        &actor,
        "session-timeouts",
        "leader",
        &format!(
            "idle={}s absolute={}s",
            lifetimes.idle.as_secs(),
            lifetimes.absolute.as_secs()
        ),
    );
    let store = auth.store.clone();
    blocking(move || store.put_settings(&[lifetimes.entry()], Some(&event)))
        .await
        .map_err(|e| Refusal::unavailable(e.to_string()))?;
    auth.sessions.set_lifetimes(lifetimes);
    Ok(Envelope::ok(lifetimes.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How long a test waits for what it expects to happen.
    const DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

    fn audit_store(label: &str) -> std::sync::Arc<crate::leader::store::Store> {
        let key = std::env::temp_dir().join(format!("smeltr-audited-{label}-{}.key", std::process::id()));
        std::sync::Arc::new(crate::leader::store::Store::open(std::path::Path::new(":memory:"), &key).unwrap())
    }

    /// Waits until `tap` has heard the security event `action` on `subject`, and returns every event it has heard by
    /// then.
    async fn heard_until(tap: &crate::logs::Tap, action: &str, subject: &str) -> Vec<(String, String, String)> {
        let deadline = std::time::Instant::now() + DEADLINE;
        let mut heard = Vec::new();
        while !heard.iter().any(|(_, a, s)| a == action && s == subject) {
            assert!(
                std::time::Instant::now() < deadline,
                "no {action} on {subject}: {heard:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            heard.extend(crate::leader::api::accounts::fuzz::recorded(tap));
        }
        heard
    }

    /// A change's security event is still said when its request is dropped while the change runs on the blocking pool.
    #[tokio::test]
    async fn a_blocking_change_whose_request_was_dropped_is_still_audited() {
        crate::logs::start();
        let tap = crate::logs::tap();
        let store = audit_store("blocking");
        let (started, running) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let request = tokio::spawn(async move {
            let change = blocking(move || {
                started.send(()).unwrap();
                released.recv().unwrap();
                Ok::<_, StoreError>(())
            });
            let event = accounts::event_for(&Actor::system(), "branch-delete", "dropped", "ok");
            accounts::audited(store, change, move |_| Some(event)).await
        });
        let started = tokio::task::spawn_blocking(move || running.recv_timeout(DEADLINE));
        started.await.unwrap().unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        heard_until(&tap, "branch-delete", "dropped").await;
    }

    /// A change's security event is still said when its request is dropped while the change awaits something.
    #[tokio::test]
    async fn an_async_change_whose_request_was_dropped_is_still_audited() {
        crate::logs::start();
        let tap = crate::logs::tap();
        let store = audit_store("async");
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let request = tokio::spawn(async move {
            let change = async move {
                started.send(()).unwrap();
                released.await.unwrap();
                Ok::<_, StoreError>(())
            };
            let event = accounts::event_for(&Actor::system(), "git-sync", "dropped", "ok");
            accounts::audited(store, change, move |_| Some(event)).await
        });
        tokio::time::timeout(DEADLINE, running).await.unwrap().unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        heard_until(&tap, "git-sync", "dropped").await;
    }

    /// A change that fails says nothing, and neither does one whose result calls for no event.
    #[tokio::test]
    async fn a_failed_change_or_one_that_calls_for_no_event_says_nothing() {
        crate::logs::start();
        let tap = crate::logs::tap();
        let store = audit_store("nothing");
        let event = |subject: &str| accounts::event_for(&Actor::system(), "branch-overwrite", subject, "ok");
        let (failed, refused) = (event("failed"), event("refused"));
        let failing = async { Err::<(), String>("the change failed".into()) };
        assert!(
            accounts::audited(store.clone(), failing, move |_| Some(failed))
                .await
                .is_err()
        );
        let refusing = async { Ok::<_, StoreError>(true) };
        let asked = accounts::audited(store.clone(), refusing, move |refused_by_host| {
            (!refused_by_host).then_some(refused)
        });
        assert!(asked.await.unwrap());
        let done = async { Ok::<_, StoreError>(()) };
        let marker = event("marker");
        accounts::audited(store, done, move |_| Some(marker)).await.unwrap();

        let heard = heard_until(&tap, "branch-overwrite", "marker").await;
        assert!(
            heard
                .iter()
                .all(|(_, _, subject)| subject != "failed" && subject != "refused"),
            "{heard:?}"
        );
    }

    #[test]
    fn a_display_name_takes_any_script() {
        assert_eq!(display_name("  Élodie Bernard  ").unwrap(), "Élodie Bernard");
        assert_eq!(display_name("大野 智").unwrap(), "大野 智");
    }

    /// A newline in a display name would end the author line of a commit and start whatever came next.
    #[test]
    fn a_display_name_holds_no_control_or_invisible_characters() {
        for bad in ["a\nb", "a\rb", "a\tb", "a\u{0}b", "a\u{202E}b", "a\u{200B}b"] {
            assert!(display_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_display_name_is_bounded() {
        assert!(display_name("").is_err());
        assert!(display_name("   ").is_err());
        assert!(display_name(&"a".repeat(128)).is_ok());
        assert!(display_name(&"a".repeat(129)).is_err());
    }

    /// The roster names the roles an OIDC account holds -- the ones its provider groups give -- and what they give
    /// it.
    #[test]
    fn an_oidc_account_is_listed_with_its_roles_and_access() {
        use crate::leader::access::Level;
        use crate::leader::store::OidcSignIn;
        let key = std::env::temp_dir().join(format!("smeltr-users-api-roles-{}.key", std::process::id()));
        let store = crate::leader::store::Store::open(std::path::Path::new(":memory:"), &key).unwrap();
        let groups = vec!["smeltr-payments".to_string(), "everyone".to_string()];
        let created = accounts::event_for(&Actor::system(), "account-create", "u_oidc", "ok");
        let user = store
            .oidc_sign_in(
                OidcSignIn {
                    issuer: "https://idp.example.com",
                    subject: "vera",
                    display_name: "Vera",
                    groups: &groups,
                    login: Some("vera@example.com"),
                    new_id: "u_oidc",
                    at: 0,
                },
                &created,
            )
            .unwrap();
        let roles = [
            Role {
                name: "payments".into(),
                groups: vec!["smeltr-payments".into()],
                areas: [("payments".to_string(), Level::Editor)].into(),
            },
            Role {
                name: "administrator".into(),
                groups: vec!["smeltr-admins".into()],
                areas: Default::default(),
            },
        ];
        let dto = AccountDto::of(&store, user, &roles).unwrap();
        assert_eq!(dto.roles, vec!["payments".to_string()]);
        assert!(!dto.access.administrator);
        assert_eq!(dto.access.areas.get("payments"), Some(&Level::Editor));
        assert_eq!(dto.provider_login.as_deref(), Some("vera@example.com"));
    }

    #[test]
    fn a_new_account_names_how_it_signs_in() {
        let local: CreateRequest =
            serde_json::from_str(r#"{"authSource":"local","username":"ada","displayName":"Ada"}"#).unwrap();
        assert!(matches!(local, CreateRequest::Local { .. }));
        let key: CreateRequest = serde_json::from_str(r#"{"authSource":"key","displayName":"exporter"}"#).unwrap();
        assert!(matches!(key, CreateRequest::Key { .. }));
        assert!(serde_json::from_str::<CreateRequest>(r#"{"authSource":"oidc","displayName":"Vera"}"#).is_err());
        assert!(serde_json::from_str::<CreateRequest>(r#"{"username":"ada","displayName":"Ada"}"#).is_err());
        // A field that the kind of account does not take.
        assert!(
            serde_json::from_str::<CreateRequest>(r#"{"authSource":"key","displayName":"R","username":"r"}"#).is_err()
        );
    }

    #[test]
    fn a_change_names_what_it_changes() {
        assert!(serde_json::from_str::<PatchRequest>(r#"{"enabled":false}"#).is_ok());
        assert!(serde_json::from_str::<PatchRequest>(r#"{"administrator":true}"#).is_err());
    }

    /// A duplicate username and a last-administrator refusal are both conflicts; a missing account is not.
    #[test]
    fn an_account_refusal_carries_the_status_that_describes_it() {
        assert_eq!(Refusal::from(AccountError::UsernameTaken).status, StatusCode::CONFLICT);
        assert_eq!(
            Refusal::from(AccountError::LastAdministrator).status,
            StatusCode::CONFLICT
        );
        assert_eq!(Refusal::from(AccountError::NoSuchUser).status, StatusCode::NOT_FOUND);
        assert_eq!(
            Refusal::from(AccountError::WrongAuthSource).status,
            StatusCode::CONFLICT
        );
    }
}
