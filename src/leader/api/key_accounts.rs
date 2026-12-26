//! What is a key account's own: the accounts scripts call the operator API as, and the keys they call with.
//!
//! A key account holds what an administrator gives it, as a local account does. A key is answered once, when it is
//! made, and kept only as its hash, and may be made to expire. Disabling the account revokes every key it holds
//! (`Store::change_account`), so enabling it again brings none of them back.
//!
//! Reached through `/api/accounts` (`api::accounts`), behind the gate and needing an administrator.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;

use crate::core::time::now_millis;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::{Actor, ApiKeyRecord, NewApiKey, NewKeyAccount};
use crate::leader::{accounts, auth as tokens};

use crate::leader::api::accounts::{AccountDto, current_account, display_name, known_roles, store_call, unprintable};
use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, refusing};

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/accounts/{id}/keys",
            Methods::new()
                .post(
                    "Create a key for a key account",
                    "Save the `key` in the answer, because the leader does not show it again. A \
                     script sends it as `Authorization: Bearer`, followed by the key.\n\n\
                     `expiresInDays` is 1 or more, and 90 if you leave it out. For a key that never \
                     expires, send null. `label` can be up to 128 characters long. An account can \
                     have several keys, so you can give a script a new key before you revoke the \
                     old one.\n\n\
                     The status of the answer is 201.",
                    refusing! { create_key,
                        404 => "There is no key account with this ID. Look it up in `GET /api/accounts`.",
                        409 => "The account is disabled. Enable it with `PATCH /api/accounts/{id}` first.",
                    },
                )
                .succeeds(201),
        )
        .route(
            "/api/accounts/{id}/keys/{key}",
            Methods::new().delete(
                "Revoke a key",
                "You cannot undo this. The leader refuses the key from the next request on. In \
                     the path, use the key's `id` from `GET /api/accounts`, not the key itself.",
                refusing! { revoke_key,
                    404 => "The account has no such key, or the key is already revoked. Look it up in `GET \
                        /api/accounts`.",
                },
            ),
        )
}

/// The longest key label, in characters: room for what the key is for, and no more.
const MAX_LABEL_CHARS: usize = 128;

/// A day, in the milliseconds a key's expiry is kept in.
const DAY_MILLIS: i64 = 86_400_000;

/// How long a key lasts when whoever makes it does not say. The GUI's form starts at the same.
const DEFAULT_DAYS: u32 = 90;

/// A key not revoked, as the roster shows it, expired or not.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KeyDto {
    pub id: String,
    pub label: String,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub last_used_at: Option<i64>,
}

/// A key just made: the one answer that carries it.
#[derive(Clone, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreatedKeyDto {
    pub id: String,
    pub label: String,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub key: String,
}

impl From<ApiKeyRecord> for KeyDto {
    fn from(key: ApiKeyRecord) -> KeyDto {
        KeyDto {
            id: key.id,
            label: key.label,
            created_at: key.created_at,
            expires_at: key.expires_at,
            last_used_at: key.last_used_at,
        }
    }
}

/// An enabled key account with no key yet, as the roster shows it.
pub async fn create_key_account(
    auth: &Auth,
    actor: &Actor,
    display_name: &str,
    roles: Vec<String>,
) -> Result<AccountDto, Refusal> {
    let name = self::display_name(display_name).map_err(Refusal::invalid)?;
    let roles = known_roles(auth, roles).await?;
    let id = accounts::generate_user_id();
    let event = accounts::event_for(actor, "account-create", &id, "ok");
    let store = auth.store.clone();
    let created = id.clone();
    store_call(move || {
        store.create_key_account(
            NewKeyAccount {
                id: &created,
                display_name: &name,
            },
            &roles,
            &event,
        )
    })
    .await?;
    current_account(auth, &id).await
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateKeyRequest {
    #[serde(default)]
    pub label: String,
    /// Days from now until the key stops letting anyone in: [`DEFAULT_DAYS`] when absent, and null for a key that
    /// never expires.
    #[serde(default = "default_days")]
    pub expires_in_days: Option<u32>,
}

fn default_days() -> Option<u32> {
    Some(DEFAULT_DAYS)
}

/// `POST /api/accounts/{id}/keys`: a new key for an enabled key account, answered this once.
async fn create_key(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
    Json(request): Json<CreateKeyRequest>,
) -> Result<Envelope<CreatedKeyDto>, Refusal> {
    let label = label(&request.label).map_err(Refusal::invalid)?;
    if request.expires_in_days == Some(0) {
        return Err(Refusal::invalid("a key expires in one day or more, or never"));
    }
    // A fixed start, so that a person or a secret scanner can recognize a leaked key.
    let key = format!("smeltr_{}", tokens::generate_secret());
    let key_id = format!("key_{}", &tokens::generate_secret()[..24]);
    let created_at = now_millis();
    let expires_at = request
        .expires_in_days
        .map(|days| created_at + i64::from(days) * DAY_MILLIS);
    let event = accounts::event_for(&actor, "key-create", &key_id, "ok");
    let store = auth.store.clone();
    let token_hash = tokens::hash_secret(&key);
    let created = CreatedKeyDto {
        id: key_id,
        label,
        created_at,
        expires_at,
        key,
    };
    let (target, written) = (id.clone(), created.clone());
    let outcome = store_call(move || {
        store.create_api_key(
            &target,
            NewApiKey {
                id: &written.id,
                label: &written.label,
                token_hash: &token_hash,
                created_at,
                expires_at,
            },
            &event,
        )
    })
    .await?;
    if outcome.is_err() {
        accounts::record_async(auth.store.clone(), &actor, "key-create", &id, "refused").await;
    }
    outcome?;
    Ok(Envelope::with(created, StatusCode::CREATED, vec![]))
}

/// `DELETE /api/accounts/{id}/keys/{key}`: the key stops letting anyone in from the next request.
async fn revoke_key(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path((id, key_id)): Path<(String, String)>,
) -> Result<Envelope, Refusal> {
    let event = accounts::event_for(&actor, "key-revoke", &key_id, "ok");
    let store = auth.store.clone();
    let revoked = key_id.clone();
    if store_call(move || store.revoke_api_key(&id, &revoked, now_millis(), &event)).await? {
        return Ok(Envelope::done());
    }
    accounts::record_async(auth.store.clone(), &actor, "key-revoke", &key_id, "refused").await;
    Err(Refusal::not_found("that account holds no such key"))
}

/// A key's label, checked. `Err` carries the sentence to answer with.
fn label(raw: &str) -> Result<String, String> {
    let label = raw.trim();
    if label.chars().count() > MAX_LABEL_CHARS {
        return Err(format!("a key's label is at most {MAX_LABEL_CHARS} characters"));
    }
    if label.chars().any(unprintable) {
        return Err("a key's label holds no control or invisible characters".to_string());
    }
    Ok(label.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_label_holds_only_what_shows() {
        assert_eq!(label("  nightly  ").unwrap(), "nightly");
        for bad in ["a\nb", "a\u{202E}b", "a\u{200B}b"] {
            assert!(label(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_key_label_names_only_itself() {
        assert!(serde_json::from_str::<CreateKeyRequest>(r#"{"label":"nightly"}"#).is_ok());
        assert!(serde_json::from_str::<CreateKeyRequest>(r#"{"name":"nightly"}"#).is_err());
    }
}
