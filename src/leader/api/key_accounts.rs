//! What is a key account's own: the accounts scripts call the operator API as, and the keys they call with.
//!
//! A key account holds what an administrator gives it, as a local account does. A key is answered once, when it is
//! made, and kept only as its hash, and may be made to expire. Disabling the account revokes every key it holds
//! (`Store::set_user_enabled`), so enabling it again brings none of them back.
//!
//! A key may instead trust an identity at an OpenID provider: the leader makes no secret, and a script calls with the
//! tokens its provider gives it (`api::oidc::proven`). It is listed, used, expired and revoked as any key is.
//!
//! Reached through `/api/accounts` (`api::accounts`), behind the gate and needing an administrator.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use crate::core::time::now_millis;
use crate::leader::envelope::Envelope;
use crate::leader::oidc::{MAX_SUBJECT, check_issuer};
use crate::leader::store::{Actor, ApiKeyRecord, NewApiKey, NewKeyAccount, TrustedIdentity, trusted_as};
use crate::leader::{accounts, auth as tokens};

use crate::leader::api::accounts::{
    account_error, current_account, display_name, known_roles, store_call, unprintable,
};
use crate::leader::api::gate::{Auth, refuse};
use crate::leader::api::oidc::read_provider;

/// The longest key label, in characters: room for what the key is for, and no more.
const MAX_LABEL_CHARS: usize = 128;

/// A day, in the milliseconds a key's expiry is kept in.
const DAY_MILLIS: i64 = 86_400_000;

/// A key not revoked, as the roster shows it, expired or not.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyDto {
    pub id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<TrustedIdentity>,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub last_used_at: Option<i64>,
}

/// A key just made: the one answer that carries it. One that trusts an identity has none to carry.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedKeyDto {
    pub id: String,
    pub label: String,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

impl From<ApiKeyRecord> for KeyDto {
    fn from(key: ApiKeyRecord) -> KeyDto {
        KeyDto {
            id: key.id,
            label: key.label,
            identity: key.identity,
            created_at: key.created_at,
            expires_at: key.expires_at,
            last_used_at: key.last_used_at,
        }
    }
}

/// An enabled key account holding no key yet, answered as the roster shows it.
pub async fn create_key_account(auth: &Auth, actor: &Actor, display_name: &str, roles: Vec<String>) -> Response {
    let name = match self::display_name(display_name) {
        Ok(name) => name,
        Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, why),
    };
    let roles = match known_roles(auth, roles).await {
        Ok(roles) => roles,
        Err(response) => return *response,
    };
    let id = accounts::generate_user_id();
    let event = accounts::event_for(actor, "account-create", &id, "ok");
    let store = auth.store.clone();
    let created = id.clone();
    let outcome = store_call(move || {
        store.create_key_account(
            NewKeyAccount {
                id: &created,
                display_name: &name,
            },
            &roles,
            &event,
        )
    })
    .await;
    if let Err(response) = outcome {
        return *response;
    }
    (StatusCode::CREATED, current_account(auth, &id).await).into_response()
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateKeyRequest {
    #[serde(default)]
    pub label: String,
    /// Days from now until the key stops letting anyone in. Absent for a key that never expires.
    pub expires_in_days: Option<u32>,
    /// Who to trust at an OpenID provider, in place of a key the leader makes.
    pub identity: Option<TrustedIdentity>,
}

/// `POST /api/accounts/{id}/keys`: a new key for an enabled key account, answered this once.
pub async fn create_key(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(id): Path<String>,
    Json(request): Json<CreateKeyRequest>,
) -> Response {
    let label = match label(&request.label) {
        Ok(label) => label,
        Err(why) => return refuse(StatusCode::UNPROCESSABLE_ENTITY, &why),
    };
    if request.expires_in_days == Some(0) {
        return refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            "a key expires in one day or more, or never",
        );
    }
    let (key, token_hash) = match &request.identity {
        Some(identity) => {
            if let Err(why) = check_identity(identity).await {
                return refuse(StatusCode::UNPROCESSABLE_ENTITY, &why);
            }
            (None, trusted_as(&identity.issuer, &identity.subject))
        }
        None => {
            let key = tokens::generate_secret();
            let hash = tokens::hash_secret(&key);
            (Some(key), hash)
        }
    };
    let key_id = format!("key_{}", &tokens::generate_secret()[..24]);
    let created_at = now_millis();
    let expires_at = request
        .expires_in_days
        .map(|days| created_at + i64::from(days) * DAY_MILLIS);
    let event = accounts::event_for(&actor, "key-create", &key_id, "ok");
    let store = auth.store.clone();
    let (target, written_id, written_label) = (id.clone(), key_id.clone(), label.clone());
    let outcome = store_call(move || {
        store.create_api_key(
            &target,
            NewApiKey {
                id: &written_id,
                label: &written_label,
                token_hash: &token_hash,
                identity: request.identity.as_ref(),
                created_at,
                expires_at,
            },
            &event,
        )
    })
    .await;
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            accounts::record_async(auth.store.clone(), &actor, "key-create", &id, "refused").await;
            return account_error(e);
        }
        Err(response) => return *response,
    }
    (
        StatusCode::CREATED,
        Envelope::ok(CreatedKeyDto {
            id: key_id,
            label,
            created_at,
            expires_at,
            key,
        }),
    )
        .into_response()
}

/// `DELETE /api/accounts/{id}/keys/{key}`: the key stops letting anyone in from the next request.
pub async fn revoke_key(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path((id, key_id)): Path<(String, String)>,
) -> Response {
    let event = accounts::event_for(&actor, "key-revoke", &key_id, "ok");
    let store = auth.store.clone();
    let (target, revoked) = (id.clone(), key_id.clone());
    match store_call(move || store.revoke_api_key(&target, &revoked, now_millis(), &event)).await {
        Ok(true) => Envelope::done().into_response(),
        Ok(false) => {
            accounts::record_async(auth.store.clone(), &actor, "key-revoke", &key_id, "refused").await;
            refuse(StatusCode::NOT_FOUND, "that account holds no such key")
        }
        Err(response) => *response,
    }
}

/// Whether `identity` can be trusted: each part given, and its provider read now, so one that cannot work is refused
/// here rather than at a script's first call.
async fn check_identity(identity: &TrustedIdentity) -> Result<(), String> {
    for (what, claim) in [("subject", &identity.subject), ("audience", &identity.audience)] {
        if claim.is_empty() || claim.trim() != claim || claim.len() > MAX_SUBJECT || claim.chars().any(unprintable) {
            return Err(format!(
                "the {what} is 1 to {MAX_SUBJECT} bytes, with no space around it and no control or invisible characters"
            ));
        }
    }
    check_issuer(&identity.issuer)?;
    match read_provider(&identity.issuer).await {
        Ok(_) => Ok(()),
        Err(e) => Err(format!("the provider at {} could not be read: {e}", identity.issuer)),
    }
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
