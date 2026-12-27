//! Signing in, signing out, and what the GUI asks to find out whether it is signed in at all.
//!
//! The gate lets these routes through (`policy::Need::Public`). `GET /api/auth/session` answers a caller with no
//! session, and `POST /api/auth/login` has no session to check. The routes that need a session check for it here,
//! because a session that must change its password may still use them.
//!
//! Every response is `no-store`. A session DTO in a shared cache is a session handed to whoever gets the cached
//! copy.

use std::time::Instant;

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, FromRequestParts, OptionalFromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::leader::accounts::{self, Authenticated, PasswordChange};
use crate::leader::blocking;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::sessions::{Refused, Session};
use crate::leader::store::Actor;

use crate::leader::api::accounts::shutting_down;
use crate::leader::api::gate::{
    AccessDto, Auth, access_of, admitted, check_browser_protections, presented_token, store_unavailable,
    store_unavailable_because,
};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types, refusing};

const NO_SESSION: &str = "There is no session, or it has ended. Sign in again.";
const TOO_MANY_ATTEMPTS: &str = "There were too many attempts. Wait as many seconds as `Retry-After` says.";

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/auth/session",
            Methods::new()
                .get(
                    "Check which account is signed in",
                    "The answer is about the browser session whose cookie you send. If you send \
                     none, or if the session has ended, `authenticated` is false. The answer says \
                     nothing about a key.\n\n\
                     Send `csrf` from the answer as the header `x-smeltr-csrf`, with the leader's \
                     address as the header `Origin`, on each request of the session that is not a \
                     `GET`. `access` is what the account's roles let it do.",
                    session,
                )
                .delete(
                    "Sign out",
                    "The session whose cookie you send ends, and the answer clears the cookie. Send \
                     the headers `x-smeltr-csrf` and `Origin` too, as `GET /api/auth/session` \
                     describes. The request also succeeds if the session has already ended.\n\n\
                     The account's other sessions stay open. To end all of them, an administrator \
                     can send `POST /api/accounts/{id}/revoke-sessions`.",
                    logout,
                ),
        )
        .route(
            "/api/auth/login",
            Methods::new().post(
                "Sign in with a username and password",
                "A script does not need to sign in. Send a key with each request instead.\n\n\
                     Send the leader's address as the header `Origin`. The answer sets the session \
                     cookie. Send the cookie with each later request. If a later request is not a \
                     `GET`, also send `Origin`, and send `csrf` from the answer as the header \
                     `x-smeltr-csrf`.\n\n\
                     If `mustChangePassword` in the answer is true, send `PUT /api/auth/password` \
                     before you do anything else.",
                refusing! { login,
                    401 => "The username or password is wrong, or the account is disabled.",
                    403 => "`Origin` is not the leader's address, or no role gives the account access to anything.",
                    429 => TOO_MANY_ATTEMPTS,
                },
            ),
        )
        .route(
            "/api/auth/session/activity",
            Methods::new().post(
                "Keep a browser session open",
                "A session ends when it goes without this request for `idleSeconds` of `GET \
                     /api/settings/sessions`. No other request keeps a session open. After \
                     `absoluteSeconds`, a session ends even if you send this request.\n\n\
                     A key needs no session, so a script that uses one never sends this.",
                refusing!(activity, 401 => NO_SESSION),
            ),
        )
        .route(
            "/api/auth/password",
            Methods::new().put(
                "Change your own password",
                "All sessions of your account end, this one too. Sign in again with the new \
                     password.\n\n\
                     `username` is your own username. `newPassword` must have at least 15 \
                     characters. Send `currentPassword` too, unless `mustChangePassword` is true in \
                     `GET /api/auth/session`. You cannot change a password here if you sign in \
                     through your OpenID provider.\n\n\
                     To give another person a new password, send `POST \
                     /api/accounts/{id}/reset-password`.",
                refusing! { password,
                    401 => NO_SESSION,
                    401 => "The current password is wrong, or `username` is not your own.",
                    429 => TOO_MANY_ATTEMPTS,
                },
            ),
        )
}

/// The header that sets or clears the session cookie.
type Cookie = [(HeaderName, String); 1];

/// The session of the browser that sent this request, for a route that the gate lets every caller through to. A
/// session that must change its password counts too. The request has passed [`check_browser_protections`].
pub(crate) struct OwnSession {
    token: String,
    session: Session,
}

impl OwnSession {
    fn of(auth: &Auth, headers: &HeaderMap) -> Result<Result<OwnSession, Refused>, Refusal> {
        let Some(token) = presented_token(headers, auth.origin.cookie_name()) else {
            return Ok(Err(Refused::Unknown));
        };
        let session = match auth.sessions.resolve(&token, Instant::now()) {
            Ok(session) => session,
            Err(refused) => return Ok(Err(refused)),
        };
        check_browser_protections(auth, headers, &session.csrf)?;
        Ok(Ok(OwnSession { token, session }))
    }
}

impl FromRequestParts<Auth> for OwnSession {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, auth: &Auth) -> Result<Self, Response> {
        OwnSession::of(auth, &parts.headers)?.map_err(|refused| {
            let why = match refused {
                Refused::Expired => "your session expired",
                Refused::Unknown => "sign in to use this",
            };
            ended(auth, why)
        })
    }
}

impl OptionalFromRequestParts<Auth> for OwnSession {
    type Rejection = Refusal;

    async fn from_request_parts(parts: &mut Parts, auth: &Auth) -> Result<Option<Self>, Refusal> {
        Ok(OwnSession::of(auth, &parts.headers)?.ok())
    }
}

impl Shaped for OwnSession {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.own_session = true;
    }
}

/// What the GUI needs to decide which screen to be on.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionDto {
    pub authenticated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// `local` or `oidc`. Only a local account has a password to change.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_source: Option<&'static str>,
    /// What the provider last called an OIDC account, which the GUI shows where a local one shows its username.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_login: Option<String>,
    /// Whether this account holds everything, by holding the administrator role. The same as
    /// `access.administrator`.
    pub administrator: bool,
    /// What this account may do, per area, as the gate decides it now.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access: Option<AccessDto>,
    /// This account holds a password it did not choose. The GUI shows the change-password screen and loads
    /// nothing else; the gate refuses everything else regardless.
    pub must_change_password: bool,
    /// Whether AI agents are turned on and their endpoint set, so the agent's screens are offered. Says only that.
    pub agents: bool,
    /// Echoed in [`CSRF_HEADER`] on every unsafe request. Kept in the GUI's memory and never in storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub csrf: Option<String>,
}

impl SessionDto {
    fn anonymous() -> SessionDto {
        SessionDto {
            authenticated: false,
            user_id: None,
            display_name: None,
            username: None,
            auth_source: None,
            provider_login: None,
            administrator: false,
            access: None,
            must_change_password: false,
            agents: false,
            csrf: None,
        }
    }
}

/// A refusal that says how long to wait, in the header a client acts on and in the sentence a person reads.
///
/// `Retry-After` is what makes a countdown honest: without it a client can only guess, and a guess that is short
/// spends the next attempt on nothing.
fn too_many(wait: std::time::Duration, what: &str) -> Response {
    let seconds = wait.as_secs().max(1);
    let message = format!("{what} -- try again in {seconds} seconds");
    (
        [(header::RETRY_AFTER, seconds.to_string())],
        Refusal::new(StatusCode::TOO_MANY_REQUESTS, message),
    )
        .into_response()
}

/// Reads the body of a request that holds a password. Where the body is not what the handler takes, the refusal says
/// only `expected`, because serde's own message can contain a value that was sent.
fn read<T>(body: Result<Json<T>, JsonRejection>, expected: &str) -> Result<T, Refusal> {
    match body {
        Ok(Json(request)) => Ok(request),
        Err(e @ (JsonRejection::MissingJsonContentType(_) | JsonRejection::BytesRejection(_))) => {
            Err(Refusal::new(e.status(), e.body_text()))
        }
        Err(e) => Err(Refusal::new(e.status(), expected)),
    }
}

/// `GET /api/auth/session`: who this browser is, or that it is nobody.
///
/// Public, and the one route that answers anonymously rather than refusing. It must tell "signed out" apart from
/// "the store cannot answer": reporting an unavailable store as anonymous would send an operator to a login form
/// that cannot work, over and over.
async fn session(
    State(auth): State<Auth>,
    headers: HeaderMap,
) -> Result<(Option<Cookie>, Envelope<SessionDto>), Refusal> {
    let signed_out = |cookie| Ok((cookie, Envelope::ok(SessionDto::anonymous())));
    let Some(token) = presented_token(&headers, auth.origin.cookie_name()) else {
        return signed_out(None);
    };
    let Ok(session) = auth.sessions.resolve(&token, Instant::now()) else {
        return signed_out(Some(clearing(&auth)));
    };

    let store = auth.store.clone();
    let user_id = session.user_id.clone();
    // One blocking hop for both: the account decides whether this session still stands, and the username is what
    // the GUI shows and what a password change has to be told.
    let looked_up = blocking(move || {
        let user = store.get_user(&user_id)?;
        let agents = crate::leader::model::on(store.as_ref())?;
        let (username, provider_login, access) = match &user {
            Some(user) => (
                store.username_of(&user.id)?,
                crate::leader::api::accounts::provider_login_of(store.as_ref(), user)?,
                Some(access_of(store.as_ref(), user)?),
            ),
            None => (None, None, None),
        };
        Ok::<_, crate::leader::store::StoreError>((user, username, provider_login, access, agents))
    })
    .await;
    let (user, username, provider_login, access, agents) =
        looked_up.map_err(|e| store_unavailable_because("the account store could not be read", &e))?;

    let Some((user, access)) =
        (user.zip(access)).filter(|(user, access)| admitted(user, access) && user.generation == session.generation)
    else {
        auth.sessions.remove(&token);
        return signed_out(Some(clearing(&auth)));
    };

    let signed_in = SessionDto {
        authenticated: true,
        user_id: Some(user.id),
        display_name: Some(user.display_name),
        username,
        auth_source: Some(user.auth_source.as_str()),
        provider_login,
        administrator: access.is_administrator(),
        access: Some(AccessDto::from(&access)),
        must_change_password: session.must_change,
        agents,
        csrf: Some(session.csrf),
    };
    Ok((None, Envelope::ok(signed_in)))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct LoginRequest {
    username: String,
    password: String,
}

/// `POST /api/auth/login`.
///
/// Public, because there is no session yet to check a CSRF token against. The `Origin` stands in its place: a
/// cross-site page can cause this request but cannot set that header, so it cannot sign a visitor in as somebody
/// else. A JSON content type is required for the same reason -- a form post can be made cross-site and carries
/// none.
async fn login(
    State(auth): State<Auth>,
    ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    headers: HeaderMap,
    body: Result<Json<LoginRequest>, JsonRejection>,
) -> Result<(Cookie, Envelope<SessionDto>), Response> {
    auth.origin.check(&headers).map_err(Refusal::forbidden)?;
    let request = read(body, "expected a username and a password, and no other field")?;

    // Bounded before a permit is taken, so an oversized password costs a length check rather than a hash.
    if request.password.len() > accounts::MAX_PASSWORD_BYTES {
        return Err(unauthorized(GENERIC_REFUSAL).into());
    }

    // Only the socket's own peer. A forwarded header is whatever the client wrote unless a trusted proxy replaced
    // it, and trusting one unconditionally would let an attacker spend somebody else's bucket -- or, worse, a
    // fresh one per guess. Behind a proxy the peer is the proxy, so there the address bucket is not counted.
    let per_address = (!auth.origin.proxied).then_some(peer.ip());
    let canonical = accounts::canonical_username(&request.username).unwrap_or_else(|| request.username.clone());
    if let Err(wait) = auth.throttle.allow(&canonical, per_address, Instant::now()) {
        return Err(too_many(wait, "too many sign-in attempts"));
    }

    // The permit bounds how many hashes run at once; the blocking pool is far larger, so without it a flood would
    // queue jobs that are each holding Argon2's memory.
    let Ok(_permit) = auth.hashes.acquire().await else {
        return Err(shutting_down().into());
    };
    let store = auth.store.clone();
    let username = request.username.clone();
    let outcome = blocking(move || accounts::authenticate(store.as_ref(), &username, &request.password)).await;

    let outcome = outcome.map_err(|e| store_unavailable_because("a sign-in could not be verified", &e))?;

    let refused = async |refusal: Refusal, reason: &str| {
        // The username, never the password -- and a bounded form of it. An unknown name is whatever was sent, so
        // recording it whole would let an unauthenticated caller write a body-sized row per attempt and fill the
        // leader's disk through the throttle.
        let subject = bounded(&canonical);
        tracing::warn!(name: "sign_in_refused", target: "accounts", subject = %subject, address = %peer.ip(), reason, "a sign-in was refused");
        accounts::record_async(auth.store.clone(), &Actor::anonymous(), "login", &subject, "refused").await;
        Err(refusal.into())
    };
    let Authenticated::Ok {
        user,
        must_change,
        rehash,
    } = outcome
    else {
        return refused(unauthorized(GENERIC_REFUSAL), NO_MATCH).await;
    };

    // The generation the password was verified against. The session is bound to it, so a reset landing from
    // here on refuses the session rather than being inherited by it.
    let mut verified = user.generation;
    if let Some(hash) = rehash {
        // `must_change` is carried over rather than cleared: rewriting a hash at a higher work factor is not the
        // account choosing a password. Clearing it would hand an unrestricted session to the next sign-in with
        // the same temporary one.
        //
        // Conditional on what was verified, so a reset landing while this hashed is not overwritten by a
        // rewrite of the password it replaced. Best effort otherwise: the sign-in succeeded, and failing it
        // because the hash could not be rewritten would lock somebody out over an improvement.
        let store = auth.store.clone();
        let user_id = user.id.clone();
        let expect = verified;
        let written =
            blocking(move || store.set_local_password(&user_id, &hash, must_change, Some(expect), None)).await;
        // Rewriting the password moves the generation, and the write says where to. A write that did not land
        // leaves this where it was, and the read below refuses the sign-in against whatever did.
        if let Ok(Ok(now)) = written {
            verified = now;
        }
    }

    let store = auth.store.clone();
    let user_id = user.id.clone();
    let looked_up = blocking(move || {
        let Some(user) = store.get_user(&user_id)? else {
            return Ok(None);
        };
        let access = access_of(store.as_ref(), &user)?;
        Ok(Some((user, access, crate::leader::model::on(store.as_ref())?)))
    })
    .await;
    let (current, access, agents) = match looked_up {
        Ok::<_, crate::leader::store::StoreError>(Some(found)) => found,
        _ => return Err(store_unavailable().into()),
    };
    // A reset, revocation or disable that landed since the hash was checked has moved the account past what
    // was verified. Refused like any other sign-in that no longer matches: the next attempt is judged afresh.
    if current.generation != verified {
        return refused(unauthorized(GENERIC_REFUSAL), NO_MATCH).await;
    }
    // The password was right, so the reason tells a guesser nothing.
    if !admitted(&current, &access) {
        return refused(Refusal::forbidden(NOTHING_HELD), NO_AREA).await;
    }

    let Some(issued) = auth
        .sessions
        .issue(&current.id, current.generation, must_change, Instant::now())
    else {
        return Err(Refusal::unavailable("too many sessions are open on this leader").into());
    };

    accounts::record_async(
        auth.store.clone(),
        &Actor::account(&current.id, &current.display_name),
        "login",
        &current.id,
        "ok",
    )
    .await;
    Ok((
        [(header::SET_COOKIE, auth.origin.set_cookie(&issued.token))],
        Envelope::ok(SessionDto {
            authenticated: true,
            user_id: Some(current.id),
            display_name: Some(current.display_name),
            username: Some(accounts::canonical_username(&request.username).unwrap_or(canonical)),
            auth_source: Some(current.auth_source.as_str()),
            provider_login: None,
            administrator: access.is_administrator(),
            access: Some(AccessDto::from(&access)),
            must_change_password: must_change,
            agents,
            csrf: Some(issued.session.csrf),
        }),
    ))
}

/// Text a caller chose, short enough for a log line, so a flood of such text cannot fill a disk.
///
/// Text as short as a username is kept as it is. Anything longer is cut at a character boundary and marked, so a
/// reader can tell "this account exists and the password was wrong" from "somebody is sending rubbish" without
/// the row carrying the rubbish.
pub(crate) fn bounded(text: &str) -> String {
    const MOST: usize = 64;
    if text.len() <= MOST {
        return text.to_string();
    }
    format!("{}...", &text[..text.floor_char_boundary(MOST)])
}

/// One answer for an unknown username, a disabled account and a wrong password. Which of the three it was is
/// exactly what an attacker is asking.
const GENERIC_REFUSAL: &str = "that username and password do not match an account that can sign in";

/// The same refusal, as the log gives it to an administrator.
const NO_MATCH: &str = "no enabled account has this username and password";

/// What a person whose account holds no area is told.
const NOTHING_HELD: &str = "your account has no permissions -- ask an administrator to give it a role";

/// The same refusal, as the log gives it to an administrator.
pub(crate) const NO_AREA: &str = "no role gives access to any area";

/// `DELETE /api/auth/session`: end this session.
///
/// Gated by hand rather than by the middleware, because an account that must change its password must still be
/// able to leave.
async fn logout(State(auth): State<Auth>, own: Option<OwnSession>) -> (Cookie, Envelope<Said>) {
    let signed_out = (clearing(&auth), Envelope::ok(Said { message: "signed out" }));
    let Some(OwnSession { token, session }) = own else {
        // Already signed out. Clearing the cookie and answering the same way means a stale tab's sign-out is not
        // an error an operator has to read.
        return signed_out;
    };
    auth.sessions.remove(&token);
    accounts::record_async(
        auth.store.clone(),
        &Actor::account(&session.user_id, ""),
        "logout",
        &session.user_id,
        "ok",
    )
    .await;
    signed_out
}

/// What a sign-out or a password change did.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Said {
    message: &'static str,
}

fn clearing(auth: &Auth) -> Cookie {
    [(header::SET_COOKIE, auth.origin.clear_cookie())]
}

/// 401: this caller has not proved who they are.
fn unauthorized(why: &str) -> Refusal {
    Refusal::new(StatusCode::UNAUTHORIZED, why)
}

/// Refuses a session that is no longer good, and clears its cookie so the browser stops presenting it.
fn ended(auth: &Auth, why: &str) -> Response {
    (clearing(auth), unauthorized(why)).into_response()
}

/// `POST /api/auth/session/activity`: the operator did something, so the idle clock starts again.
///
/// Sent after an interaction and never on a timer, which is the difference between a session that ends when
/// somebody stops working and one that never ends because a tab is open. The manager bounds how often it counts.
async fn activity(State(auth): State<Auth>, own: OwnSession) -> Envelope {
    auth.sessions.touch(&own.token, Instant::now());
    Envelope::done()
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PasswordRequest {
    username: String,
    /// Required of a settled session. A session that must change its password was issued by presenting the
    /// one it holds, so it is not asked again.
    #[serde(default)]
    current_password: Option<String>,
    new_password: String,
}

/// `PUT /api/auth/password`: choose a new password.
///
/// Reachable by a session that must change its password, which is the whole point of it. It ends every session
/// the account holds, including this one, so the operator signs in again with what they just chose -- and so a
/// password somebody else knows stops working everywhere at once.
///
/// A settled session proves the current password first: a session is not a license to lock its owner out.
async fn password(
    State(auth): State<Auth>,
    OwnSession { token, session }: OwnSession,
    body: Result<Json<PasswordRequest>, JsonRejection>,
) -> Result<(Cookie, Envelope<Said>), Response> {
    let request = read(
        body,
        "expected your username and a new password, with your current password if you need one, and no other field",
    )?;
    if request.new_password.len() > accounts::MAX_PASSWORD_BYTES {
        return Err(Refusal::invalid(accounts::PasswordRefused::TooLong.to_string()).into());
    }

    let changed = if session.must_change {
        let Ok(_permit) = auth.hashes.acquire().await else {
            return Err(shutting_down().into());
        };
        // Judged again once the permit is held: this path verifies nothing, so a session that queued many of
        // these behind the permit would otherwise spend a hash on each after its first one had ended it.
        if auth.sessions.resolve(&token, Instant::now()).is_err() {
            return Err(ended(&auth, "your session ended -- sign in again"));
        }
        let store = auth.store.clone();
        let user_id = session.user_id.clone();
        let generation = session.generation;
        blocking(move || accounts::choose_first_password(store.as_ref(), &user_id, generation, &request.new_password))
            .await
    } else {
        let Some(current) = request.current_password else {
            return Err(Refusal::invalid("expected your current password").into());
        };
        if current.len() > accounts::MAX_PASSWORD_BYTES {
            return Err(unauthorized("that is not your current password").into());
        }
        // This path verifies a current password, so it is a guessing surface like any other. Without a bucket,
        // anyone holding a session could work through that account's password here at the full rate the hash
        // permits -- around the login throttle that exists to stop exactly this.
        if let Err(wait) = auth.throttle.allow_password_check(&session.user_id, Instant::now()) {
            return Err(too_many(wait, "too many attempts -- your password has not changed"));
        }

        let Ok(_permit) = auth.hashes.acquire().await else {
            return Err(shutting_down().into());
        };
        let store = auth.store.clone();
        let user_id = session.user_id.clone();
        blocking(move || {
            accounts::change_own_password(
                store.as_ref(),
                &user_id,
                &request.username,
                &current,
                &request.new_password,
            )
        })
        .await
    };

    match changed.map_err(|e| store_unavailable_because("a password change did not land", &e))? {
        PasswordChange::Changed => {
            // Every one of them, this session included. The generation already refuses them; this frees what the
            // process was holding.
            auth.sessions.remove_all_for(&session.user_id);
            let message = "password changed -- sign in again";
            Ok((clearing(&auth), Envelope::ok(Said { message })))
        }
        // Nothing was written, and the session that asked is worth nothing either: what authorized it has moved.
        PasswordChange::Superseded => Err(ended(&auth, "your account changed under you -- sign in again")),
        PasswordChange::WrongPassword => Err(unauthorized("that is not your current password").into()),
        PasswordChange::Refused(refused) => Err(Refusal::invalid(refused.to_string()).into()),
    }
}

/// Drop expired sessions on a schedule, so a leader nobody visits does not hold one per sign-in since it started.
///
/// Expiry is already enforced when a session is resolved; this is only about the memory. Hence the long period:
/// nothing is waiting on it.
pub async fn sweep_sessions(auth: Auth) {
    const EVERY: std::time::Duration = std::time::Duration::from_secs(60);
    loop {
        tokio::time::sleep(EVERY).await;
        let dropped = auth.sessions.sweep(std::time::Instant::now());
        if dropped > 0 {
            tracing::debug!(name: "sessions_swept", target: "accounts", dropped, "expired sessions were dropped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_text_is_kept_and_long_text_is_cut_and_marked() {
        assert_eq!(bounded("ada"), "ada");
        assert_eq!(bounded(&"a".repeat(64)), "a".repeat(64));
        assert_eq!(bounded(&"a".repeat(65)), format!("{}...", "a".repeat(64)));
        // 63 bytes and then a two-byte character: byte 64 is inside it, so the cut comes before it.
        let text = format!("{}é", "a".repeat(63));
        assert_eq!(bounded(&format!("{text}b")), format!("{}...", "a".repeat(63)));
    }
}
