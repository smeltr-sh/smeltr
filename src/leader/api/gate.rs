//! The operator gate: who is asking, decided by the server on every request.
//!
//! A cookie names a session; a session names an account; the account decides. The account is read from the store
//! on every request rather than trusted from the session, which is what makes disabling somebody, resetting their
//! password or revoking their sessions take effect on the next request instead of at the next sweep.
//!
//! Worker routes never come through here. A worker authenticates with its own token
//! (`api::worker::require_worker_auth`), and a human cookie is worth nothing on that route family, and a worker token
//! is worth nothing on this one.
//!
//! What the person may do is decided here as well, from the roles their account holds now and what the route
//! needs (`policy`), so a change to a role reaches everyone holding it on their next request.
//!
//! The browser protections are here too, because they are the same decision: a cookie is attached by the browser
//! whoever caused the request, so an unsafe request must also prove it came from the GUI -- an exact `Origin` and
//! a header carrying the session's own CSRF value, which a cross-site caller can read neither of.
//!
//! A key account calls with one of its keys instead, as `Authorization: Bearer`. No browser attaches that header
//! on its own, so a key needs neither protection. A key names its account, and the account decides, as any
//! account does.

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use aws_lc_rs::constant_time::verify_slices_are_equal;
use axum::extract::{ConnectInfo, State};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::core::time::now_millis;
use crate::leader::access::{Access, ByAgent, Level, given_by};
use crate::leader::accounts;
use crate::leader::auth::hash_secret;
use crate::leader::blocking;
use crate::leader::envelope::{Reason, Refusal, log_refused};
use crate::leader::sessions::{Refused, Sessions};
use crate::leader::store::{Actor, AuthSource, PresentedKey, Recorded, Store, StoreError, UserRecord};
use crate::leader::throttle::{LoginThrottle, client};

use crate::leader::api::policy::{self, Need};
use crate::logs::PerMinute;

/// The header an unsafe request echoes its session's CSRF value in.
pub(crate) const CSRF_HEADER: &str = "x-smeltr-csrf";

pub(crate) const SECURE_COOKIE: &str = "__Host-smeltr_session";

/// How many password hashes run at once. Each takes [`crate::leader::accounts`]'s memory for as long as it runs,
/// so this number times that memory is what a login flood can occupy.
///
/// Two: enough that one person's login is not queued behind another's, few enough that the leader still answers
/// heartbeats while both run. The blocking pool is not the bound -- it is far larger, and a queue of waiting hash
/// jobs would each be holding memory.
pub(crate) const CONCURRENT_HASHES: usize = 2;

/// Everything the gate and the auth routes share.
#[derive(Clone)]
pub struct Auth {
    pub store: Arc<Store>,
    pub sessions: Arc<Sessions>,
    pub throttle: Arc<LoginThrottle>,
    pub hashes: Arc<tokio::sync::Semaphore>,
    /// Held across writing a leader setting and installing it in memory, so the two cannot be applied in opposite
    /// orders by two requests that raced. The store would then disagree with what is being enforced, and only a
    /// restart would reveal which had won.
    pub settings_writes: Arc<tokio::sync::Mutex<()>>,
    pub origin: Arc<Origin>,
    /// Sign-ins through the OpenID provider that are under way, and what is known about the provider.
    pub(crate) oidc: Arc<crate::leader::api::oidc::Oidc>,
    /// The turns people's agents are running, and the router their calls go through.
    pub chats: Arc<crate::leader::api::chat::Chats>,
}

impl Auth {
    pub fn new(store: Arc<Store>, origin: Origin, lifetimes: crate::leader::sessions::Lifetimes) -> Auth {
        let sessions = Sessions::default();
        sessions.set_lifetimes(lifetimes);
        Auth {
            store,
            sessions: Arc::new(sessions),
            throttle: Arc::new(LoginThrottle::default()),
            hashes: Arc::new(tokio::sync::Semaphore::new(CONCURRENT_HASHES)),
            settings_writes: Arc::new(tokio::sync::Mutex::new(())),
            origin: Arc::new(origin),
            oidc: Arc::new(crate::leader::api::oidc::Oidc::default()),
            chats: Arc::new(crate::leader::api::chat::Chats::default()),
        }
    }
}

/// The origin a browser reaches this leader at, and what follows from it.
#[derive(Debug)]
pub struct Origin {
    /// What an `Origin` header must equal, absent a match in `aliases`. Scheme, host and port, no trailing slash.
    pub value: String,
    /// Other origins this leader is also reachable at and so also accepts, alongside `value`: the rest of a
    /// comma-separated `SMELTR_PUBLIC_ORIGIN`, and the loopback names of a leader whose bind reaches loopback,
    /// when its origin is derived or it serves its own TLS. `resolve_origin` in `main` decides them.
    pub aliases: Vec<String>,
    /// Whether the cookie is marked `Secure`, and therefore whether it takes the `__Host-` prefix. Follows the
    /// origin rather than the socket: a proxy terminating TLS serves this process plain HTTP and the browser
    /// still speaks `https`.
    pub secure: bool,
    /// Whether the socket's peer is a proxy terminating TLS rather than the browser: the origin is `https` and
    /// this process serves plain HTTP. Every browser then arrives from the proxy's address.
    pub proxied: bool,
}

impl Origin {
    /// Whether an `Origin` header naming `sent` is this leader, under `value` or one of `aliases`.
    pub fn accepts(&self, sent: &str) -> bool {
        sent == self.value || self.aliases.iter().any(|alias| alias == sent)
    }

    /// Whether a request's `Origin` header names this leader, and the reason it is refused when it does not. The
    /// reason names the origin this leader is reached at, so an administrator who reaches it under another name can
    /// tell which one to add.
    pub(crate) fn check(&self, headers: &axum::http::HeaderMap) -> Result<(), String> {
        match headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
            // Refused when absent, as when wrong: a client can omit it, and accepting that would accept every such
            // client. A browser sends it on every unsafe request, which is the only kind checked.
            None => Err("this request carried no Origin".to_string()),
            Some(sent) if !self.accepts(sent) => {
                let others = if self.aliases.is_empty() { "" } else { ", among others" };
                Err(format!(
                    "this request came from {sent}, but this leader is reached at {}{others}",
                    self.value
                ))
            }
            Some(_) => Ok(()),
        }
    }

    /// The session cookie's name.
    ///
    /// `__Host-` is a promise the browser enforces: no `Domain`, `Path=/`, and `Secure`. A sibling host under the
    /// same registrable domain then cannot set a cookie this leader would read. It requires `Secure`, so a
    /// leader reached over plain HTTP uses the bare name -- the prefix would be ignored and the cookie dropped.
    pub(crate) fn cookie_name(&self) -> &'static str {
        match self.secure {
            true => SECURE_COOKIE,
            false => "smeltr_session",
        }
    }

    /// `Set-Cookie` for a session that has just been issued.
    ///
    /// SameSite is Lax rather than Strict. Strict withholds the cookie on a link followed from anywhere else, so
    /// an operator clicking a link to a warning would arrive signed out. Lax withholds it from every unsafe
    /// cross-site request, which is what matters, and the CSRF header covers the rest.
    pub(crate) fn set_cookie(&self, token: &str) -> String {
        format!(
            "{}={token}; Path=/; HttpOnly; SameSite=Lax{}",
            self.cookie_name(),
            if self.secure { "; Secure" } else { "" }
        )
    }

    /// `Set-Cookie` that ends the session cookie. The same attributes, because a browser matches on them: a
    /// clearing cookie that differs leaves the original in place.
    pub(crate) fn clear_cookie(&self) -> String {
        format!(
            "{}=; Path=/; HttpOnly; SameSite=Lax{}; Max-Age=0",
            self.cookie_name(),
            if self.secure { "; Secure" } else { "" }
        )
    }
}

/// A refusal, as the envelope every route answers in, so no route under the gate answers a browser's `fetch` with
/// HTML it will try to parse. The message is the one error, and the GUI shows it as the reason.
pub(crate) fn refuse(status: StatusCode, message: &str) -> Response {
    Refusal::new(status, message).into_response()
}

/// The account store could not answer. What it said is logged where it failed, not answered: it names the store's
/// files.
pub(crate) fn store_unavailable() -> Response {
    refuse(StatusCode::SERVICE_UNAVAILABLE, "the account store is unavailable")
}

/// [`store_unavailable`], with `what` failed and how as the answer's reason: the layer that shapes the answer logs
/// it with the call, once a minute while it repeats, and the body still names no file.
pub(crate) fn store_unavailable_because(what: &str, e: &dyn std::fmt::Display) -> Response {
    let mut response = store_unavailable();
    response.extensions_mut().insert(Reason(format!("{what}: {e}")));
    response
}

/// The session token this request carries, if any.
///
/// Every `Cookie` header line, not just the first: HTTP/2 lets a client send more than one, and Firefox does --
/// each cookie crumb its own header, rather than the single semicolon-joined line HTTP/1.1 always carried. A
/// second cookie for this origin (a stray one from another tool, an old value under a name this leader no longer
/// uses) then lands in a header line of its own, and `HeaderMap::get` would see only whichever line arrived
/// first -- silently missing the session on every request until the browser's cookie jar for this origin holds
/// exactly one again.
pub(crate) fn presented_token(headers: &axum::http::HeaderMap, cookie_name: &str) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|cookies| cookies.split(';'))
        .find_map(|c| {
            let (name, value) = c.trim().split_once('=')?;
            (name == cookie_name).then(|| value.to_string())
        })
        .filter(|token| !token.is_empty())
}

/// The key this request carries, if any.
pub(crate) fn presented_key(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_string)
}

/// How seldom a key's last use is written: often enough to tell a key in use from one forgotten, seldom enough that
/// a busy key account does not write on every request.
const LAST_USED_EVERY: i64 = 60_000;

/// Whether a method changes anything. `GET` and `HEAD` do not, and there are no state-changing `GET`s here, so
/// this is also the list of methods that skip the CSRF check.
fn is_safe(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

/// The gate. Every API route is behind it but a worker's.
pub(crate) async fn require_principal(
    State(auth): State<Auth>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    if policy::need(&method, &path) == Need::Public {
        return next.run(req).await;
    }

    if let Some(key) = presented_key(req.headers()) {
        if presented_token(req.headers(), auth.origin.cookie_name()).is_some() {
            return refuse(StatusCode::BAD_REQUEST, "send a key or a session, not both");
        }
        let by_agent = req.extensions().get::<ByAgent>().is_some();
        let address = req.extensions().get::<ConnectInfo<SocketAddr>>().map(|peer| peer.ip());
        return match key_account_of(&auth, key, by_agent, address).await {
            Ok((actor, access)) => admit(&auth, req, next, &method, &path, actor, access).await,
            Err(response) => *response,
        };
    }

    let Some(token) = presented_token(req.headers(), auth.origin.cookie_name()) else {
        return refuse(StatusCode::UNAUTHORIZED, "sign in to use this");
    };

    let session = match auth.sessions.resolve(&token, Instant::now()) {
        Ok(session) => session,
        Err(Refused::Expired) => {
            return (
                [(header::SET_COOKIE, auth.origin.clear_cookie())],
                refuse(StatusCode::UNAUTHORIZED, "your session expired -- sign in again"),
            )
                .into_response();
        }
        Err(Refused::Unknown) => {
            return (
                [(header::SET_COOKIE, auth.origin.clear_cookie())],
                refuse(StatusCode::UNAUTHORIZED, "sign in to use this"),
            )
                .into_response();
        }
    };

    if !is_safe(&method)
        && let Err(response) = check_browser_protections(&auth, req.headers(), &session.csrf)
    {
        return *response;
    }

    // The account as it is now, not as it was when the session was issued. A store that cannot answer makes this
    // request fail, never anonymous: `503` is the one honest answer when identity is unavailable.
    let store = auth.store.clone();
    let user_id = session.user_id.clone();
    let by_agent = req.extensions().get::<ByAgent>().is_some();
    let looked_up = blocking(move || {
        let Some(user) = store.get_user(&user_id)? else {
            return Ok(None);
        };
        let mut access = access_of(store.as_ref(), &user)?;
        // Asked of the person, before their agent's permissions cap what is held.
        if !admitted(&user, &access) {
            return Ok(None);
        }
        // A person's agent uses what they let it, never more.
        if by_agent {
            access = access.for_agent(store.agent_permissions_of(&user.id)?);
        }
        Ok::<_, StoreError>(Some((user, access)))
    })
    .await;
    let user = match looked_up {
        Ok(user) => user,
        Err(e) => return store_unavailable_because("the account store could not be read", &e),
    };

    let Some((user, access)) = user.filter(|(u, _)| u.generation == session.generation) else {
        // Disabled, holding nothing, or the generation moved under it -- a password change, a reset or a revocation.
        // The session is worth nothing from here on, so it goes rather than being refused one request at a time.
        auth.sessions.remove(&token);
        return (
            [(header::SET_COOKIE, auth.origin.clear_cookie())],
            refuse(
                StatusCode::UNAUTHORIZED,
                "your session is no longer valid -- sign in again",
            ),
        )
            .into_response();
    };

    // Before any authorization an ordinary route would do: an account that has not chosen its own password has
    // no business loading the fleet, and this is what keeps the GUI from asking for it. Changing the password and
    // signing out are public routes, so neither gets this far.
    if session.must_change {
        return refuse(
            StatusCode::FORBIDDEN,
            "choose a new password before doing anything else",
        );
    }

    // The agent acts as its person and says so wherever the name is shown, in history and on a change alike.
    let actor = if by_agent {
        Actor::agent_of(&user.id, &user.display_name)
    } else {
        Actor::account(&user.id, &user.display_name)
    };
    admit(&auth, req, next, &method, &path, actor, access).await
}

/// Let in a caller the gate has named, if what they hold meets what the route needs.
///
/// An `Actor` is what a security event and a git author both take: who is asking is one fact, and a second type for it
/// would be a second fact to keep in step. The gate constructs it and nothing else does, so no field of a request
/// body reaches it.
///
/// A change that recorded nothing -- no security event, no signed commit -- is recorded here instead, under the
/// method and path it came in by, and said at warn so the handler that forgot is found.
async fn admit(
    auth: &Auth,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
    method: &Method,
    path: &str,
    actor: Actor,
    access: Access,
) -> Response {
    let need = policy::need(method, path);
    if !need.met_by(&access) {
        return Refusal::from(need).into_response();
    }
    let actor = Actor {
        recorded: Recorded::armed(),
        ..actor
    };
    req.extensions_mut().insert(actor.clone());
    // Beside the actor, for a handler whose area is in the body or the branch and so could not be judged above.
    req.extensions_mut().insert(access);
    let mut response = next.run(req).await;
    let unrecorded = !is_safe(method) && response.status().is_success() && !actor.recorded.is_marked();
    if unrecorded && !policy::changes_nothing(method, path) {
        tracing::warn!(name: "unrecorded", target: "api", actor = %actor.display_name, actor_id = %actor.id, method = %method, path, "a change recorded nothing, so the gate recorded it");
        let what = format!("{method} {path}");
        accounts::record_async(auth.store.clone(), &actor, "unrecorded", &what, "ok").await;
    }
    // For the line that says what was answered, and to whom (`traced`).
    response.extensions_mut().insert(actor);
    response
}

/// The account a key names, and what it holds now, read from the store on every request as an account is:
/// for its agent, what it lets its agent use.
///
/// Three refusals, as a worker's token has, because a caller acts on each differently: a key never made is `401`,
/// a revoked or expired key or a disabled account `403`, and a store that could not say is `503`, never either of
/// them.
///
/// A revoked or expired key is logged with the `address` it came from. Behind a proxy, that is the proxy's.
async fn key_account_of(
    auth: &Auth,
    key: String,
    by_agent: bool,
    address: Option<IpAddr>,
) -> Result<(Actor, Access), Box<Response>> {
    let store = auth.store.clone();
    let now = now_millis();
    let looked_up = blocking(move || {
        let Some(presented) = store.api_key_by_hash(&hash_secret(&key))? else {
            return Ok(None);
        };
        let user = store.get_user(&presented.user_id)?;
        let access = match &user {
            Some(user) if !presented.revoked && presented.expires_at.is_none_or(|at| now < at) && user.enabled => {
                let access = access_of(store.as_ref(), user)?;
                Some(match by_agent {
                    true => access.for_agent(store.agent_permissions_of(&user.id)?),
                    false => access,
                })
            }
            _ => None,
        };
        if access.is_none() {
            log_refused_key(&store, &presented, address);
        }
        // A minute at most behind, which is all a roster that asks whether a key is in use needs. Its failing to be
        // written refuses nothing: the key is good.
        if access.is_some()
            && presented.last_used_at.is_none_or(|at| now - at >= LAST_USED_EVERY)
            && let Err(e) = store.mark_api_key_used(&presented.id, now)
        {
            tracing::warn!(name: "identity_unavailable", target: "accounts", error = %e, "a key's last use could not be written");
        }
        Ok::<_, StoreError>(Some((user, access)))
    })
    .await;
    match looked_up {
        Ok(Some((Some(user), Some(access)))) if user.auth_source == AuthSource::Key => Ok((
            match by_agent {
                true => Actor::agent_of(&user.id, &user.display_name),
                false => Actor::account(&user.id, &user.display_name),
            },
            access,
        )),
        Ok(Some(_)) => Err(Box::new(refuse(
            StatusCode::FORBIDDEN,
            "this key was revoked or has expired, or its account is disabled",
        ))),
        Ok(None) => Err(Box::new(refuse(StatusCode::UNAUTHORIZED, "this key is not known"))),
        Err(e) => Err(Box::new(store_unavailable_because(
            "the account store could not be read",
            &e,
        ))),
    }
}

/// Logs that a revoked or expired key was sent from `address`: at most once a minute for each key and client, so that
/// a script that keeps sending one does not log every request.
fn log_refused_key(store: &Store, key: &PresentedKey, address: Option<IpAddr>) {
    static LOGGED: LazyLock<PerMinute<(String, Option<String>)>> = LazyLock::new(Default::default);
    let sent = (key.id.clone(), address.map(client));
    let Some(repeats) = LOGGED.due(sent, Instant::now()) else {
        return;
    };
    let (subject, subject_id) = store.shown(&key.id);
    let reason = if key.revoked { "revoked" } else { "expired" };
    tracing::warn!(name: "key_refused", target: "accounts", subject, subject_id, address = address.map(tracing::field::display), reason, repeats, "a revoked or expired API key was refused");
}

/// What every answer carries for the browser, GUI and API alike: a served body is never sniffed into a script, no
/// other site frames the GUI against a signed-in administrator, and where a person came from stays inside this
/// origin. Defence beside the session and CSRF checks above, which already refuse a cross-site request.
pub(crate) async fn harden(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let mut response = next.run(req).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static("frame-ancestors 'none'"),
    );
    headers.insert(header::REFERRER_POLICY, header::HeaderValue::from_static("same-origin"));
    response
}

/// Every request and its answer, at trace, so a reading of the log can follow a caller through the leader. Never a
/// body: one can carry a key, an enrollment code or a token, and the log is shipped where those must not go.
pub(crate) async fn traced(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let (method, path, started) = (req.method().clone(), req.uri().path().to_string(), Instant::now());
    tracing::trace!(name: "request", target: "api", method = %method, path, "a request arrived");
    let response = next.run(req).await;
    let actor = response.extensions().get::<Actor>();
    let bytes = http_body::Body::size_hint(response.body()).exact();
    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::trace!(
        name: "response", target: "api",
        method = %method, path, status = response.status().as_u16(), bytes, ms,
        actor = actor.map(|a| a.display_name.as_str()), actor_id = actor.map(|a| a.id.as_str()),
        "a response was sent"
    );
    response
}

/// Every answer of the API is about this request and this moment (`docs/architecture/api.md`): a cache that
/// kept one would give it out again later, or to someone else.
pub(crate) async fn uncached(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    response
}

/// What the framework answers before a handler runs -- a body that cannot be read, a query or path that does not
/// parse, a wrong method -- in the envelope every operator and public route answers, its text the one error. A
/// handler's own failure already is one. The worker family carries no envelope (`docs/architecture/api.md`), so it
/// is left as it is.
pub(crate) async fn shape(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().to_string();
    let enveloped = !path.starts_with("/api/worker/");
    let response = next.run(req).await;
    let status = response.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return response;
    }
    // A handler's own refusal says why on the response (`Envelope`), and is answered as it is.
    if let Some(said) = response.extensions().get::<Reason>() {
        log_refused(&method, &path, status, &said.0);
        return response;
    }
    let json = response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
    if json {
        log_refused(&method, &path, status, status.canonical_reason().unwrap_or_default());
        return response;
    }
    // A rejection's text is a line. Anything longer is not one, and is answered by its status alone. A worker
    // route's answer is read only when its length says it is a line, and goes out as the bytes it was: its family
    // carries no envelope, and a body this did not read is not one it may answer for.
    let line = http_body::Body::size_hint(response.body())
        .exact()
        .is_some_and(|l| l <= LINE_AT_MOST as u64);
    if !enveloped && !line {
        log_refused(&method, &path, status, status.canonical_reason().unwrap_or_default());
        return response;
    }
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, LINE_AT_MOST).await.unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let message = match text.trim() {
        "" => status.canonical_reason().unwrap_or("refused").to_lowercase(),
        text => text.to_string(),
    };
    log_refused(&method, &path, status, &message);
    if !enveloped {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }
    let mut reshaped = refuse(status, &message);
    // Who was answered goes on with the answer (`traced`).
    if let Some(actor) = parts.extensions.get::<Actor>() {
        reshaped.extensions_mut().insert(actor.clone());
    }
    reshaped
}

/// The most a refusal's text may be to count as a line, in bytes.
const LINE_AT_MOST: usize = 4096;

/// Whether `user`, who holds `access`, may have a session. Only an enabled account that signs in and holds an area may.
/// What it may then do is the policy's to decide. A key account never has one: it calls with a key.
pub(crate) fn admitted(user: &UserRecord, access: &Access) -> bool {
    user.enabled && user.auth_source != AuthSource::Key && access.somewhere(Level::Viewer)
}

/// What `user` holds now: what the roles it holds give, against the roles as they are. An OIDC account holds the
/// roles its groups gave as of its last sign-in; a local or key account the roles an administrator gave it.
pub(crate) fn access_of(store: &Store, user: &UserRecord) -> Result<Access, StoreError> {
    let roles = store.list_roles()?;
    let named = match user.auth_source {
        AuthSource::Oidc => {
            let groups = store.oidc_identity_of(&user.id)?.map(|identity| identity.groups);
            given_by(&roles, &groups.unwrap_or_default())
        }
        AuthSource::Local | AuthSource::Key => store.given_roles(&user.id)?,
    };
    Ok(Access::of(&named, &roles))
}

/// `access`, as a session and the roster report it: `areas` is empty for an administrator, who holds everything.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct AccessDto {
    pub administrator: bool,
    pub areas: std::collections::BTreeMap<String, Level>,
}

impl From<&Access> for AccessDto {
    fn from(access: &Access) -> AccessDto {
        match access {
            Access::Administrator => AccessDto {
                administrator: true,
                areas: Default::default(),
            },
            Access::Areas(areas) => AccessDto {
                administrator: false,
                areas: areas.clone(),
            },
            // The areas its person names, each as the agent permissions leave it. An administrator's agent names
            // only the areas its permissions do, since an administrator names none.
            Access::Agent { held, permissions } => {
                let named: Vec<&String> = match held.as_ref() {
                    Access::Areas(areas) => areas.keys().collect(),
                    _ => permissions.areas.keys().collect(),
                };
                AccessDto {
                    administrator: false,
                    areas: named
                        .into_iter()
                        .filter_map(|area| Some((area.clone(), access.level(area)?)))
                        .collect(),
                }
            }
        }
    }
}

/// The two checks that stop a request the browser attached a cookie to but the GUI did not make.
///
/// Only an origin this leader recognizes as itself is accepted, and the session's own CSRF value must be echoed
/// in a header. A cross-site page can cause a request but can read neither, so it cannot satisfy the second even
/// if a browser let it set the first.
pub(crate) fn check_browser_protections(
    auth: &Auth,
    headers: &axum::http::HeaderMap,
    csrf: &str,
) -> Result<(), Box<Response>> {
    auth.origin
        .check(headers)
        .map_err(|why| Box::new(refuse(StatusCode::FORBIDDEN, &why)))?;

    let presented = headers.get(CSRF_HEADER).and_then(|v| v.to_str().ok()).unwrap_or("");
    // An unequal length is refused at once, so timing tells whether the presented value is as long as the token,
    // whose length is fixed, and nothing of the token's bytes.
    if verify_slices_are_equal(presented.as_bytes(), csrf.as_bytes()).is_err() {
        return Err(Box::new(refuse(
            StatusCode::FORBIDDEN,
            "this request carried no valid CSRF token",
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secure() -> Origin {
        Origin {
            value: "https://leader.example.com".into(),
            aliases: Vec::new(),
            secure: true,
            proxied: false,
        }
    }

    fn plain() -> Origin {
        Origin {
            value: "http://127.0.0.1:4000".into(),
            aliases: vec!["http://localhost:4000".into()],
            secure: false,
            proxied: false,
        }
    }

    /// Model, points 3 and 5: any enabled account that signs in and holds an area holds a session, at whatever level;
    /// a key account calls with a key, so no session of one is admitted.
    #[test]
    fn every_account_that_signs_in_and_holds_an_area_holds_a_session_and_a_key_account_none() {
        let viewer = Access::Areas([("payments".to_string(), Level::Viewer)].into());
        let account = |auth_source, enabled| UserRecord {
            id: "u_1".into(),
            auth_source,
            display_name: "exporter".into(),
            enabled,
            generation: 1,
            created_at: 0,
            updated_at: 0,
        };
        for source in [AuthSource::Local, AuthSource::Oidc] {
            assert!(admitted(&account(source, true), &viewer));
            assert!(admitted(&account(source, true), &Access::Administrator));
            assert!(!admitted(&account(source, true), &Access::Areas(Default::default())));
            assert!(!admitted(&account(source, false), &viewer));
        }
        assert!(!admitted(&account(AuthSource::Key, true), &viewer));
    }

    /// `__Host-` is a promise the browser enforces, and it requires `Secure`. Used without it the cookie is
    /// dropped entirely, so a leader reached over plain HTTP takes the bare name instead.
    #[test]
    fn the_host_prefix_is_used_exactly_when_the_cookie_is_secure() {
        assert_eq!(secure().cookie_name(), "__Host-smeltr_session");
        assert_eq!(plain().cookie_name(), "smeltr_session");
    }

    #[test]
    fn a_secure_cookie_is_host_only_and_path_wide() {
        let cookie = secure().set_cookie("t0ken");
        assert!(cookie.starts_with("__Host-smeltr_session=t0ken"));
        for attribute in ["Path=/", "HttpOnly", "SameSite=Lax", "Secure"] {
            assert!(cookie.contains(attribute), "{cookie}");
        }
        assert!(!cookie.contains("Domain"), "a __Host- cookie names no domain: {cookie}");
    }

    /// A browser matches a clearing cookie on its attributes. One that differs leaves the original in place, so
    /// signing out would not.
    #[test]
    fn clearing_matches_the_cookie_it_clears() {
        for origin in [secure(), plain()] {
            let set = origin.set_cookie("t0ken");
            let clear = origin.clear_cookie();
            assert!(clear.contains("Max-Age=0"), "{clear}");
            for attribute in ["Path=/", "HttpOnly", "SameSite=Lax"] {
                assert_eq!(
                    set.contains(attribute),
                    clear.contains(attribute),
                    "{attribute} differs:\n{set}\n{clear}"
                );
            }
            assert_eq!(set.contains("; Secure"), clear.contains("; Secure"));
        }
    }

    #[test]
    fn the_token_is_read_from_the_cookie_this_leader_sets() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(header::COOKIE, "__Host-smeltr_session=abc123".parse().unwrap());
        assert_eq!(
            presented_token(&headers, "__Host-smeltr_session").as_deref(),
            Some("abc123")
        );
        assert_eq!(presented_token(&headers, "smeltr_session"), None);
    }

    /// The name has to match exactly. A cookie whose name merely ends with the one being looked for is a
    /// different cookie, and on a shared host it may be somebody else's.
    #[test]
    fn a_cookie_with_a_similar_name_is_not_the_session() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::COOKIE,
            "other_smeltr_session=theirs; smeltr_session_extra=no".parse().unwrap(),
        );
        assert_eq!(presented_token(&headers, "smeltr_session"), None);
    }

    #[test]
    fn the_session_cookie_is_found_among_others() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::COOKIE,
            "theme=dark; smeltr_session=abc123; other=1".parse().unwrap(),
        );
        assert_eq!(presented_token(&headers, "smeltr_session").as_deref(), Some("abc123"));
    }

    /// HTTP/2 lets a client send `Cookie` as more than one header line, and Firefox does -- one crumb per line
    /// rather than the single semicolon-joined line HTTP/1.1 always carried. `HeaderMap::get` sees only the
    /// first line; a session cookie sent on a later one must still be found.
    #[test]
    fn the_session_cookie_is_found_across_several_cookie_header_lines() {
        let mut headers = axum::http::HeaderMap::new();
        headers.append(header::COOKIE, "SID=unrelated-value".parse().unwrap());
        headers.append(header::COOKIE, "smeltr_session=abc123".parse().unwrap());
        assert_eq!(presented_token(&headers, "smeltr_session").as_deref(), Some("abc123"));
    }

    #[test]
    fn an_empty_cookie_is_no_token() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(header::COOKIE, "smeltr_session=".parse().unwrap());
        assert_eq!(presented_token(&headers, "smeltr_session"), None);
    }

    #[test]
    fn only_methods_that_change_nothing_are_safe() {
        assert!(is_safe(&Method::GET));
        assert!(is_safe(&Method::HEAD));
        for changing in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
            assert!(!is_safe(&changing), "{changing}");
        }
    }

    #[test]
    fn a_refusal_carries_json() {
        let response = refuse(StatusCode::UNAUTHORIZED, "sign in to use this");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    }

    /// The GUI parses every refusal and shows its error. Any message must reach it whole, whatever it holds.
    #[tokio::test]
    async fn a_refusal_reads_back_as_the_message_it_was_given() {
        for message in [
            "a \"quoted\" \\ thing",
            "two\nlines\r\nand a\ttab",
            "control \u{0} and \u{1} and \u{1f}",
            "naïve \u{1d11e}",
        ] {
            let response = refuse(StatusCode::BAD_REQUEST, message);
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).expect("a refusal is JSON");
            assert_eq!(body["ok"], false);
            assert_eq!(body["errors"].as_array().map(Vec::len), Some(1), "{body}");
            assert_eq!(body["errors"][0]["message"], message);
        }
    }

    /// A worker route's refusal goes out as the bytes the handler wrote, whether or not `shape` read it for its
    /// reason: its family carries no envelope, and a worker reads the body. The length header must say what goes
    /// out, or the worker reads a body that ends early. An operator route's refusal is answered in the envelope.
    #[tokio::test]
    async fn a_refusal_goes_out_as_it_was_on_a_worker_route_and_enveloped_elsewhere() {
        use axum::Router;
        use axum::body::Body;
        use axum::http::Request;
        use axum::routing::get;
        use tower_service::Service;

        let line = "could not record this heartbeat: the store is away".to_string();
        let long = "x".repeat(LINE_AT_MOST + 1);
        let refusing = |text: String| move || async move { (StatusCode::SERVICE_UNAVAILABLE, text) };
        let mut app = Router::new()
            .route("/api/worker/line", get(refusing(line.clone())))
            .route("/api/worker/long", get(refusing(long.clone())))
            .route("/api/operator", get(refusing(line.clone())))
            .layer(axum::middleware::from_fn(shape));
        let mut answer = |path: &'static str| {
            let request = Request::get(path).body(Body::empty()).unwrap();
            let call = app.call(request);
            async move {
                let response = call.await.unwrap();
                let status = response.status();
                let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
                let length = response
                    .headers()
                    .get(header::CONTENT_LENGTH)
                    .and_then(|l| l.to_str().ok()?.parse::<usize>().ok());
                let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
                (status, content_type, length, body)
            }
        };

        for (path, text) in [("/api/worker/line", &line), ("/api/worker/long", &long)] {
            let (status, content_type, length, body) = answer(path).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
            assert_eq!(body, text.as_bytes(), "{path}: the body is the handler's");
            assert_eq!(length, Some(text.len()), "{path}: the length says what goes out");
            assert_ne!(
                content_type.as_ref().map(|t| t.as_bytes()),
                Some(b"application/json".as_slice()),
                "{path}: a worker route carries no envelope"
            );
        }

        let (status, content_type, _, body) = answer("/api/operator").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            content_type.as_ref().map(|t| t.as_bytes()),
            Some(b"application/json".as_slice())
        );
        let body: serde_json::Value = serde_json::from_slice(&body).expect("an operator refusal is JSON");
        assert_eq!(body["errors"][0]["message"], line);
    }

    /// A worker route's refusal is logged with the line the handler wrote.
    #[test]
    fn a_worker_routes_refusal_is_logged_with_its_reason() {
        use tower_service::Service;

        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let seen = crate::logs::said(|| {
            let mut app = axum::Router::new()
                .route(
                    "/api/worker/refused",
                    axum::routing::get(|| async { (StatusCode::CONFLICT, "another worker holds this name") }),
                )
                .layer(axum::middleware::from_fn(shape));
            let request = axum::http::Request::get("/api/worker/refused");
            let answered = app.call(request.body(axum::body::Body::empty()).unwrap());
            assert_eq!(runtime.block_on(answered).unwrap().status(), StatusCode::CONFLICT);
        });
        let error = seen.iter().flat_map(|s| &s.3).find(|(name, _)| name == "error");
        assert_eq!(error.map(|(_, v)| v.as_str()), Some("another worker holds this name"));
    }

    /// The gate over real routes and a real store, with roles: what an OIDC account holds is what it may do.
    mod access {
        use super::*;

        use std::collections::BTreeMap;
        use std::path::Path;

        use crate::leader::access::{ADMINISTRATOR, AgentPermissions, Role};
        use crate::leader::accounts;
        use crate::leader::store::Store;
        use crate::leader::store::{NewApiKey, NewKeyAccount, OidcSignIn};
        use axum::Router;
        use axum::routing::{get, put};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const ORIGIN: &str = "http://127.0.0.1:4000";

        fn store() -> Arc<Store> {
            let key = std::env::temp_dir().join(format!(
                "smeltr-gate-access-{}-{}.key",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            Arc::new(Store::open(Path::new(":memory:"), &key).unwrap())
        }

        /// An OIDC account whose provider last said it holds `groups`.
        fn sign_in(store: &Store, subject: &str, groups: &[&str]) -> UserRecord {
            let groups: Vec<String> = groups.iter().map(|g| g.to_string()).collect();
            let new_id = accounts::generate_user_id();
            let created = accounts::event_for(&Actor::system(), "account-create", &new_id, "ok");
            store
                .oidc_sign_in(
                    OidcSignIn {
                        issuer: "https://idp.example.com",
                        subject,
                        display_name: subject,
                        groups: &groups,
                        login: None,
                        new_id: &new_id,
                        at: 0,
                    },
                    &created,
                )
                .unwrap()
        }

        /// What a handler behind the gate sees: that the gate handed it the account's access.
        async fn reached(access: Option<axum::Extension<Access>>) -> &'static str {
            match access {
                Some(_) => "reached",
                None => "reached without access",
            }
        }

        /// The gate, over stand-ins mounted where the real config routes are: what is under test is who gets to
        /// them, which the gate decides before any handler runs.
        async fn serve(auth: Auth) -> std::net::SocketAddr {
            serve_routes(router(auth)).await
        }

        /// As [`serve`], with every request marked as the leader's agent marks the ones it sends for a person.
        async fn serve_by_agent(auth: Auth) -> std::net::SocketAddr {
            serve_routes(router(auth).layer(axum::Extension(ByAgent {
                conversation: String::new(),
            })))
            .await
        }

        fn router(auth: Auth) -> Router {
            Router::new()
                .route("/api/areas/{area}", get(reached))
                .route("/api/areas/{area}/sources-and-routes", put(reached))
                .route("/api/accounts", get(reached))
                .route_layer(axum::middleware::from_fn_with_state(auth, require_principal))
        }

        async fn serve_routes(app: Router) -> std::net::SocketAddr {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            at
        }

        /// One request, carrying `user`'s session and everything an unsafe request must; the status and the body.
        async fn ask(
            at: std::net::SocketAddr,
            auth: &Auth,
            user: &UserRecord,
            method: &str,
            target: &str,
        ) -> (u16, String) {
            let issued = auth
                .sessions
                .issue(&user.id, user.generation, false, Instant::now())
                .unwrap();
            let request = format!(
                "{method} {target} HTTP/1.1\r\nHost: {at}\r\nCookie: {}={}\r\nOrigin: {ORIGIN}\r\n{CSRF_HEADER}: {}\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n",
                auth.origin.cookie_name(),
                issued.token,
                issued.session.csrf,
            );
            let mut stream = tokio::net::TcpStream::connect(at).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.unwrap();
            let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
            let body = answer
                .split_once("\r\n\r\n")
                .map(|(_, b)| b.to_string())
                .unwrap_or_default();
            (status, body)
        }

        /// One request carrying `key` and nothing a browser sends; the status.
        async fn ask_with_key(at: std::net::SocketAddr, key: &str, method: &str, target: &str) -> u16 {
            let request = format!(
                "{method} {target} HTTP/1.1\r\nHost: {at}\r\nAuthorization: Bearer {key}\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n",
            );
            let mut stream = tokio::net::TcpStream::connect(at).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.unwrap();
            answer.split(' ').nth(1).unwrap().parse().unwrap()
        }

        fn auth(store: Arc<Store>) -> Auth {
            let origin = Origin {
                value: ORIGIN.into(),
                aliases: Vec::new(),
                secure: false,
                proxied: false,
            };
            Auth::new(store, origin, Default::default())
        }

        fn payments_viewer() -> Role {
            Role {
                name: "smeltr-payments".into(),
                groups: vec!["smeltr-payments".into()],
                areas: BTreeMap::from([("payments".to_string(), Level::Viewer)]),
            }
        }

        #[tokio::test]
        async fn a_viewer_reads_their_area_and_nothing_more() {
            let store = store();
            let event = accounts::event_for(&Actor::system(), "role-put", "smeltr-payments", "ok");
            store.put_role(&payments_viewer(), &event).unwrap();
            let viewer = sign_in(store.as_ref(), "vera", &["smeltr-payments", "everyone"]);
            let auth = auth(store);
            let at = serve(auth.clone()).await;

            let (status, body) = ask(at, &auth, &viewer, "GET", "/api/areas/payments").await;
            assert_eq!((status, body.as_str()), (200, "reached"));

            let (status, body) = ask(at, &auth, &viewer, "PUT", "/api/areas/payments/sources-and-routes").await;
            assert_eq!(status, 403, "{body}");
            assert!(body.contains("this needs editor in payments"), "{body}");

            let (status, body) = ask(at, &auth, &viewer, "GET", "/api/areas/search").await;
            assert_eq!(status, 403, "{body}");
            assert!(body.contains("this needs viewer in search"), "{body}");

            let (status, _) = ask(at, &auth, &viewer, "GET", "/api/accounts").await;
            assert_eq!(status, 403);
        }

        /// An account whose groups no role names holds nothing, so the session it still has ends.
        #[tokio::test]
        async fn an_oidc_account_with_no_role_loses_its_session() {
            let store = store();
            let event = accounts::event_for(&Actor::system(), "role-put", "smeltr-payments", "ok");
            store.put_role(&payments_viewer(), &event).unwrap();
            let nobody = sign_in(store.as_ref(), "nora", &["everyone"]);
            let auth = auth(store);
            let at = serve(auth.clone()).await;

            for target in ["/api/areas/payments", "/api/areas/shared"] {
                let (status, body) = ask(at, &auth, &nobody, "GET", target).await;
                assert_eq!(status, 401, "{target}: {body}");
            }
        }

        /// A role changed is in force on the very next request: access is read from the store every time.
        #[tokio::test]
        async fn a_group_given_the_administrator_role_reaches_everything_from_the_next_request() {
            let store = store();
            let event = accounts::event_for(&Actor::system(), "role-put", "smeltr-payments", "ok");
            store.put_role(&payments_viewer(), &event).unwrap();
            let person = sign_in(store.as_ref(), "ada", &["smeltr-payments", "smeltr-admins"]);
            let auth = auth(store.clone());
            let at = serve(auth.clone()).await;

            assert_eq!(ask(at, &auth, &person, "GET", "/api/accounts").await.0, 403);
            let admins = Role {
                name: ADMINISTRATOR.into(),
                groups: vec!["smeltr-admins".into()],
                areas: BTreeMap::new(),
            };
            let event = accounts::event_for(&Actor::system(), "role-put", ADMINISTRATOR, "ok");
            store.put_role(&admins, &event).unwrap();
            assert_eq!(
                ask(at, &auth, &person, "GET", "/api/accounts").await,
                (200, "reached".to_string())
            );
            assert_eq!(
                ask(at, &auth, &person, "PUT", "/api/areas/search/sources-and-routes")
                    .await
                    .0,
                200
            );
        }

        /// A change that wrote nothing of its own is recorded by the gate, under the way it came in. One that
        /// recorded itself, or that changes nothing, is not recorded twice.
        #[tokio::test]
        async fn a_change_that_records_nothing_is_recorded_by_the_gate() {
            crate::logs::start();
            let tap = crate::logs::tap();
            let store = store();
            let admins = Role {
                name: ADMINISTRATOR.into(),
                groups: vec!["smeltr-admins".into()],
                areas: BTreeMap::new(),
            };
            let event = accounts::event_for(&Actor::system(), "role-put", ADMINISTRATOR, "ok");
            store.put_role(&admins, &event).unwrap();
            let person = sign_in(store.as_ref(), "ada", &["smeltr-admins"]);
            let auth = auth(store.clone());
            let recording = store.clone();
            let app = Router::new()
                .route("/api/forgetful", put(|| async { "changed" }))
                .route(
                    "/api/careful",
                    put(move |axum::Extension(actor): axum::Extension<Actor>| async move {
                        accounts::record_async(recording.clone(), &actor, "careful", "", "ok").await;
                        "changed"
                    }),
                )
                .route("/api/preview/thing", axum::routing::post(|| async { "looked" }))
                .route_layer(axum::middleware::from_fn_with_state(auth.clone(), require_principal));
            let at = serve_routes(app).await;

            for (method, target) in [
                ("PUT", "/api/forgetful"),
                ("PUT", "/api/careful"),
                ("POST", "/api/preview/thing"),
            ] {
                assert_eq!(ask(at, &auth, &person, method, target).await.0, 200, "{target}");
            }
            // They reach the tap on a thread of their own.
            let mut rows = Vec::new();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while rows.len() < 2 && std::time::Instant::now() < deadline {
                let theirs = crate::leader::api::accounts::fuzz::recorded(&tap)
                    .into_iter()
                    .filter(|(actor, ..)| actor == "ada");
                rows.extend(theirs.map(|(_, action, subject)| (action, subject)));
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert_eq!(
                rows,
                vec![
                    ("unrecorded".to_string(), "PUT /api/forgetful".to_string()),
                    ("careful".to_string(), String::new()),
                ]
            );
        }

        fn payments_deployer() -> Role {
            Role {
                name: "smeltr-payments-deploy".into(),
                groups: vec!["smeltr-payments-deploy".into()],
                areas: BTreeMap::from([("payments".to_string(), Level::Deployer)]),
            }
        }

        /// A person's agent reads what they read until they give it more, never more than they hold, and takes a
        /// change to its agent permissions from the next request.
        #[tokio::test]
        async fn a_persons_agent_holds_no_more_than_its_permissions() {
            let store = store();
            let event = accounts::event_for(&Actor::system(), "role-put", "r", "ok");
            store.put_role(&payments_deployer(), &event).unwrap();
            let person = sign_in(store.as_ref(), "dee", &["smeltr-payments-deploy"]);
            let auth = auth(store.clone());
            let direct = serve(auth.clone()).await;
            let agent = serve_by_agent(auth.clone()).await;

            assert_eq!(
                ask(direct, &auth, &person, "PUT", "/api/areas/payments/sources-and-routes")
                    .await
                    .0,
                200
            );
            assert_eq!(ask(agent, &auth, &person, "GET", "/api/areas/payments").await.0, 200);
            let (status, body) = ask(agent, &auth, &person, "PUT", "/api/areas/payments/sources-and-routes").await;
            assert_eq!(status, 403, "{body}");
            assert!(body.contains("this needs editor in payments"), "{body}");

            let permissions = AgentPermissions {
                administrator: false,
                default: Level::Viewer,
                areas: BTreeMap::from([
                    ("payments".to_string(), Level::Editor),
                    ("search".to_string(), Level::Deployer),
                ]),
            };
            let event = accounts::event_for(&Actor::system(), "agent-permissions-put", &person.id, "ok");
            store
                .put_agent_permissions(&person.id, &permissions, &event)
                .unwrap()
                .unwrap();
            assert_eq!(
                ask(agent, &auth, &person, "PUT", "/api/areas/payments/sources-and-routes")
                    .await
                    .0,
                200
            );
            assert_eq!(
                ask(agent, &auth, &person, "GET", "/api/areas/search").await.0,
                403,
                "agent permissions never reach past their person"
            );
        }

        /// A key account's agent holds what the account lets its agent use, as a person's does, and calls with its
        /// key.
        #[tokio::test]
        async fn a_key_accounts_agent_holds_no_more_than_its_permissions() {
            let store = store();
            let created = accounts::event_for(&Actor::system(), "account-create", "u_int", "ok");
            let account = NewKeyAccount {
                id: "u_int",
                display_name: "provisioner",
            };
            store
                .create_key_account(account, &[ADMINISTRATOR.to_string()], &created)
                .unwrap();
            let key = key_of(store.as_ref(), "u_int", "key_1", None);
            let auth = auth(store.clone());
            let direct = serve(auth.clone()).await;
            let agent = serve_by_agent(auth.clone()).await;

            assert_eq!(ask_with_key(direct, &key, "GET", "/api/accounts").await, 200);
            assert_eq!(ask_with_key(agent, &key, "GET", "/api/accounts").await, 403);
            assert_eq!(ask_with_key(agent, &key, "GET", "/api/areas/search").await, 200);
        }

        /// A new key for the key account `id`, expiring at `expires_at`, and the key itself.
        fn key_of(store: &Store, id: &str, key_id: &str, expires_at: Option<i64>) -> String {
            let key = crate::leader::auth::generate_secret();
            let made = accounts::event_for(&Actor::system(), "key-create", key_id, "ok");
            let hash = hash_secret(&key);
            let new_key = NewApiKey {
                id: key_id,
                label: "",
                token_hash: &hash,
                created_at: 0,
                expires_at,
            };
            store.create_api_key(id, new_key, &made).unwrap().unwrap();
            key
        }

        /// Model, point 5: a key past its expiry is refused as a revoked one is, and one before it lets its account
        /// in.
        #[tokio::test]
        async fn an_expired_key_is_refused_as_a_revoked_one() {
            let store = store();
            let created = accounts::event_for(&Actor::system(), "account-create", "u_int", "ok");
            let account = NewKeyAccount {
                id: "u_int",
                display_name: "exporter",
            };
            store
                .create_key_account(account, &[ADMINISTRATOR.to_string()], &created)
                .unwrap();
            let expired = key_of(store.as_ref(), "u_int", "key_1", Some(1));
            let current = key_of(store.as_ref(), "u_int", "key_2", Some(now_millis() + 60_000));
            let direct = serve(auth(store.clone())).await;

            assert_eq!(ask_with_key(direct, &expired, "GET", "/api/accounts").await, 403);
            assert_eq!(ask_with_key(direct, &current, "GET", "/api/accounts").await, 200);
        }

        /// Makes the key account `u_int`, called exporter.
        fn exporter(store: &Store) -> crate::leader::store::SecurityEvent {
            let event = accounts::event_for(&Actor::system(), "account-create", "u_int", "ok");
            let account = NewKeyAccount {
                id: "u_int",
                display_name: "exporter",
            };
            store.create_key_account(account, &[], &event).unwrap();
            event
        }

        /// The warning names the key, its account, the address it came from and why it was refused.
        #[test]
        fn a_refused_key_is_logged_by_name() {
            let store = store();
            let event = exporter(&store);
            let key = key_of(store.as_ref(), "u_int", "key_1", Some(1));
            let presented = || store.api_key_by_hash(&hash_secret(&key)).unwrap().unwrap();
            let said = crate::logs::said(|| {
                log_refused_key(&store, &presented(), Some([192, 0, 2, 7].into()));
                store.revoke_api_key("u_int", "key_1", 2, &event).unwrap();
                log_refused_key(&store, &presented(), None);
            });
            let refused: Vec<_> = said.iter().filter(|(_, _, kind, _)| kind == "key_refused").collect();
            let field = |i: usize, name: &str| refused[i].3.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str());
            assert_eq!(refused.len(), 2);
            assert_eq!(refused[0].0, tracing::Level::WARN);
            assert_eq!(field(0, "subject"), Some("key of exporter"));
            assert_eq!(field(0, "subject_id"), Some("key_1"));
            assert_eq!(
                (field(0, "address"), field(0, "reason")),
                (Some("192.0.2.7"), Some("expired"))
            );
            assert_eq!((field(1, "address"), field(1, "reason")), (None, Some("revoked")));
        }

        /// An IPv6 client is its /64, so it cannot have a line for each of its addresses.
        #[test]
        fn a_refused_key_is_logged_once_for_each_client() {
            let store = store();
            exporter(&store);
            let key = key_of(store.as_ref(), "u_int", "key_clients", Some(1));
            let presented = store.api_key_by_hash(&hash_secret(&key)).unwrap().unwrap();
            let lines = |address: &str| {
                crate::logs::said(|| log_refused_key(&store, &presented, Some(address.parse().unwrap()))).len()
            };
            assert_eq!(lines("192.0.2.1"), 1);
            assert_eq!(lines("192.0.2.1"), 0);
            assert_eq!(lines("192.0.2.2"), 1);
            assert_eq!(lines("2001:db8::1"), 1);
            assert_eq!(lines("2001:db8::2"), 0);
            assert_eq!(lines("2001:db8:0:1::1"), 1);
        }

        /// An administrator's agent is no administrator until its permissions name the administrator role.
        #[tokio::test]
        async fn an_administrators_agent_is_an_administrator_only_when_its_permissions_say_so() {
            let store = store();
            let admins = Role {
                name: ADMINISTRATOR.into(),
                groups: vec!["smeltr-admins".into()],
                areas: BTreeMap::new(),
            };
            let event = accounts::event_for(&Actor::system(), "role-put", ADMINISTRATOR, "ok");
            store.put_role(&admins, &event).unwrap();
            let person = sign_in(store.as_ref(), "ada", &["smeltr-admins"]);
            let auth = auth(store.clone());
            let agent = serve_by_agent(auth.clone()).await;

            assert_eq!(ask(agent, &auth, &person, "GET", "/api/accounts").await.0, 403);
            assert_eq!(ask(agent, &auth, &person, "GET", "/api/areas/search").await.0, 200);
            let event = accounts::event_for(&Actor::system(), "agent-permissions-put", &person.id, "ok");
            store
                .put_agent_permissions(
                    &person.id,
                    &AgentPermissions {
                        administrator: true,
                        ..AgentPermissions::default()
                    },
                    &event,
                )
                .unwrap()
                .unwrap();
            assert_eq!(ask(agent, &auth, &person, "GET", "/api/accounts").await.0, 200);
        }
    }
}
