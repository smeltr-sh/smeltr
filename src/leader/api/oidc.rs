//! Signing in through the organization's OpenID provider, and the settings that name it.
//!
//! ```mermaid
//! sequenceDiagram
//!   participant B as browser
//!   participant L as leader
//!   participant I as provider
//!   B->>L: GET /api/auth/oidc/start
//!   L-->>B: 302 to the provider, and a cookie binding this browser to the flow
//!   B->>I: signs in
//!   I-->>B: 302 to /api/auth/oidc/callback with a code and the flow's state
//!   B->>L: the callback, carrying the cookie
//!   L->>I: the code and the PKCE verifier, for an ID token
//!   L-->>B: a session cookie, and 302 to the GUI
//!   loop while the session lives
//!     L->>I: the refresh token, for what the provider says of the person now
//!   end
//! ```
//!
//! An OIDC sign-in ends in the same session a password does, so the gate, the deadlines and revocation treat the
//! two alike. Local sign-in never depends on anything here: an administrator holding a password can always get in
//! to fix a provider that is down or misconfigured.

use crate::core::time::now_millis;
use crate::sync::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::leader::access::{Role, given_by};
use crate::leader::envelope::{self, Envelope, Refusal};
use crate::leader::oidc::{self, Jwks, Provider, RefreshFailure, SignIn};
use crate::leader::secrets::Secret;
use crate::leader::sessions::{Due, Grant};
use crate::leader::store::{Actor, OidcSignIn, SecretSave, Store, StoreError, StoredSettings, trusted_as};
use crate::leader::{accounts, blocking};

use crate::leader::api::accounts::unprintable;
use crate::leader::api::auth::bounded;
use crate::leader::api::gate::{Auth, refuse, store_unavailable_because};

pub(crate) const SECRET_KEY: &str = crate::leader::oidc::CLIENT_SECRET_KEY;

/// The claim groups are read from where nobody has said. What Okta, Keycloak and Entra ID send by that name.
pub(crate) const DEFAULT_GROUPS_CLAIM: &str = "groups";

/// Where a sign-in starts. Reached at an alias origin, it first sends the browser to the configured one.
pub(crate) const START_PATH: &str = "/api/auth/oidc/start";

/// Where the provider sends a person back. Registered with the provider under the leader's configured origin.
pub(crate) const CALLBACK_PATH: &str = "/api/auth/oidc/callback";

/// How long a person has at the provider before the flow they started is forgotten.
const FLOW_LIFE: Duration = Duration::from_secs(10 * 60);

/// The most flows held at once. Starting one costs nothing, so the number is bounded rather than the callers; a
/// flood evicts the oldest, which ends sign-ins in progress while it lasts and never touches local sign-in.
const MOST_FLOWS: usize = 10_000;

/// How long a provider's discovery document and keys are trusted before they are read again. A key the provider
/// rotated in sooner is fetched the first time a token names it.
const PROVIDER_LIFE: Duration = Duration::from_secs(60 * 60);

/// How long a provider that could not be read is not asked again. Every sign-in would otherwise wait out its
/// timeouts in turn.
const FAILURE_LIFE: Duration = Duration::from_secs(10);

/// The provider this leader is configured for.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Settings {
    pub enabled: bool,
    pub issuer: String,
    pub client_id: String,
    #[serde(skip)]
    pub client_secret: Option<Secret>,
    pub groups_claim: String,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            enabled: false,
            issuer: String::new(),
            client_id: String::new(),
            client_secret: None,
            groups_claim: DEFAULT_GROUPS_CLAIM.to_string(),
        }
    }
}

impl StoredSettings for Settings {
    const KEY: &'static str = "oidc";
}

impl Settings {
    /// Returns the settings as stored, with the client secret opened; `Err` when the store cannot be read.
    pub(crate) fn read(store: &Store) -> Result<Settings, StoreError> {
        Ok(Settings {
            client_secret: store.opened_setting(SECRET_KEY)?,
            ..StoredSettings::read(store)?
        })
    }
}

/// A sign-in under way: sent to the provider, not back yet.
struct Flow {
    /// SHA-256 of the cookie that started it. Only that browser can finish it, so a link carrying somebody else's
    /// code and state cannot sign a visitor in as them.
    binding: String,
    nonce: String,
    verifier: String,
    started: Instant,
}

/// How long after a provider's keys are read again before a token naming a key they lack has them read once more.
/// Anyone may send such a token, so the provider is not asked for each one.
const KEYS_LIFE: Duration = Duration::from_secs(10);

/// What discovery found, and the keys it named.
#[derive(Clone)]
pub(crate) struct Known {
    client: reqwest::Client,
    provider: Provider,
    keys: Arc<Keys>,
    read_at: Instant,
}

/// The keys a provider signs with, as last read.
struct Keys {
    held: Mutex<Arc<Jwks>>,
    /// When they were last read again, and how that went. Locked while they are, so whoever else needs them waits for
    /// that read rather than making another.
    again: tokio::sync::Mutex<Option<(Instant, Result<(), String>)>>,
}

impl Known {
    fn jwks(&self) -> Arc<Jwks> {
        self.keys.held.lock().clone()
    }

    /// Read the provider's keys again, unless they just were.
    async fn read_keys_again(&self) -> Result<(), String> {
        let mut again = self.keys.again.lock().await;
        if let Some((at, read)) = &*again
            && at.elapsed() < KEYS_LIFE
        {
            return read.clone();
        }
        let read = oidc::fetch_jwks(&self.client, &self.provider.jwks_uri).await;
        let read = read.map(|jwks| *self.keys.held.lock() = Arc::new(jwks));
        *again = Some((Instant::now(), read.clone()));
        read
    }
}

/// What is known of one provider.
#[derive(Default)]
struct Slot {
    seen: Mutex<Seen>,
    /// Held by the one request reading the provider.
    reading: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Seen {
    known: Option<Known>,
    /// The last read, if it failed.
    failed: Option<(Instant, String)>,
}

impl Slot {
    /// The provider without reading it, if it was read lately or a read failed a moment ago. A stale copy still
    /// answers after a failure. `None` when it is to be read.
    fn now(&self) -> Option<Result<Known, String>> {
        let seen = self.seen.lock();
        if let Some(known) = seen.known.as_ref().filter(|k| k.read_at.elapsed() < PROVIDER_LIFE) {
            return Some(Ok(known.clone()));
        }
        let (_, error) = seen.failed.as_ref().filter(|(at, _)| at.elapsed() < FAILURE_LIFE)?;
        Some(seen.known.clone().ok_or_else(|| error.clone()))
    }
}

/// The flows under way, and the providers tokens come from. Lost on restart, like sessions: a sign-in in progress then
/// starts again.
///
/// The lock over the providers is never held while one is read, so a provider that is slow or down holds up only the
/// requests that need it, never a settings change that would fix it.
#[derive(Default)]
pub(crate) struct Oidc {
    flows: Mutex<HashMap<String, Flow>>,
    /// By issuer: the one people sign in through, and those key accounts trust. Every one was named by an
    /// administrator, so what a caller sends adds none.
    providers: Mutex<HashMap<String, Arc<Slot>>>,
}

impl Oidc {
    /// Forget the providers, so the next sign-in reads its own again. What a settings change does. A read under way
    /// ends in a slot nothing finds.
    pub(crate) fn forget(&self) {
        self.providers.lock().clear();
    }

    fn hold(&self, state: String, flow: Flow) {
        let mut flows = self.flows.lock();
        let now = Instant::now();
        flows.retain(|_, f| now.duration_since(f.started) < FLOW_LIFE);
        if flows.len() >= MOST_FLOWS
            && let Some(oldest) = flows.iter().min_by_key(|(_, f)| f.started).map(|(k, _)| k.clone())
        {
            flows.remove(&oldest);
        }
        flows.insert(state, flow);
    }

    /// The flow `state` names, once: a callback replayed finds nothing.
    fn take(&self, state: &str) -> Option<Flow> {
        let flow = self.flows.lock().remove(state)?;
        (flow.started.elapsed() < FLOW_LIFE).then_some(flow)
    }

    /// The provider for `issuer`, read now if it is not known or is stale. A stale one is kept while it cannot be
    /// read again, so a provider whose discovery is briefly down still signs people in with the keys it had, and is
    /// answered at once while another request reads it.
    async fn provider(&self, issuer: &str) -> Result<Known, String> {
        let slot = self.providers.lock().entry(issuer.to_string()).or_default().clone();
        if let Some(known) = slot.now() {
            return known;
        }
        let stale = slot.seen.lock().known.clone();
        let _reading = match (slot.reading.try_lock(), stale.clone()) {
            (Ok(reading), _) => reading,
            (Err(_), Some(stale)) => return Ok(stale),
            (Err(_), None) => slot.reading.lock().await,
        };
        // Whoever held the lock may have just read it.
        if let Some(known) = slot.now() {
            return known;
        }
        let read = read_provider(issuer).await;
        let mut seen = slot.seen.lock();
        match read {
            Ok(known) => {
                *seen = Seen {
                    known: Some(known.clone()),
                    failed: None,
                };
                Ok(known)
            }
            Err(error) => {
                seen.failed = Some((Instant::now(), error.clone()));
                let known = stale.ok_or_else(|| error.clone())?;
                tracing::warn!(name: "provider", target: "accounts", issuer = %issuer, error = %error, "the OIDC provider could not be read again; its last keys are kept");
                Ok(known)
            }
        }
    }

    /// The provider for `issuer`, as [`Oidc::provider`] reads it, and how it signs people in.
    async fn sign_in_provider(&self, issuer: &str) -> Result<(Known, SignIn), String> {
        let known = self.provider(issuer).await?;
        let sign_in = known.provider.sign_in.clone()?;
        Ok((known, sign_in))
    }
}

/// A token checked by `check` against `known`'s keys, which are read again if it names one they lack.
async fn verified<T>(known: &Known, check: impl Fn(&Jwks) -> Result<T, oidc::Refusal>) -> Result<T, Unverified> {
    let mut checked = check(&known.jwks());
    if let Err(oidc::Refusal::UnknownKey) = checked {
        known.read_keys_again().await.map_err(Unverified::KeysUnavailable)?;
        checked = check(&known.jwks());
    }
    checked.map_err(|refusal| Unverified::Refused(refusal.to_string()))
}

/// What finds the key account that trusts who `token` says it is (`store::trusted_as`), once the token is one that
/// identity's provider signed for the audience the account names. The provider is asked only about an identity some
/// account trusts, so a stranger's token sends the leader nowhere.
pub(crate) async fn proven(auth: &Auth, token: &str) -> Result<String, Box<Response>> {
    let unknown = |why: String| Box::new(refuse(StatusCode::UNAUTHORIZED, &why));
    let Some((issuer, subject)) = oidc::named_by(token) else {
        return Err(unknown("this key is not known".to_string()));
    };
    let found_by = trusted_as(&issuer, &subject);
    let (store, trusted) = (auth.store.clone(), found_by.clone());
    let audience = blocking(move || store.trusted_audience(&trusted)).await.map_err(|e| {
        Box::new(store_unavailable_because(
            "the identity a token names could not be looked up",
            &e,
        ))
    })?;
    let Some(audience) = audience else {
        return Err(unknown(format!(
            "no key account trusts the subject {:?} from the issuer {:?}",
            bounded(&subject),
            bounded(&issuer)
        )));
    };
    let unavailable = |why: String| {
        tracing::warn!(name: "provider", target: "accounts", issuer = %issuer, error = %why, "a provider token could not be checked");
        Box::new(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "this token's provider could not be read",
        ))
    };
    let known = auth.oidc.provider(&issuer).await.map_err(unavailable)?;
    let now_secs = now_millis() / 1000;
    match verified(&known, |jwks| {
        oidc::verify_token(token, jwks, &issuer, &audience, now_secs)
    })
    .await
    {
        Ok(_) => Ok(found_by),
        Err(Unverified::Refused(why)) => Err(unknown(why)),
        Err(Unverified::KeysUnavailable(why)) => Err(unavailable(why)),
    }
}

/// Why a token was not believed.
enum Unverified {
    /// The token is not one to believe.
    Refused(String),
    /// It names a key the provider's set could not be read for, so nothing is known of the token.
    KeysUnavailable(String),
}

impl std::fmt::Display for Unverified {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unverified::Refused(why) | Unverified::KeysUnavailable(why) => f.write_str(why),
        }
    }
}

/// Discovery for `issuer`, and the keys it names.
pub(crate) async fn read_provider(issuer: &str) -> Result<Known, String> {
    let client = oidc::client(issuer)?;
    let provider = oidc::discover(&client, issuer).await?;
    let jwks = oidc::fetch_jwks(&client, &provider.jwks_uri).await?;
    Ok(Known {
        client,
        provider,
        keys: Arc::new(Keys {
            held: Mutex::new(Arc::new(jwks)),
            again: Default::default(),
        }),
        read_at: Instant::now(),
    })
}

/// The cookie that binds a browser to the flow `state` names. One per flow, so a second sign-in started in another
/// tab leaves the first one's in place. `__Host-` where the session cookie is, for the same reason; `Lax`, because
/// the provider's redirect back is a top-level navigation from another site.
fn binding_cookie_name(auth: &Auth, state: &str) -> String {
    let tag: String = state.chars().take(16).collect();
    match auth.origin.secure {
        true => format!("__Host-smeltr_oidc_{tag}"),
        false => format!("smeltr_oidc_{tag}"),
    }
}

fn binding_cookie(auth: &Auth, state: &str, value: &str, max_age: u64) -> String {
    format!(
        "{}={value}; Path=/; HttpOnly; SameSite=Lax; Max-Age={max_age}{}",
        binding_cookie_name(auth, state),
        if auth.origin.secure { "; Secure" } else { "" }
    )
}

/// What the provider is told to send a person back to: the configured origin, the one registered with the provider.
/// A sign-in started at an alias was moved there first, so the browser holds the binding cookie the callback reads.
pub(crate) fn redirect_uri(auth: &Auth) -> String {
    format!("{}{CALLBACK_PATH}", auth.origin.value)
}

/// Whether this request reached the leader at one of its alias origins rather than the configured one. Judged by
/// the `Host` header against the aliases only, since a proxy may rewrite it to a name this leader does not know.
fn at_alias(auth: &Auth, headers: &HeaderMap) -> bool {
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let authority = |origin: &str| -> String {
        origin
            .split_once("://")
            .map_or(origin, |(_, rest)| rest)
            .to_ascii_lowercase()
    };
    let host = host.to_ascii_lowercase();
    host != authority(&auth.origin.value) && auth.origin.aliases.iter().any(|alias| authority(alias) == host)
}

/// Why a sign-in ended back at the GUI rather than in a session. The GUI says it in its own words; the detail is
/// in the leader's log, since it can describe the provider's configuration to whoever is asking.
#[derive(Clone, Copy)]
enum Ended {
    /// Not configured, or turned off.
    Unavailable,
    /// The provider could not be reached or answered with something unusable.
    Provider,
    /// The provider or the leader refused this person.
    Refused,
    /// The flow was unknown, stale, or started in another browser.
    Expired,
}

impl Ended {
    fn code(self) -> &'static str {
        match self {
            Ended::Unavailable => "unavailable",
            Ended::Provider => "provider",
            Ended::Refused => "refused",
            Ended::Expired => "expired",
        }
    }
}

/// Back to the GUI, saying why. Clears the binding cookie of the flow `state` names, when there is one.
fn back_to_gui(auth: &Auth, ended: Ended, state: Option<&str>) -> Response {
    let mut response = see_other(&format!("/?oidc={}", ended.code()));
    if let Some(state) = state {
        append_cookie(&mut response, &binding_cookie(auth, state, "", 0));
    }
    response
}

fn see_other(location: &str) -> Response {
    let mut response = StatusCode::SEE_OTHER.into_response();
    let headers = response.headers_mut();
    if let Ok(location) = HeaderValue::from_str(location) {
        headers.insert(header::LOCATION, location);
    }
    response
}

fn append_cookie(response: &mut Response, cookie: &str) {
    if let Ok(cookie) = HeaderValue::from_str(cookie) {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
}

/// The settings a sign-in or a refresh uses: OIDC turned on, with an issuer, a client id and a client secret.
struct Usable {
    issuer: String,
    client_id: String,
    client_secret: Secret,
    groups_claim: String,
}

/// The settings, read where a sign-in may start: enabled and complete. `None` otherwise.
async fn usable(auth: &Auth) -> Result<Option<Usable>, StoreError> {
    let store = auth.store.clone();
    blocking(move || {
        let settings = Settings::read(store.as_ref())?;
        let Some(client_secret) = settings.client_secret else {
            return Ok(None);
        };
        let complete = settings.enabled && !settings.issuer.is_empty() && !settings.client_id.is_empty();
        Ok(complete.then_some(Usable {
            issuer: settings.issuer,
            client_id: settings.client_id,
            client_secret,
            groups_claim: settings.groups_claim,
        }))
    })
    .await
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OfferedDto {
    /// Whether the sign-in screen offers OIDC sign-in.
    offered: bool,
}

/// `GET /api/auth/oidc`: whether a sign-in through the provider can start. Public, since the sign-in screen asks
/// before anyone is signed in. Says nothing about which provider.
pub(crate) async fn offered(State(auth): State<Auth>) -> Response {
    match usable(&auth).await {
        Ok(settings) => Envelope::ok(OfferedDto {
            offered: settings.is_some(),
        })
        .into_response(),
        Err(e) => store_unavailable_because("the OIDC settings could not be read", &e),
    }
}

/// `GET /api/auth/oidc/start`: send this browser to the provider.
///
/// Public, and a `GET`, because it is a link the sign-in screen follows. It changes nothing but the flows held.
pub(crate) async fn start(State(auth): State<Auth>, headers: HeaderMap) -> Response {
    if at_alias(&auth, &headers) {
        return see_other(&format!("{}{START_PATH}", auth.origin.value));
    }
    let settings = match usable(&auth).await {
        Ok(Some(settings)) => settings,
        Ok(None) => return back_to_gui(&auth, Ended::Unavailable, None),
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "the OIDC settings could not be read");
            return back_to_gui(&auth, Ended::Unavailable, None);
        }
    };
    let (_, sign_in) = match auth.oidc.sign_in_provider(&settings.issuer).await {
        Ok(read) => read,
        Err(e) => {
            tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %e, "the OIDC provider could not be read");
            return back_to_gui(&auth, Ended::Provider, None);
        }
    };
    let state = oidc::random_token();
    let nonce = oidc::random_token();
    let binding = oidc::random_token();
    let pkce = oidc::pkce();
    let url = oidc::authorize_url(
        &sign_in,
        &settings.client_id,
        &redirect_uri(&auth),
        &state,
        &nonce,
        &pkce.challenge,
    );
    let mut response = see_other(&url);
    append_cookie(
        &mut response,
        &binding_cookie(&auth, &state, &binding, FLOW_LIFE.as_secs()),
    );
    auth.oidc.hold(
        state,
        Flow {
            binding: crate::leader::auth::hash_secret(&binding),
            nonce,
            verifier: pkce.verifier,
            started: Instant::now(),
        },
    );
    response
}

#[derive(serde::Deserialize)]
pub(crate) struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

/// `GET /api/auth/oidc/callback`: the provider sending a person back.
///
/// Public, and a `GET` that issues a session, because that is how the provider returns. The flow it names must have
/// been started by this browser, so nobody can finish a sign-in somebody else began.
pub(crate) async fn callback(
    State(auth): State<Auth>,
    headers: HeaderMap,
    Query(query): Query<CallbackQuery>,
) -> Response {
    let Some(state) = query.state else {
        return back_to_gui(&auth, Ended::Expired, None);
    };
    let state = state.as_str();
    let Some(flow) = auth.oidc.take(state) else {
        return back_to_gui(&auth, Ended::Expired, Some(state));
    };
    let presented = crate::leader::api::gate::presented_token(&headers, &binding_cookie_name(&auth, state));
    if presented.map(|b| crate::leader::auth::hash_secret(&b)).as_deref() != Some(flow.binding.as_str()) {
        return back_to_gui(&auth, Ended::Expired, Some(state));
    }
    // Said only for a flow this browser started. Anyone can start one, so a refusal here costs what any refused
    // request costs: a log line.
    let refused = async |target: &str| {
        accounts::record_async(
            auth.store.clone(),
            &Actor::anonymous(),
            "login",
            &bounded(target),
            "refused",
        )
        .await;
        back_to_gui(&auth, Ended::Refused, Some(state))
    };
    if let Some(error) = query.error {
        tracing::warn!(name: "sign_in_refused", target: "accounts", provider_error = %bounded(&error), "the OIDC provider refused a sign-in");
        return refused("oidc").await;
    }
    let Some(code) = query.code else {
        return back_to_gui(&auth, Ended::Expired, Some(state));
    };

    // Read again: turned off while this person was at the provider ends the sign-in here.
    let settings = match usable(&auth).await {
        Ok(Some(settings)) => settings,
        Ok(None) => return back_to_gui(&auth, Ended::Unavailable, Some(state)),
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "the OIDC settings could not be read");
            return back_to_gui(&auth, Ended::Unavailable, Some(state));
        }
    };
    let (known, sign_in) = match auth.oidc.sign_in_provider(&settings.issuer).await {
        Ok(read) => read,
        Err(e) => {
            tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %e, "the OIDC provider could not be read");
            return back_to_gui(&auth, Ended::Provider, Some(state));
        }
    };
    let tokens = match oidc::exchange(
        &known.client,
        &sign_in,
        &settings.client_id,
        settings.client_secret.expose(),
        &redirect_uri(&auth),
        &code,
        &flow.verifier,
    )
    .await
    {
        Ok(tokens) => tokens,
        Err(e) => {
            tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %e, "an OIDC code could not be exchanged");
            return back_to_gui(&auth, Ended::Provider, Some(state));
        }
    };
    let (token, refresh_token) = (tokens.id_token, tokens.refresh_token);
    let expect = oidc::Expect {
        issuer: &settings.issuer,
        client_id: &settings.client_id,
        nonce: oidc::Nonce::Is(&flow.nonce),
        now_secs: now_millis() / 1000,
    };
    let claims = match verified(&known, |jwks| {
        oidc::verify_id_token(token.expose(), jwks, &expect, &settings.groups_claim)
    })
    .await
    {
        Ok(claims) => claims,
        Err(e) => {
            tracing::warn!(name: "sign_in_refused", target: "accounts", error = %e, "an OIDC ID token was refused");
            return refused(&settings.issuer).await;
        }
    };
    let store = auth.store.clone();
    let roles = match blocking(move || store.list_roles()).await {
        Ok(roles) => roles,
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "the roles could not be read");
            return back_to_gui(&auth, Ended::Unavailable, Some(state));
        }
    };
    if !admitted(&roles, &claims.groups) {
        // The groups as the provider sent them: the one place an administrator sees the names a role's groups must
        // match before anybody has been let in.
        tracing::warn!(
            name: "sign_in_refused", target: "accounts",
            subject = %bounded(&claims.subject),
            login = %fit_login(&claims).unwrap_or_default(),
            groups = %bounded(&claims.groups.join(", ")),
            "an OIDC sign-in is in no group that has a role"
        );
        return refused(&claims.subject).await;
    }

    let store = auth.store.clone();
    let issuer = settings.issuer.clone();
    let name = fit_display_name(claims.display_name(), &claims.subject);
    let subject = claims.subject.clone();
    let groups = claims.groups.clone();
    let login = fit_login(&claims);
    let signed_in = blocking(move || {
        let new_id = accounts::generate_user_id();
        let created = accounts::event_for(&Actor::system(), "account-create", &new_id, "ok");
        store.oidc_sign_in(
            OidcSignIn {
                issuer: &issuer,
                subject: &subject,
                display_name: &name,
                groups: &groups,
                login: login.as_deref(),
                new_id: &new_id,
                at: now_millis(),
            },
            &created,
        )
    })
    .await;
    let user = match signed_in {
        Ok(user) => user,
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "an OIDC sign-in could not be recorded");
            return back_to_gui(&auth, Ended::Unavailable, Some(state));
        }
    };
    // Let in whatever its roles give, nothing included: the required group decided who may sign in, and what
    // they may do is the gate's to decide on every request.
    if !user.enabled {
        return refused(&user.id).await;
    }
    let Some(issued) = auth.sessions.issue(&user.id, user.generation, false, Instant::now()) else {
        tracing::warn!(name: "sign_in_refused", target: "accounts", "too many sessions are open for an OIDC sign-in");
        return back_to_gui(&auth, Ended::Unavailable, Some(state));
    };
    if let Some(refresh_token) = refresh_token {
        let grant = Grant {
            refresh_token,
            nonce: flow.nonce.clone(),
            issuer: settings.issuer.clone(),
            client_id: settings.client_id.clone(),
        };
        auth.sessions.give_grant(&issued.token, grant, Instant::now());
    }
    accounts::record_async(
        auth.store.clone(),
        &Actor::account(&user.id, &user.display_name),
        "login",
        &user.id,
        "ok",
    )
    .await;
    let mut response = see_other("/");
    append_cookie(&mut response, &binding_cookie(&auth, state, "", 0));
    append_cookie(&mut response, &auth.origin.set_cookie(&issued.token));
    response
}

/// Refresh every OIDC session whose grant is `every` old, so what the provider says of each person now reaches the
/// gate. A provider that refuses a grant, or whose answer no longer admits the person, ends that session, and so does
/// a grant that can never be spent: OIDC turned off, or a provider or client other than the one configured. A
/// provider that cannot be reached leaves every session as it is, to be tried again one interval later.
pub(crate) async fn refresh_due(auth: &Auth, every: Duration) {
    let _pass = tracing::trace_span!(target: "accounts", "a background pass", task = "refresh OIDC sessions");
    let due = auth.sessions.due_grants(Instant::now(), every);
    if due.is_empty() {
        return;
    }
    let retry_all = |due: Vec<Due>| {
        for d in due {
            auth.sessions.retry_later(&d.key, Instant::now());
        }
    };
    let settings = match usable(auth).await {
        Ok(Some(settings)) => settings,
        Ok(None) => {
            for d in due {
                end_session(auth, &d, "OIDC is turned off").await;
            }
            return;
        }
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "the OIDC settings could not be read");
            return retry_all(due);
        }
    };
    let (due, unspendable): (Vec<Due>, Vec<Due>) = due
        .into_iter()
        .partition(|d| d.grant.issuer == settings.issuer && d.grant.client_id == settings.client_id);
    for d in unspendable {
        end_session(
            auth,
            &d,
            "the provider or client the session was issued by is no longer the one configured",
        )
        .await;
    }
    if due.is_empty() {
        return;
    }
    let (known, sign_in) = match auth.oidc.sign_in_provider(&settings.issuer).await {
        Ok(read) => read,
        Err(e) => {
            tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %e, "the OIDC provider could not be read");
            return retry_all(due);
        }
    };
    let store = auth.store.clone();
    let roles = match blocking(move || store.list_roles()).await {
        Ok(roles) => roles,
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "the roles could not be read");
            return retry_all(due);
        }
    };
    let mut due = due.into_iter();
    while let Some(d) = due.next() {
        let refreshed = oidc::refresh(
            &known.client,
            &sign_in,
            &settings.client_id,
            settings.client_secret.expose(),
            d.grant.refresh_token.expose(),
        )
        .await;
        match refreshed {
            Ok(refreshed) => refreshed_one(auth, &settings, &roles, &known, d, refreshed).await,
            Err(RefreshFailure::Refused(why)) => end_session(auth, &d, &why).await,
            Err(RefreshFailure::Unavailable(why)) => {
                // Every grant goes to the same provider, so the rest would wait out the same failure in turn.
                tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %why, "OIDC sessions could not be refreshed");
                auth.sessions.retry_later(&d.key, Instant::now());
                return retry_all(due.collect());
            }
        }
    }
}

/// Believe what a refresh answered for `d`'s session, or end it.
async fn refreshed_one(
    auth: &Auth,
    settings: &Usable,
    roles: &[Role],
    known: &Known,
    d: Due,
    refreshed: oidc::Refreshed,
) {
    let Some(token) = refreshed.id_token else {
        // Nothing new said of the person; the grant still stands.
        auth.sessions.renewed(&d.key, refreshed.refresh_token, Instant::now());
        return;
    };
    let expect = oidc::Expect {
        issuer: &settings.issuer,
        client_id: &settings.client_id,
        nonce: oidc::Nonce::AbsentOr(&d.grant.nonce),
        now_secs: now_millis() / 1000,
    };
    let claims = match verified(known, |jwks| {
        oidc::verify_id_token(token.expose(), jwks, &expect, &settings.groups_claim)
    })
    .await
    {
        Ok(claims) => claims,
        Err(Unverified::Refused(why)) => {
            return end_session(auth, &d, &format!("its refreshed ID token was refused: {why}")).await;
        }
        Err(Unverified::KeysUnavailable(why)) => {
            tracing::warn!(name: "provider", target: "accounts", issuer = %settings.issuer, error = %why, "the OIDC provider's keys could not be read");
            // Renewed rather than retried, so a refresh token the provider rotated is the one spent next time.
            return auth.sessions.renewed(&d.key, refreshed.refresh_token, Instant::now());
        }
    };
    if !admitted(roles, &claims.groups) {
        return end_session(auth, &d, "it is no longer in any group that has a role").await;
    }
    let store = auth.store.clone();
    let user_id = d.user_id.clone();
    let login = fit_login(&claims);
    let recorded = blocking(move || {
        let Some(identity) = store.oidc_identity_of(&user_id)? else {
            return Ok(false);
        };
        if identity.subject != claims.subject {
            return Ok(false);
        }
        store.oidc_refreshed(&user_id, &claims.groups, login.as_deref())?;
        Ok::<_, StoreError>(true)
    })
    .await;
    match recorded {
        Ok(true) => auth.sessions.renewed(&d.key, refreshed.refresh_token, Instant::now()),
        Ok(false) => end_session(auth, &d, "its refreshed ID token names somebody else").await,
        Err(e) => {
            tracing::error!(name: "identity_unavailable", target: "accounts", error = %e, "a refreshed OIDC sign-in could not be recorded");
            // Renewed rather than retried, so a refresh token the provider rotated is the one spent next time.
            auth.sessions.renewed(&d.key, refreshed.refresh_token, Instant::now());
        }
    }
}

/// End `d`'s session because of what its provider said, and say so in the audit.
async fn end_session(auth: &Auth, d: &Due, why: &str) {
    if auth.sessions.end(&d.key) {
        let (store, user_id) = (auth.store.clone(), d.user_id.clone());
        let user = blocking(move || store.get_user(&user_id))
            .await
            .ok()
            .flatten()
            .map(|u| u.display_name);
        tracing::info!(name: "session_ended", target: "accounts", user, user_id = %d.user_id, reason = %bounded(why), "an OIDC session ended at its provider");
        accounts::record_async(auth.store.clone(), &Actor::system(), "logout", &d.user_id, "ok").await;
    }
}

/// Whether `groups` lets a person in: one of them gives a role. A person given no role would hold nothing, and a
/// provider anyone can sign up to would otherwise let every one of its accounts in.
fn admitted(roles: &[Role], groups: &[String]) -> bool {
    !given_by(roles, groups).is_empty()
}

/// A name the provider sent, made one a git author line can hold: what git cannot hold becomes a space, as
/// `git.rs` does, so words stay apart. Never refused: the provider decides what people are called, and an
/// administrator can rename one afterwards.
fn fit_display_name(name: &str, subject: &str) -> String {
    let fit = |s: &str| -> String {
        s.chars()
            .map(|c| if unprintable(c) || c == '<' || c == '>' { ' ' } else { c })
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(128)
            .collect::<String>()
            .trim_end()
            .to_string()
    };
    let name = fit(name);
    if !name.is_empty() {
        return name;
    }
    match fit(subject) {
        s if s.is_empty() => "OIDC user".to_string(),
        s => s,
    }
}

/// What the provider calls the person, for the roster to tell OIDC accounts apart: their email, else their
/// preferred username, on one line and bounded, since the provider writes it.
fn fit_login(claims: &oidc::Claims) -> Option<String> {
    [&claims.email, &claims.preferred_username]
        .into_iter()
        .flatten()
        .map(|s| {
            s.chars()
                .map(|c| if unprintable(c) { ' ' } else { c })
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .take(256)
                .collect::<String>()
                .trim_end()
                .to_string()
        })
        .find(|s| !s.is_empty())
}

// -- settings -----------------------------------------------------------------

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SettingsDto {
    #[serde(flatten)]
    settings: Settings,
    /// Whether a client secret is stored. The secret itself is never sent back.
    client_secret_set: bool,
    /// What to register with the provider as the sign-in redirect.
    redirect_uri: String,
}

pub(crate) type OidcSettings = envelope::Settings<SettingsDto>;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PutSettings {
    enabled: bool,
    issuer: String,
    client_id: String,
    /// `None` keeps the stored secret while the issuer and client id stay the same; empty removes it.
    client_secret: Option<String>,
    #[serde(default)]
    groups_claim: String,
}

/// The settings as stored, with `refused` beside them when a write was: the form shows what to correct.
async fn answer(auth: &Auth, refused: Option<Refusal>) -> Envelope<OidcSettings> {
    let store = auth.store.clone();
    let read = blocking(move || Settings::read(store.as_ref())).await;
    let shown = read.map(|settings| SettingsDto {
        client_secret_set: settings.client_secret.is_some(),
        redirect_uri: redirect_uri(auth),
        settings,
    });
    Envelope::settings(shown, refused)
}

/// `GET /api/settings/oidc`.
pub(crate) async fn get_settings(State(auth): State<Auth>) -> Envelope<OidcSettings> {
    answer(&auth, None).await
}

/// The most a client id or claim name may be. Far beyond any provider's, and short enough to show.
const MOST_TEXT: usize = 256;

/// `PUT /api/settings/oidc`. Recorded with who set it and what changed, once the transaction that sets it commits; the
/// client secret is sealed before it is stored.
///
/// Turning sign-in on reads the provider and its keys first, so a setting that cannot work is refused here rather
/// than at the next person's sign-in.
pub(crate) async fn put_settings(
    State(auth): State<Auth>,
    axum::Extension(actor): axum::Extension<Actor>,
    Json(request): Json<PutSettings>,
) -> Response {
    write_settings(&auth, actor, request).await.into_response()
}

async fn write_settings(auth: &Auth, actor: Actor, request: PutSettings) -> Envelope<OidcSettings> {
    let refused = write(auth, actor, request).await.err();
    answer(auth, refused).await
}

async fn write(auth: &Auth, actor: Actor, request: PutSettings) -> Result<(), Refusal> {
    let invalid = |why: &str| Err(Refusal::invalid(why));
    let settings = Settings {
        enabled: request.enabled,
        issuer: request.issuer.trim().to_string(),
        client_id: request.client_id.trim().to_string(),
        client_secret: None,
        groups_claim: match request.groups_claim.trim() {
            "" => DEFAULT_GROUPS_CLAIM.to_string(),
            claim => claim.to_string(),
        },
    };
    let (issuer, client_id) = (&settings.issuer, &settings.client_id);
    if !issuer.is_empty() {
        oidc::check_issuer(issuer).map_err(Refusal::invalid)?;
    }
    if [client_id, &settings.groups_claim]
        .iter()
        .any(|text| text.len() > MOST_TEXT)
    {
        return invalid(&format!("a client id or claim is at most {MOST_TEXT} bytes"));
    }
    if request.client_secret.as_ref().is_some_and(|s| s.len() > 4096) {
        return invalid("a client secret is at most 4096 bytes");
    }

    let _one_at_a_time = auth.settings_writes.lock().await;
    let store = auth.store.clone();
    let was = blocking(move || Settings::read(store.as_ref())).await?;
    let secret = SecretSave::sent(
        request.client_secret,
        *issuer != was.issuer || *client_id != was.client_id,
    );
    if settings.enabled {
        if issuer.is_empty() || client_id.is_empty() || secret.held(was.client_secret.as_ref()).is_none() {
            return invalid("OIDC needs an issuer, a client id and a client secret");
        }
        if let Err(e) = read_provider(issuer).await.and_then(|known| known.provider.sign_in) {
            return invalid(&format!("the provider at {issuer} could not be read: {e}"));
        }
    }

    let what = accounts::changed(&[
        (settings.enabled && !was.enabled, "turned on"),
        (!settings.enabled && was.enabled, "turned off"),
        (*issuer != was.issuer, "issuer"),
        (*client_id != was.client_id, "client id"),
        (secret.changes(was.client_secret.as_ref()), "client secret"),
        (settings.groups_claim != was.groups_claim, "groups claim"),
    ]);
    let event = accounts::event_for(&actor, "oidc-change", &what, "ok");
    let store = auth.store.clone();
    let written = blocking(move || {
        let mut entries = vec![settings.entry()];
        entries.extend(secret.entry(store.as_ref(), SECRET_KEY)?);
        store.put_settings(&entries, Some(&event))
    })
    .await;
    auth.oidc.forget();
    written.map_err(Refusal::from)
}

/// Refresh OIDC sessions at their provider as each comes due, so a group change there reaches the gate within an
/// interval and a grant the provider has withdrawn ends its session.
pub async fn refresh_oidc_sessions(auth: Auth) {
    let every = crate::startup_config::oidc_refresh_interval();
    // Looked at more often than a grant comes due, so none waits much past its interval.
    let tick = every
        .min(std::time::Duration::from_secs(60))
        .max(std::time::Duration::from_millis(100));
    loop {
        tokio::time::sleep(tick).await;
        refresh_due(&auth, every).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn role(name: &str) -> Role {
        Role {
            name: name.to_string(),
            groups: vec![name.to_string()],
            areas: Default::default(),
        }
    }

    #[test]
    fn no_role_admits_nobody() {
        assert!(!admitted(&[], &[]));
        assert!(!admitted(&[], &["smeltr-admins".to_string()]));
    }

    #[test]
    fn a_role_admits_whoever_holds_its_group_exactly() {
        let roles = [role("/smeltr-admins"), role("smeltr-apps")];
        assert!(admitted(&roles, &["/smeltr-admins".to_string()]));
        assert!(admitted(&roles, &["other".to_string(), "smeltr-apps".to_string()]));
        assert!(!admitted(&roles, &["smeltr-admins".to_string()]));
        assert!(!admitted(&roles, &[]));
    }

    /// A role is given by its groups, never by its name: a role with no group admits nobody.
    #[test]
    fn a_roles_name_admits_nobody() {
        let mut admins = role("administrator");
        admins.groups.clear();
        assert!(!admitted(&[admins.clone()], &["administrator".to_string()]));
        admins.groups.push("smeltr-admins".to_string());
        assert!(admitted(&[admins], &["smeltr-admins".to_string()]));
    }

    /// A newline would end a commit's author line, and angle brackets would end its name. Both become a space, so
    /// the words either side stay apart.
    #[test]
    fn a_provider_name_is_made_one_git_can_hold() {
        assert_eq!(fit_display_name("Ada\nLovelace <x>", "s"), "Ada Lovelace x");
        assert_eq!(fit_display_name(" Ada \t\r\n Lovelace ", "s"), "Ada Lovelace");
        assert_eq!(fit_display_name("  ", "00u1abc"), "00u1abc");
        assert_eq!(fit_display_name("", "\n"), "OIDC user");
        assert_eq!(fit_display_name(&"é".repeat(200), "s").chars().count(), 128);
        assert_eq!(fit_display_name("Ada\u{202E}\u{200B}Lovelace", "s"), "Ada Lovelace");
    }

    fn claims(email: Option<&str>, preferred_username: Option<&str>) -> oidc::Claims {
        oidc::Claims {
            subject: "sub".to_string(),
            name: None,
            preferred_username: preferred_username.map(str::to_string),
            email: email.map(str::to_string),
            groups: Vec::new(),
        }
    }

    /// The email wins over the username, and one that is blank once made printable is as good as none.
    #[test]
    fn a_provider_login_is_the_email_else_the_username() {
        assert_eq!(fit_login(&claims(Some("ada@x"), Some("ada"))).as_deref(), Some("ada@x"));
        assert_eq!(fit_login(&claims(Some(" \n\t"), Some("ada"))).as_deref(), Some("ada"));
        assert_eq!(fit_login(&claims(None, Some(" a\r\nda "))).as_deref(), Some("a da"));
        assert_eq!(fit_login(&claims(None, Some("\u{7}"))), None);
        assert_eq!(fit_login(&claims(None, None)), None);
        assert_eq!(
            fit_login(&claims(Some("ada\u{202E}moc.x@"), None)).as_deref(),
            Some("ada moc.x@")
        );
        assert_eq!(
            fit_login(&claims(Some(&"é".repeat(300)), None))
                .unwrap()
                .chars()
                .count(),
            256
        );
    }
}
