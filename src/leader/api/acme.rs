//! A certificate ordered from a certificate authority over ACME, the settings that name the authority, and the
//! renewal that keeps it current.
//!
//! Behind the gate, beside the certificates routes: an ordered certificate is served the way an uploaded one is,
//! and the certificates page is where it shows.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;

use crate::core::time::now_millis;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::{Actor, SecretSave, StoredSettings};
use crate::leader::{accounts, acme, acme_dns, blocking, tls};

use crate::leader::api;
use crate::leader::api::certificates::{NO_TLS, Tls};
use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, refusing};

/// The one order a leader runs at a time, and the step it is on. An order runs on its own, past the request that
/// began it: a page reads where it is from the settings it reads anyway.
#[derive(Default)]
pub struct Ordering {
    one: Arc<tokio::sync::Mutex<()>>,
    progress: Arc<acme::Progress>,
}

#[derive(Clone)]
pub(crate) struct Acme {
    auth: Auth,
    tls: Option<Arc<Tls>>,
}

pub(crate) fn router(auth: Auth, tls: Option<Arc<Tls>>) -> axum::Router {
    let state = Acme {
        auth: auth.clone(),
        tls,
    };
    routes()
        .router
        .route_layer(axum::middleware::from_fn_with_state(
            auth,
            crate::leader::api::gate::require_principal,
        ))
        .with_state(state)
}

pub(crate) fn routes() -> Routes<Acme> {
    Routes::new()
        .route(
            "/api/settings/tls/acme",
            Methods::new()
                .get(
                    "Read the ACME settings and the last order",
                    "`ordering` is there while an order runs, and says which step it is on. \
                     `lastError` says why the last order failed. The certificate it orders is \
                     listed as `acme` in `GET /api/certificates`. The answer has no HMAC key and no \
                     API token. `eabHmacSet` and `cloudflareTokenSet` say whether one is stored.",
                    show,
                )
                .put(
                    "Set how the leader orders a certificate over ACME",
                    "This saves the settings and orders nothing. To order now, use `POST \
                     /api/settings/tls/acme/order`. While `enabled` is true, the leader renews the \
                     certificate it ordered.\n\n\
                     `directory` is the authority's directory URL. `challenge` is how the authority \
                     checks each of the `names`. For `tls-alpn-01`, port 443 of each name must \
                     reach the leader. For `http-01`, port 80 of each name must reach the leader. \
                     For `dns-01`, nothing has to reach the leader, but `cloudflareToken` must be \
                     an API token that can edit the DNS zones of the names. `keyType` cannot be \
                     `mldsa87`.\n\n\
                     Set `authority` to the root of a private authority, as PEM. Set `eabKeyId` and \
                     `eabHmac` if the authority gave them to you. If you leave out `eabHmac`, the \
                     stored one is kept, unless you change `directory` or `eabKeyId`. If you leave \
                     out `cloudflareToken`, the stored one is kept. To remove either, send it \
                     empty. If you leave out `dnsProvider`, the stored one is kept. Every other \
                     optional field that you leave out goes back to its default, so `names` becomes \
                     empty.",
                    put_settings,
                ),
        )
        .route(
            "/api/settings/tls/acme/order",
            Methods::new().post(
                "Order a certificate over ACME now",
                "The answer comes when the order has begun. To follow it, read `ordering` in \
                     `GET /api/settings/tls/acme` until it is null, then check `lastError`. The \
                     leader serves the certificate once it has it. If the certificate is from \
                     another authority, that starts a rotation, as in `PUT /api/settings/tls`.",
                refusing! { order,
                    409 => NO_TLS,
                    409 => "ACME is off. Turn it on with `PUT /api/settings/tls/acme`.",
                    409 => "An order is already running. Wait until `ordering` in `GET \
                        /api/settings/tls/acme` is null.",
                    422 => "Set `directory` and at least one of `names` with `PUT /api/settings/tls/acme` first.",
                },
            ),
        )
}

/// The settings, and what the last order left.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct AcmeDto {
    #[serde(flatten)]
    settings: acme::Settings,
    /// Whether an external account HMAC key is stored. The key itself is never sent back.
    eab_hmac_set: bool,
    /// Whether a Cloudflare API token is stored. The token itself is never sent back.
    cloudflare_token_set: bool,
    /// Where an authority's HTTP-01 challenge is answered, for a page saying what has to reach this leader.
    http_port: u16,
    /// The dates of the certificate the last order stored.
    not_after_millis: Option<i64>,
    renew_after_millis: Option<i64>,
    last_attempt_millis: Option<i64>,
    last_error: Option<String>,
    /// How long an order may take before it is given up on, by challenge, for a page saying how long to wait.
    order_within_secs: std::collections::BTreeMap<&'static str, u64>,
    /// The order running now, if one is.
    ordering: Option<OrderingDto>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct OrderingDto {
    step: acme::Step,
    since_millis: i64,
}

async fn settings(auth: &Auth) -> Result<acme::Settings, String> {
    let store = auth.store.clone();
    blocking(move || acme::Settings::read(store.as_ref()))
        .await
        .map_err(|e| e.to_string())
}

async fn read(state: &Acme) -> Result<AcmeDto, String> {
    let settings = settings(&state.auth).await?;
    let issued = match &state.tls {
        Some(serving) => acme::state(&serving.dir)?,
        None => acme::State::default(),
    };
    Ok(AcmeDto {
        eab_hmac_set: settings.eab_hmac.is_some(),
        cloudflare_token_set: settings.cloudflare_token.is_some(),
        settings,
        http_port: crate::startup_config::acme_http_port(),
        not_after_millis: issued.not_after_millis,
        renew_after_millis: issued.renew_after_millis,
        last_attempt_millis: issued.last_attempt_millis,
        last_error: issued.last_error.map(|e| e.to_string()),
        order_within_secs: acme::Challenge::ALL
            .iter()
            .map(|c| (c.as_str(), c.order_within().as_secs()))
            .collect(),
        ordering: state
            .tls
            .as_ref()
            .and_then(|serving| serving.ordering.progress.now())
            .map(|(step, since_millis)| OrderingDto { step, since_millis }),
    })
}

async fn answer(state: &Acme) -> Result<Envelope<AcmeDto>, Refusal> {
    read(state).await.map(Envelope::ok).map_err(Refusal::unavailable)
}

/// `GET /api/settings/tls/acme`.
async fn show(State(state): State<Acme>) -> Result<Envelope<AcmeDto>, Refusal> {
    answer(&state).await
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PutSettings {
    enabled: bool,
    directory: String,
    #[serde(default)]
    contact: String,
    #[serde(default)]
    names: Vec<String>,
    challenge: acme::Challenge,
    #[serde(default)]
    authority: String,
    #[serde(default)]
    eab_key_id: String,
    /// `None` keeps the stored key; empty removes it.
    eab_hmac: Option<String>,
    /// `None` keeps the stored provider.
    #[serde(default)]
    dns_provider: Option<acme_dns::Kind>,
    #[serde(default)]
    key_type: tls::KeyType,
    /// `None` keeps the stored token; empty removes it.
    #[serde(default)]
    cloudflare_token: Option<String>,
}

/// The most a directory URL, a contact or a name may be; an authority bundle is bounded apart.
const MOST_TEXT: usize = 1024;
const MOST_AUTHORITY: usize = 64 * 1024;

/// `PUT /api/settings/tls/acme`. Recorded with who set it and what changed, once the transaction that sets it commits.
async fn put_settings(
    State(state): State<Acme>,
    actor: axum::Extension<Actor>,
    Json(request): Json<PutSettings>,
) -> Result<Envelope<AcmeDto>, Refusal> {
    write(&state, &actor, request).await?;
    answer(&state).await
}

async fn write(state: &Acme, actor: &Actor, request: PutSettings) -> Result<(), Refusal> {
    let invalid = |why: &str| Err(Refusal::invalid(why));
    let mut new = acme::Settings {
        enabled: request.enabled,
        directory: request.directory.trim().to_string(),
        contact: request.contact.trim().to_string(),
        names: request
            .names
            .iter()
            .map(|n| n.trim().to_ascii_lowercase())
            .filter(|n| !n.is_empty())
            .collect(),
        challenge: request.challenge,
        authority: request.authority.trim().to_string(),
        eab_key_id: request.eab_key_id.trim().to_string(),
        eab_hmac: None,
        dns_provider: request.dns_provider.unwrap_or_default(),
        cloudflare_token: None,
        key_type: request.key_type,
    };
    let acme::Settings { directory, names, .. } = &new;
    let texts = [directory, &new.contact, &new.eab_key_id];
    if texts.into_iter().chain(names).any(|text| text.len() > MOST_TEXT) {
        return invalid(&format!(
            "a directory URL, contact, name or key id is at most {MOST_TEXT} bytes"
        ));
    }
    if new.authority.len() > MOST_AUTHORITY {
        return invalid(&format!("the authority is at most {} KiB", MOST_AUTHORITY / 1024));
    }
    if request.eab_hmac.as_ref().is_some_and(|k| k.len() > MOST_TEXT) {
        return invalid("an external account key is at most 1024 bytes");
    }
    if request.cloudflare_token.as_ref().is_some_and(|k| k.len() > MOST_TEXT) {
        return invalid("an API token is at most 1024 bytes");
    }
    if new.challenge == acme::Challenge::Dns01
        && let Some(ip) = names.iter().find(|name| name.parse::<std::net::IpAddr>().is_ok())
    {
        return invalid(&format!("DNS-01 cannot prove an IP address: {ip}"));
    }
    // Let's Encrypt, the directory the page offers by name, accepts only RSA, ECDSA P-256 and ECDSA P-384 keys
    // (https://letsencrypt.org/docs/integration-guide/, "Supported Key Algorithms").
    if new.key_type == tls::KeyType::MlDsa87 {
        return invalid("an ACME order's key must be ECDSA P-384, ECDSA P-256 or RSA 3072");
    }
    if !directory.is_empty() && !directory.starts_with("https://") {
        return invalid("the directory is an https:// URL");
    }
    if names
        .iter()
        .any(|name| name.contains(',') || name.contains(char::is_whitespace))
    {
        return invalid("a name carries no comma or space");
    }
    if new.enabled {
        acme::orderable(directory, names).map_err(Refusal::invalid)?;
    }
    if !new.authority.is_empty() {
        tls::describe_each(new.authority.as_bytes(), "the authority").map_err(Refusal::invalid)?;
    }

    let _ordered = state.auth.settings_writes.lock().await;
    let was = settings(&state.auth).await.map_err(Refusal::unavailable)?;
    let dns_provider = request.dns_provider.unwrap_or(was.dns_provider);
    new.dns_provider = dns_provider;
    // The external account key is the directory's, under its key id; the token is the DNS provider's.
    let hmac = SecretSave::sent(
        request.eab_hmac,
        new.directory != was.directory || new.eab_key_id != was.eab_key_id,
    );
    let token = SecretSave::sent(request.cloudflare_token, dns_provider != was.dns_provider);
    if new.enabled
        && new.challenge == acme::Challenge::Dns01
        && dns_provider == acme_dns::Kind::Cloudflare
        && token.held(was.cloudflare_token.as_ref()).is_none()
    {
        return invalid("DNS-01 through Cloudflare needs an API token");
    }
    let what = accounts::changed(&[
        (new.enabled && !was.enabled, "turned on"),
        (!new.enabled && was.enabled, "turned off"),
        (new.directory != was.directory, "directory"),
        (new.contact != was.contact, "contact"),
        (new.names != was.names, "names"),
        (new.challenge != was.challenge, "challenge"),
        (new.authority != was.authority, "authority"),
        (new.eab_key_id != was.eab_key_id, "external account key id"),
        (hmac.changes(was.eab_hmac.as_ref()), "external account key"),
        (dns_provider != was.dns_provider, "DNS provider"),
        (token.changes(was.cloudflare_token.as_ref()), "Cloudflare API token"),
    ]);
    let event = accounts::event_for(actor, "acme-change", &what, "ok");
    let store = state.auth.store.clone();
    let written = blocking(move || {
        let mut entries = vec![new.entry()];
        entries.extend(hmac.entry(store.as_ref(), acme::EAB_HMAC_KEY)?);
        entries.extend(token.entry(store.as_ref(), acme::CLOUDFLARE_TOKEN_KEY)?);
        store.put_settings(&entries, Some(&event))
    })
    .await;
    written.map_err(|e| Refusal::unavailable(e.to_string()))
}

/// `POST /api/settings/tls/acme/order`: begin ordering a certificate, served once issued, and answer the settings
/// with the step it is on. Where an order already runs, that one goes on and nothing else begins.
///
/// What a renewal does on its own, begun while somebody watches: the failure an authority answers with is theirs
/// to read, as the last error the settings carry.
async fn order(
    State(state): State<Acme>,
    actor: axum::Extension<Actor>,
    headers: axum::http::HeaderMap,
) -> Result<Envelope<AcmeDto>, Refusal> {
    let serving = api::certificates::serving_tls(state.tls.as_ref())?;
    let settings = settings(&state.auth).await.map_err(Refusal::unavailable)?;
    if !settings.enabled {
        return Err(Refusal::conflict("ACME is turned off. Turn it on before ordering."));
    }
    acme::orderable(&settings.directory, &settings.names).map_err(Refusal::invalid)?;
    let Ok(one) = serving.ordering.one.clone().try_lock_owned() else {
        return Err(Refusal::conflict(ALREADY_ORDERING));
    };
    let required = api::certificates::must_serve(&serving, &headers);
    // Said before the answer, so the page it goes to shows the order running.
    serving.ordering.progress.set(acme::Step::Account);
    let auth = state.auth.clone();
    tokio::spawn(async move {
        let _one = one;
        let _ = run(&auth, &serving, &settings, &actor, &required, true).await;
    });
    answer(&state).await
}

const ALREADY_ORDERING: &str = "A certificate is already being ordered. Wait for that order to finish.";
const TURNED_OFF: &str = "ACME was turned off while this order ran, so its certificate was not installed.";
const SETTINGS_MOVED: &str = "The names, directory or challenge changed while this order ran, so its certificate \
                              was not installed. Get a certificate again.";

/// Clears the step said when it is dropped, however the order ended, a panic included.
struct Cleared<'a>(&'a acme::Progress);

impl Drop for Cleared<'_> {
    fn drop(&mut self) {
        self.0.clear();
    }
}

/// `settings_writes`, saying so when it has to wait: an order writes only once issued, under the lock every
/// change to the certificate settings takes.
async fn settings_writes<'a>(auth: &'a Auth, progress: &acme::Progress) -> tokio::sync::MutexGuard<'a, ()> {
    match auth.settings_writes.try_lock() {
        Ok(held) => held,
        Err(_) => {
            progress.set(acme::Step::Queued);
            tracing::info!(name: "queued", target: "certificates", "waiting for another change to the settings to finish");
            auth.settings_writes.lock().await
        }
    }
}

/// One order, start to finish, under `serving.ordering`'s one at a time: ordered, then under `settings_writes`
/// recorded, stored in the list, and where `serve` says to, served or rotated to. A failure is recorded in the state
/// the page reads. Its steps are said as it goes.
async fn run(
    auth: &Auth,
    serving: &Arc<Tls>,
    settings: &acme::Settings,
    actor: &Actor,
    required: &[String],
    serve: bool,
) -> Result<(), String> {
    let now_ms = now_millis();
    tracing::info!(name: "order_started", target: "certificates", names = %settings.names.join(","), challenge = settings.challenge.as_str(), "ordering a certificate");
    let progress = &serving.ordering.progress;
    let _cleared = Cleared(progress);
    progress.set(acme::Step::Account);
    let mut outcome = order_once(auth, serving, settings, actor, required, serve, now_ms).await;
    if outcome.is_ok() {
        tracing::info!(name: "order_issued", target: "certificates", names = %settings.names.join(","), "the certificate authority issued a certificate");
    }
    if let Err(e) = &outcome {
        let _writes = settings_writes(auth, progress).await;
        if let Err(e) = acme::failed(&serving.dir, now_ms, &settings.directory, e) {
            outcome = Err(e);
        }
    }
    outcome
}

async fn order_once(
    auth: &Auth,
    serving: &Arc<Tls>,
    settings: &acme::Settings,
    actor: &Actor,
    required: &[String],
    serve: bool,
    now_ms: i64,
) -> Result<(), String> {
    let progress = &serving.ordering.progress;
    let issuer = acme::Directory::new(settings.clone(), &serving.dir).reporting(progress.clone());
    let publishing;
    let prover: &dyn acme::Prover = match settings.challenge {
        acme::Challenge::Dns01 => {
            publishing = acme_dns::publishing(settings)?.reporting(progress.clone());
            &publishing
        }
        acme::Challenge::TlsAlpn01 | acme::Challenge::Http01 => serving.proving.as_ref(),
    };
    let mut issued = acme::order(&serving.dir, settings, &issuer, prover, &serving.names, required).await?;
    // What is served may have moved while the authority took its time; asked again where nothing else moves it.
    let _writes = settings_writes(auth, progress).await;
    progress.set(acme::Step::Installing);
    let now = self::settings(auth).await?;
    if !now.enabled {
        return Err(TURNED_OFF.to_string());
    }
    if (&now.names, &now.directory, now.challenge) != (&settings.names, &settings.directory, settings.challenge) {
        return Err(SETTINGS_MOVED.to_string());
    }
    acme::against_served(&serving.dir, &mut issued)?;
    issued.rotates &= serve;
    // Recorded before anything is served, as an upload is: a switch of root as the rotation it begins, against
    // the root being left; a certificate served at once against itself.
    let (what, subject) = if issued.rotates {
        (
            "authority-rotation-begun",
            api::certificates::root_in_force(&serving.dir)?,
        )
    } else {
        ("certificate-ordered", issued.certificate.fingerprint.clone())
    };
    api::certificates::record(auth, actor, what, &subject).await;
    let store = auth.store.clone();
    let listed = issued.clone();
    let entry = blocking(move || acme::list(store.as_ref(), &listed)).await?;
    // At once under the root in force, else as the rotation a certificate under another root begins.
    if issued.rotates {
        tls::begin_supplied_rotation(&serving.dir, &entry, &serving.names, required, now_ms)?;
    } else if serve {
        tls::serve(&serving.dir, &entry, &serving.names, required)?;
    }
    acme::succeeded(&serving.dir, settings, &issued, now_ms)
}

/// How often a renewal is looked for. A certificate is renewed two thirds through its life, which is weeks away
/// for any authority's; an hour is for the retry after a failure.
pub(crate) const RENEWAL_TICK: Duration = Duration::from_secs(60 * 60);

/// Orders a renewal where one is due. Nothing while ordering is off, or while a renewal would have to wait for a
/// rotation to finish.
pub(crate) async fn renew_if_due(auth: &Auth, serving: &Arc<Tls>) {
    let settings = match settings(auth).await {
        Ok(settings) => settings,
        Err(e) => {
            tracing::warn!(name: "settings_unreadable", target: "certificates", error = %e, "could not read the ACME settings");
            return;
        }
    };
    if !settings.enabled || acme::orderable(&settings.directory, &settings.names).is_err() {
        return;
    }
    // An order somebody began is the renewal, or will be retried at the next tick.
    let Ok(_one) = serving.ordering.one.clone().try_lock_owned() else {
        return;
    };
    let now_ms = now_millis();
    let (due, served) = match (acme::state(&serving.dir), acme::source(&serving.dir)) {
        (Ok(state), Ok(source)) => (acme::renews(&state, now_ms), source == acme::Source::Acme),
        (Err(e), _) | (_, Err(e)) => {
            tracing::warn!(name: "state_unreadable", target: "certificates", error = %e, "could not read what the last order left");
            return;
        }
    };
    // An order a regenerated key cannot open is ordered again at once, as an issued certificate is issued again.
    let store = auth.store.clone();
    let unopenable = blocking(move || store.key_standing()).await.is_ok_and(|standing| {
        (standing.unopenable).contains(&crate::leader::store::Unopenable::Certificate(acme::ENTRY.to_string()))
    });
    if !due && !unopenable {
        return;
    }
    let required: Vec<String> = serving.from_inside.iter().cloned().collect();
    let _ = run(auth, serving, &settings, &Actor::system(), &required, served).await;
}
