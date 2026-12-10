//! Telling people of warnings where they already look: each alert channel is a webhook or a mailbox, and is told
//! when a warning it takes is raised and again when it clears.
//!
//! The leader looks on its own timer, so a fleet whose workers have all gone silent is still told. Each look reads
//! the catalog, works out what each channel should know, and compares that with what the channel was told
//! (`alerts_told` in the store). A row is written only once the channel took the send, so a send that failed is
//! made again on the next look, and a restarted leader neither repeats nor drops one.

use crate::core::time::{DateTime, now_millis};
use crate::format::bytes_text::BytesForm;
use crate::sync::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};

use super::envelope::{Envelope, Refusal};
use super::secrets::Secret;
use super::store::{Actor, AlertTold, SecretSave, Store, StoreError};
use super::warnings::{Condition, Section, Warning};
use super::{AppState, run_store};

/// How often the leader looks, and so how soon a failed send is made again.
const EVERY: Duration = Duration::from_secs(60);

/// How long one send may take, its answer included.
const TIMEOUT: Duration = Duration::from_secs(10);

/// The setting the channels are kept in, as JSON.
const CHANNELS_KEY: &str = "alerts.channels";

/// The setting a webhook's secret header value is sealed under.
pub(crate) fn secret_key(channel: &str) -> String {
    format!("alerts.channel.{channel}.secret")
}

/// What a webhook's sealed secret is called on the page: PagerDuty's is its routing key.
fn secret_name(format: Format) -> &'static str {
    match format {
        Format::PagerDuty => "routing key",
        _ => "secret header value",
    }
}

/// The channel's sealed secret, as the page names it: `<channel>: <secret_name>`. `None` for an email channel.
pub(crate) fn secret_label(channel: &Channel) -> Option<String> {
    match &channel.kind {
        Kind::Webhook { format, .. } => Some(format!("{}: {}", channel.name, secret_name(*format))),
        Kind::Email { .. } => None,
    }
}

/// The setting the mail server is kept in, as JSON.
const MAIL_KEY: &str = "alerts.mail";

/// The setting the mail server's password is sealed under.
pub(crate) const MAIL_PASSWORD_KEY: &str = "alerts.mail.password";

/// The one mail server every email channel sends through.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Mail {
    /// Off, no email is sent, and what email channels would be told waits until it is on.
    enabled: bool,
    host: String,
    port: u16,
    encryption: Encryption,
    from: String,
    /// Who to sign in as. `None` sends without signing in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    username: Option<String>,
}

/// How the connection to the mail server is encrypted. Always encrypted: the password and what is sent cross it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Encryption {
    /// Plain at first, then upgraded; refused if the server cannot upgrade. Usually port 587.
    StartTls,
    /// TLS from the first byte. Usually port 465.
    Tls,
}

/// The mail server as stored, when one is and it is on.
fn mail(store: &Store) -> Result<Option<Mail>, StoreError> {
    let Some(text) = store.setting(MAIL_KEY)? else {
        return Ok(None);
    };
    let mail: Mail = serde_json::from_str(&text).map_err(|e| StoreError::failed(format!("{MAIL_KEY}: {e}")))?;
    Ok(mail.enabled.then_some(mail))
}

/// One place warnings are sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Channel {
    /// Names the channel in the store and in its sealed secret. Its name can change; this cannot.
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) kind: Kind,
    /// The groups whose warnings it takes. `None` takes every group's, and the warnings about the leader itself,
    /// which name no group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) groups: Option<Vec<String>>,
    /// Whether it is sent a warning's message, which can quote a source's or destination's error and so a
    /// record's values.
    #[serde(default)]
    pub(crate) include_message: bool,
    /// The catalog entries it takes.
    #[serde(default)]
    pub(crate) conditions: Vec<Condition>,
    /// Epoch milliseconds until which it is sent nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) muted_until: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum Kind {
    #[serde(rename_all = "camelCase")]
    Webhook {
        url: String,
        format: Format,
        /// The header that carries the channel's sealed secret, when it has one. PagerDuty has none: its secret is
        /// the routing key, in the body.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        secret_header: Option<String>,
    },
    Email {
        to: Vec<String>,
    },
}

/// What a webhook's body looks like.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Format {
    /// Each warning as a JSON object, its fields as the catalog names them.
    GenericJson,
    /// A Slack incoming webhook's message.
    Slack,
    /// A Microsoft Teams workflow's adaptive card.
    Teams,
    /// A PagerDuty Events API v2 event, which opens an incident and resolves it. The channel's secret is its
    /// routing key, sent in the body rather than as a header.
    PagerDuty,
}

/// A send that failed, kept until the channel takes one, for the channel's own warning and the page.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Failing {
    /// The channel's name when it failed.
    pub(crate) channel: String,
    /// When the first send in this run of failures failed.
    pub(crate) since: i64,
    /// When the last one did.
    last: i64,
    pub(crate) message: crate::logs::Noted,
}

/// What the leader holds about its alerts between looks.
#[derive(Default)]
pub struct Alerts {
    failing: Mutex<HashMap<String, Failing>>,
    /// Wakes the timer when the channels change, so a new channel is told at once.
    settings_changed: tokio::sync::Notify,
}

impl Alerts {
    fn held(&self) -> crate::sync::MutexGuard<'_, HashMap<String, Failing>> {
        self.failing.lock()
    }

    /// Each channel whose last send failed, by id.
    pub(crate) fn failing(&self) -> BTreeMap<String, Failing> {
        self.held().iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    /// Record that `channel` did not take a send, and log why, once for each new reason: a channel that stays down
    /// for the same reason is not logged again every look.
    fn failed(&self, channel: &Channel, why: String, now: DateTime) {
        let mut held = self.held();
        let (since, message) = match held.remove(&channel.id) {
            Some(was) if *was.message == why => (was.since, was.message),
            was => {
                let message = crate::noted!(
                    name: "send_failed", target: "alerts",
                    "an alert channel did not take what was sent",
                    why,
                    channel = %channel.name
                );
                (was.map_or(now.as_millis(), |w| w.since), message)
            }
        };
        let failing = Failing {
            channel: channel.name.clone(),
            since,
            last: now.as_millis(),
            message,
        };
        held.insert(channel.id.clone(), failing);
    }

    fn took(&self, channel: &str) {
        self.held().remove(channel);
    }

    /// Forget the failures of channels that are gone.
    fn keep(&self, ids: &[String]) {
        self.held().retain(|id, _| ids.contains(id));
    }
}

/// The channels as stored. None stored is none at all.
pub(crate) fn channels(store: &Store) -> Result<Vec<Channel>, StoreError> {
    match store.setting(CHANNELS_KEY)? {
        None => Ok(Vec::new()),
        Some(text) => serde_json::from_str(&text).map_err(|e| StoreError::failed(format!("{CHANNELS_KEY}: {e}"))),
    }
}

/// Names one warning across looks: the catalog entry and what it is about. Its start and message are left out, so a
/// warning whose message changes is the same warning. Two parts are added only where they apply: the log line the
/// warning is about, and, for a warning one subject can raise more than once at a time (senders crossing at different
/// readings), when it crossed. A key made before those parts existed is therefore unchanged.
fn key(w: &Warning) -> String {
    let line = w.r#type.as_ref().map(|kind| (&w.class, kind));
    let mut key = serde_json::json!([w.condition, w.subject_kind, w.group, w.subject_id, line]);
    if let (Some(crossed), Some(parts)) = (w.crossed_millis, key.as_array_mut()) {
        parts.push(crossed.into());
    }
    key.to_string()
}

/// Whether `channel` takes `w`.
fn takes(channel: &Channel, w: &Warning) -> bool {
    channel.conditions.contains(&w.condition)
        && match (&channel.groups, &w.group) {
            (None, _) => true,
            (Some(groups), Some(group)) => groups.contains(group),
            (Some(_), None) => false,
        }
}

/// The warning as `channel` is told of it: its message only where the channel takes messages.
fn body(channel: &Channel, w: &Warning) -> serde_json::Value {
    let mut value = serde_json::to_value(w).unwrap_or_default();
    if let Some(fields) = value.as_object_mut()
        && !channel.include_message
    {
        fields.remove("message");
    }
    value
}

/// What one look must tell one channel.
#[derive(Debug, Default, PartialEq)]
struct Changes {
    /// Warnings it takes and has not been told of, as rows to write once it takes them.
    raised: Vec<AlertTold>,
    /// Warnings it was told of that no longer hold.
    cleared: Vec<AlertTold>,
    /// Warnings it was told of that cleared while it is muted: forgotten without telling it.
    dropped: Vec<AlertTold>,
}

/// What `channel` must be told at `now`, given the warnings that hold and what every channel was told. A muted
/// channel is told nothing: what clears meanwhile is forgotten, and once the mute ends, what then holds is told.
fn changes(channel: &Channel, now: DateTime, warnings: &[Warning], told: &[AlertTold]) -> Changes {
    let muted = channel.muted_until.is_some_and(|until| until > now.as_millis());
    let told: HashMap<&str, &AlertTold> = told
        .iter()
        .filter(|t| t.channel == channel.id)
        .map(|t| (t.warning.as_str(), t))
        .collect();
    let mut wanted = BTreeMap::new();
    for w in warnings.iter().filter(|w| takes(channel, w)) {
        wanted.entry(key(w)).or_insert(w);
    }
    let raised = wanted
        .iter()
        .filter(|(k, _)| !told.contains_key(k.as_str()))
        .map(|(k, w)| AlertTold {
            channel: channel.id.clone(),
            warning: k.clone(),
            told_at: now.as_millis(),
            body: body(channel, w).to_string(),
        })
        .collect();
    let mut cleared: Vec<AlertTold> = told
        .iter()
        .filter(|(k, _)| !wanted.contains_key(**k))
        .map(|(_, t)| (*t).clone())
        .collect();
    cleared.sort_by(|a, b| a.warning.cmp(&b.warning));
    // One that still holds but the channel no longer takes, since its groups or issues changed, has not cleared: it
    // is forgotten, so a paging tool is not told an incident it holds open is over.
    let standing: std::collections::HashSet<String> = warnings.iter().map(key).collect();
    let (untaken, cleared): (Vec<AlertTold>, Vec<AlertTold>) =
        cleared.into_iter().partition(|t| standing.contains(&t.warning));
    match muted {
        true => Changes {
            raised: Vec::new(),
            cleared: Vec::new(),
            dropped: [cleared, untaken].concat(),
        },
        false => Changes {
            raised,
            cleared,
            dropped: untaken,
        },
    }
}

/// Whether a send says a warning was raised or has cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Status {
    Raised,
    Cleared,
    /// Sent from the page to check a channel. About no warning.
    Test,
}

/// One line that says what changed, for a reader rather than a program: the issue as the Issues page names it, its
/// subject and group, and the message where the channel takes it.
fn summary(status: Status, body: &serde_json::Value) -> String {
    let label = serde_json::from_value::<Condition>(body["condition"].clone()).map_or("Issue", Condition::label);
    let mut line = match status {
        Status::Raised => format!("{label}: {}", body["subjectId"].as_str().unwrap_or_default()),
        Status::Cleared => format!("Cleared: {label}: {}", body["subjectId"].as_str().unwrap_or_default()),
        Status::Test => return "Test from Smeltr.".to_string(),
    };
    if let Some(group) = body["group"].as_str() {
        line.push_str(&format!(" in worker group {group}"));
    }
    if let Some(message) = body["message"].as_str() {
        line.push_str(&format!(". {message}"));
    }
    line
}

/// A webhook's body for one change, in `format`. `routing_key` is a PagerDuty channel's secret.
fn webhook_body(format: Format, status: Status, told: &AlertTold, routing_key: Option<&str>) -> serde_json::Value {
    let mut value: serde_json::Value = serde_json::from_str(&told.body).unwrap_or_default();
    match format {
        Format::GenericJson => {
            if let Some(fields) = value.as_object_mut() {
                fields.insert("status".into(), serde_json::json!(status));
                fields.insert("key".into(), serde_json::json!(told.warning));
            }
            value
        }
        Format::Slack => serde_json::json!({ "text": summary(status, &value) }),
        Format::Teams => serde_json::json!({
            "type": "message",
            "attachments": [{
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": {
                    "type": "AdaptiveCard",
                    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                    "version": "1.4",
                    "body": [{ "type": "TextBlock", "text": summary(status, &value), "wrap": true }],
                },
            }],
        }),
        Format::PagerDuty => {
            let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, told.warning.as_bytes());
            let dedup_key = BytesForm::Hex.text(digest.as_ref());
            let severity = match value["severity"].as_str() {
                Some("failed") => "critical",
                Some("info") => "info",
                _ => "warning",
            };
            let action = match status {
                Status::Raised | Status::Test => "trigger",
                Status::Cleared => "resolve",
            };
            serde_json::json!({
                "routing_key": routing_key.unwrap_or_default(),
                "event_action": action,
                "dedup_key": dedup_key,
                "payload": {
                    "summary": summary(if status == Status::Test { status } else { Status::Raised }, &value),
                    "source": "smeltr",
                    "severity": severity,
                    "custom_details": value,
                },
            })
        }
    }
}

/// Why a send was not taken.
#[derive(Debug)]
enum Unsent {
    /// The far end asked to be sent it later (429): it is busy, not failing, so the channel is not marked failing.
    Later(String),
    Failed(String),
}

impl From<String> for Unsent {
    fn from(why: String) -> Self {
        Unsent::Failed(why)
    }
}

impl From<&str> for Unsent {
    fn from(why: &str) -> Self {
        Unsent::Failed(why.to_string())
    }
}

impl From<Unsent> for String {
    fn from(unsent: Unsent) -> Self {
        match unsent {
            Unsent::Later(why) | Unsent::Failed(why) => why,
        }
    }
}

/// How a webhook carries its channel's sealed secret.
#[derive(Clone, Copy)]
enum Carried<'a> {
    /// In the named header.
    Header(&'a str, &'a str),
    /// As PagerDuty's routing key.
    RoutingKey(&'a str),
}

impl<'a> Carried<'a> {
    /// `value` as the webhook carries it; `None` where it carries no secret.
    fn of(format: Format, secret_header: Option<&'a str>, value: &'a str) -> Option<Carried<'a>> {
        match format {
            Format::PagerDuty => Some(Carried::RoutingKey(value)),
            _ => secret_header.map(|name| Carried::Header(name, value)),
        }
    }

    /// Whether the webhook carries a secret: a PagerDuty one always does.
    fn carried(format: Format, secret_header: Option<&str>) -> bool {
        format == Format::PagerDuty || secret_header.is_some()
    }
}

/// Post one change to a webhook.
async fn post(
    url: &str,
    format: Format,
    secret: Option<Carried<'_>>,
    status: Status,
    told: &AlertTold,
) -> Result<u16, Unsent> {
    // The client is judged by the webhook's origin: its query, which Teams and others sign, is the webhook's own.
    let origin = reqwest::Url::parse(url)
        .map_err(|e| format!("{url:?} is not a URL: {e}"))?
        .origin();
    let client = super::outbound::client(
        &origin.ascii_serialization(),
        "the webhook",
        TIMEOUT,
        reqwest::redirect::Policy::none(),
    )?;
    let routing_key = match secret {
        Some(Carried::RoutingKey(key)) => Some(key),
        _ => None,
    };
    let mut request = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(webhook_body(format, status, told, routing_key).to_string());
    if let Some(Carried::Header(name, value)) = secret {
        request = request.header(name, value);
    }
    let response = request
        .send()
        .await
        .map_err(|e| format!("could not reach the webhook: {e}"))?;
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(Unsent::Later(format!("the webhook answered {}", response.status())));
    }
    if !response.status().is_success() {
        return Err(format!("the webhook answered {}", response.status()).into());
    }
    Ok(response.status().as_u16())
}

/// The mail server's password, when it signs in: refused rather than sent empty when it cannot be opened.
async fn mail_password(state: &AppState, mail: &Mail) -> Result<Option<Secret>, String> {
    if mail.username.is_none() {
        return Ok(None);
    }
    let password = run_store(state.store.clone(), |s| s.opened_setting(MAIL_PASSWORD_KEY))
        .await
        .map_err(|e| e.message)?;
    match password {
        Some(password) => Ok(Some(password)),
        None => Err("Enter the mail server's password again".to_string()),
    }
}

/// One email that tells of every change in `changes`: its subject and its body.
fn email(changes: &Changes) -> (String, String) {
    let lines: Vec<String> = changes
        .raised
        .iter()
        .map(|t| (Status::Raised, t))
        .chain(changes.cleared.iter().map(|t| (Status::Cleared, t)))
        .map(|(status, t)| summary(status, &serde_json::from_str(&t.body).unwrap_or_default()))
        .collect();
    let subject = match lines.as_slice() {
        [one] => format!("Smeltr: {one}"),
        _ => format!(
            "Smeltr: {} raised, {} cleared",
            changes.raised.len(),
            changes.cleared.len()
        ),
    };
    (subject, lines.join("\n") + "\n")
}

/// Send one email through `mail` to `to`.
async fn send_mail(
    mail: &Mail,
    password: Option<Secret>,
    to: &[String],
    subject: String,
    body: String,
) -> Result<(), String> {
    use lettre::transport::smtp::authentication::Credentials;
    use lettre::transport::smtp::client::{Certificate, CertificateStore, Tls, TlsParameters};
    use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};

    let mut message = Message::builder()
        .from(
            mail.from
                .parse()
                .map_err(|e| format!("the From address {}: {e}", mail.from))?,
        )
        .subject(subject);
    for address in to {
        message = message.to(address.parse().map_err(|e| format!("the address {address}: {e}"))?);
    }
    let message = message
        .body(body)
        .map_err(|e| format!("could not write the email: {e}"))?;

    let mut tls = TlsParameters::builder(mail.host.clone()).certificate_store(CertificateStore::None);
    for root in crate::io::trust::roots(None).map_err(|e| e.to_string())? {
        tls = tls.add_root_certificate(Certificate::from_der(root.to_vec()).map_err(|e| e.to_string())?);
    }
    let tls = tls.build_rustls().map_err(|e| format!("the mail server's TLS: {e}"))?;
    let mut transport = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&mail.host)
        .port(mail.port)
        .timeout(Some(TIMEOUT))
        .tls(match mail.encryption {
            Encryption::StartTls => Tls::Required(tls),
            Encryption::Tls => Tls::Wrapper(tls),
        });
    if let Some(username) = &mail.username {
        transport = transport.credentials(Credentials::new(
            username.clone(),
            password.map(|p| p.expose().to_string()).unwrap_or_default(),
        ));
    }
    transport
        .build()
        .send(message)
        .await
        .map_err(|e| format!("the mail server {}: {e}", mail.host))?;
    Ok(())
}

/// Tell `channel` of `changes`, one at a time, recording each as it is taken. Stops at the first that fails, so
/// what follows it is tried again on the next look, in order.
async fn tell(state: &AppState, channel: &Channel, mail: Option<&Mail>, changes: Changes) -> Result<(), Unsent> {
    match &channel.kind {
        Kind::Webhook {
            url,
            format,
            secret_header,
        } => {
            let value = match Carried::carried(*format, secret_header.as_deref()) {
                true => {
                    let key = secret_key(&channel.id);
                    let value = run_store(state.store.clone(), move |s| s.opened_setting(&key))
                        .await
                        .map_err(|e| e.message)?
                        .ok_or_else(|| format!("{}: enter the {} again", channel.name, secret_name(*format)))?;
                    Some(value)
                }
                false => None,
            };
            let secret = value
                .as_ref()
                .and_then(|v| Carried::of(*format, secret_header.as_deref(), v.expose()));
            for told in changes.raised {
                post(url, *format, secret, Status::Raised, &told).await?;
                record(state, vec![told], Vec::new()).await?;
            }
            for told in changes.cleared {
                post(url, *format, secret, Status::Cleared, &told).await?;
                record(state, Vec::new(), vec![(told.channel, told.warning)]).await?;
            }
            Ok(())
        }
        // Every change in one email, so a fleet that falls over at once fills nobody's inbox.
        Kind::Email { to } => {
            let mail = mail.ok_or("Turn the mail server on first")?;
            let password = mail_password(state, mail).await?;
            let (subject, body) = email(&changes);
            send_mail(mail, password, to, subject, body).await?;
            let cleared = changes.cleared.into_iter().map(|t| (t.channel, t.warning)).collect();
            Ok(record(state, changes.raised, cleared).await?)
        }
    }
}

async fn record(state: &AppState, told: Vec<AlertTold>, cleared: Vec<(String, String)>) -> Result<(), String> {
    run_store(state.store.clone(), move |s| s.record_alerts_told(&told, &cleared))
        .await
        .map_err(|e| format!("could not record what was sent: {}", e.message))
}

/// One look: tell every channel what has changed since it was last told.
async fn look(state: &AppState) -> Result<(), StoreError> {
    let _pass = tracing::trace_span!(target: "alerts", "a background pass", task = "check alerts");
    let now = now_millis();
    let (channels, mail, told) =
        run_store(state.store.clone(), |s| Ok((channels(s)?, mail(s)?, s.alerts_told()?))).await?;
    let ids: Vec<String> = channels.iter().map(|c| c.id.clone()).collect();
    state.alerts.keep(&ids);
    if told.iter().any(|t| !ids.contains(&t.channel)) {
        run_store(state.store.clone(), move |s| s.forget_alert_channels(&ids)).await?;
    }
    if channels.is_empty() {
        return Ok(());
    }
    let warnings = super::warnings::catalog(state).await?;
    for channel in &channels {
        // What an email channel would be told waits for the mail server, which the page says is off.
        if matches!(channel.kind, Kind::Email { .. }) && mail.is_none() {
            tracing::trace!(
                name: "skipped", target: "alerts",
                channel = %channel.name,
                why = "the mail server is off",
                "an alert channel was told nothing on this check"
            );
            continue;
        }
        let mut changes = changes(channel, now, &warnings, &told);
        tracing::trace!(
            name: "changes_found", target: "alerts",
            channel = %channel.name,
            raised = changes.raised.len(),
            cleared = changes.cleared.len(),
            dropped_untold = changes.dropped.len(),
            muted = channel.muted_until.is_some_and(|until| until > now.as_millis()),
            "a check worked out what an alert channel must be told"
        );
        if !changes.dropped.is_empty() {
            let dropped: Vec<(String, String)> = std::mem::take(&mut changes.dropped)
                .into_iter()
                .map(|t| (t.channel, t.warning))
                .collect();
            run_store(state.store.clone(), move |s| s.record_alerts_told(&[], &dropped)).await?;
        }
        if changes.raised.is_empty() && changes.cleared.is_empty() {
            continue;
        }
        let (raised, cleared) = (changes.raised.len(), changes.cleared.len());
        match tell(state, channel, mail.as_ref(), changes).await {
            Ok(()) => {
                // Info: an alert sent is something an admin wants to see without asking for detail.
                tracing::info!(
                    name: "sent", target: "alerts",
                    channel = %channel.name,
                    raised,
                    cleared,
                    "an alert channel took what was sent"
                );
                state.alerts.took(&channel.id)
            }
            Err(Unsent::Later(why)) => {
                tracing::info!(name: "deferred", target: "alerts", channel = %channel.name, "an alert channel asked to be sent it later: {why}");
            }
            Err(Unsent::Failed(why)) => state.alerts.failed(channel, why, now),
        }
    }
    Ok(())
}

/// Look on the timer for as long as the leader runs, and at once when the channels change.
pub async fn run(state: AppState) {
    let mut failing = crate::logs::Relog::default();
    let mut failed_since: Option<std::time::Instant> = None;
    loop {
        match look(&state).await {
            Ok(()) => {
                if failing.clear() {
                    let failed_secs = failed_since.take().map_or(0, |at| at.elapsed().as_secs());
                    tracing::info!(name: "check_recovered", target: "alerts", failed_secs, "checking for issues to send to the alert channels works again");
                }
            }
            Err(e) => {
                failed_since.get_or_insert_with(std::time::Instant::now);
                failing.fail(e.message);
            }
        }
        if let Some(why) = failing.due() {
            tracing::warn!(
                name: "check_failed", target: "alerts",
                error = %why,
                "could not check for issues to send to the alert channels, so none is sent until the check works"
            );
        }
        tokio::select! {
            _ = tokio::time::sleep(EVERY) => {}
            _ = state.alerts.settings_changed.notified() => {}
        }
    }
}

// -- settings ----------------------------------------------------------------

/// The mail server as the page reads it. The password itself is never sent back.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MailDto {
    #[serde(flatten)]
    mail: Mail,
    password_set: bool,
}

/// A channel as the page reads it: its secret only as whether one is stored, and its last failure while it fails.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChannelDto {
    #[serde(flatten)]
    channel: Channel,
    secret_set: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    failing: Option<Failing>,
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct AlertSettings {
    settings: Option<AlertSettingsDto>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AlertSettingsDto {
    /// `None` until a mail server is saved.
    mail: Option<MailDto>,
    channels: Vec<ChannelDto>,
    /// What a channel can take, by section, each in the catalog's order.
    sections: Vec<SectionDto>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct SectionDto {
    section: Section,
    conditions: Vec<Condition>,
}

/// Every catalog entry, by section, each in the catalog's order: what a channel can be ticked to take.
fn sections() -> Vec<SectionDto> {
    Section::ALL
        .iter()
        .map(|&section| SectionDto {
            section,
            conditions: Condition::ALL
                .iter()
                .copied()
                .filter(|c| c.section() == section)
                .collect(),
        })
        .collect()
}

/// What `GET /api/settings/alerts` answers, read from the store and the failures held.
fn read_settings(store: &Store, alerts: &Alerts) -> Result<AlertSettingsDto, StoreError> {
    let mail = match store.setting(MAIL_KEY)? {
        None => None,
        Some(text) => Some(MailDto {
            mail: serde_json::from_str(&text).map_err(|e| StoreError::failed(format!("{MAIL_KEY}: {e}")))?,
            password_set: store.setting(MAIL_PASSWORD_KEY)?.is_some_and(|p| !p.is_empty()),
        }),
    };
    let failing = alerts.failing();
    let channels = channels(store)?
        .into_iter()
        .map(|channel| {
            Ok(ChannelDto {
                secret_set: store.setting(&secret_key(&channel.id))?.is_some_and(|s| !s.is_empty()),
                failing: failing.get(&channel.id).cloned(),
                channel,
            })
        })
        .collect::<Result<_, StoreError>>()?;
    Ok(AlertSettingsDto {
        mail,
        channels,
        sections: sections(),
    })
}

fn answer(read: Result<AlertSettingsDto, Refusal>) -> Envelope<AlertSettings> {
    match read {
        Ok(settings) => Envelope::ok(AlertSettings {
            settings: Some(settings),
        }),
        Err(refusal) => Envelope::refused(refusal),
    }
}

/// `GET /api/settings/alerts`.
pub(crate) async fn get_settings(State(state): State<AppState>) -> Envelope<AlertSettings> {
    let alerts = state.alerts.clone();
    answer(
        run_store(state.store.clone(), move |s| read_settings(s, &alerts))
            .await
            .map_err(Refusal::from),
    )
}

/// `PUT /api/settings/alerts/mail`'s body: the mail server, and its password when it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PutMail {
    #[serde(flatten)]
    mail: Mail,
    /// Absent keeps the stored one, empty forgets it.
    #[serde(default)]
    password: Option<String>,
}

/// Why `mail` cannot be saved, if it cannot. Off, it is kept as it is, so turning it on again finds it.
fn check_mail(mail: &Mail) -> Result<(), String> {
    if !mail.enabled {
        return Ok(());
    }
    if mail.host.trim().is_empty() {
        return Err("give the mail server's host".into());
    }
    if mail.port == 0 {
        return Err("give the mail server's port".into());
    }
    mail.from
        .parse::<lettre::Address>()
        .map_err(|e| format!("the From address {:?}: {e}", mail.from))?;
    Ok(())
}

/// `PUT /api/settings/alerts/mail`. Recorded with who set it, in the transaction that sets it. The password is
/// sealed, and is for the server it was saved with: another host forgets it unless a new one is given.
pub(crate) async fn put_mail(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutMail>,
) -> Envelope<AlertSettings> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let mut mail = request.mail;
    mail.host = mail.host.trim().to_string();
    mail.from = mail.from.trim().to_string();
    mail.username = mail.username.map(|u| u.trim().to_string()).filter(|u| !u.is_empty());
    if let Err(e) = check_mail(&mail) {
        return answer(Err(Refusal::invalid(e)));
    }
    let event = super::accounts::event_for(&actor, "alerts-mail-change", &mail.host, "ok");
    let alerts = state.alerts.clone();
    let written = run_store(state.store.clone(), move |s| {
        let was = s.setting(MAIL_KEY)?.and_then(|t| serde_json::from_str::<Mail>(&t).ok());
        let text = serde_json::to_string(&mail).map_err(|e| StoreError::failed(e.to_string()))?;
        let mut entries = vec![(MAIL_KEY, text)];
        let moved = was.is_none_or(|w| w.host != mail.host);
        entries.extend(SecretSave::sent(request.password, moved).entry(s, MAIL_PASSWORD_KEY)?);
        s.put_settings(&entries, Some(&event))?;
        read_settings(s, &alerts)
    })
    .await
    .map_err(Refusal::from);
    if written.is_ok() {
        state.alerts.settings_changed.notify_one();
    }
    answer(written)
}

/// One channel as the page saves it: the channel, and its secret when that changes.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PutChannel {
    #[serde(flatten)]
    channel: Channel,
    /// A webhook's secret header value, or a PagerDuty channel's routing key. Absent keeps the stored one, empty
    /// forgets it.
    #[serde(default)]
    secret: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct PutChannels {
    channels: Vec<PutChannel>,
}

/// Why `channel` cannot be saved, if it cannot.
fn check_channel(channel: &Channel) -> Result<(), String> {
    let name = &channel.name;
    if name.is_empty() {
        return Err("give each channel a name".into());
    }
    if channel.groups.as_ref().is_some_and(Vec::is_empty) {
        return Err(format!(
            "{name}: choose at least one worker group, or all worker groups"
        ));
    }
    match &channel.kind {
        Kind::Webhook { url, secret_header, .. } => {
            crate::io::discovery::check_url(url, true).map_err(|e| format!("{name}: {e}"))?;
            if let Some(header) = secret_header {
                reqwest::header::HeaderName::from_bytes(header.as_bytes())
                    .map_err(|_| format!("{name}: {header:?} is not a header name"))?;
            }
        }
        Kind::Email { to } => {
            if to.is_empty() {
                return Err(format!("{name}: give at least one address"));
            }
            for address in to {
                address
                    .parse::<lettre::Address>()
                    .map_err(|e| format!("{name}: the address {address:?}: {e}"))?;
            }
        }
    }
    Ok(())
}

/// The channel as the page sent it, made tidy: names and addresses trimmed, a new channel given its id.
fn tidy(mut channel: Channel) -> Channel {
    channel.name = channel.name.trim().to_string();
    if channel.id.is_empty() {
        channel.id = super::auth::generate_secret().split_at(16).0.to_string();
    }
    match &mut channel.kind {
        Kind::Webhook {
            url,
            format,
            secret_header,
        } => {
            *url = url.trim().to_string();
            *secret_header = secret_header
                .take()
                .map(|h| h.trim().to_string())
                .filter(|h| !h.is_empty() && *format != Format::PagerDuty);
        }
        Kind::Email { to } => {
            *to = to
                .iter()
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
        }
    }
    channel
}

/// `PUT /api/settings/alerts/channels`: every channel, as one save, since the table that says what each takes spans
/// them all. Recorded with who saved it, in the transaction that saves it. A webhook's secret is sealed, and is for
/// the URL it was saved with: another URL forgets it unless a new one is given. A channel left out is removed, with
/// its secret and what it was told.
pub(crate) async fn put_channels(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutChannels>,
) -> Envelope<AlertSettings> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let mut sent: Vec<PutChannel> = request.channels;
    for put in &mut sent {
        put.channel = tidy(put.channel.clone());
        if let Err(e) = check_channel(&put.channel) {
            return answer(Err(Refusal::invalid(e)));
        }
    }
    let mut names: Vec<&str> = sent.iter().map(|p| p.channel.name.as_str()).collect();
    names.sort_unstable();
    if let Some(twice) = names.windows(2).find(|w| w[0] == w[1]) {
        return answer(Err(Refusal::invalid(format!(
            "Rename one of the two channels called {}",
            twice[0]
        ))));
    }
    let event = super::accounts::event_for(&actor, "alerts-channels-change", &names.join(", "), "ok");
    let alerts = state.alerts.clone();
    let written = run_store(state.store.clone(), move |s| {
        let was: HashMap<String, Channel> = channels(s)?.into_iter().map(|c| (c.id.clone(), c)).collect();
        let url = |c: &Channel| match &c.kind {
            Kind::Webhook { url, .. } => Some(url.clone()),
            Kind::Email { .. } => None,
        };
        let mut secrets: Vec<(String, String)> = Vec::new();
        for put in &sent {
            let key = secret_key(&put.channel.id);
            let moved = was.get(&put.channel.id).is_none_or(|w| url(w) != url(&put.channel));
            let save = SecretSave::sent(put.secret.clone(), moved);
            let held = s.opened_setting(&key)?;
            if matches!(
                &put.channel.kind,
                Kind::Webhook {
                    format: Format::PagerDuty,
                    ..
                }
            ) && save.held(held.as_ref()).is_none()
            {
                return Ok(Err(format!("{}: give the routing key", put.channel.name)));
            }
            secrets.extend(save.entry(s, key)?);
        }
        for id in was.keys().filter(|id| !sent.iter().any(|p| &p.channel.id == *id)) {
            secrets.push((secret_key(id), String::new()));
        }
        let kept: Vec<Channel> = sent.iter().map(|p| p.channel.clone()).collect();
        let text = serde_json::to_string(&kept).map_err(|e| StoreError::failed(e.to_string()))?;
        let mut entries: Vec<(&str, String)> = vec![(CHANNELS_KEY, text)];
        entries.extend(secrets.iter().map(|(k, v)| (k.as_str(), v.clone())));
        s.put_settings(&entries, Some(&event))?;
        s.forget_alert_channels(&kept.iter().map(|c| c.id.clone()).collect::<Vec<_>>())?;
        read_settings(s, &alerts).map(Ok)
    })
    .await
    .map_err(Refusal::from)
    .and_then(|refused| refused.map_err(Refusal::invalid));
    if written.is_ok() {
        state.alerts.settings_changed.notify_one();
    }
    answer(written)
}

/// What a test send found.
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Tested {
    /// The host that took it.
    host: String,
    /// What a webhook answered. Absent for email, whose server answers in its own terms.
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<u16>,
}

/// `POST /api/settings/alerts/test`: send one test to the channel as the page holds it, saved or not. A secret not
/// sent is the one stored for the channel. PagerDuty is sent a test incident and its resolution at once.
pub(crate) async fn post_test(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutChannel>,
) -> Envelope<Tested> {
    let channel = tidy(request.channel);
    if let Err(e) = check_channel(&channel) {
        return Envelope::refused(Refusal::invalid(e));
    }
    // A message left the leader, so who sent it is recorded.
    let actor = actor.map_or_else(Actor::system, |a| a.0);
    let event = super::accounts::event_for(&actor, "alerts-test", &channel.name, "ok");
    let (sending, sent) = (state.clone(), channel.clone());
    let send = async move { test(&sending, &sent, request.secret).await };
    match super::accounts::audited(state.store.clone(), send, move |_| Some(event)).await {
        Ok(tested) => Envelope::ok(tested),
        Err(why) => {
            tracing::warn!(name: "test_failed", target: "alerts", channel = %channel.name, "the test send to the alert channel failed: {why}");
            Envelope::refused(Refusal::invalid(why))
        }
    }
}

async fn test(state: &AppState, channel: &Channel, secret: Option<String>) -> Result<Tested, String> {
    let told = AlertTold {
        channel: channel.id.clone(),
        warning: format!("smeltr-test-{}", channel.id),
        told_at: now_millis().as_millis(),
        body: "{}".into(),
    };
    match &channel.kind {
        Kind::Webhook {
            url,
            format,
            secret_header,
        } => {
            let id = channel.id.clone();
            let key = secret_key(&id);
            let (saved, stored) = run_store(state.store.clone(), move |s| {
                Ok((channels(s)?.into_iter().find(|c| c.id == id), s.opened_setting(&key)?))
            })
            .await
            .map_err(|e| e.message)?;
            let moved = saved.is_none_or(|c| !matches!(&c.kind, Kind::Webhook { url: saved, .. } if saved == url));
            if secret.is_none() && moved && stored.is_some() {
                return Err(format!("{}: enter the {} again", channel.name, secret_name(*format)));
            }
            let save = SecretSave::sent(secret, moved);
            let secret = save.held(stored.as_ref());
            let secret = secret.and_then(|v| Carried::of(*format, secret_header.as_deref(), v));
            let status = post(url, *format, secret, Status::Test, &told)
                .await
                .map_err(String::from)?;
            if *format == Format::PagerDuty {
                post(url, *format, secret, Status::Cleared, &told)
                    .await
                    .map_err(String::from)?;
            }
            let host = reqwest::Url::parse(url)
                .ok()
                .and_then(|u| u.host_str().map(str::to_owned))
                .unwrap_or_default();
            Ok(Tested {
                host,
                status: Some(status),
            })
        }
        Kind::Email { to } => {
            let mail = run_store(state.store.clone(), mail)
                .await
                .map_err(|e| e.message)?
                .ok_or("Turn the mail server on first")?;
            let password = mail_password(state, &mail).await?;
            let line = summary(Status::Test, &serde_json::Value::Null);
            send_mail(&mail, password, to, format!("Smeltr: {line}"), format!("{line}\n")).await?;
            Ok(Tested {
                host: mail.host,
                status: None,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::warnings::{Severity, SubjectKind};

    /// A PagerDuty channel always carries its secret, as the routing key; another only in a header it names.
    #[test]
    fn a_secret_is_carried_as_the_format_carries_it() {
        assert!(Carried::carried(Format::PagerDuty, None));
        assert!(matches!(
            Carried::of(Format::PagerDuty, None, "rk"),
            Some(Carried::RoutingKey("rk"))
        ));
        assert!(!Carried::carried(Format::Slack, None));
        assert!(Carried::of(Format::Slack, None, "s").is_none());
        assert!(matches!(
            Carried::of(Format::GenericJson, Some("X-Hook"), "s"),
            Some(Carried::Header("X-Hook", "s"))
        ));
    }

    fn warning(condition: Condition, subject: &str, group: Option<&str>) -> Warning {
        Warning {
            crossed_millis: None,
            said_normal: false,
            condition,
            subject_kind: SubjectKind::Source,
            subject_id: subject.into(),
            group: group.map(str::to_owned),
            severity: Severity::Failed,
            since_millis: Some(1_000),
            message: "orders: connection refused for row 42".into(),
            class: None,
            r#type: None,
            area: None,
        }
    }

    fn channel(groups: Option<&[&str]>) -> Channel {
        Channel {
            id: "c1".into(),
            name: "Paging".into(),
            kind: Kind::Webhook {
                url: "https://hooks.example.com/x".into(),
                format: Format::GenericJson,
                secret_header: None,
            },
            groups: groups.map(|g| g.iter().map(|s| s.to_string()).collect()),
            include_message: false,
            conditions: vec![Condition::SourceUnreachable],
            muted_until: None,
        }
    }

    #[test]
    fn a_channel_is_told_once_of_what_it_takes_and_again_when_it_clears() {
        let c = channel(None);
        let up = [warning(Condition::SourceUnreachable, "orders", Some("payments"))];
        let first = changes(&c, DateTime::from_millis(5), &up, &[]);
        assert_eq!(first.raised.len(), 1);
        assert!(first.cleared.is_empty());

        let told = first.raised;
        assert_eq!(
            changes(&c, DateTime::from_millis(6), &up, &told),
            Changes::default(),
            "a warning already told is not told again"
        );

        let gone = changes(&c, DateTime::from_millis(7), &[], &told);
        assert!(gone.raised.is_empty());
        assert_eq!(gone.cleared, told);
    }

    /// Senders of one source that cross at different readings are two warnings, so a channel is told of each; a
    /// warning with no crossing keeps the key it was told under.
    #[test]
    fn each_crossing_of_one_subject_is_its_own_warning() {
        let plain = warning(Condition::SourceRowsBelow, "orders", Some("payments"));
        assert_eq!(key(&plain), r#"["sourceRowsBelow","source","payments","orders",null]"#);
        let crossing = |at| Warning {
            crossed_millis: Some(at),
            said_normal: false,
            ..warning(Condition::SendersBelow, "orders", Some("payments"))
        };
        let (first, later) = (crossing(1_000), crossing(2_000));
        let c = Channel {
            conditions: vec![Condition::SendersBelow],
            ..channel(None)
        };
        let told = changes(&c, DateTime::from_millis(5), std::slice::from_ref(&first), &[]).raised;
        let raised = changes(&c, DateTime::from_millis(6), &[first, later.clone()], &told).raised;
        assert_eq!(raised.len(), 1, "{raised:?}");
        assert_eq!(raised[0].warning, key(&later));
    }

    /// Every issue the leader can raise is one a channel can be ticked to take, once, so the page never drifts from
    /// the catalog.
    #[test]
    fn the_page_offers_every_issue_once() {
        let offered: Vec<Condition> = sections().into_iter().flat_map(|s| s.conditions).collect();
        for condition in Condition::ALL {
            assert_eq!(
                offered.iter().filter(|c| *c == condition).count(),
                1,
                "{condition:?} is not offered exactly once"
            );
        }
        assert_eq!(offered.len(), Condition::ALL.len());
    }

    #[test]
    fn a_channel_takes_only_its_conditions_and_groups() {
        let c = channel(Some(&["payments"]));
        let ws = [
            warning(Condition::SourceUnreachable, "orders", Some("payments")),
            warning(Condition::SourceUnreachable, "clicks", Some("search")),
            warning(Condition::SourceBlocked, "refunds", Some("payments")),
            warning(Condition::SourceUnreachable, "leader", None),
        ];
        let raised = changes(&c, DateTime::from_millis(5), &ws, &[]).raised;
        assert_eq!(raised.len(), 1, "{raised:?}");
        assert_eq!(raised[0].warning, key(&ws[0]));

        let all = changes(&channel(None), DateTime::from_millis(5), &ws, &[]).raised;
        assert_eq!(
            all.len(),
            3,
            "a channel for every group also takes the warnings that name none"
        );
    }

    #[test]
    fn a_muted_channel_is_told_nothing_until_its_mute_ends() {
        let mut c = channel(None);
        c.muted_until = Some(10);
        let up = [warning(Condition::SourceUnreachable, "orders", None)];
        let told = changes(&channel(None), DateTime::from_millis(1), &up, &[]).raised;
        assert_eq!(
            changes(&c, DateTime::from_millis(5), &[up[0].clone()], &[]),
            Changes::default()
        );
        let meanwhile = changes(&c, DateTime::from_millis(5), &[], &told);
        assert!(
            meanwhile.raised.is_empty() && meanwhile.cleared.is_empty(),
            "nor of what cleared meanwhile"
        );
        assert_eq!(meanwhile.dropped, told, "which is forgotten");
        let after = changes(&c, DateTime::from_millis(10), &up, &[]);
        assert_eq!(after.raised.len(), 1, "once it ends, it is told of what still holds");
    }

    #[test]
    fn a_warning_a_channel_stops_taking_is_forgotten_rather_than_cleared() {
        let mut c = channel(None);
        let up = [warning(Condition::SourceUnreachable, "orders", None)];
        let told = changes(&c, DateTime::from_millis(5), &up, &[]).raised;
        c.conditions.clear();
        let after = changes(&c, DateTime::from_millis(6), &up, &told);
        assert!(after.cleared.is_empty(), "{after:?}");
        assert_eq!(after.dropped, told);
    }

    #[test]
    fn a_channel_is_told_the_message_only_when_it_takes_messages() {
        let mut c = channel(None);
        let up = [warning(Condition::SourceUnreachable, "orders", None)];
        let left_out = changes(&c, DateTime::from_millis(5), &up, &[]).raised.remove(0);
        assert!(!left_out.body.contains("row 42"), "{}", left_out.body);
        c.include_message = true;
        let included = changes(&c, DateTime::from_millis(5), &up, &[]).raised.remove(0);
        assert!(included.body.contains("row 42"), "{}", included.body);
    }

    #[test]
    fn a_generic_json_body_says_whether_the_warning_was_raised_or_cleared() {
        let c = channel(None);
        let told = changes(
            &c,
            DateTime::from_millis(5),
            &[warning(Condition::SourceUnreachable, "orders", Some("payments"))],
            &[],
        )
        .raised;
        let body = webhook_body(Format::GenericJson, Status::Cleared, &told[0], None);
        assert_eq!(body["status"], "cleared");
        assert_eq!(body["condition"], "sourceUnreachable");
        assert_eq!(body["subjectId"], "orders");
        assert_eq!(body["group"], "payments");
        assert_eq!(body["key"], told[0].warning);
        assert!(body.get("message").is_none());
    }

    #[test]
    fn slack_and_teams_are_sent_a_line_a_person_reads() {
        let mut c = channel(None);
        c.include_message = true;
        let told = changes(
            &c,
            DateTime::from_millis(5),
            &[warning(Condition::SourceUnreachable, "orders", Some("payments"))],
            &[],
        )
        .raised;
        let line = "Source error: orders in worker group payments. orders: connection refused for row 42";
        assert_eq!(
            webhook_body(Format::Slack, Status::Raised, &told[0], None),
            serde_json::json!({ "text": line })
        );
        let teams = webhook_body(Format::Teams, Status::Cleared, &told[0], None);
        assert_eq!(
            teams["attachments"][0]["content"]["body"][0]["text"],
            format!("Cleared: {line}")
        );
    }

    #[test]
    fn pagerduty_opens_an_incident_and_resolves_the_same_one() {
        let told = changes(
            &channel(None),
            DateTime::from_millis(5),
            &[warning(Condition::SourceUnreachable, "orders", None)],
            &[],
        )
        .raised;
        let open = webhook_body(Format::PagerDuty, Status::Raised, &told[0], Some("R0UT1NG"));
        let close = webhook_body(Format::PagerDuty, Status::Cleared, &told[0], Some("R0UT1NG"));
        assert_eq!(open["routing_key"], "R0UT1NG");
        assert_eq!(
            (open["event_action"].as_str(), close["event_action"].as_str()),
            (Some("trigger"), Some("resolve"))
        );
        assert_eq!(open["dedup_key"], close["dedup_key"]);
        assert_eq!(open["dedup_key"].as_str().unwrap().len(), 64);
        assert_eq!(open["payload"]["severity"], "critical");
        assert_eq!(open["payload"]["summary"], "Source error: orders");
    }

    /// Info is ticked like any issue, and PagerDuty is told it is one rather than paged for it.
    #[test]
    fn info_is_sent_to_pagerduty_as_info() {
        let mut c = channel(None);
        c.conditions = vec![Condition::NewerRelease];
        let mut info = warning(Condition::NewerRelease, "leader", None);
        info.severity = Severity::Info;
        let told = changes(&c, DateTime::from_millis(5), &[info], &[]).raised;
        let open = webhook_body(Format::PagerDuty, Status::Raised, &told[0], Some("R0UT1NG"));
        assert_eq!(open["payload"]["severity"], "info");
    }

    #[test]
    fn one_email_tells_of_every_change_and_one_change_is_its_subject() {
        let c = channel(None);
        let ws = [
            warning(Condition::SourceUnreachable, "orders", Some("payments")),
            warning(Condition::SourceUnreachable, "clicks", None),
        ];
        let both = changes(&c, DateTime::from_millis(5), &ws, &[]);
        let (subject, body) = email(&both);
        assert_eq!(subject, "Smeltr: 2 raised, 0 cleared");
        assert_eq!(
            body,
            "Source error: orders in worker group payments\nSource error: clicks\n"
        );
        let one = changes(&c, DateTime::from_millis(6), &ws[..1], &both.raised);
        assert_eq!(email(&one).0, "Smeltr: Cleared: Source error: clicks");
    }

    #[test]
    fn a_channel_fails_from_its_first_failed_send_until_one_is_taken() {
        let alerts = Alerts::default();
        let c = channel(None);
        alerts.failed(&c, "the webhook answered 500".to_string(), DateTime::from_millis(5));
        alerts.failed(&c, "the webhook answered 503".to_string(), DateTime::from_millis(9));
        let logged =
            crate::logs::said(|| alerts.failed(&c, "the webhook answered 503".to_string(), DateTime::from_millis(10)));
        assert!(
            logged.is_empty(),
            "the same reason again is not logged again: {logged:?}"
        );
        let failing = alerts.failing().remove("c1").unwrap();
        assert_eq!(
            (failing.since, failing.last, failing.message.as_str()),
            (5, 10, "the webhook answered 503")
        );
        let w = crate::leader::warnings::alert_channel_failing(&failing.channel, &failing);
        assert_eq!(
            (w.condition, w.group, w.since_millis),
            (Condition::AlertChannelFailing, None, Some(5))
        );
        assert!(
            w.message.contains("Paging") && w.message.contains("503"),
            "{}",
            w.message
        );
        alerts.took("c1");
        assert!(alerts.failing().is_empty());
    }

    #[test]
    fn stored_channels_read_back_as_written() {
        let c = Channel {
            kind: Kind::Email {
                to: vec!["oncall@example.com".into()],
            },
            groups: Some(vec!["payments".into()]),
            include_message: true,
            muted_until: Some(99),
            ..channel(None)
        };
        let text = serde_json::to_string(&vec![c.clone()]).unwrap();
        assert_eq!(serde_json::from_str::<Vec<Channel>>(&text).unwrap(), vec![c]);
    }
}
