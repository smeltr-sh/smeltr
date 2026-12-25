//! Where the leader sends warnings, and a test message to see that one arrives.

use crate::config_file::NoUnknownKeys;
use crate::leader::alerts::{
    Alerts, Channel, Failing, Format, Kind, MAIL_PASSWORD_KEY, check_channel, check_mail, secret_key, tidy,
};
use crate::leader::alerts::{Mail, Tested, test};
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, Settings};
use crate::leader::store::{Actor, SecretSave, Store, StoreError, StoredSettings};
use crate::leader::warnings::{Condition, Section};
use crate::leader::{AppState, run_store};
use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/settings/alerts",
            Methods::new().get(
                "List the alert channels and the mail server they use",
                "The answer has no password and no secret. `passwordSet` and `secretSet` say \
                 whether one is stored. A channel has `failing` only while alerts to it fail. \
                 `sections` lists every condition that a channel can take.",
                get_settings,
            ),
        )
        .route(
            "/api/settings/alerts/mail",
            Methods::new().put(
                "Set the mail server that email channels use",
                "Set `encryption` to `startTls`, usually on port 587, or to `tls`, usually on \
                 port 465. If the server needs you to sign in, set `username` and `password`. \
                 If you leave out `password`, the stored one is kept, unless you change `host`. \
                 To remove it, send an empty `password`. While `enabled` is false, the leader \
                 sends no email.",
                put_mail,
            ),
        )
        .route(
            "/api/settings/alerts/channels",
            Methods::new().put(
                "Replace every alert channel",
                "This removes each channel that you leave out. Start from the channels in `GET \
                     /api/settings/alerts`. Send each `id` as it is, and leave out `secretSet` and \
                     `failing`. For a new channel, send an empty `id`.\n\n\
                     Leave out `groups` to take the alerts of every worker group and of the leader. \
                     `conditions` lists what the channel takes, from the `sections` of the same \
                     answer. A channel without `conditions` takes nothing. `mutedUntil` is in \
                     milliseconds since 1970, and the channel is sent nothing before then.\n\n\
                     `secret` is the value of the header that `secretHeader` names, or the routing \
                     key of a PagerDuty channel. If you leave it out, the stored one is kept, \
                     unless you change `url`. To remove it, send an empty `secret`.",
                put_channels,
            ),
        )
        .route(
            "/api/settings/alerts/test",
            Methods::new().post(
                "Send a test alert to one channel",
                "This sends a real message. The channel does not have to be saved, and this \
                 does not save it. If you leave out `secret`, the leader uses the one stored \
                 for the channel's `id`, unless you change `url`. If the test cannot be sent, \
                 the request is refused with 422 and the reason.",
                post_test,
            ),
        )
}

/// The mail server as the page reads it. The password itself is never sent back.
#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct MailDto {
    #[serde(flatten)]
    mail: Mail,
    password_set: bool,
}

/// A channel as the page reads it: its secret only as whether one is stored, and its last failure while it fails.
#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct ChannelDto {
    #[serde(flatten)]
    channel: Channel,
    secret_set: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    failing: Option<Failing>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AlertSettingsDto {
    /// `None` until a mail server is saved.
    mail: Option<MailDto>,
    channels: Vec<ChannelDto>,
    /// What a channel can take, by section, each in the catalog's order.
    sections: Vec<SectionDto>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SectionDto {
    section: Section,
    pub(crate) conditions: Vec<Condition>,
}

/// Every catalog entry, by section, each in the catalog's order: what a channel can be ticked to take.
pub(crate) fn sections() -> Vec<SectionDto> {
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
    let password_set = store.setting(MAIL_PASSWORD_KEY)?.is_some_and(|p| !p.is_empty());
    let mail = Option::<Mail>::read(store)?.map(|mail| MailDto { mail, password_set });
    let failing = alerts.failing();
    let channels = Vec::<Channel>::read(store)?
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

fn answer(read: Result<AlertSettingsDto, Refusal>) -> Envelope<Settings<AlertSettingsDto>> {
    Envelope::settings(read, None)
}

/// `GET /api/settings/alerts`.
async fn get_settings(State(state): State<AppState>) -> Envelope<Settings<AlertSettingsDto>> {
    let alerts = state.alerts.clone();
    answer(
        run_store(state.store.clone(), move |s| read_settings(s, &alerts))
            .await
            .map_err(Refusal::from),
    )
}

/// `PUT /api/settings/alerts/mail`'s body: the mail server, and its password when it changes.
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PutMail {
    #[serde(flatten)]
    mail: Mail,
    /// Absent keeps the stored one, empty forgets it.
    #[serde(default)]
    password: Option<String>,
    #[serde(flatten)]
    _unknown: NoUnknownKeys,
}

/// `PUT /api/settings/alerts/mail`. Recorded with who set it, in the transaction that sets it. The password is
/// sealed, and is for the server it was saved with: another host forgets it unless a new one is given.
async fn put_mail(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutMail>,
) -> Envelope<Settings<AlertSettingsDto>> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let mut mail = request.mail;
    mail.host = mail.host.trim().to_string();
    mail.from = mail.from.trim().to_string();
    mail.username = mail.username.map(|u| u.trim().to_string()).filter(|u| !u.is_empty());
    if let Err(e) = check_mail(&mail) {
        return answer(Err(Refusal::invalid(e)));
    }
    let event = crate::leader::accounts::event_for(&actor, "alerts-mail-change", &mail.host, "ok");
    let alerts = state.alerts.clone();
    let written = run_store(state.store.clone(), move |s| {
        // A save replaces mail settings that cannot be read, so a save repairs them.
        let was = s
            .setting(Option::<Mail>::KEY)?
            .and_then(|t| serde_json::from_str::<Mail>(&t).ok());
        let moved = was.is_none_or(|w| w.host != mail.host);
        let mut entries = vec![Some(mail).entry()];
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
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PutChannel {
    #[serde(flatten)]
    channel: Channel,
    /// A webhook's secret header value, or a PagerDuty channel's routing key. Absent keeps the stored one, empty
    /// forgets it.
    #[serde(default)]
    secret: Option<String>,
    #[serde(flatten)]
    _unknown: NoUnknownKeys,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PutChannels {
    channels: Vec<PutChannel>,
}

/// `PUT /api/settings/alerts/channels`: every channel, as one save, since the table that says what each takes spans
/// them all. Recorded with who saved it, in the transaction that saves it. A webhook's secret is sealed, and is for
/// the URL it was saved with: another URL forgets it unless a new one is given. A channel left out is removed, with
/// its secret and what it was told.
async fn put_channels(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutChannels>,
) -> Envelope<Settings<AlertSettingsDto>> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let mut sent: Vec<PutChannel> = request.channels;
    let mut ids = HashSet::new();
    for put in &mut sent {
        put.channel = tidy(put.channel.clone());
        if let Err(e) = check_channel(&put.channel) {
            return answer(Err(Refusal::invalid(e)));
        }
        if !ids.insert(put.channel.id.clone()) {
            return answer(Err(Refusal::invalid(format!(
                "{}: another channel already uses this ID. Choose a unique ID, or leave it blank to assign one automatically.",
                put.channel.name
            ))));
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
    let event = crate::leader::accounts::event_for(&actor, "alerts-channels-change", &names.join(", "), "ok");
    let alerts = state.alerts.clone();
    let written = run_store(state.store.clone(), move |s| {
        let was: HashMap<String, Channel> = Vec::<Channel>::read(s)?
            .into_iter()
            .map(|c| (c.id.clone(), c))
            .collect();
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
        let mut entries = vec![kept.entry()];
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

/// `POST /api/settings/alerts/test`: send one test to the channel as the page holds it, saved or not. A secret not
/// sent is the one stored for the channel. PagerDuty is sent a test incident and its resolution at once.
async fn post_test(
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
    let event = crate::leader::accounts::event_for(&actor, "alerts-test", &channel.name, "ok");
    let (sending, sent) = (state.clone(), channel.clone());
    let send = async move { test(&sending, &sent, request.secret).await };
    match crate::leader::accounts::audited(state.store.clone(), send, move |_| Some(event)).await {
        Ok(tested) => Envelope::ok(tested),
        Err(why) => {
            tracing::warn!(name: "test_failed", target: "alerts", channel = %channel.name, "the test send to the alert channel failed: {why}");
            Envelope::refused(Refusal::invalid(why))
        }
    }
}
