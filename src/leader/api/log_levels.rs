//! The log levels the leader and its workers write at, as an administrator sets them.

use crate::heartbeat::LogLevels;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::log_levels::refused;
use crate::leader::store::{Actor, StoredSettings};
use crate::leader::{AppState, run_store};
use axum::Json;
use axum::extract::State;

/// The levels, and what they may name.
#[derive(Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogLevelsAnswer {
    levels: Option<LogLevels>,
    classes: &'static [&'static str],
    services: Vec<&'static str>,
    labels: &'static [&'static str],
}

fn answer(levels: Result<LogLevels, Refusal>) -> Envelope<LogLevelsAnswer> {
    match levels {
        Ok(levels) => Envelope::ok(LogLevelsAnswer {
            levels: Some(levels),
            classes: crate::logs::levels::CLASSES,
            services: crate::logs::levels::services(),
            labels: crate::logs::LEVEL_LABELS,
        }),
        Err(refusal) => Envelope::refused(refusal),
    }
}

/// `GET /api/settings/log-levels`.
pub(crate) async fn get_settings(State(state): State<AppState>) -> Envelope<LogLevelsAnswer> {
    answer(run_store(state.store, LogLevels::read).await.map_err(Refusal::from))
}

/// `PUT /api/settings/log-levels`: whole and replacing. Recorded with who set it, in the transaction that sets it,
/// and kept by the leader at once; a worker keeps it from its next heartbeat.
///
/// `actor` is optional for the reason [`crate::leader::api::enrollment_codes::mint`]'s is: a router composed without a gate.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(levels): Json<LogLevels>,
) -> Envelope<LogLevelsAnswer> {
    if let Some(why) = refused(&levels) {
        return answer(Err(Refusal::invalid(why)));
    }
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let entry = levels.entry();
    let event = crate::leader::accounts::event_for(&actor, "log-levels-change", &entry.1, "ok");
    let written = run_store(state.store, move |s| s.put_settings(&[entry], Some(&event))).await;
    if written.is_ok() {
        state.log_levels.keep(levels.clone());
    }
    answer(written.map(|()| levels).map_err(Refusal::from))
}
