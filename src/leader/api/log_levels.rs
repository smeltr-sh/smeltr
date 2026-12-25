//! The log levels the leader and its workers write at, as an administrator sets them.

use crate::heartbeat::{LevelOverride, LogLevels};
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::log_levels::refused;
use crate::leader::store::{Actor, StoredSettings};
use crate::leader::{AppState, run_store};
use axum::Json;
use axum::extract::State;

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new().route(
        "/api/settings/log-levels",
        Methods::new()
            .get(
                "Read the log levels of the leader and the workers",
                "If `default` is left out, each process keeps the level it started with. \
                 `classes`, `services` and `labels` list what an override can name and the \
                 levels it can set.",
                get_settings,
            )
            .put(
                "Set the log levels of the leader and the workers",
                "This replaces every level and override. Each override sets the `level` of a \
                 `class`, of one `type` in a `class`, or of a `service`. Choose them from `GET \
                 /api/settings/log-levels`. The leader uses the new levels at once, and each \
                 worker from its next heartbeat.",
                put_settings,
            ),
    )
}

/// The levels, and what they may name.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogLevelsAnswer {
    levels: Option<LogLevels>,
    classes: &'static [&'static str],
    services: Vec<&'static str>,
    labels: &'static [&'static str],
}

/// The levels as a request sends them, where an unknown field is refused. They are a type of their own because
/// [`LogLevels`] also reaches the workers, whose build can be older and must take a field it does not know.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PutLogLevels {
    default: Option<String>,
    #[serde(default)]
    overrides: Vec<PutOverride>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct PutOverride {
    class: Option<String>,
    r#type: Option<String>,
    service: Option<String>,
    level: String,
}

impl From<PutLogLevels> for LogLevels {
    fn from(put: PutLogLevels) -> LogLevels {
        let overrides = put.overrides.into_iter().map(|each| LevelOverride {
            class: each.class,
            r#type: each.r#type,
            service: each.service,
            level: each.level,
        });
        LogLevels {
            default: put.default,
            overrides: overrides.collect(),
        }
    }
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
async fn get_settings(State(state): State<AppState>) -> Envelope<LogLevelsAnswer> {
    answer(run_store(state.store, LogLevels::read).await.map_err(Refusal::from))
}

/// `PUT /api/settings/log-levels`: whole and replacing. Recorded with who set it, in the transaction that sets it,
/// and kept by the leader at once; a worker keeps it from its next heartbeat.
///
/// `actor` is optional for the reason [`crate::leader::api::enrollment_codes::mint`]'s is: a router composed without a gate.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(put): Json<PutLogLevels>,
) -> Envelope<LogLevelsAnswer> {
    let levels = LogLevels::from(put);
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
