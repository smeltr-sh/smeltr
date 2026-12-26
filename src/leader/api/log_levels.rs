//! The log levels the leader and its workers write at, as an administrator sets them.

use crate::config_file::NoUnknownKeys;
use crate::heartbeat::{LevelOverride, LogLevels};
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, codes};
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
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogLevelsAnswer {
    levels: LogLevels,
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
struct PutOverride {
    #[serde(flatten)]
    level: LevelOverride,
    #[serde(flatten)]
    _unknown: NoUnknownKeys,
}

impl From<PutLogLevels> for LogLevels {
    fn from(put: PutLogLevels) -> LogLevels {
        LogLevels {
            default: put.default,
            overrides: put.overrides.into_iter().map(|each| each.level).collect(),
        }
    }
}

fn answer(levels: LogLevels) -> Envelope<LogLevelsAnswer> {
    Envelope::ok(LogLevelsAnswer {
        levels,
        classes: crate::logs::levels::CLASSES,
        services: crate::logs::levels::services(),
        labels: crate::logs::LEVEL_LABELS,
    })
}

/// `GET /api/settings/log-levels`.
async fn get_settings(State(state): State<AppState>) -> Result<Envelope<LogLevelsAnswer>, Refusal<{ codes([]) }>> {
    Ok(answer(run_store(state.store, LogLevels::read).await?))
}

/// `PUT /api/settings/log-levels`: whole and replacing. Recorded with who set it, in the transaction that sets it,
/// and kept by the leader at once; a worker keeps it from its next heartbeat.
///
/// `actor` is optional for the reason [`crate::leader::api::enrollment_codes::mint`]'s is: a router composed without a gate.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(put): Json<PutLogLevels>,
) -> Result<Envelope<LogLevelsAnswer>, Refusal<{ codes([422]) }>> {
    let levels = LogLevels::from(put);
    if let Some(why) = refused(&levels) {
        return Err(Refusal::invalid(why));
    }
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let entry = levels.entry();
    let event = crate::leader::accounts::event_for(&actor, "log-levels-change", &entry.1, "ok");
    run_store(state.store, move |s| s.put_settings(&[entry], Some(&event))).await?;
    state.log_levels.keep(levels.clone());
    Ok(answer(levels))
}
