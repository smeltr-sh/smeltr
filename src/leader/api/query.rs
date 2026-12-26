//! The series and metrics the charts draw, read back from the registry.

use crate::core::time::now_millis;
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, codes};
use crate::leader::query::{Draw, SeriesAnswer, StoredMetric, answer, metrics};
use crate::leader::{AppState, access};
use axum::extract::{Query, State};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/series",
            Methods::new().get(
                "Query a metric across a time window",
                "Take `metric` from `GET /api/series/metrics`. `filter` takes label:value pairs, \
                 separated by commas. `by` takes the labels to split the answer by, separated by commas. \
                 Leave out `by` to add everything into one series. `windowMinutes` is at most 43200, \
                 which is 30 days. `agoMinutes` ends the window that many minutes before now. A counter \
                 is drawn as a rate. Set `draw=totals` to read what each minute, hour or day added up to \
                 instead. `utcOffsetMinutes` sets where those hours and days begin.",
                get_series,
            ),
        )
        .route(
            "/api/series/metrics",
            Methods::new().get(
                "List the stored metrics and their label values",
                "Use a metric's name and labels to build a `GET /api/series` query. `counter` says \
                 whether the metric only counts up. The `group` label is the worker group.",
                get_metrics,
            ),
        )
}

/// `GET /api/series`'s query.
#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SeriesQuery {
    pub(crate) metric: String,
    /// `label:value` pairs, comma-separated; a series must match every one.
    #[serde(default)]
    pub(crate) filter: String,
    /// The labels, comma-separated, whose values become the answer's series; if empty, every subject is added into one series.
    #[serde(default)]
    pub(crate) by: String,
    #[serde(default = "default_window_minutes")]
    pub(crate) window_minutes: i64,
    #[serde(default)]
    pub(crate) draw: Draw,
    /// The reader's offset from UTC, east positive: where its hours and days begin.
    #[serde(default)]
    pub(crate) utc_offset_minutes: i64,
    /// How long before now the window ends: a week, for the line a chart compares itself with.
    #[serde(default)]
    pub(crate) ago_minutes: i64,
}

fn default_window_minutes() -> i64 {
    60
}

/// What `GET /api/series/metrics` answers.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct MetricList {
    metrics: Vec<StoredMetric>,
}

/// `GET /api/series`. The gate lets in anyone viewing somewhere; the answer holds only the caller's groups.
async fn get_series(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<SeriesQuery>,
) -> Result<Envelope<SeriesAnswer>, Refusal<{ codes([400]) }>> {
    let Some(store) = state.registry.series() else {
        return Err(Refusal::unavailable("this leader keeps no series"));
    };
    let sees = |group: &str| access.allows(group, access::Level::Viewer);
    match answer(store, &query, sees, now_millis()) {
        Ok(Ok(answer)) => Ok(Envelope::ok(answer)),
        Ok(Err(why)) => Err(Refusal::bad_request(why)),
        Err(e) => Err(Refusal::internal(e.to_string())),
    }
}

/// `GET /api/series/metrics`.
async fn get_metrics(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
) -> Result<Envelope<MetricList>, Refusal<{ codes([]) }>> {
    let Some(store) = state.registry.series() else {
        return Ok(Envelope::ok(MetricList { metrics: Vec::new() }));
    };
    let sees = |group: &str| access.allows(group, access::Level::Viewer);
    metrics(store, sees)
        .map(|metrics| Envelope::ok(MetricList { metrics }))
        .map_err(|e| Refusal::internal(e.to_string()))
}
