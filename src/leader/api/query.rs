//! The series and metrics the charts draw, read back from the registry.

use axum::extract::{Query, State};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::{AppState, access};
use crate::core::time::now_millis;
use crate::leader::query::Draw;
use crate::leader::query::SeriesAnswer;
use crate::leader::query::StoredMetric;
use crate::leader::query::answer;
use crate::leader::query::metrics;

/// `GET /api/series`'s query.
#[derive(Debug, serde::Deserialize)]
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
#[derive(serde::Serialize)]
pub(crate) struct MetricList {
    metrics: Vec<StoredMetric>,
}

/// `GET /api/series`. The gate lets in anyone viewing somewhere; the answer holds only the caller's groups.
pub(crate) async fn get_series(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<SeriesQuery>,
) -> Result<Envelope<SeriesAnswer>, Refusal> {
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
pub(crate) async fn get_metrics(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
) -> Result<Envelope<MetricList>, Refusal> {
    let Some(store) = state.registry.series() else {
        return Ok(Envelope::ok(MetricList { metrics: Vec::new() }));
    };
    let sees = |group: &str| access.allows(group, access::Level::Viewer);
    metrics(store, sees)
        .map(|metrics| Envelope::ok(MetricList { metrics }))
        .map_err(|e| Refusal::internal(e.to_string()))
}
