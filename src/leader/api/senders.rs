//! The senders a source heard from, and what each sent.

use crate::core::time::now_millis;
use crate::leader::AppState;
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, codes};
use crate::leader::marks::Marks;
use crate::leader::senders::{Now, SourceSenders};
use crate::leader::throughput::{self};
use axum::extract::{Path, State};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new().route(
        "/api/areas/{area}/sources/{id}/senders",
        Methods::new().get(
            "List a source's sender fields, and each sender's rate against its normal range",
            "The area is the source's worker group. `checked` says whether the \
             field is watched for senders. `points` gives each sender's rows per \
             second over the last day. `now`, `low` and `high` are in rows per \
             second too, and are null while the sender is not judged. `watchesNew` \
             says whether a new field is watched when it first arrives.",
            get,
        ),
    )
}

/// `GET /api/areas/{area}/sources/{id}/senders`: the source's sender fields and their senders.
async fn get(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
) -> Result<Envelope<SourceSenders>, Refusal<{ codes([]) }>> {
    let now_ms = now_millis();
    let interval = crate::startup_config::leader_heartbeat_interval();
    let readings = throughput::readings(&state, now_ms, interval, false).await;
    crate::leader::blocking(move || {
        let marks = Marks::read(&state.store);
        let Some(store) = state.registry.series() else {
            return Ok(Envelope::ok(SourceSenders {
                preset: marks.presets_of(&group, &source).senders,
                ..SourceSenders::default()
            }));
        };
        let learned = state.throughput.learned();
        let at = Now {
            store,
            group: &group,
            source: &source,
            now_ms,
        };
        Ok(Envelope::ok(at.senders(&readings, learned.as_deref(), &marks)?))
    })
    .await
}
