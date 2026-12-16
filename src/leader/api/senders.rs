//! The senders a source heard from, and what each sent.

use crate::core::time::now_millis;
use crate::leader::AppState;
use crate::leader::envelope::Envelope;
use crate::leader::marks::Marks;
use crate::leader::senders::Now;
use crate::leader::senders::SourceSenders;
use crate::leader::throughput::{self};
use axum::extract::{Path, State};

/// `GET /api/areas/:area/sources/:id/senders`: the source's sender fields and their senders.
pub(crate) async fn get(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
) -> Envelope<SourceSenders> {
    let now_ms = now_millis();
    let interval = crate::startup_config::leader_heartbeat_interval();
    let readings = throughput::readings(&state, now_ms, interval, false).await;
    crate::leader::blocking_answer(move || {
        let marks = Marks::read(&state.store);
        let Some(store) = state.registry.series() else {
            return Envelope::ok(SourceSenders {
                preset: marks.presets_of(&group, &source).senders,
                ..SourceSenders::default()
            });
        };
        let learned = state.throughput.learned();
        let at = Now {
            store,
            group: &group,
            source: &source,
            now_ms,
        };
        at.senders(&readings, learned.as_deref(), &marks).into()
    })
    .await
}
