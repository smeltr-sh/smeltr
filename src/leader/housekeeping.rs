//! The leader's own periodic work, due whether or not a worker heartbeats or a person reads anything.

use super::{
    AppState, PRUNE_PROGRESS_EVERY, capture, forget, pack_repo, prune_source_progress,
    registry::{Registry, cut_over_if_due},
    series::Tier,
    warnings::catalog,
};
use crate::core::time::now_millis;
use std::sync::Arc;

/// Runs [`tick`] once a heartbeat interval, for as long as the leader runs.
pub async fn run(state: AppState) {
    let _ = RUNNING.set(state.registry.clone());
    loop {
        tick(&state, now_millis()).await;
        tokio::time::sleep(crate::startup_config::leader_heartbeat_interval()).await;
    }
}

/// The registry of this process's leader, set as it starts.
static RUNNING: std::sync::OnceLock<Arc<Registry>> = std::sync::OnceLock::new();

/// Writes the statistics this process's leader has in memory (`series::RegistryStore`) before the process ends. Does
/// nothing where the process runs no leader.
pub fn stop_before_exit() {
    let Some(store) = RUNNING.get().and_then(|registry| registry.series()) else {
        return;
    };
    // As of the next bucket, so the one still open is written too.
    if let Err(e) = store.maintain(now_millis() + Tier::TenSeconds.bucket_ms()) {
        tracing::warn!(
            name: "not_written", target: "status",
            error = %e,
            "the statistics of the last minute could not be written as the leader stopped, so they are lost"
        );
    }
}

/// Everything periodic that is due at `now_ms`. Each part keeps its own schedule, so calling this more often costs
/// only the checks.
pub(crate) async fn tick(state: &AppState, now_ms: i64) {
    forget::sweep(state, now_ms).await;
    if state.registry.prune_due(now_ms, PRUNE_PROGRESS_EVERY) {
        let state = state.clone();
        tokio::spawn(async move {
            prune_source_progress(&state).await;
            pack_repo(&state).await;
        });
    }
    cut_over_if_due(state, now_ms).await;

    // Every issue begins and ends in the log as it happens, read or not. A catalog that fails here also fails the
    // Issues page, and the page says so.
    if state
        .registry
        .issue_look_due(now_ms, crate::startup_config::leader_heartbeat_interval())
    {
        static FAILING: crate::sync::Mutex<crate::logs::Relog> = crate::sync::Mutex::new(crate::logs::Relog::new());
        let looked = catalog(state).await;
        let mut failing = FAILING.lock();
        match looked {
            Ok(_) => {
                failing.clear();
            }
            Err(e) => {
                crate::retry_failed!(failing.fail_due(e.to_string()), name: "issues_unreadable", target: "status", "the issues could not be read, so none are logged as beginning or ending");
            }
        }
    }

    // A finished session that nobody collected would otherwise hold its records until the process restarted.
    state.captures.sweep(capture::HELD_IDLE, capture::HELD_AT_MOST);
}
