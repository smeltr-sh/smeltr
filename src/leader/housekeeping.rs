//! The leader's own periodic work, due whether or not a worker heartbeats or a person reads anything.

use super::{
    AppState, PRUNE_PROGRESS_EVERY, capture, forget, pack_repo, prune_source_progress, registry::cut_over_if_due,
    warnings::catalog,
};
use crate::core::time::now_millis;

/// Runs [`tick`] once a heartbeat interval, for as long as the leader runs.
pub async fn run(state: AppState) {
    loop {
        tick(&state, now_millis()).await;
        tokio::time::sleep(crate::startup_config::leader_heartbeat_interval()).await;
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
                crate::recovered!(
                    failing.clear(),
                    name: "issues_read_again", target: "status",
                    "the issues are read again"
                );
            }
            Err(e) => {
                crate::retry_failed!(failing.fail_due(e.to_string()), name: "issues_unreadable", target: "status", "the issues could not be read, so none are logged as beginning or ending");
            }
        }
    }

    // A finished session that nobody collected would otherwise hold its records until the process restarted.
    state.captures.sweep(capture::HELD_IDLE, capture::HELD_AT_MOST);
}
