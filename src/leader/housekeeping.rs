//! The leader's own periodic work, due whether or not a worker heartbeats or a person reads anything.

use super::{
    AppState, PRUNE_PROGRESS_EVERY, capture, forget, pack_repo, prune_source_progress,
    registry::{Registry, cut_over_if_due},
    series::{Tier, WRITE_EVERY},
    warnings::catalog,
};
use crate::core::time::now_millis;
use std::sync::Arc;
use std::time::Duration;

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

/// Writes the statistics this process's leader has in memory (`series::RegistryStore`) once in [`WRITE_EVERY`], for as
/// long as it runs. It rests after each transaction for as long as that transaction took, so heartbeats
/// get their turn.
pub async fn write_statistics() {
    let mut every = tokio::time::interval(WRITE_EVERY);
    loop {
        every.tick().await;
        let _ = tokio::task::spawn_blocking(|| write_as_of(now_millis(), std::thread::sleep)).await;
    }
}

/// Writes the statistics before the process ends. Does nothing where the process runs no leader.
pub fn stop_before_exit() {
    // As of the next bucket, so the one still open is written too.
    write_as_of(now_millis() + Tier::TenSeconds.bucket_ms(), |_| ());
}

fn write_as_of(now_ms: i64, rest: impl Fn(Duration)) {
    let Some(store) = RUNNING.get().and_then(|registry| registry.series()) else {
        return;
    };
    if let Err(e) = store.maintain(now_ms, rest) {
        tracing::warn!(
            name: "not_written", target: "status",
            error = %e,
            "the leader's statistics could not be written to disk"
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

#[cfg(test)]
mod tests {
    use super::*;

    /// What the last heartbeats brought is written while no worker sends another.
    #[tokio::test]
    async fn the_statistics_are_written_with_no_heartbeat() {
        let dir = std::env::temp_dir().join(format!("smeltr-statistics-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("registry.db");
        let registry = Arc::new(Registry::open(&path).unwrap());
        let ended_ms = now_millis() - 2 * Tier::TenSeconds.bucket_ms();
        (registry.series().unwrap().record_delta("rows", "k", ended_ms, 5.0)).unwrap();
        assert!(RUNNING.set(registry).is_ok());
        let file = rusqlite::Connection::open(&path).unwrap();
        let on_disk = || file.query_row("SELECT count(*) FROM series_points", [], |r| r.get::<_, i64>(0));
        assert_eq!(on_disk().unwrap(), 0);

        let writing = tokio::spawn(write_statistics());
        let written = async {
            while on_disk().unwrap() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        (tokio::time::timeout(Duration::from_secs(30), written).await).expect("the point is written");
        writing.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
