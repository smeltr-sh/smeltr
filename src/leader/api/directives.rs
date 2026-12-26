//! Asking one worker to restart or shut down, on its next heartbeat.

use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::{AppState, accounts, asked_by, heartbeat_window, run_store, store};
use axum::extract::{Path, State};

pub(crate) const NO_WORKER: &str = "There is no worker with this ID. Look it up in `GET /api/workers`.";
const NOT_ONLINE: &str = "The worker is not online, or there is no worker with this ID. Check `GET /api/workers`.";
const IS_REVOKED: &str = "The worker is revoked, so it cannot take a request from the leader. Stop it where it runs. \
                          To replace it, enroll a new worker.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/workers/{worker_id}/restart",
            Methods::new().post(
                "Ask a worker to restart its deployment",
                "The worker must be online. It restarts on its next heartbeat, so an accepted request \
                 does not mean that it has restarted. Watch `GET /api/workers`.",
                refusing!(restart_worker, 404 => NO_WORKER, 409 => NOT_ONLINE, 409 => IS_REVOKED),
            ),
        )
        .route(
            "/api/workers/{worker_id}/shutdown",
            Methods::new().post(
                "Ask a worker to stop and exit",
                "The worker must be online. It stops on its next heartbeat, so an accepted request does \
                 not mean that it has stopped. Watch `GET /api/workers`. If a service manager runs the \
                 worker, check whether it starts the worker again.",
                refusing! { shutdown_worker,
                    404 => NO_WORKER,
                    409 => NOT_ONLINE,
                    409 => IS_REVOKED,
                    409 => "The worker runs inside the leader. It stops when the leader stops.",
                },
            ),
        )
}

/// Asks a heartbeating worker to end its deployment and start it again, on its next heartbeat.
pub(crate) async fn restart_worker(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(worker_id): Path<String>,
) -> Result<Envelope, Refusal> {
    ask_worker(
        &state,
        &asked_by(actor),
        &worker_id,
        crate::heartbeat::DirectiveAction::Restart,
        "worker-restart",
    )
    .await
}

/// Asks a heartbeating worker to end its deployment and exit, as a SIGTERM would, on its next heartbeat.
pub(crate) async fn shutdown_worker(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(worker_id): Path<String>,
) -> Result<Envelope, Refusal> {
    ask_worker(
        &state,
        &asked_by(actor),
        &worker_id,
        crate::heartbeat::DirectiveAction::Shutdown,
        "worker-shutdown",
    )
    .await
}

/// Asks `worker_id` to act, on its next heartbeat. The ask is in memory and the worker's to carry out, so the
/// security event says who asked, logged once the ask is taken.
async fn ask_worker(
    state: &AppState,
    actor: &store::Actor,
    worker_id: &str,
    action: crate::heartbeat::DirectiveAction,
    what: &'static str,
) -> Result<Envelope, Refusal> {
    let id = worker_id.to_string();
    let revoked = run_store(state.store.clone(), move |s| {
        Ok(s.list_worker_credentials()?
            .into_iter()
            .find(|c| c.worker_id == id)
            .map(|c| c.revoked))
    })
    .await;
    // A worker gone without a word would take the request whenever it came back.
    if !state.registry.heartbeating(worker_id, heartbeat_window()) {
        return Err(Refusal::conflict(
            "this worker is not heartbeating, so it cannot be asked anything",
        ));
    }
    match revoked? {
        Some(false) => match state.directives.ask(worker_id, action) {
            Ok(()) => {
                accounts::record_async(state.store.clone(), actor, what, worker_id, "ok").await;
                Ok(Envelope::done())
            }
            Err(e) => Err(Refusal::conflict(e)),
        },
        Some(true) => Err(Refusal::conflict(
            "this worker is revoked, so it hears nothing from this leader",
        )),
        None => Err(Refusal::not_found("no such worker has ever enrolled")),
    }
}
