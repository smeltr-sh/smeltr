//! Removing or revoking a worker, and how long the leader keeps a worker that went quiet.

use crate::core::time::now_millis;
use crate::leader::api::directives::NO_WORKER;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Envelope, Refusal, Settings};
use crate::leader::forget::{
    DEFAULT_FORGET_AFTER, Forgetting, MAX_FORGET_AFTER, MIN_FORGET_AFTER, checked, forget_after, free_assignments,
};
use crate::leader::store::{Actor, StoredSettings};
use crate::leader::{AppState, accounts, asked_by, heartbeat_window, run_store, store};
use axum::Json;
use axum::extract::{Path, State};
use std::time::Duration;

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/workers/{worker_id}",
            Methods::new().delete(
                "Remove a worker for good",
                "You cannot undo this, and the worker's ID cannot enroll again. If the worker is online, \
                 shut it down or revoke it first.",
                refusing! { remove_worker,
                    404 => NO_WORKER,
                    409 => "The worker is online. Shut it down or revoke it first.",
                },
            ),
        )
        .route(
            "/api/workers/{worker_id}/revoke",
            Methods::new().post(
                "Revoke a worker's credential",
                "Plan how to enroll a replacement first. The worker loses its access to the leader, and \
                 its single-worker sources move to another worker.",
                refusing!(revoke_worker, 404 => NO_WORKER),
            ),
        )
        .route(
            "/api/settings/workers",
            Methods::new()
                .get(
                    "Read how long a silent ephemeral worker stays in the list",
                    "`minSeconds` and `maxSeconds` are the limits of what you can set.",
                    refusing! { get_settings,
                        422 => "The stored time could not be read, or is not between 60 and 2,592,000 seconds. Set another \
                            with `PUT /api/settings/workers`.",
                    },
                )
                .put(
                    "Set how long a silent ephemeral worker stays in the list",
                    "The leader removes an ephemeral worker that sends no heartbeat for this \
                     long. Choose a time longer than a worker takes to restart, because a removed \
                     worker must enroll again. Time while the leader is down does not count. \
                     Permanent and revoked workers stay until you remove them.",
                    put_settings,
                ),
        )
}

/// `GET` and `PUT /api/settings/workers`: how long an ephemeral worker may be silent before it is forgotten, the
/// bounds the form may offer, and the default it marks a change from. Seconds on the wire.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WorkerSettingsDto {
    #[serde(flatten)]
    forgetting: Forgetting,
    default_seconds: u64,
    min_seconds: u64,
    max_seconds: u64,
}

fn answer(forget_after: Duration) -> Envelope<Settings<WorkerSettingsDto>> {
    let shown = WorkerSettingsDto {
        forgetting: Forgetting { forget_after },
        default_seconds: DEFAULT_FORGET_AFTER.as_secs(),
        min_seconds: MIN_FORGET_AFTER.as_secs(),
        max_seconds: MAX_FORGET_AFTER.as_secs(),
    };
    Envelope::settings(shown, None)
}

/// `GET /api/settings/workers`.
async fn get_settings(State(state): State<AppState>) -> Result<Envelope<Settings<WorkerSettingsDto>>, Refusal> {
    // A stored setting the bounds no longer allow is the form's to correct.
    let read = run_store(state.store, |s| Ok(forget_after(s))).await?;
    Ok(answer(read.map_err(Refusal::invalid)?))
}

/// `PUT /api/settings/workers`. Recorded with who set it, in the transaction that sets it.
///
/// `actor` is optional for the reason [`crate::leader::api::enrollment_codes::mint`]'s is: a router composed without a gate.
async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<Forgetting>,
) -> Result<Envelope<Settings<WorkerSettingsDto>>, Refusal> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let forget_after = checked(request.forget_after).map_err(Refusal::invalid)?;
    let event = crate::leader::accounts::event_for(
        &actor,
        "worker-settings-change",
        &format!("{}s", forget_after.as_secs()),
        "ok",
    );
    run_store(state.store, move |s| s.put_settings(&[request.entry()], Some(&event))).await?;
    Ok(answer(forget_after))
}

/// Removes a worker that is not heartbeating, or is revoked, for good: revoked, and gone from every list. Its id
/// stays refused, so the enrollment code that brought it in cannot bring it back. A heartbeating worker is refused,
/// since removing it would leave a process nobody can see still moving data. A revoked one is not: this leader
/// already refuses its heartbeats, so the beats still inside the window are from before the revocation, and it can
/// no longer be asked to shut down.
pub(crate) async fn remove_worker(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(worker_id): Path<String>,
) -> Result<Envelope, Refusal> {
    let event = accounts::event_for(&asked_by(actor), "worker-remove", &worker_id, "ok");
    let id = worker_id.clone();
    let revoked = run_store(state.store.clone(), move |s| {
        Ok(s.list_worker_credentials()?
            .into_iter()
            .any(|c| c.worker_id == id && c.revoked))
    })
    .await;
    if !revoked? && state.registry.heartbeating(&worker_id, heartbeat_window()) {
        return Err(Refusal::conflict("this worker is heartbeating; shut it down first"));
    }
    let id = worker_id.clone();
    let now_ms = now_millis();
    match run_store(state.store.clone(), move |s| s.remove_worker(&id, now_ms, Some(&event))).await? {
        true => {
            tracing::info!(name: "removed", target: "enrollment", subject = %worker_id, "a worker was removed");
            state.registry.forget_worker(&worker_id);
            state.directives.forget(&worker_id);
            free_assignments(&state, &worker_id).await;
            Ok(Envelope::done())
        }
        false => Err(Refusal::not_found("no such worker has ever enrolled")),
    }
}

/// Soft revocation: blocks the worker's future heartbeats and fetches. The single-worker sources it held go to
/// another worker on that one's next beat, since this one will never report their progress again.
pub(crate) async fn revoke_worker(
    State(state): State<AppState>,
    actor: Option<axum::Extension<store::Actor>>,
    Path(worker_id): Path<String>,
) -> Result<Envelope, Refusal> {
    let id = worker_id.clone();
    let event = accounts::event_for(&asked_by(actor), "worker-revoke", &worker_id, "ok");
    let result = run_store(state.store.clone(), move |s| {
        s.revoke_worker_credential(&id, Some(&event))
    })
    .await;
    match result? {
        true => {
            tracing::info!(name: "revoked", target: "enrollment", subject = %worker_id, "a worker was revoked");
            free_assignments(&state, &worker_id).await;
            Ok(Envelope::done())
        }
        false => Err(Refusal::not_found("no such worker has ever enrolled")),
    }
}
