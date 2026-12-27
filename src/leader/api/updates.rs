//! Whether a newer release is out, and whether the leader checks for one.

use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Envelope, Refusal, Settings};
use crate::leader::store::{Actor, StoredSettings};
use crate::leader::updates::{Checking, TIMEOUT, checking};
use crate::leader::{AppState, run_store};
use axum::Json;
use axum::extract::State;
use std::time::Duration;

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/settings/updates",
            Methods::new()
                .get(
                    "Read whether the leader checks for new releases",
                    "If `check` is true, the leader asks smeltr.sh once a day whether a newer \
                     release is published. `newerRelease` in `GET /api/system` names the one it \
                     found.",
                    get_settings,
                )
                .put(
                    "Turn the daily check for new releases on or off",
                    "When you turn it on, the leader checks at once.",
                    put_settings,
                ),
        )
        .route(
            "/api/settings/updates/check",
            Methods::new().post(
                "Check for a new release now",
                "The answer comes when the check has ended, even if it failed. Then read \
                 `releaseCheck` in `GET /api/system`. If it has a `failure`, the check \
                 failed. Otherwise, `newerRelease` is there if a newer release is published.",
                refusing! { post_check,
                    409 => "The daily check is off. Turn it on with `PUT /api/settings/updates`.",
                    409 => "The leader's build is not a release, so it never checks for one.",
                    409 => "The check took too long. Try again later.",
                },
            ),
        )
}

/// `GET /api/settings/updates`.
async fn get_settings(State(state): State<AppState>) -> Result<Envelope<Settings<Checking>>, Refusal> {
    Ok(Envelope::settings(run_store(state.store, Checking::read).await?, None))
}

/// `PUT /api/settings/updates`. Recorded with who set it, in the transaction that sets it; the timer checks at once
/// when it is turned on.
async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<Checking>,
) -> Result<Envelope<Settings<Checking>>, Refusal> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let said = if request.check { "on" } else { "off" };
    let event = crate::leader::accounts::event_for(&actor, "update-settings-change", said, "ok");
    let written = run_store(state.store.clone(), move |s| {
        s.put_settings(&[request.entry()], Some(&event))?;
        Ok(request)
    })
    .await;
    state.updates.wake.notify_one();
    Ok(Envelope::settings(written?, None))
}

/// `POST /api/settings/updates/check`: wake the timer to check now, and answer once that check is recorded. If a
/// check is already under way, it answers the request.
async fn post_check(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
) -> Result<Envelope<Settings<Checking>>, Refusal> {
    if crate::version::RELEASE.is_none() {
        return Err(Refusal::conflict(
            "this build is not a release, so it never checks for one",
        ));
    }
    if !run_store(state.store.clone(), checking).await? {
        return Err(Refusal::conflict("checking for new releases is off"));
    }
    // The check gives up after TIMEOUT and is recorded as failed; the extra 5s is for recording it in the store.
    if !state.updates.check_now(TIMEOUT + Duration::from_secs(5)).await {
        return Err(Refusal::conflict("the check did not finish in time"));
    }
    // A check that finds nothing new changes no setting, so who asked for it is recorded here.
    let actor = actor.map_or_else(Actor::system, |a| a.0);
    crate::leader::accounts::record_async(state.store.clone(), &actor, "update-check", "", "ok").await;
    get_settings(State(state)).await
}
