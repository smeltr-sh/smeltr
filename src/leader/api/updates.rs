//! Whether a newer release is out, and whether the leader checks for one.

use crate::leader::envelope::{Envelope, Refusal, Settings};
use crate::leader::store::{Actor, StoredSettings};
use crate::leader::updates::Checking;
use crate::leader::updates::TIMEOUT;
use crate::leader::updates::checking;
use crate::leader::{AppState, run_store};
use axum::Json;
use axum::extract::State;
use std::time::Duration;

/// `GET /api/settings/updates`.
pub(crate) async fn get_settings(State(state): State<AppState>) -> Envelope<Settings<Checking>> {
    Envelope::settings(run_store(state.store, Checking::read).await, None)
}

/// `PUT /api/settings/updates`. Recorded with who set it, in the transaction that sets it; the timer checks at once
/// when it is turned on.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<Checking>,
) -> Envelope<Settings<Checking>> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let said = if request.check { "on" } else { "off" };
    let event = crate::leader::accounts::event_for(&actor, "update-settings-change", said, "ok");
    let written = run_store(state.store.clone(), move |s| {
        s.put_settings(&[request.entry()], Some(&event))?;
        Ok(request)
    })
    .await;
    state.updates.wake.notify_one();
    Envelope::settings(written, None)
}

/// `POST /api/settings/updates/check`: wake the timer to check now, and answer once that check is recorded. If a
/// check is already under way, it answers the request.
pub(crate) async fn post_check(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
) -> Envelope<Settings<Checking>> {
    if crate::version::RELEASE.is_none() {
        return Envelope::refused(Refusal::conflict(
            "this build is not a release, so it never checks for one",
        ));
    }
    match run_store(state.store.clone(), checking).await {
        Ok(true) => {}
        Ok(false) => return Envelope::refused(Refusal::conflict("checking for new releases is off")),
        Err(e) => return Envelope::refused(Refusal::from(e)),
    }
    // The check gives up after TIMEOUT and is recorded as failed; the extra 5s is for recording it in the store.
    if !state.updates.check_now(TIMEOUT + Duration::from_secs(5)).await {
        return Envelope::refused(Refusal::conflict("the check did not finish in time"));
    }
    // A check that finds nothing new changes no setting, so who asked for it is recorded here.
    let actor = actor.map_or_else(Actor::system, |a| a.0);
    crate::leader::accounts::record_async(state.store.clone(), &actor, "update-check", "", "ok").await;
    get_settings(State(state)).await
}
