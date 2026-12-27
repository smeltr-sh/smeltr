//! The git host the leader follows: its settings, a sync now, and overwriting a branch the host moved.

use crate::core::time::now_millis;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::api::secrets::KEY_IS_BROKEN;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::remote::{
    MAX_POLL, MIN_POLL, PushFailure, Remote, SyncState, TOKEN_KEY, check_url, configured, forget, host_branch,
    push_branch, refused_push, sync_now,
};
use crate::leader::store::{Actor, SecretSave, StoredSettings};
use crate::leader::{AppState, git, run_store};
use axum::Json;
use axum::extract::State;
use std::time::Duration;

pub(crate) const REMOTE_FAILED: &str = "The Git remote refused the push, or the leader could not reach the remote. \
                                        `errors` says why. Fix the cause, and then send the request again.";
const NO_REMOTE: &str = "The leader follows no Git remote. Set one with `PUT /api/settings/git-remote`.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/branches/{name}/overwrite",
            Methods::new().post(
                "Replace a branch on the Git remote with the leader's",
                "This discards the commits that only the remote's branch has. Use it if \
                 `push.state` of the branch in `GET /api/branches` is `refused`. Send the \
                 branch's `head` as `tip` and its `push.hostTip` as `hostTip`. Omit `hostTip` \
                 if `push.hostTip` is omitted.",
                refusing! { overwrite,
                    409 => NO_REMOTE,
                    409 => "The branch is not on the leader, or it has moved on the leader or on the remote since you \
                        read it. Read `GET /api/branches` again before you retry.",
                    422 => "The branch is main. The leader never replaces main on the remote. Name a work branch.",
                    422 => "`hostTip` is not a commit ID. Send the branch's `push.hostTip` from `GET /api/branches`. If \
                        the branch has none, leave out `hostTip`.",
                    502 => REMOTE_FAILED,
                },
            ),
        )
        .route(
            "/api/settings/git-remote",
            Methods::new()
                .get(
                    "Read the Git remote and its last sync",
                    "If `url` is empty, the leader follows no remote. `sync.syncedAt` is when the \
                     remote last answered, and `sync.failure` says why the last sync failed. The \
                     answer never has the token. `tokenSet` says whether one is stored.",
                    get_settings,
                )
                .put(
                    "Set the Git remote that the leader follows",
                    "The leader fetches the remote's main every `pollSeconds` and deploys what it \
                     finds. Set `pollSeconds` from 10 to 86400, or to 0 to fetch only when you ask \
                     for a sync. To disconnect the remote, send an empty `url`.\n\n\
                     If the remote needs you to sign in, set `user` and `token`. If you leave out \
                     `token`, the stored one is kept, unless you change `url`. To remove it, send \
                     an empty `token`.\n\n\
                     Set `approvePushes` to true to deploy changes on the leader. Each deploy then \
                     pushes the change to the remote's main. If it is false, merge each change on \
                     the remote, and the leader follows it.",
                    refusing!(put_settings, 409 => KEY_IS_BROKEN),
                ),
        )
        .route(
            "/api/settings/git-remote/sync",
            Methods::new().post(
                "Fetch from the Git remote now",
                "The answer comes when the sync has ended. If the sync failed, `sync.failure` \
                 says why.",
                refusing!(post_sync, 409 => NO_REMOTE),
            ),
        )
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Overwrite {
    /// The branch's tip the admin was shown and chose to push. A save since is not pushed unseen.
    pub(crate) tip: String,
    /// The host's tip the admin was shown and chose to overwrite; `None` when the host had no such branch.
    pub(crate) host_tip: Option<String>,
}

/// Push a branch the host refused over what the host holds, by a lease on what the admin was shown of both: if either
/// has moved since, this is refused too, and what the admin is shown next is where the host's branch is now.
pub(crate) async fn overwrite(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    axum::extract::Path(branch): axum::extract::Path<String>,
    Json(request): Json<Overwrite>,
) -> Result<Envelope, Refusal> {
    let actor = actor.map_or_else(Actor::system, |a| a.0);
    if branch == git::MAIN_BRANCH {
        return Err(Refusal::invalid("main is the remote's, and comes back by fetching"));
    }
    let _pushing = state.remote.pushing.lock().await;
    let remote = (run_store(state.store.clone(), configured).await?).ok_or(Refusal::conflict("no remote is set"))?;
    let repo = git::repo_path(&state.data_dir);
    let name = branch.clone();
    // The host's branch was replaced, which no commit of ours records.
    let event = crate::leader::accounts::event_for(&actor, "branch-overwrite", &branch, "ok");
    let push = crate::leader::blocking(move || {
        if git::branch_tip(&repo, &name).as_deref() != Some(request.tip.as_str()) {
            return Err(Refusal::conflict(format!(
                "{name} has been updated since it was viewed; review the branch before overwriting"
            )));
        }
        match push_branch(&repo, &remote, &name, Some(&request.tip), request.host_tip.as_deref())? {
            git::Pushed::Done => Ok(None),
            git::Pushed::Refused => Ok(Some((request.tip, host_branch(&remote, &name)?))),
        }
    });
    let pushed = crate::leader::accounts::audited(state.store.clone(), push, move |refused| {
        refused.is_none().then_some(event)
    });
    match pushed.await? {
        None => {
            state.remote.pushes.lock().remove(&branch);
            Ok(Envelope::done())
        }
        Some((tip, host_tip)) => {
            let failed = PushFailure {
                tip: Some(tip),
                message: refused_push(&branch),
                logged: Default::default(),
                refused: true,
                host_tip,
                at: now_millis(),
            };
            state.remote.pushes.lock().insert(branch.clone(), failed);
            Err(Refusal::conflict(format!(
                "{branch} on the remote has moved again since it was shown: look at it again before overwriting it"
            )))
        }
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RemoteSettingsDto {
    #[serde(flatten)]
    pub(crate) remote: Remote,
    /// Whether a token is stored. The token itself is never sent back.
    pub(crate) token_set: bool,
    min_poll_seconds: u64,
    max_poll_seconds: u64,
    pub(crate) sync: SyncState,
}

/// Returns the remote as set, or the Git remote form's defaults when none is set.
fn answer(state: &AppState, remote: Option<Remote>) -> Envelope<RemoteSettings> {
    let shown = RemoteSettingsDto {
        token_set: remote.as_ref().is_some_and(|r| r.token.is_some()),
        remote: remote.unwrap_or_default(),
        min_poll_seconds: MIN_POLL.as_secs(),
        max_poll_seconds: MAX_POLL.as_secs(),
        sync: state.remote.state(),
    };
    Envelope::settings(shown, None)
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PutRemoteSettings {
    /// An empty URL disconnects the remote.
    pub(crate) url: String,
    #[serde(default)]
    pub(crate) user: String,
    /// `None` keeps the stored token while the URL stays the same; empty removes it.
    pub(crate) token: Option<String>,
    pub(crate) poll_seconds: u64,
    #[serde(default)]
    pub(crate) approve_pushes: bool,
}

/// `GET /api/settings/git-remote`.
pub(crate) async fn get_settings(State(state): State<AppState>) -> Result<Envelope<RemoteSettings>, Refusal> {
    let read = run_store(state.store.clone(), configured).await?;
    Ok(answer(&state, read))
}

/// `PUT /api/settings/git-remote`. Recorded with who set it, in the transaction that sets it. The remote's
/// credential is sealed before it is stored.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<PutRemoteSettings>,
) -> Result<Envelope<RemoteSettings>, Refusal> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let remote = Remote {
        url: request.url.trim().to_string(),
        user: request.user.trim().to_string(),
        token: None,
        poll: Duration::from_secs(request.poll_seconds),
        approve_pushes: request.approve_pushes,
    };
    if !remote.url.is_empty() {
        check_url(&remote.url, true).map_err(Refusal::invalid)?;
    }
    if remote
        .fetch_every()
        .is_some_and(|poll| !(MIN_POLL..=MAX_POLL).contains(&poll))
    {
        return Err(Refusal::invalid(format!(
            "the remote is fetched every {} to {} seconds, or 0 for Sync now only",
            MIN_POLL.as_secs(),
            MAX_POLL.as_secs()
        )));
    }
    let event = crate::leader::accounts::event_for(&actor, "git-remote-change", &remote.url, "ok");
    // After any sync or push in flight, so what it did is never recorded against a remote it was not about.
    let _turn = state.remote.turn.lock().await;
    let _pushing = state.remote.pushing.lock().await;
    let (moved, remote) = run_store(state.store.clone(), move |s| {
        let moved = remote.url != <Remote as StoredSettings>::read(s)?.url;
        let mut entries = vec![remote.entry()];
        entries.extend(SecretSave::sent(request.token, moved).entry(s, TOKEN_KEY)?);
        s.put_settings(&entries, Some(&event))?;
        Ok((moved, configured(s)?))
    })
    .await?;
    if moved {
        forget(&state).await;
    }
    state.remote.settings_changed.notify_one();
    Ok(answer(&state, remote))
}

/// `POST /api/settings/git-remote/sync`: fetch and follow now, without waiting for the timer.
pub(crate) async fn post_sync(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
) -> Result<Envelope<RemoteSettings>, Refusal> {
    // A sync that moves nothing signs nothing, so who asked for it is recorded here.
    let actor = actor.map_or_else(Actor::system, |a| a.0);
    let event = crate::leader::accounts::event_for(&actor, "git-sync", "", "ok");
    let syncing = state.clone();
    let sync = async move { sync_now(&syncing).await };
    crate::leader::accounts::audited(state.store.clone(), sync, move |_| Some(event)).await?;
    get_settings(State(state)).await
}

pub(crate) type RemoteSettings = crate::leader::envelope::Settings<RemoteSettingsDto>;
