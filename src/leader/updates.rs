//! The check for a newer smeltr: at startup and once a day after, the leader reads the releases published on GitHub,
//! through smeltr.sh, and keeps the newest that is newer than its own. The request names this leader's release,
//! operating system and CPU architecture in its `User-Agent` and nothing else; smeltr.sh counts leaders by them
//! (`website/worker`). A check that fails says why on Admin -> System -> General and raises nothing, so a leader that
//! cannot reach smeltr.sh is never noisy.
//! A build that is not a release has nothing to compare and never checks.

use std::time::Duration;

use axum::Json;
use axum::extract::State;

use super::envelope::{Envelope, Refusal};
use super::store::Actor;
use super::{AppState, run_store};
use crate::core::time::{DateTime, now_millis};

/// Where releases are published: GitHub's list as smeltr.sh serves it, not its "latest". That marker follows the order
/// releases were published in, so a patch to an older line published after a newer major would take it.
const RELEASES: &str = "https://smeltr.sh/api/releases";

/// A release's page on smeltr.sh. `just cut-release` refuses a release without one.
fn page(release: &str) -> String {
    format!("https://smeltr.sh/releases/{release}")
}

/// How often the leader checks.
const EVERY: Duration = Duration::from_secs(24 * 60 * 60);

/// How long one check may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The most a list of releases may hold, notes and all.
const MAX_LIST: usize = 8 * 1024 * 1024;

/// Whether the leader checks; absent is on.
const CHECK_KEY: &str = "updates.check";

/// A published release newer than this leader's.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Newer {
    pub(crate) release: String,
    /// Its page on smeltr.sh, which says what it changed.
    pub(crate) url: String,
    /// When this leader first saw it.
    #[serde(skip)]
    pub(crate) since: DateTime,
}

/// What the last check found.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Checked {
    /// Unix millis.
    checked_at: i64,
    /// Why the list was not read, logged when it was recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<crate::logs::Noted>,
}

/// The leader's checks: what the last found, and what wakes the timer.
#[derive(Default)]
pub struct Updates {
    state: crate::sync::Mutex<(Option<Newer>, Option<Checked>)>,
    /// Wakes the timer to check at once: the setting turned on, or an administrator asked.
    wake: tokio::sync::Notify,
    /// Told each time a check is recorded.
    checked: tokio::sync::Notify,
}

impl Updates {
    fn held(&self) -> crate::sync::MutexGuard<'_, (Option<Newer>, Option<Checked>)> {
        self.state.lock()
    }

    /// The newer release, if the last check that reached GitHub found one.
    pub(crate) fn newer(&self) -> Option<Newer> {
        self.held().0.clone()
    }

    /// When the last check was, and why it failed if it did.
    pub(crate) fn last_check(&self) -> Option<Checked> {
        self.held().1.clone()
    }

    /// A check that read the list. A newer release seen before keeps the time it was first seen.
    fn found(&self, newest: Option<(String, String)>, now: DateTime) {
        let mut held = self.held();
        let since = |release: &str| {
            held.0
                .as_ref()
                .filter(|n| n.release == release)
                .map_or(now, |n| n.since)
        };
        if let Some((release, _)) = &newest
            && held.0.as_ref().is_none_or(|n| n.release != *release)
        {
            tracing::info!(name: "available", target: "updates", %release, "a newer release of Smeltr is out");
        }
        held.0 = newest.map(|(release, url)| Newer {
            since: since(&release),
            release,
            url,
        });
        held.1 = Some(Checked {
            checked_at: now.as_millis(),
            failure: None,
        });
    }

    /// A check that did not read the list. What an earlier check found stands: the release is out whether or not
    /// GitHub answered this time.
    fn failed(&self, why: String, now: DateTime) {
        self.held().1 = Some(Checked {
            checked_at: now.as_millis(),
            // At info, not warn: a line at warn raises an issue in Status, and a check that fails is no issue.
            failure: Some(crate::noted!(
                level: INFO, name: "check_failed", target: "updates",
                "the list of releases could not be read",
                why
            )),
        });
    }

    /// Wake the timer and wait, up to `limit`, for the next check to be recorded. False if no check was recorded in
    /// that time.
    async fn check_now(&self, limit: Duration) -> bool {
        let checked = self.checked.notified();
        tokio::pin!(checked);
        // Waiting before the wake, so a check recorded between the two is not missed.
        checked.as_mut().enable();
        self.wake.notify_one();
        tokio::time::timeout(limit, checked).await.is_ok()
    }

    /// Turned off: nothing found stays, since nothing keeps it current.
    fn forget(&self) {
        *self.held() = (None, None);
    }
}

/// Whether this leader checks.
fn checking(store: &super::store::Store) -> Result<bool, super::store::StoreError> {
    Ok(store.setting(CHECK_KEY)?.as_deref() != Some("false"))
}

/// Check on the timer for as long as the leader runs. Turned off, it waits for the setting to change.
pub async fn poll(state: AppState) {
    let Some(own) = crate::version::RELEASE else {
        return;
    };
    loop {
        let checking = run_store(state.store.clone(), checking).await.unwrap_or_else(|e| {
            tracing::debug!(name: "setting_unreadable", target: "updates", error = %e, "the update-check setting could not be read, so the check runs");
            true
        });
        if !checking {
            state.updates.forget();
            state.updates.wake.notified().await;
            continue;
        }
        let pass = tracing::trace_span!(target: "updates", "a background pass", task = "check for a newer release");
        let now = now_millis();
        match tracing::Instrument::instrument(fetch(own), pass).await {
            Ok(newest) => state.updates.found(newest, now),
            Err(why) => state.updates.failed(why, now),
        }
        state.updates.checked.notify_waiters();
        tokio::select! {
            _ = tokio::time::sleep(EVERY) => {}
            _ = state.updates.wake.notified() => {}
        }
    }
}

/// What the check sends as its User-Agent: `smeltr/1.2.0 (linux; x86_64)`. smeltr.sh reads this shape
/// (`website/worker`).
fn user_agent(own: &str) -> String {
    format!("smeltr/{own} ({}; {})", std::env::consts::OS, std::env::consts::ARCH)
}

/// The newest published release newer than `own`, with its page.
async fn fetch(own: &str) -> Result<Option<(String, String)>, String> {
    let client = super::outbound::client(RELEASES, "smeltr.sh", TIMEOUT, reqwest::redirect::Policy::limited(3))?;
    let response = client
        .get(RELEASES)
        .header(reqwest::header::USER_AGENT, user_agent(own))
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .send()
        .await
        .map_err(|e| format!("could not reach smeltr.sh: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("smeltr.sh answered {}", response.status()));
    }
    let body = super::outbound::read(response, MAX_LIST).await?;
    newest(&body, own)
}

/// One entry of GitHub's list, as far as this reads it.
#[derive(serde::Deserialize)]
struct Published {
    tag_name: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
}

/// The highest `v<major>.<minor>.<patch>` in `list` that is no draft or pre-release, when it is newer than `own`.
fn newest(list: &[u8], own: &str) -> Result<Option<(String, String)>, String> {
    let list: Vec<Published> =
        serde_json::from_slice(list).map_err(|e| format!("could not read the list of releases: {e}"))?;
    let own = parse(own).ok_or_else(|| format!("{own} is not a release"))?;
    Ok(list
        .into_iter()
        .filter(|p| !p.draft && !p.prerelease)
        .filter_map(|p| {
            let name = p.tag_name.strip_prefix('v')?.to_string();
            let (core, pre) = parse(&name)?;
            pre.is_none().then(|| (core, page(&name), name))
        })
        .max_by_key(|(core, ..)| *core)
        .filter(|(core, ..)| newer(*core, own))
        .map(|(_, url, name)| (name, url)))
}

type Core = (u64, u64, u64);

/// `1.2.0` as its numbers, and `1.2.0-rc1`'s pre-release part beside them.
fn parse(release: &str) -> Option<(Core, Option<&str>)> {
    let (core, pre) = match release.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (release, None),
    };
    let mut parts = core.split('.').map(|p| p.parse::<u64>().ok());
    let core = (parts.next()??, parts.next()??, parts.next()??);
    parts.next().is_none().then_some((core, pre))
}

/// Whether a release is newer than `own`. A release is newer than its own pre-releases: `1.0.0` than `1.0.0-rc3`.
fn newer(release: Core, (own, pre): (Core, Option<&str>)) -> bool {
    release > own || (release == own && pre.is_some())
}

/// What Admin -> System -> General reads and saves.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct UpdateSettingsDto {
    check: bool,
}

#[derive(Default, serde::Serialize)]
pub(crate) struct UpdateSettings {
    settings: Option<UpdateSettingsDto>,
}

impl UpdateSettings {
    fn answer(check: Result<bool, Refusal>) -> Envelope<UpdateSettings> {
        match check {
            Ok(check) => Envelope::ok(UpdateSettings {
                settings: Some(UpdateSettingsDto { check }),
            }),
            Err(refusal) => Envelope::refused(refusal),
        }
    }
}

/// `GET /api/settings/updates`.
pub(crate) async fn get_settings(State(state): State<AppState>) -> Envelope<UpdateSettings> {
    UpdateSettings::answer(run_store(state.store, checking).await.map_err(Refusal::from))
}

/// `PUT /api/settings/updates`. Recorded with who set it, in the transaction that sets it; the timer checks at once
/// when it is turned on.
pub(crate) async fn put_settings(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<UpdateSettingsDto>,
) -> Envelope<UpdateSettings> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let check = request.check;
    let event = super::accounts::event_for(&actor, "update-settings-change", if check { "on" } else { "off" }, "ok");
    let written = run_store(state.store.clone(), move |s| {
        s.put_settings(&[(CHECK_KEY, check.to_string())], Some(&event))
    })
    .await;
    state.updates.wake.notify_one();
    UpdateSettings::answer(written.map(|()| check).map_err(Refusal::from))
}

/// `POST /api/settings/updates/check`: wake the timer to check now, and answer once that check is recorded. If a
/// check is already under way, it answers the request.
pub(crate) async fn post_check(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
) -> Envelope<UpdateSettings> {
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
    super::accounts::record_async(state.store.clone(), &actor, "update-check", "", "ok").await;
    get_settings(State(state)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(entries: &[(&str, bool, bool)]) -> Vec<u8> {
        let entries: Vec<_> = entries
            .iter()
            .map(|(tag, draft, prerelease)| {
                serde_json::json!({
                    "tag_name": tag,
                    "html_url": format!("https://github.com/smeltr-sh/smeltr/releases/tag/{tag}"),
                    "draft": draft,
                    "prerelease": prerelease,
                    "body": "notes",
                })
            })
            .collect();
        serde_json::to_vec(&entries).unwrap()
    }

    /// The timer as `poll` runs it, without the network: each wake records a check.
    fn timer(updates: &std::sync::Arc<Updates>) {
        let updates = updates.clone();
        tokio::spawn(async move {
            loop {
                updates.wake.notified().await;
                updates.found(None, DateTime::from_millis(1));
                updates.checked.notify_waiters();
            }
        });
    }

    #[tokio::test]
    async fn checking_now_wakes_the_timer_and_answers_once_its_check_is_recorded() {
        let updates = std::sync::Arc::new(Updates::default());
        timer(&updates);
        assert!(updates.check_now(Duration::from_secs(5)).await);
        assert_eq!(updates.last_check().map(|l| l.checked_at), Some(1));
        assert!(
            updates.check_now(Duration::from_secs(5)).await,
            "a second ask checks again"
        );
    }

    #[tokio::test]
    async fn checking_now_with_no_timer_running_gives_up_at_its_limit() {
        let updates = Updates::default();
        assert!(!updates.check_now(Duration::from_millis(50)).await);
        assert_eq!(updates.last_check(), None);
    }

    #[test]
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn the_user_agent_names_the_release_operating_system_and_architecture() {
        assert_eq!(user_agent("1.2.0"), "smeltr/1.2.0 (linux; x86_64)");
    }

    #[test]
    fn the_newest_is_the_highest_version_not_the_last_published() {
        let published = list(&[
            ("v1.2.4", false, false),
            ("v2.0.0", false, false),
            ("v1.3.0", false, false),
        ]);
        assert_eq!(
            newest(&published, "1.2.0").unwrap(),
            Some(("2.0.0".into(), "https://smeltr.sh/releases/2.0.0".into()))
        );
        assert_eq!(newest(&published, "2.0.0").unwrap(), None, "nothing newer than its own");
        assert_eq!(
            newest(&published, "2.1.0").unwrap(),
            None,
            "nor than a release GitHub no longer lists"
        );
    }

    #[test]
    fn drafts_pre_releases_and_other_tags_are_not_releases() {
        let published = list(&[
            ("v1.3.0", true, false),
            ("v1.4.0-rc1", false, true),
            ("v1.5.0-rc1", false, false),
            ("nightly", false, false),
            ("v1.6", false, false),
            ("v1.2.1", false, false),
        ]);
        assert_eq!(
            newest(&published, "1.2.0").unwrap().map(|n| n.0).as_deref(),
            Some("1.2.1")
        );
    }

    #[test]
    fn a_release_is_newer_than_its_own_pre_releases() {
        let published = list(&[("v1.0.0", false, false)]);
        assert_eq!(
            newest(&published, "1.0.0-rc3").unwrap().map(|n| n.0).as_deref(),
            Some("1.0.0")
        );
        assert_eq!(newest(&published, "1.0.1-rc1").unwrap(), None);
    }

    #[test]
    fn an_answer_that_is_not_a_list_is_a_failure() {
        assert!(newest(br#"{"message":"API rate limit exceeded"}"#, "1.2.0").is_err());
    }

    #[test]
    fn a_newer_release_keeps_when_it_was_first_seen_and_a_failure_keeps_it() {
        let updates = Updates::default();
        let v = |r: &str| Some((r.to_string(), format!("u/{r}")));
        updates.found(v("1.3.0"), DateTime::from_millis(10));
        updates.found(v("1.3.0"), DateTime::from_millis(20));
        assert_eq!(updates.newer().unwrap().since, DateTime::from_millis(10));
        let seen = crate::logs::said(|| updates.failed("down".into(), DateTime::from_millis(30)));
        let levels: Vec<_> = seen
            .iter()
            .map(|(level, class, kind, _)| (*level, class.as_str(), kind.as_str()))
            .collect();
        assert_eq!(
            levels,
            [(tracing::Level::INFO, "updates", "check_failed")],
            "logged, but raises no issue"
        );
        assert_eq!(updates.newer().unwrap().release, "1.3.0", "the release is still out");
        let checked = updates.last_check().unwrap();
        assert_eq!((checked.checked_at, checked.failure.as_deref()), (30, Some("down")));
        updates.found(v("1.4.0"), DateTime::from_millis(40));
        assert_eq!(
            updates.newer().unwrap().since,
            DateTime::from_millis(40),
            "another release is news again"
        );
        updates.found(None, DateTime::from_millis(50));
        assert_eq!(updates.newer(), None, "a release GitHub no longer lists");
    }
}
