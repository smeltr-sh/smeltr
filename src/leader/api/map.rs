//! The map, its measurements and one node's counts: what the fleet runs on a branch, and what it reads now.

use crate::config_file;
use crate::core::time::now_millis;
use crate::leader::api::branch::NOT_A_BRANCH_NAME;
use crate::leader::api::config::{BAD_NAME, NO_GROUP};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::{AppState, api, blocking};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/map",
            Methods::new().get(
                "Read the topology of sources, pipelines and destinations",
                "Leave out `branch` to read main. The answer includes only the worker groups you can \
                 view.",
                refusing!(get_map, 422 => NOT_A_BRANCH_NAME),
            ),
        )
        .route(
            "/api/map/measurements",
            Methods::new().get(
                "Read live measurements for nodes on the map",
                "If `commit` is not the commit of the map you read, read the map again. Leave out \
                 `branch` to read main. The answer includes only the worker groups you can view.",
                refusing!(get_map_measurements, 422 => NOT_A_BRANCH_NAME),
            ),
        )
        .route(
            "/api/areas/{area}/stats",
            Methods::new().get(
                "Read the recent counts of one source, pipeline or destination",
                "The area is the ID of a worker group. `id` is the ID of the source, \
                 pipeline or destination. `windowMinutes` can be from 1 to 43200, which \
                 is 30 days. The answer has `source`, `pipeline` or `destination`, \
                 whichever `kind` names. Leave out `branch` to read main.",
                refusing! { get_stats,
                    404 => NO_GROUP,
                    404 => "The worker group has no object of this `kind` with this `id`. Look it up in `GET \
                        /api/map`.",
                    422 => BAD_NAME,
                },
            ),
        )
}

// -- topology map ---------------------------------------------------------
//
// The whole fleet's compiled topology for a branch, as nodes and edges banded by worker group (design doc "The
// map"; `crate::leader::map` builds it). Unlike preview and route preview (`leader::preview`), this reads the branch's own
// stored bundle rather than a client-supplied draft: the map is a view of what is committed, not of an editor's
// in-progress buffer, so it needs only a branch name -- never an area, which names the bundle an *editor* is
// working in and has nothing to say about what the fleet runs (`docs/user-stories.md` G2: "a group is a filter on
// that view rather than a mode that hides the rest"). The gate let in anyone viewing somewhere, so the groups are
// the ones the caller holds (`map::visible_groups`).

async fn get_map(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::Extension(access): axum::Extension<crate::leader::access::Access>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
) -> Result<Envelope<crate::leader::map::Map>, Refusal> {
    let branch = q.name().to_string();
    let read = move || -> Result<
        (
            config_file::RawBundle,
            config_file::BundleAt,
            Vec<crate::leader::map::GroupBundle>,
            String,
        ),
        Refusal,
    > {
        let shared = api::config::Reading::open(&branch, config_file::SHARED_DIR)?;
        let groups = group_bundles(&shared, visible_groups(&shared, &access)?)?;
        Ok((shared.raw(), shared.at(), groups, shared.commit.clone()))
    };
    let (shared_raw, shared_at, groups, commit) = blocking(read).await?;
    let warnings = crate::leader::warnings::warnings_snapshot(&state).await?;
    // Compiling is the expensive part -- `run_route_preview` above pays the same cost the same way -- so it runs
    // off the async executor too.
    let build = move || {
        Ok::<_, Refusal>(crate::leader::map::build(
            shared_raw,
            &shared_at,
            groups,
            &warnings,
            state.registry.series(),
        ))
    };
    let map = blocking(build).await?;
    Ok(Envelope::ok(crate::leader::map::Map {
        commit: Some(commit),
        ..map
    }))
}

// -- map measurements ---------------------------------------------------------
//
// What the map's nodes report now, polled on its own so a refresh never recompiles the fleet
// (`leader::measurements`). The branch is read only for its commit: that is how the page learns
// the topology it drew is out of date.

async fn get_map_measurements(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::Extension(access): axum::Extension<crate::leader::access::Access>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
) -> Result<Envelope<crate::leader::measurements::Measurements>, Refusal> {
    use crate::leader::measurements::Measurements;
    let branch = q.name().to_string();
    let warnings = crate::leader::warnings::warnings_snapshot(&state).await?;
    let readings = crate::leader::throughput::readings(
        &state,
        now_millis(),
        crate::startup_config::leader_heartbeat_interval(),
        true,
    )
    .await;
    let answer = move || -> Result<Measurements, Refusal> {
        let commit = api::config::Reading::open(&branch, config_file::SHARED_DIR)?.commit;
        let sources = state.store.assigned_sources().unwrap_or_else(|e| {
            tracing::warn!(
                name: "assignments_unreadable", target: "status",
                error = %e,
                "could not read which worker each single-worker source is assigned to, so the map names none"
            );
            Vec::new()
        });
        let reading_now = crate::leader::measurements::reading_now(&sources, |h| {
            state.registry.assignments.seen(
                &h.worker,
                &h.group,
                &h.key,
                crate::leader::assignments::Clock::at(state.registry.up_for()),
            )
        });
        let snapshot = state.registry.snapshot();
        let live = crate::leader::stats::Live {
            snapshot: &snapshot,
            heartbeat_interval: crate::startup_config::leader_heartbeat_interval(),
            learning: crate::leader::marks::Marks::default(),
        };
        Ok(Measurements {
            commit: Some(commit),
            ..crate::leader::measurements::build(
                &warnings,
                state.registry.series(),
                crate::leader::measurements::Assigned {
                    sources: &sources,
                    reading_now: &reading_now,
                },
                live,
                now_millis(),
            )
            .with_expected(&readings)
            .visible_to(&access)
        })
    };
    Ok(Envelope::ok(blocking(answer).await?))
}

// -- object stats ------------------------------------------------------------
//
// One node's counts, for the map's focus view (`crate::leader::stats`). Reads one group's committed bundle rather
// than every group's, which `/api/map` needs and this does not: the question is about one object, and the group it
// runs in is part of naming it.

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StatsQuery {
    /// Branch only, the same as the map's: stats are about what the fleet runs, never about an editor's buffer.
    #[serde(flatten)]
    branch: api::config::BranchQuery,
    kind: crate::leader::map::NodeKind,
    id: String,
    #[serde(default = "default_stats_window_minutes")]
    window_minutes: i64,
}

fn default_stats_window_minutes() -> i64 {
    10
}

async fn get_stats(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::extract::Path(group): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<StatsQuery>,
) -> Envelope<crate::leader::stats::Stats> {
    let branch = q.branch.name().to_string();
    let (kind, id) = (q.kind, q.id.clone());
    let window =
        std::time::Duration::from_secs((q.window_minutes.clamp(1, crate::leader::MAX_WINDOW_MINUTES) * 60) as u64);

    // Reading the repository, compiling, and reading the series are all blocking, and the last two are the expensive
    // ones -- the same split `get_map` makes for the same reason, which means carrying `state` in rather than
    // touching the registry back on the executor.
    let answer = {
        let (group, id) = (group.clone(), id.clone());
        move || -> Result<Envelope<crate::leader::stats::Stats>, Refusal> {
            let loaded = api::config::Reading::open(&branch, &group).and_then(|reading| {
                let repo = crate::leader::git::repo_path(&crate::startup_config::leader_data_dir());
                crate::leader::tree::known_group_at(&repo, &reading.commit, &group)?
                    .ok_or_else(|| Refusal::not_found(format!("there is no worker group {group:?}")))?
                    .without_errors()
                    .map_err(|e| Refusal::internal(e.to_string()))
            });
            Ok(match loaded {
                Err(e) => crate::leader::stats::Stats::failed(&group, kind, &id, e),
                Ok(system) => {
                    // A queue's fill is a level, not a total, so it comes off the freshest heartbeat rather than
                    // the series (`stats::Live`).
                    let snapshot = state.registry.snapshot();
                    let live = crate::leader::stats::Live {
                        snapshot: &snapshot,
                        heartbeat_interval: crate::startup_config::leader_heartbeat_interval(),
                        learning: crate::leader::marks::Marks::read(&state.store),
                    };
                    crate::leader::stats::build(&group, &system, kind, &id, window, state.registry.series(), live)
                }
            })
        }
    };
    let answered = blocking(answer).await;
    answered.unwrap_or_else(|e| crate::leader::stats::Stats::failed(&group, kind, &id, e))
}

/// Every group `shared`'s branch holds that `access` may see, by the same enumerator `api::worker_groups` lists them
/// with -- `shared`'s reading already resolved the branch to a commit, so that is what "this branch's groups" means.
pub(crate) fn visible_groups(
    shared: &api::config::Reading,
    access: &crate::leader::access::Access,
) -> Result<Vec<String>, Refusal> {
    let repo = crate::leader::git::repo_path(&crate::startup_config::leader_data_dir());
    let all = crate::leader::tree::groups_at(&repo, &shared.commit).map_err(|e| Refusal::internal(e.to_string()))?;
    Ok(crate::leader::map::visible_groups(all, access))
}

/// Each of `ids`, read at the commit `shared` was.
pub(crate) fn group_bundles(
    shared: &api::config::Reading,
    ids: Vec<String>,
) -> Result<Vec<crate::leader::map::GroupBundle>, Refusal> {
    ids.into_iter()
        .map(|id| {
            let reading = shared.sibling(&id)?;
            Ok(crate::leader::map::GroupBundle {
                id,
                raw: reading.raw(),
                at: reading.at(),
            })
        })
        .collect()
}
