//! Branches: what work is in flight, and what each branch changes.
//!
//! A branch is a ref in the leader's repository (`leader::git`), so listing one needs no checkout. What a branch
//! changes is measured against where it left `main`, which is what makes it a change rather than a name.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use axum::Json;
use axum::extract::Extension;
use axum::extract::Path as AxPath;
use axum::extract::Query;
use axum::http::StatusCode;

use crate::config_file;
use crate::leader::access::{Access, Level};
use crate::leader::api::remote::REMOTE_FAILED;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::git::Diff;
use crate::leader::store::Actor;
use crate::leader::{AppState, accounts, blocking, git, tree};
use crate::startup_config::leader_data_dir;

use crate::leader::envelope::{Envelope, Refusal};

pub(crate) const NO_BRANCH: &str =
    "There is no branch with this name that you can view. Look it up in `GET /api/branches`.";
pub(crate) const NOT_A_BRANCH_NAME: &str = "This is not a valid branch name. Look up the name in `GET /api/branches`.";
const NOT_OPEN: &str = "The branch is not open for review. Open it with `POST /api/branches/{name}/open`.";
const NEVER_OPENED: &str = "The branch was never opened for review. Open it with `POST /api/branches/{name}/open`.";
const CHANGE_MOVED: &str = "Another request updated this change at the same time. Read `GET \
                            /api/branches/{name}/timeline` before you retry.";
const HAS_PROBLEMS: &str = "The configuration has problems, and `problems` lists them. To deploy it anyway, send \
                            `confirm` as true.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/branches",
            Methods::new()
                .get(
                    "List work branches and their review state",
                    "The answer leaves out main and any branch you cannot view. Check `head`, `behind` and \
                     `touches` before you edit a branch.",
                    list_branches,
                )
                .post(
                    "Create a work branch",
                    "The branch starts at `main` unless you give the full id of another commit. Send the returned \
                     `head` as the base commit of your first save.",
                    refusing! { create_branch,
                        404 => "There is no commit with this id. Check the spelling of `from`.",
                        409 => "A branch already has this name. Use another name.",
                        409 => "This name clashes with another branch's name, as `fix` does with `fix/parser`. Use \
                            another name.",
                    },
                ),
        )
        .route(
            "/api/branches/{name}",
            Methods::new()
                .patch(
                    "Change the title or description of a change",
                    "The change must be open for review. A field that you leave out \
                     stays as it is. To remove the description, send an empty `description`. \
                     When the change deploys, its commit on main has the change's title and \
                     description.",
                    refusing!(retitle_change, 404 => NO_BRANCH, 409 => NOT_OPEN, 409 => CHANGE_MOVED),
                )
                .delete(
                    "Delete a branch and discard its changes",
                    "You cannot undo this. To end the review and keep the changes, send \
                     `POST /api/branches/{name}/close` instead. If the leader follows a Git remote, \
                     the branch is deleted there too, unless the remote's branch has commits that \
                     the leader did not push.",
                    refusing! { delete_branch,
                        404 => NO_BRANCH,
                        422 => "Main cannot be deleted.",
                        422 => NOT_A_BRANCH_NAME,
                    },
                ),
        )
        .route(
            "/api/branches/{name}/diff",
            Methods::new().get(
                "Read what a branch changes",
                "The branch is compared with the commit it left main at, so what has landed on \
                 main since then is not shown. Set `path` to read one file. In `files`, a \
                 `status` of `A` means added, `M` means modified and `D` means deleted.",
                refusing!(branch_diff, 404 => NO_BRANCH, 422 => NOT_A_BRANCH_NAME),
            ),
        )
        .route(
            "/api/branches/{name}/schema-findings",
            Methods::new().get(
                "List the schema problems that a branch adds",
                "Problems that main already had when the branch left it are not listed. `step` \
                 is the ID of the step where the problem is. If `breaks` is false, the pipeline \
                 only lacks fields that the schema recommends, and `recommended` lists them. If \
                 a worker group's configuration does not load, none of its problems are listed.",
                refusing!(schema_findings, 404 => NO_BRANCH, 422 => NOT_A_BRANCH_NAME),
            ),
        )
        .route(
            "/api/branches/{name}/bring-current",
            Methods::new().post(
                "Merge main into a branch",
                "A branch that is behind main cannot deploy. It is behind if `behind` in \
                 `GET /api/branches` is more than 0. Send `{}` first. `head` is the branch's \
                 new commit, and is left out if the branch was not behind. If `warning` is \
                 present, fix what it says before you deploy.\n\n\
                 If main and the branch changed the same thing in different ways, the answer is \
                 409 with `conflicts`, and nothing is saved. Send the request again with \
                 `choices`. Copy the commit IDs `main` and `work` from the top level of \
                 `conflicts`. In `picks`, add one entry for each item in `conflicts.conflicts`, \
                 with its `path`, and its `id` if it has one. Set `side` to `main` to keep \
                 main's version, or to `work` to keep the branch's.",
                refusing! { bring_current,
                    404 => NO_BRANCH,
                    409 => "Main and the branch changed the same thing in different ways. Send the request again with \
                        `choices`. In its `picks`, set a `side` for each item in `conflicts.conflicts`.",
                    409 => "The branch or main moved, or `picks` names something that is not a conflict. Send `{}` \
                        again. If the answer has `conflicts`, choose a side for each.",
                },
            ),
        )
        .route(
            "/api/branches/{name}/open",
            Methods::new().post(
                "Open a branch for review",
                "A branch must be open for review before it can deploy. Opening it does not \
                 deploy it. When the change deploys, its commit on main has this title and \
                 description. A closed change can be opened again.",
                refusing! { open_change,
                    404 => NO_BRANCH,
                    409 => "The branch has no changes yet. Save some work on it first.",
                    409 => "The branch is already open for review. Change its title or description with `PATCH \
                        /api/branches/{name}`.",
                    409 => CHANGE_MOVED,
                },
            ),
        )
        .route(
            "/api/branches/{name}/close",
            Methods::new().post(
                "Close a change without deploying it",
                "The branch keeps its changes. To open the change again, send \
                 `POST /api/branches/{name}/open`.",
                refusing! { close_change,
                    404 => NO_BRANCH,
                    409 => "The branch is not open for review, so there is nothing to close.",
                    409 => CHANGE_MOVED,
                },
            ),
        )
        .route(
            "/api/branches/{name}/timeline",
            Methods::new().get(
                "Read a change's comments, reviews and saves",
                "The oldest event is first. `kind` is `opened`, `renamed`, `closed`, \
                 `reopened`, `saved`, `comment`, `resolved`, `unresolved`, `approved` or \
                 `changes-requested`. To reply to a comment or resolve its thread, use the `id` \
                 of the comment that started the thread. In a reply, `replyTo` is that ID. If \
                 `outdated` is true, the file that the thread is about has changed since the \
                 thread started.",
                refusing!(change_timeline, 404 => NO_BRANCH, 409 => NEVER_OPENED, 422 => NOT_A_BRANCH_NAME),
            ),
        )
        .route(
            "/api/branches/{name}/comments",
            Methods::new().post(
                "Comment on a change",
                "A closed change can still take comments. To comment on one part of the change, set \
                 `anchor`. In an anchor of the kind `object`, `section` is `sources`, `destinations`, `routes`, \
                 `lookupTables`, `grokPatterns`, `schemas` or `pipelines`, and `step` is the ID \
                 of a pipeline's step. In one of the kind `line`, `path` is a file from \
                 `GET /api/branches/{name}/diff`, and `line` is counted from 1. To reply, leave \
                 out `anchor` and set `replyTo` to the ID of the comment that started the \
                 thread. Read the ID of the new comment from \
                 `GET /api/branches/{name}/timeline`.",
                refusing! { comment_on_change,
                    404 => NO_BRANCH,
                    404 => "There is no comment with the ID in `replyTo`. Look it up in `GET \
                        /api/branches/{name}/timeline`.",
                    409 => NEVER_OPENED,
                    409 => CHANGE_MOVED,
                },
            ),
        )
        .route(
            "/api/branches/{name}/threads/{id}",
            Methods::new().post(
                "Resolve or reopen a comment thread",
                "`{id}` is the ID of the comment that started the thread. Read it from \
                 `GET /api/branches/{name}/timeline`. Send `resolved` as true to resolve the \
                 thread, or as false to reopen it.",
                refusing! { resolve_thread,
                    404 => NO_BRANCH,
                    404 => "There is no comment with this ID. Look it up in `GET /api/branches/{name}/timeline`.",
                    409 => "The thread is already in the state that `resolved` asks for. There is nothing to do.",
                    409 => CHANGE_MOVED,
                    422 => "`{id}` is not the ID of a comment that started a thread. If `{id}` is a reply, send \
                        that comment's `replyTo` instead.",
                },
            ),
        )
        .route(
            "/api/branches/{name}/reviews",
            Methods::new().post(
                "Approve a change or request changes",
                "This does not deploy the change. A change can deploy without an approval, and \
                 even after someone requests changes. The change must be open for review. If \
                 you set `verdict` to `request-changes`, say in `body` what to change.",
                refusing!(review_change, 404 => NO_BRANCH, 409 => NOT_OPEN, 409 => CHANGE_MOVED),
            ),
        )
        .route(
            "/api/branches/{name}/deploy",
            Methods::new().post(
                "Deploy a change",
                "This changes what the workers run. The branch must be open for review and must \
                 not be behind main. Its changes become one commit on main, `head`, and the \
                 branch is deleted.\n\n\
                 If the new configuration has problems, the answer is 409 with `problems`, and \
                 nothing is deployed. In `problems`, `why` says what is wrong in a worker \
                 group, and `effect` says what its workers will do if you deploy. To deploy \
                 anyway, send `confirm` as true.\n\n\
                 After a rollback, the change goes onto main, but the workers do not run it \
                 until you deploy main's newest commit with `POST /api/main/deploy`.",
                refusing! { deploy_change,
                    404 => NO_BRANCH,
                    409 => HAS_PROBLEMS,
                    409 => NOT_OPEN,
                    409 => "The branch is behind main. Merge main into it with `POST \
                        /api/branches/{name}/bring-current`.",
                    409 => "The branch does not change anything on main, so there is nothing to deploy.",
                    409 => "The branch moved while the leader handled the request. Read `GET /api/branches` again \
                        before you retry.",
                    409 => "The leader follows a Git remote, and `approvePushes` in `GET /api/branches` is false. \
                        Merge the change on the remote instead.",
                    409 => "Main on the Git remote is not at the leader's commit. Send `POST \
                        /api/settings/git-remote/sync`, and then merge main into the branch with `POST \
                        /api/branches/{name}/bring-current`.",
                    422 => "The branch is main. Name a work branch. To deploy a commit that is on main, use `POST \
                        /api/main/deploy`.",
                    502 => REMOTE_FAILED,
                },
            ),
        )
        .route(
            "/api/main/history",
            Methods::new().get(
                "Read main's history and which commit is deployed",
                "The newest commit is first. `deployed` is the commit that the workers run. \
                 `held` is present only if `deployed` is not main's newest commit. `held.head` \
                 is then the newest commit, and `held.behind` is how many commits the workers \
                 do not run yet. `limit` is 50 by default and 500 at most. For older commits, \
                 send `nextBefore` as `before`. Stop when the answer has no `nextBefore`. Commits \
                 that change an area you cannot view are left out.",
                refusing!(
                    history,
                    404 => "`before` does not name a page of main's history. Send `nextBefore` from the last \
                            answer, or leave `before` out to start again.",
                ),
            ),
        )
        .route(
            "/api/main/diff",
            Methods::new().get(
                "Compare two commits",
                "Send commit IDs in `from` and `to`. They can be on main or on a branch. You \
                 need Viewer in every area that differs between the two commits. To see what a \
                 rollback changes, send `deployed` from `GET /api/main/history` as `from` and \
                 the commit to return to as `to`. Set `path` to get the `diff` of one file. \
                 `files` still lists every file that differs. In `files`, a `status` of `A` \
                 means added, `M` means modified and `D` means deleted.",
                refusing! { commit_diff,
                    404 => "The leader has no commit with the ID in `from` or `to`. Look it up in `GET \
                        /api/main/history` or `GET /api/branches`.",
                },
            ),
        )
        .route(
            "/api/main/deploy",
            Methods::new().post(
                "Roll back to an older commit, or end a rollback",
                "This changes what the workers in every worker group run. You need Deployer in \
                 every area that differs between the deployed commit and this one. Send a \
                 commit ID from `GET /api/main/history` in `commit`. An older commit is a \
                 rollback. The workers stay on it, even when a change deploys, until you deploy \
                 main's newest commit. To end a rollback, send the `held.head` that \
                 `GET /api/main/history` answers.\n\n\
                 If the configuration at that commit has problems, the answer is 409 with \
                 `problems`, and nothing is deployed. In `problems`, `why` says what is wrong \
                 in a worker group, and `effect` says what its workers will do if you deploy. \
                 To deploy anyway, send `confirm` as true.",
                refusing! { deploy_commit,
                    404 => "The leader has no commit with this ID. Look it up in `GET /api/main/history`.",
                    409 => HAS_PROBLEMS,
                    409 => "The commit is already deployed. There is nothing to do.",
                    409 => "The commit is not on main. Send one from `GET /api/main/history`.",
                },
            ),
        )
}

/// The repository, created if nobody has opened the GUI yet. `main` needs a commit before a branch can be measured
/// against it, and both calls are idempotent.
fn repo() -> Result<PathBuf, Refusal> {
    repo_at(&leader_data_dir())
}

fn repo_at(data_dir: &Path) -> Result<PathBuf, Refusal> {
    let repo = git::repo_path(data_dir);
    git::init_bare_repo(&repo)?;
    git::ensure_main_commit(&repo)?;
    Ok(repo)
}

fn forbidden(why: &str) -> Refusal {
    Refusal::forbidden(why)
}

/// Every scope this branch's change reaches: the id of every group whose own subtree (`groups/<id>/`) it
/// edits, plus -- since every group's deployment merges `shared/` (design doc, Control plane) -- every group that
/// currently exists on the branch, and `shared` itself, when `shared/` changes. What `api::test`'s review
/// path runs a change's tests against, in place of the reviewer's own editing scope: the branch under
/// review is not the reviewer's chip.
pub(crate) fn scopes_touched(data_dir: &Path, branch: &str) -> Result<Vec<String>, Refusal> {
    let repo = repo_at(data_dir)?;
    let changed = git::changed_files(&repo, branch)?;
    let shared_prefix = format!("{}/", config_file::SHARED_DIR);
    let groups_prefix = format!("{}/", config_file::GROUPS_DIR);

    let mut scopes: BTreeSet<String> = BTreeSet::new();
    let mut shared_touched = false;
    for c in &changed {
        if c.path.starts_with(&shared_prefix) {
            shared_touched = true;
        } else if let Some(rest) = c.path.strip_prefix(&groups_prefix)
            && let Some(id) = rest.split('/').next().filter(|s| !s.is_empty())
        {
            scopes.insert(id.to_string());
        }
    }
    if shared_touched {
        scopes.insert(config_file::SHARED_DIR.to_string());
        scopes.extend(tree::groups_at(&repo, branch)?);
    }
    Ok(scopes.into_iter().collect())
}

/// What `access` lacks to act on `branch`'s change at `level`, as the sentence a refusal answers with; `None` when
/// it lacks nothing.
///
/// Each changed path is judged in its own area: a change to `shared/` is judged as shared, not as every group that
/// draws on it, since it is shared that the person changes. A path in no area needs an administrator. Every one,
/// because approving or deploying a change approves or deploys all of it.
fn lacking_in_change(access: &Access, data_dir: &Path, branch: &str, level: Level) -> Result<Option<String>, Refusal> {
    if access.is_administrator() {
        return Ok(None);
    }
    let repo = repo_at(data_dir)?;
    let changed = git::changed_files(&repo, branch)?;
    Ok(lacking_in(access, &changed, level))
}

/// [`lacking_in_change`], of the files a change touches.
fn lacking_in(access: &Access, changed: &[git::FileChange], level: Level) -> Option<String> {
    if access.is_administrator() {
        return None;
    }
    let mut areas = BTreeSet::new();
    for c in changed {
        match crate::leader::api::policy::area_of_path(&c.path) {
            Some(area) => areas.insert(area),
            None => return Some(format!("this change touches {}, which needs an administrator", c.path)),
        };
    }
    areas
        .into_iter()
        .find(|area| !access.allows(area, level))
        .map(|area| format!("this change touches {area}, which needs {} there", level.as_str()))
}

/// Whether `access` sees every one of `paths`: a change, or a commit, is shown only to someone holding viewer in
/// every area it touches, so an area not held stays one the person cannot see.
fn sees_all<'a>(access: &Access, mut paths: impl Iterator<Item = &'a str>) -> bool {
    access.is_administrator()
        || paths.all(|path| {
            crate::leader::api::policy::area_of_path(path).is_some_and(|area| access.allows(&area, Level::Viewer))
        })
}

/// That `access` sees `branch`'s change, else why not: the branch does not exist, or `access` does not see all of
/// its change. Both answer the same sentence, so a change the person cannot see is one they cannot tell from a
/// branch that is not there. Existence is asked first: git resolves names a branch is not -- `HEAD` -- and a change
/// read from one would look empty, and seen.
fn seen(access: &Access, data_dir: &Path, branch: &str) -> Result<(), Refusal> {
    let missing = || Refusal::not_found(format!("there is no branch {branch}"));
    let repo = repo_at(data_dir)?;
    if !git::branch_exists(&repo, branch)? {
        return Err(missing());
    }
    match lacking_in_change(access, data_dir, branch, Level::Viewer)? {
        None => Ok(()),
        Some(_) => Err(missing()),
    }
}

/// [`lacking_in_change`], answered: a refusal when something is lacking, a failed mutation when the change could
/// not be read.
fn refused_in_change(access: &Access, data_dir: &Path, branch: &str, level: Level) -> Result<(), Refusal> {
    match lacking_in_change(access, data_dir, branch, level)? {
        None => Ok(()),
        Some(why) => Err(forbidden(&why)),
    }
}

/// What stops `access` acting on `branch`'s change at `level`: [`seen`] first, answered as a branch that is not
/// there, then [`refused_in_change`]. Acting on a change needs `level` in all of it, as approving one does.
pub(crate) fn refused_to_change(access: &Access, data_dir: &Path, branch: &str, level: Level) -> Result<(), Refusal> {
    seen(access, data_dir, branch)?;
    refused_in_change(access, data_dir, branch, level)
}

// -- GET /api/branches ----------------------------------------------------

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BranchOut {
    name: String,
    head: String,
    /// The commit where the branch diverged from `main`, or `main`'s tip where the two share no commit. Used as
    /// the baseline for `touches`.
    base: String,
    /// Committer date of the tip, unix seconds.
    last_save: i64,
    /// Commits the branch has that `main` does not.
    commits: u32,
    /// Commits `main` has that the branch does not, which is what makes a change stale.
    behind: u32,
    /// The files the branch changes, relative to the repository root.
    touches: Vec<String>,
    /// The review request on this branch, where one was opened.
    #[serde(skip_serializing_if = "Option::is_none")]
    change: Option<ChangeOut>,
    /// Whether the latest save is on the remote. Absent with no remote set.
    #[serde(skip_serializing_if = "Option::is_none")]
    push: Option<PushOut>,
}

/// Where a branch's latest save stands on the remote.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PushOut {
    /// `pushed`; `waiting`, not yet out or failed and to be tried again; or `refused`, the remote's branch having
    /// commits this leader did not push.
    state: &'static str,
    /// Why it is not pushed. Empty when it is, or is merely next.
    message: String,
    /// The remote's tip, when refused.
    #[serde(skip_serializing_if = "Option::is_none")]
    host_tip: Option<String>,
}

/// A branch opened for review.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChangeOut {
    /// `open` or `closed`.
    state: String,
    title: String,
    description: String,
    /// Unix seconds.
    opened: i64,
    updated: i64,
    /// Why it was closed. Empty while it is open.
    reason: String,
    /// Who opened it, by the name they had then.
    author: String,
    /// Their account. Absent for an author this leader has no account for.
    #[serde(skip_serializing_if = "Option::is_none")]
    author_id: Option<String>,
}

impl From<git::Change> for ChangeOut {
    fn from(change: git::Change) -> Self {
        ChangeOut {
            state: match change.state {
                git::ChangeState::Open => "open",
                git::ChangeState::Closed => "closed",
            }
            .to_string(),
            title: change.title,
            description: change.description,
            opened: change.opened,
            updated: change.updated,
            reason: change.reason,
            author: change.author.display_name,
            author_id: Some(change.author.id).filter(|id| !id.is_empty()),
        }
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct Branches {
    branches: Vec<BranchOut>,
    /// The remote this leader follows and pushes to.
    #[serde(skip_serializing_if = "Option::is_none")]
    remote: Option<String>,
    /// Approve pushes to the remote's `main`.
    #[serde(rename = "approvePushes")]
    approve_pushes: bool,
}

/// Every branch but `main`. `main` is what deploys move rather than work in flight, and it is measured by the
/// history and the cluster view instead.
async fn list_branches(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    Extension(access): Extension<Access>,
) -> Result<Envelope<Branches>, Refusal> {
    let failures = state.remote.push_failures();
    let listed = blocking(move || {
        let repo = repo()?;
        let remote = crate::leader::remote::configured(state.store.as_ref())?;
        let approve_pushes = remote.as_ref().is_some_and(|r| r.approve_pushes);
        let remote = remote.map(|r| r.url);
        let host = git::host_branches(&repo)?;
        let mut branches = Vec::new();
        for summary in git::list_branches(&repo)?
            .into_iter()
            .filter(|b| b.name != git::MAIN_BRANCH)
        {
            let (base, changed) = git::branch_changes(&repo, &summary.name)?;
            let touches: Vec<String> = changed.iter().map(|c| c.path.clone()).collect();
            if !sees_all(&access, touches.iter().map(String::as_str)) {
                continue;
            }
            let change = git::read_change(&repo, &summary.name)?.map(ChangeOut::from);
            let push = remote.as_ref().map(|_| {
                match failures
                    .get(&summary.name)
                    .filter(|f| f.tip.as_ref() == Some(&summary.head))
                {
                    Some(failed) => PushOut {
                        state: if failed.refused { "refused" } else { "waiting" },
                        message: failed.message.to_string(),
                        host_tip: failed.host_tip.clone(),
                    },
                    None => PushOut {
                        state: if host.get(&summary.name) == Some(&summary.head) {
                            "pushed"
                        } else {
                            "waiting"
                        },
                        message: String::new(),
                        host_tip: None,
                    },
                }
            });
            branches.push(BranchOut {
                push,
                name: summary.name,
                head: summary.head,
                base,
                last_save: summary.last_save,
                commits: summary.ahead,
                behind: summary.behind,
                touches,
                change,
            });
        }
        branches.sort_by_key(|b| std::cmp::Reverse(b.last_save));
        Ok::<_, Refusal>(Branches {
            branches,
            remote,
            approve_pushes,
        })
    })
    .await;
    listed.map(Envelope::ok)
}

// -- GET /api/branches/{name}/diff -----------------------------------------

#[derive(serde::Deserialize, Default, schemars::JsonSchema)]
pub struct PathQuery {
    /// One file to narrow to. Absent means the whole change.
    path: Option<String>,
}

/// Two commits and, optionally, one file of what lies between them.
#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct RangeQuery {
    from: String,
    to: String,
    path: Option<String>,
}

async fn branch_diff(
    Extension(access): Extension<Access>,
    AxPath(name): AxPath<String>,
    Query(q): Query<PathQuery>,
) -> Result<Envelope<Diff>, Refusal> {
    let answered = blocking(move || {
        seen(&access, &leader_data_dir(), &name)?;
        let repo = repo()?;
        let files = git::changed_files(&repo, &name)?
            .into_iter()
            .filter(|c| q.path.as_deref().is_none_or(|p| p == c.path))
            .collect();
        let diff = git::diff_unified(&repo, &name, q.path.as_deref())?;
        Ok::<_, Refusal>(Diff { files, diff })
    })
    .await;
    answered.map(Envelope::ok)
}

// -- GET /api/branches/{name}/schema-findings ------------------------------

/// One schema finding (`LoadedSystem::schema_findings`) in a group the branch's change reaches.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SchemaFindingOut {
    group: String,
    pipeline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<String>,
    message: String,
    /// False for recommended fields the rows lack, which review shows and does not count.
    breaks: bool,
    /// For recommended fields the rows lack, those fields, which review lists.
    #[serde(skip_serializing_if = "Option::is_none")]
    recommended: Option<crate::schema::Recommended>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SchemaFindings {
    findings: Vec<SchemaFindingOut>,
}

/// What the branch breaks of a schema, in every group its change reaches (`scopes_touched`): the findings at its tip
/// that were not already there where it left main, since what main already broke is not this change's doing. A group
/// that does not load at the tip has no findings: review says it does not load.
async fn schema_findings(
    Extension(access): Extension<Access>,
    AxPath(name): AxPath<String>,
) -> Result<Envelope<SchemaFindings>, Refusal> {
    let answered = blocking(move || {
        let data_dir = leader_data_dir();
        seen(&access, &data_dir, &name)?;
        branch_findings(&data_dir, &name)
    })
    .await;
    answered.map(Envelope::ok)
}

fn branch_findings(data_dir: &Path, name: &str) -> Result<SchemaFindings, Refusal> {
    let repo = repo_at(data_dir)?;
    let base = git::branch_base(&repo, name)?;
    let mut findings = Vec::new();
    for group in scopes_touched(data_dir, name)? {
        if group == config_file::SHARED_DIR {
            continue;
        }
        let (misfits, was) = findings_at(&repo, &base, &group, &[]);
        findings.extend(
            findings_at(&repo, name, &group, &misfits)
                .1
                .into_iter()
                .filter(|f| !was.contains(f))
                .map(|f| SchemaFindingOut {
                    group: group.clone(),
                    pipeline: f.pipeline,
                    step: f.step,
                    message: f.message,
                    breaks: f.breaks,
                    recommended: f.recommended,
                }),
        );
    }
    Ok(SchemaFindings { findings })
}

/// The misfits of `group` at `rev`, and its schema findings beyond `known`; none where it does not load there.
fn findings_at(
    repo: &Path,
    rev: &str,
    group: &str,
    known: &[(String, crate::schema::Finding)],
) -> (Vec<(String, crate::schema::Finding)>, Vec<config_file::SchemaFinding>) {
    let Ok(system) = tree::load_group_at(repo, rev, group) else {
        return Default::default();
    };
    let Some(compiled) = &system.compiled else {
        return Default::default();
    };
    (
        system.schema_misfits(compiled),
        system.schema_findings_beyond(compiled, known),
    )
}

// -- POST /api/branches, DELETE /api/branches/{name} -----------------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateBranchRequest {
    name: String,
    from: Option<String>,
}

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BranchMutation {
    /// Where the branch starts, so an editor can send it as its base on the first save.
    #[serde(skip_serializing_if = "Option::is_none")]
    head: Option<String>,
    /// What the call did leave for the caller. Separate from `errors`: the call succeeded, and this is about the
    /// state it succeeded into -- a merge that landed on a branch that now does not load.
    #[serde(skip_serializing_if = "Option::is_none")]
    warning: Option<String>,
    /// What bringing a branch current needs a side chosen for. Nothing was written.
    #[serde(skip_serializing_if = "Option::is_none")]
    conflicts: Option<git::Conflicts>,
    /// What is wrong with deploying the commit a deploy was asked for. Nothing was deployed; the same request with
    /// `confirm` deploys it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    problems: Vec<git::DeployProblem>,
}

impl BranchMutation {
    fn done(head: Option<String>) -> Envelope<BranchMutation> {
        BranchMutation::done_with(head, None)
    }

    fn done_with(head: Option<String>, warning: Option<String>) -> Envelope<BranchMutation> {
        Envelope::ok(BranchMutation {
            head,
            warning,
            ..Default::default()
        })
    }
}

/// Start a branch deliberately, rather than by saving onto a name nobody has used. Both are how a branch
/// comes to exist (design doc, Config plane); this is the one the GUI offers when an author parks one piece of work
/// and picks
/// up another.
///
/// A branch is a ref, not a commit, so nothing signs it: its security event says who started it.
async fn create_branch(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    Json(req): Json<CreateBranchRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    let event = accounts::event_for(&actor, "branch-create", &req.name, "ok");
    let create =
        blocking(move || git::create_branch(&leader_data_dir(), &req.name, req.from.as_deref()).map_err(Refusal::from));
    let created = accounts::audited(state.store.clone(), create, move |_| Some(event)).await;
    Ok(BranchMutation::done(Some(created?)))
}

/// Delete a branch. Work it carries goes with it: a branch is how nothing is lost
/// while it exists, and deleting one is the deliberate end of that (W10). `main` is refused.
///
/// The commits it carried go with it, so its security event is what still says who ended it.
async fn delete_branch(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
    AxPath(name): AxPath<String>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    let event = accounts::event_for(&actor, "branch-delete", &name, "ok");
    let delete = blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &name, Level::Editor)?;
        git::delete_branch(&leader_data_dir(), &name, None)?;
        Ok(BranchMutation::done(None))
    });
    accounts::audited(state.store.clone(), delete, move |_| Some(event)).await
}

// -- POST /api/branches/{name}/open, POST /api/branches/{name}/close, PATCH /api/branches/{name} ------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenChangeRequest {
    /// What the change is called. It becomes the commit message the deploy carries onto `main`.
    title: String,
    #[serde(default)]
    description: String,
}

#[derive(serde::Deserialize, Default, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloseChangeRequest {
    /// Offered and never required (W6).
    #[serde(default)]
    reason: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetitleChangeRequest {
    /// What the change is called from here on. It becomes the commit message the deploy carries onto `main`.
    title: Option<String>,
    description: Option<String>,
}

/// Open a branch for review against `main`. A branch that changes nothing is refused: the review would have nothing
/// to show, and the deploy nothing to carry.
async fn open_change(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    Json(req): Json<OpenChangeRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &branch, Level::Editor)?;
        // No write lock: a marker is a commit on `refs/smeltr/changes/<branch>`, which nothing checks out and no
        // other write touches, and it lands by compare-and-swap on that ref.
        let repo = repo()?;
        if let (0, _) = git::ahead_behind(&repo, &branch)? {
            return Err(Refusal::conflict(format!(
                "{branch:?} has no changes yet; save some work first"
            )));
        }
        git::open_change(&repo, &branch, &req.title, &req.description, &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

/// Close a change without deploying it. The branch stays, so nothing is lost and it can be opened again.
async fn close_change(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    body: Option<Json<CloseChangeRequest>>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    let reason = body.map(|Json(b)| b.reason).unwrap_or_default();
    blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &branch, Level::Editor)?;
        // No write lock, for the reason `open_change` gives.
        git::close_change(&repo()?, &branch, &reason, &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

/// Rename a change: a new title, a new description or both. Only a change still open for review takes a rename --
/// the same guard `open_change` and `close_change` share.
async fn retitle_change(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    Json(req): Json<RetitleChangeRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &branch, Level::Editor)?;
        // No write lock, for the reason `open_change` gives.
        git::retitle_change(&repo()?, &branch, req.title, req.description, &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

// -- GET /api/branches/{name}/timeline, POST /api/branches/{name}/comments ----------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CommentRequest {
    body: String,
    anchor: Option<AnchorJson>,
    /// The comment that started the thread this answers.
    reply_to: Option<String>,
}

/// Where a comment is anchored, as the editor sends and is sent it.
#[derive(Debug, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
#[schemars(rename = "Anchor")]
pub enum AnchorJson {
    Object {
        area: String,
        section: String,
        #[serde(rename = "objectId")]
        object_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        step: Option<String>,
    },
    Line {
        path: String,
        line: u32,
    },
}

impl From<AnchorJson> for git::Anchor {
    fn from(anchor: AnchorJson) -> Self {
        match anchor {
            AnchorJson::Object {
                area,
                section,
                object_id,
                step,
            } => git::Anchor::Object {
                scope: area,
                section,
                id: object_id,
                step,
            },
            AnchorJson::Line { path, line } => git::Anchor::Line { path, line },
        }
    }
}

impl From<git::Anchor> for AnchorJson {
    fn from(anchor: git::Anchor) -> Self {
        match anchor {
            git::Anchor::Object {
                scope,
                section,
                id,
                step,
            } => AnchorJson::Object {
                area: scope,
                section,
                object_id: id,
                step,
            },
            git::Anchor::Line { path, line } => AnchorJson::Line { path, line },
        }
    }
}

/// One thing that happened to a change. `kind` says which of the optional fields it carries.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TimelineEventOut {
    /// `opened`, `renamed`, `reopened`, `closed`, `comment`, `approved`, `changes-requested`, `resolved`,
    /// `unresolved` or `saved`.
    kind: &'static str,
    /// The marker's commit, on everything but a save.
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    /// Unix seconds.
    time: i64,
    author: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    author_id: Option<String>,
    /// What an opening, a rename or a reopening called the change.
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// A close's reason, a comment's or a verdict's body, or a save's subject. A verdict always carries it, empty
    /// for an approval that said nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    /// The save's commit.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    /// The commit a save was made on.
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<String>,
    /// What a comment is about. A reply's is its thread's.
    #[serde(skip_serializing_if = "Option::is_none")]
    anchor: Option<AnchorJson>,
    /// The branch's head when a comment was written.
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<String>,
    /// The thread a reply, a resolve or an unresolve belongs to, by the comment that started it.
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_to: Option<String>,
    /// On a comment: the file holding its thread's anchor changed since the thread started.
    #[serde(skip_serializing_if = "Option::is_none")]
    outdated: Option<bool>,
}

impl From<git::TimelineEvent> for TimelineEventOut {
    fn from(event: git::TimelineEvent) -> Self {
        let named = |kind, title, description| TimelineEventOut {
            kind,
            title: Some(title),
            description: Some(description),
            ..Default::default()
        };
        let said = |kind, text| TimelineEventOut {
            kind,
            text: Some(text),
            ..Default::default()
        };
        let thread = |kind, reply_to| TimelineEventOut {
            kind,
            reply_to: Some(reply_to),
            ..Default::default()
        };
        let mut out = match event.kind {
            git::EventKind::Opened { title, description } => named("opened", title, description),
            git::EventKind::Renamed { title, description } => named("renamed", title, description),
            git::EventKind::Reopened { title, description } => named("reopened", title, description),
            git::EventKind::Closed { reason } => said("closed", reason),
            git::EventKind::Comment {
                body,
                anchor,
                at,
                reply_to,
                outdated,
            } => TimelineEventOut {
                anchor: anchor.map(AnchorJson::from),
                at,
                reply_to,
                outdated: Some(outdated),
                ..said("comment", body)
            },
            git::EventKind::Resolved { reply_to } => thread("resolved", reply_to),
            git::EventKind::Unresolved { reply_to } => thread("unresolved", reply_to),
            git::EventKind::Approved { body } => said("approved", body),
            git::EventKind::ChangesRequested { body } => said("changes-requested", body),
            git::EventKind::Saved {
                commit,
                parent,
                subject,
            } => TimelineEventOut {
                commit: Some(commit),
                parent,
                ..said("saved", subject)
            },
        };
        out.id = event.id;
        out.time = event.time;
        out.author = event.author.display_name;
        out.author_id = Some(event.author.id).filter(|id| !id.is_empty());
        out
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub struct Timeline {
    events: Vec<TimelineEventOut>,
}

/// What happened to a change, oldest first: its opening, renames, comments, saves and closes.
async fn change_timeline(
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
) -> Result<Envelope<Timeline>, Refusal> {
    let answered = blocking(move || {
        seen(&access, &leader_data_dir(), &branch)?;
        let events = git::change_timeline(&repo()?, &branch)?;
        Ok::<_, Refusal>(Timeline {
            events: events.into_iter().map(TimelineEventOut::from).collect(),
        })
    })
    .await;
    answered.map(Envelope::ok)
}

/// Comment on a change, open or closed.
async fn comment_on_change(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    Json(req): Json<CommentRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        seen(&access, &leader_data_dir(), &branch)?;
        // No write lock, for the reason `open_change` gives.
        let anchor = req.anchor.map(git::Anchor::from);
        git::comment_on_change(&repo()?, &branch, &req.body, anchor, req.reply_to.as_deref(), &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

// -- POST /api/branches/{name}/threads/{id} --------------------------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ThreadRequest {
    resolved: bool,
}

/// Resolve the thread the comment `{id}` started, or open it again.
async fn resolve_thread(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath((branch, root)): AxPath<(String, String)>,
    Json(req): Json<ThreadRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        seen(&access, &leader_data_dir(), &branch)?;
        // No write lock, for the reason `open_change` gives.
        git::resolve_thread(&repo()?, &branch, &root, req.resolved, &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

// -- POST /api/branches/{name}/reviews -----------------------------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "kebab-case")]
enum VerdictIn {
    Approve,
    RequestChanges,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReviewRequest {
    verdict: VerdictIn,
    #[serde(default)]
    body: String,
}

/// Approve an open change or ask for changes to it. Either is recorded and shown; neither holds a deploy.
async fn review_change(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    Json(req): Json<ReviewRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &branch, Level::Deployer)?;
        // No write lock, for the reason `open_change` gives.
        let verdict = match req.verdict {
            VerdictIn::Approve => git::Verdict::Approved,
            VerdictIn::RequestChanges => git::Verdict::ChangesRequested,
        };
        git::review_change(&repo()?, &branch, verdict, &req.body, &actor)?;
        Ok(BranchMutation::done(None))
    })
    .await
}

// -- POST /api/branches/{name}/deploy, .../bring-current ------------------

/// Approve and deploy: `main` takes the branch as one commit, the fleet is pointed at it and the branch goes. There
/// is no separate deploy step -- workers pick it up on their next fetch (W5). A group losing its subtree this way is
/// not refused for it, live workers or not: one still heartbeating there loads an empty group, so it stops every
/// pipeline and idles until someone moves it to another group or shuts it down.
///
/// A change with a problem to deploy is answered with [`deploy_question`] unless `confirm`, as when deploying from
/// History.
///
/// With a remote set, the remote owns `main`: Approve pushes the change there first when the remote's settings allow
/// it, and is refused otherwise, the change being merged on the host.
async fn deploy_change(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    body: Option<Json<DeployChangeRequest>>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    let confirm = body.is_some_and(|Json(b)| b.confirm);
    // Held until the deploy is done, so a remote saved meanwhile waits for it rather than following over it.
    let syncing = state.remote.clone();
    let _turn = syncing.turn.lock().await;
    blocking(move || {
        let data_dir = leader_data_dir();
        // Here rather than before the turn, so what is judged is the change as it stands when it deploys.
        let tip = judged_tip(&access, &data_dir, &branch)?;
        if !confirm && let Some(refused) = deploy_question(&tip, git::problems_at(&repo_at(&data_dir)?, &tip)?) {
            return Ok(refused);
        }
        let deployed = match crate::leader::remote::configured(state.store.as_ref())? {
            None => git::deploy_change_at(&data_dir, &branch, &tip, &actor)?,
            Some(remote) => {
                let deployed = crate::leader::remote::approve_at(&data_dir, &remote, &branch, &tip, &actor)?;
                state.remote.heard(&deployed);
                deployed
            }
        };
        Ok(BranchMutation::done(Some(deployed)))
    })
    .await
}

/// The tip `branch` is at, once `access` is judged to hold deployer in all of the change it carries there: what a
/// deploy then squashes, and nothing a save lands meanwhile.
fn judged_tip(access: &Access, data_dir: &Path, branch: &str) -> Result<String, Refusal> {
    seen(access, data_dir, branch)?;
    let repo = repo_at(data_dir)?;
    // `seen` found it, so a branch gone by here went in between, and answers as it would have then.
    let tip =
        git::branch_tip(&repo, branch).ok_or_else(|| Refusal::not_found(format!("there is no branch {branch}")))?;
    let changed = git::changed_files_at(&repo, &tip)?;
    match lacking_in(access, &changed, Level::Deployer) {
        Some(why) => Err(forbidden(&why)),
        None => Ok(tip),
    }
}

/// What the GUI sends to bring a change current: nothing the first time, and its choices once it has shown the
/// conflicts.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BringCurrentRequest {
    #[serde(default)]
    choices: Option<git::Choices>,
}

/// Bring a change current with `main` so it is reviewed against what approving it would deploy onto. A branch already current is
/// answered without a commit. A merge that needs a side chosen answers with the conflicts and writes nothing.
async fn bring_current(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    AxPath(branch): AxPath<String>,
    Json(request): Json<BringCurrentRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    blocking(move || {
        refused_to_change(&access, &leader_data_dir(), &branch, Level::Editor)?;
        brought_current(&leader_data_dir(), &branch, &actor, request.choices.as_ref())
    })
    .await
}

fn brought_current(
    data_dir: &Path,
    branch: &str,
    actor: &Actor,
    choices: Option<&git::Choices>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    match git::bring_current(data_dir, branch, actor, choices)? {
        git::BringCurrent::Done(brought) => Ok(BranchMutation::done_with(brought.commit, brought.problem)),
        // The conflicts are the whole answer: there is no message to put beside them.
        git::BringCurrent::Conflicts(conflicts) => {
            let body = BranchMutation {
                conflicts: Some(conflicts),
                ..Default::default()
            };
            Ok(Envelope::with(body, StatusCode::CONFLICT, vec![]))
        }
    }
}

// -- GET /api/main/history, POST /api/main/deploy -------------------------

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct HistoryQuery {
    /// How many commits to answer with, of those the caller sees. Fifty unless asked otherwise.
    limit: Option<usize>,
    /// The `nextBefore` of the last answer, to read the commits older than it. Leave it out to start at the newest.
    before: Option<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct History {
    /// What the fleet is running.
    #[serde(skip_serializing_if = "Option::is_none")]
    deployed: Option<String>,
    /// Present while a rollback holds the fleet behind `main`'s head.
    #[serde(skip_serializing_if = "Option::is_none")]
    held: Option<HeldOut>,
    commits: Vec<git::CommitSummary>,
    /// The cursor for older commits, present only when the caller can see commits older than these.
    #[serde(skip_serializing_if = "Option::is_none")]
    next_before: Option<String>,
}

/// A hold, as History shows it beside the commit the fleet is held at.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HeldOut {
    /// `main`'s head, which the fleet does not run.
    head: String,
    /// Commits on `main` the fleet does not run.
    behind: u32,
    /// Who held it, and when, unix seconds.
    by: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    by_id: Option<String>,
    since: i64,
    /// A rollback holds it, which an approval does not end.
    rolled_back: bool,
}

/// `main`'s history, newest first, with the commit the fleet runs and the hold it is under, if any.
async fn history(
    Extension(access): Extension<Access>,
    Query(q): Query<HistoryQuery>,
) -> Result<Envelope<History>, Refusal> {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    let answered = blocking(move || {
        let repo = repo()?;
        let (commits, next_before) = seen_history(&repo, &access, q.before.as_deref(), limit)?;
        let held = git::hold(&repo)?.map(|h| HeldOut {
            head: h.head,
            behind: h.behind,
            by_id: (!h.by.id.is_empty()).then_some(h.by.id),
            by: h.by.display_name,
            since: h.since,
            rolled_back: h.rolled_back,
        });
        Ok::<_, Refusal>(History {
            deployed: git::deployed(&repo),
            held,
            commits,
            next_before,
        })
    })
    .await;
    answered.map(Envelope::ok)
}

/// The newest `limit` commits on `main` that `access` sees all of, however far back they are, and the cursor for the
/// ones after them. `cursor` is the one the page before answered.
///
/// A cursor names the head its first page was read from and the last commit answered. Every page then walks the same
/// history in the same order, so a merge that lands on `main` between two pages moves no commit past the cursor,
/// whatever the commits' times say.
fn seen_history(
    repo: &Path,
    access: &Access,
    cursor: Option<&str>,
    limit: usize,
) -> Result<(Vec<git::CommitSummary>, Option<String>), git::GitError> {
    let main = git::main_head(repo).unwrap_or_default();
    let (head, last) = match cursor.map(|cursor| cursor.split_once('-')) {
        None => (main.as_str(), None),
        Some(Some((head, last))) if git::reachable_from(repo, head, git::MAIN_BRANCH).unwrap_or(false) => {
            (head, Some(last))
        }
        Some(_) => {
            return Err(git::no_such_page());
        }
    };
    // One past the page, which is how a page cut short is told from the last one.
    let mut commits = git::log_where(repo, head, last, limit + 1, |files| {
        sees_all(access, files.iter().map(String::as_str))
    })?;
    let more = commits.len() > limit;
    commits.truncate(limit);
    let last = commits.last().filter(|_| more);
    let next = last.map(|last| format!("{head}-{}", last.commit));
    Ok((commits, next))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeployChangeRequest {
    /// Approve it even if there is something wrong with deploying it (`git::problems_at`).
    #[serde(default)]
    confirm: bool,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeployCommitRequest {
    commit: String,
    /// Deploy it even if there is something wrong with deploying it (`git::problems_at`).
    #[serde(default)]
    confirm: bool,
}

/// Deploy a commit already in `main`'s history. Rolling back is this and nothing else: a deploy that moves
/// backward, reviewed by whoever holds deploy like any other (W7). Deploying `main`'s head releases a hold.
async fn deploy_commit(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    Json(req): Json<DeployCommitRequest>,
) -> Result<Envelope<BranchMutation>, Refusal> {
    // After an Approve in flight, which moves the fleet once the host has taken it and must find it where it was.
    let _turn = state.remote.turn.lock().await;
    blocking(move || {
        let data_dir = leader_data_dir();
        if let Some(why) = lacking_for_fleet(&access, &data_dir, &req.commit)? {
            return Err(forbidden(&why));
        }
        if !req.confirm
            && let Some(refused) = deploy_question(&req.commit, git::deploying_problems(&data_dir, &req.commit)?)
        {
            return Ok(refused);
        }
        let deployed = git::deploy_commit(&data_dir, &req.commit, &actor)?;
        Ok(BranchMutation::done(Some(deployed)))
    })
    .await
}

/// What `access` lacks to deploy `commit` of `main`'s history, as a refusal's sentence. Every group moves to
/// `commit` at once, but only an area whose files differ between what the fleet runs and `commit` changes, so it
/// needs deployer in each such area, as approving a change does. A group only `commit` holds differs, since
/// deploying starts it again. With nothing deployed yet, every area `commit` holds differs.
fn lacking_for_fleet(access: &Access, data_dir: &Path, commit: &str) -> Result<Option<String>, Refusal> {
    if access.is_administrator() {
        return Ok(None);
    }
    git::check_commit_id(commit)?;
    let repo = repo_at(data_dir)?;
    let Some(running) = git::deployed(&repo) else {
        return Ok(std::iter::once(config_file::SHARED_DIR.to_string())
            .chain(tree::groups_at(&repo, commit)?)
            .find(|area| !access.allows(area, Level::Deployer))
            .map(|area| format!("deploying a commit moves every worker group, and this needs deployer in {area}")));
    };
    Ok(lacking_in(
        access,
        &git::changed_between(&repo, &running, commit)?,
        Level::Deployer,
    ))
}

/// Returns the answer that stops a deploy of `commit` to ask about `problems`, or `None` when there are none.
fn deploy_question(commit: &str, problems: Vec<git::DeployProblem>) -> Option<Envelope<BranchMutation>> {
    if problems.is_empty() {
        return None;
    }
    let short = git::short(commit);
    let said: Vec<String> = (problems.iter())
        .map(|p| format!("Worker group {} at {short}: {}", p.group, p.why))
        .collect();
    Some(Envelope::with(
        BranchMutation {
            problems,
            ..Default::default()
        },
        StatusCode::CONFLICT,
        vec![format!("{} Nothing was deployed", said.join(" ")).into()],
    ))
}

// -- GET /api/main/diff ---------------------------------------------------

/// What landed between two commits. A save refused because the branch moved names both of them, and this is what
/// the writer holding the only copy of their change reads before deciding which of the two to keep.
async fn commit_diff(
    Extension(access): Extension<Access>,
    Query(q): Query<RangeQuery>,
) -> Result<Envelope<Diff>, Refusal> {
    let answered = blocking(move || {
        let repo = repo()?;
        let diff = git::diff_between(&repo, &q.from, &q.to, q.path.as_deref())?;
        if !sees_all(&access, diff.files.iter().map(|f| f.path.as_str())) {
            return Err(forbidden("this range touches an area you cannot see"));
        }
        Ok(diff)
    })
    .await;
    answered.map(Envelope::ok)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    /// The status a stopped mutation answers with.
    fn status_of<T>(stopped: Result<T, Refusal>) -> StatusCode {
        stopped.map(|_| BranchMutation::done(None)).into_response().status()
    }

    // -- scopes_touched -------------------------------------------------

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-branch-api-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A commit on `branch`, built from the commit it is based on, exactly as a real save lands one
    /// (`leader::git`'s own `save` test fixture).
    fn save(data: &Path, branch: &str, files: &[(&str, &[u8])], message: &str) -> String {
        let repo = repo_at(data).unwrap();
        let expected = git::branch_tip(&repo, branch);
        let parent = expected.clone().or_else(|| git::main_head(&repo)).unwrap();
        let edits: Vec<git::FileEdit> = files
            .iter()
            .map(|(path, body)| git::FileEdit {
                path: path.to_string(),
                content: Some(body.to_vec()),
            })
            .collect();
        match git::commit_edits(
            &repo,
            branch,
            &parent,
            expected.as_deref(),
            &edits,
            message,
            &Actor::system(),
        )
        .unwrap()
        {
            git::Committed::At(commit) => commit,
            git::Committed::Unchanged => panic!("the fixture's save changed nothing"),
            git::Committed::Moved(now) => panic!("the fixture's branch was at {now:?}"),
        }
    }

    const MANIFEST: &[u8] = br#"{"version":1}"#;

    /// `main` holding `shared/system.json` plus a manifest for each of `groups`.
    fn seed_main(data: &Path, groups: &[&str]) {
        let paths: Vec<String> = groups.iter().map(|g| format!("groups/{g}/system.json")).collect();
        let mut files: Vec<(&str, &[u8])> = vec![("shared/system.json", MANIFEST)];
        files.extend(paths.iter().map(|p| (p.as_str(), MANIFEST)));
        save(data, git::MAIN_BRANCH, &files, "seed main");
    }

    /// A finding main already had is not the branch's: review lists only what its change adds.
    #[test]
    fn a_branch_s_schema_findings_are_only_those_it_adds() {
        let data = temp_dir("schema-findings");
        let pipeline = |id: &str| format!(r#"{{"id":"{id}","name":"{id}","produces":["login"],"steps":[]}}"#);
        const SOURCES: &[u8] = br#"[{"id":"k","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"}]"#;
        // A route from `k` through each pipeline, so each one's rows are what the schema is checked against.
        let routes = |ids: &[&str]| -> Vec<u8> {
            let each: Vec<String> = ids
                .iter()
                .map(|id| format!(r#"{{"id":"r-{id}","source":"k","pipeline":"{id}","deliver":[]}}"#))
                .collect();
            format!("[{}]", each.join(",")).into_bytes()
        };
        let schema =
            br#"{"id":"login","title":"Login","fields":[{"field":"user","type":"str","requirement":"required"}]}"#;
        let p = pipeline("p");
        save(
            &data,
            git::MAIN_BRANCH,
            &[
                ("shared/system.json", MANIFEST),
                ("groups/west/system.json", MANIFEST),
                ("groups/west/schemas/login.json", schema),
                ("groups/west/pipelines/p.json", p.as_bytes()),
                ("groups/west/sources.json", SOURCES),
                ("groups/west/routes.json", &routes(&["p"])),
            ],
            "seed main",
        );
        git::create_branch(&data, "work", None).unwrap();
        let q = pipeline("q");
        save(
            &data,
            "work",
            &[
                ("groups/west/pipelines/q.json", q.as_bytes()),
                ("groups/west/routes.json", &routes(&["p", "q"])),
            ],
            "q",
        );

        let found = branch_findings(&data, "work").unwrap().findings;
        let pipelines: Vec<_> = found.iter().map(|f| (f.group.as_str(), f.pipeline.as_str())).collect();
        assert_eq!(pipelines, [("west", "q")], "main's own finding for p is left out");
    }

    #[test]
    fn a_finding_naming_several_fields_names_only_those_the_branch_adds() {
        let data = temp_dir("schema-findings-fields");
        let schema = |fields: &[&str]| -> Vec<u8> {
            let each: Vec<String> = (fields.iter())
                .map(|f| format!(r#"{{"field":"{f}","type":"str","requirement":"required"}}"#))
                .collect();
            format!(r#"{{"id":"login","title":"Login","fields":[{}]}}"#, each.join(",")).into_bytes()
        };
        const SOURCES: &[u8] = br#"[{"id":"k","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"}]"#;
        const ROUTES: &[u8] = br#"[{"id":"r","source":"k","pipeline":"p","deliver":[]}]"#;
        const P: &[u8] = br#"{"id":"p","name":"p","produces":["login"],"steps":[]}"#;
        save(
            &data,
            git::MAIN_BRANCH,
            &[
                ("shared/system.json", MANIFEST),
                ("groups/west/system.json", MANIFEST),
                ("groups/west/schemas/login.json", &schema(&["host", "user"])),
                ("groups/west/pipelines/p.json", P),
                ("groups/west/sources.json", SOURCES),
                ("groups/west/routes.json", ROUTES),
            ],
            "seed main",
        );
        git::create_branch(&data, "work", None).unwrap();
        // The branch writes `user`, which main lacked, and requires `ip` besides.
        let p = br#"{"id":"p","name":"p","produces":["login"],
                     "steps":[{"id":"s","type":"code","body":"$.user = \"u\";"}]}"#;
        save(
            &data,
            "work",
            &[
                ("groups/west/pipelines/p.json", p),
                ("groups/west/schemas/login.json", &schema(&["host", "ip", "user"])),
            ],
            "user and ip",
        );

        let found = branch_findings(&data, "work").unwrap().findings;
        let messages: Vec<_> = found.iter().map(|f| f.message.as_str()).collect();
        assert_eq!(
            messages,
            ["Login requires `ip`; the rows lack it."],
            "main already lacked `host`"
        );
    }

    /// The reported case: two branches off one `main` each add a source. Once one deploys, the other is brought
    /// current with both sources, and deploys them both.
    #[test]
    fn two_source_additions_both_survive_bringing_current() {
        let data = temp_dir("two-sources");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        git::create_branch(&data, "work", None).unwrap();
        git::create_branch(&data, "work2", None).unwrap();
        let path = "groups/west/sources.json";
        let source = |id: &str| format!(r#"[{{"id":"{id}","type":"metrics","bucketSeconds":10}}]"#);
        save(&data, "work", &[(path, source("a").as_bytes())], "source a");
        save(&data, "work2", &[(path, source("b").as_bytes())], "source b");
        git::open_change(&repo, "work2", "Source b", "", &Actor::system()).unwrap();
        git::deploy_change(&data, "work2", &Actor::system()).unwrap();
        let main = git::main_head(&repo);

        let response = brought_current(&data, "work", &Actor::system(), None).unwrap();
        assert!(
            response.succeeded() && response.warning.is_none(),
            "{:?}",
            response.errors
        );
        assert_eq!(git::main_head(&repo), main, "main moves only on deploy");
        assert_eq!(
            tree::load_group_at(&repo, "work", "west")
                .unwrap()
                .topology
                .sources
                .len(),
            2
        );

        git::open_change(&repo, "work", "Source a", "", &Actor::system()).unwrap();
        git::deploy_change(&data, "work", &Actor::system()).unwrap();
        assert_eq!(
            tree::load_group_at(&repo, "main", "west")
                .unwrap()
                .topology
                .sources
                .len(),
            2
        );
    }

    /// A conflict answers with what needs a side and writes nothing; the answer sent back lands it.
    #[test]
    fn a_conflict_is_answered_with_the_choices_it_needs() {
        let data = temp_dir("conflict-choices");
        seed_main(&data, &["west"]);
        let path = "groups/west/sources.json";
        let source = |d: &str| format!(r#"[{{"id":"a","type":"metrics","bucketSeconds":{d}}}]"#);
        save(&data, "main", &[(path, source("10").as_bytes())], "base");
        git::create_branch(&data, "work", None).unwrap();
        let work = save(&data, "work", &[(path, source("20").as_bytes())], "work");
        save(&data, "main", &[(path, source("30").as_bytes())], "main");
        let repo = repo_at(&data).unwrap();

        let response = brought_current(&data, "work", &Actor::system(), None).unwrap();
        assert!(!response.succeeded() && response.errors.is_empty());
        let conflicts = response.body.conflicts.expect("the conflicts");
        assert_eq!(git::branch_tip(&repo, "work"), Some(work), "nothing was written");

        let body = serde_json::json!({
            "main": conflicts.main,
            "work": conflicts.work,
            "picks": [{"path": path, "id": "a", "side": "work"}],
        });
        let choices: git::Choices = serde_json::from_value(body).unwrap();
        let response = brought_current(&data, "work", &Actor::system(), Some(&choices)).unwrap();
        assert!(response.succeeded(), "{:?}", response.errors);
        assert_eq!(git::ahead_behind(&repo, "work").unwrap().1, 0);
    }

    /// Each kind carries only the fields it has, and an account only where the author has one.
    #[test]
    fn a_timeline_event_carries_the_fields_its_kind_has() {
        let data = temp_dir("timeline-json");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        let left_at = git::main_head(&repo);
        let commit = save(&data, "work", &[("groups/west/routes.json", b"[]")], "edit west");
        let ann = Actor::account("u-ann", "Ann");
        git::open_change(&repo, "work", "Edit west", "", &ann).unwrap();
        git::comment_on_change(&repo, "work", "fine by me", None, None, &ann).unwrap();

        let events: Vec<serde_json::Value> = git::change_timeline(&repo, "work")
            .unwrap()
            .into_iter()
            .map(|e| serde_json::to_value(TimelineEventOut::from(e)).unwrap())
            .collect();
        let time = |i: usize| events[i]["time"].clone();
        let id = |i: usize| events[i]["id"].clone();
        assert!(id(1).is_string() && id(2).is_string());
        assert_eq!(
            events,
            vec![
                serde_json::json!({"kind": "saved", "time": time(0), "author": "smeltr-leader", "text": "edit west", "commit": commit, "parent": left_at}),
                serde_json::json!({"kind": "opened", "id": id(1), "time": time(1), "author": "Ann", "authorId": "u-ann", "title": "Edit west", "description": ""}),
                serde_json::json!({"kind": "comment", "id": id(2), "time": time(2), "author": "Ann", "authorId": "u-ann", "text": "fine by me", "outdated": false}),
            ]
        );
    }

    /// An anchored comment, a reply to it and the thread's resolve, as the editor reads them.
    #[test]
    fn a_thread_reaches_the_timeline_with_its_anchor() {
        let data = temp_dir("timeline-thread-json");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        let head = save(&data, "work", &[("groups/west/routes.json", b"[]")], "edit west");
        let ann = Actor::account("u-ann", "Ann");
        git::open_change(&repo, "work", "Edit west", "", &ann).unwrap();
        let req: CommentRequest = serde_json::from_value(serde_json::json!({
            "body": "why this one?",
            "anchor": {"kind": "object", "area": "west", "section": "routes", "objectId": "r1"},
        }))
        .unwrap();
        let anchor = req.anchor.map(git::Anchor::from);
        git::comment_on_change(&repo, "work", &req.body, anchor, None, &ann).unwrap();
        let event = |i: usize| {
            let e = git::change_timeline(&repo, "work").unwrap().swap_remove(i);
            serde_json::to_value(TimelineEventOut::from(e)).unwrap()
        };
        let root = event(2)["id"].as_str().unwrap().to_string();
        git::comment_on_change(&repo, "work", "because", None, Some(&root), &ann).unwrap();
        git::resolve_thread(&repo, "work", &root, true, &ann).unwrap();
        let anchor = serde_json::json!({"kind": "object", "area": "west", "section": "routes", "objectId": "r1"});

        let (root_event, reply, resolved) = (event(2), event(3), event(4));
        assert_eq!(
            root_event,
            serde_json::json!({"kind": "comment", "id": root, "time": root_event["time"], "author": "Ann", "authorId": "u-ann",
                "text": "why this one?", "anchor": anchor, "at": head, "outdated": false})
        );
        assert_eq!(
            reply,
            serde_json::json!({"kind": "comment", "id": reply["id"], "time": reply["time"], "author": "Ann", "authorId": "u-ann",
                "text": "because", "anchor": anchor, "at": head, "replyTo": root, "outdated": false})
        );
        assert_eq!(
            resolved,
            serde_json::json!({"kind": "resolved", "id": resolved["id"], "time": resolved["time"], "author": "Ann",
                "authorId": "u-ann", "replyTo": root})
        );

        let line: CommentRequest = serde_json::from_value(
            serde_json::json!({"body": "x", "anchor": {"kind": "line", "path": "shared/routes.json", "line": 2}}),
        )
        .unwrap();
        assert!(matches!(line.anchor, Some(AnchorJson::Line { line: 2, .. })));
        let step: CommentRequest = serde_json::from_value(serde_json::json!({"body": "x", "replyTo": root,
            "anchor": {"kind": "object", "area": "shared", "section": "pipelines", "objectId": "p", "step": "e"}}))
        .unwrap();
        assert_eq!(step.reply_to.as_deref(), Some(root.as_str()));
        assert!(matches!(step.anchor, Some(AnchorJson::Object { step: Some(_), .. })));
    }

    /// A verdict's body is in `text` even when it is empty, so the timeline can tell an approval that said nothing
    /// from one whose body went missing.
    #[test]
    fn a_verdict_carries_its_body_even_when_empty() {
        let data = temp_dir("timeline-verdict-json");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        save(&data, "work", &[("groups/west/routes.json", b"[]")], "edit west");
        let ann = Actor::account("u-ann", "Ann");
        let bob = Actor::account("u-bob", "Bob");
        git::open_change(&repo, "work", "Edit west", "", &ann).unwrap();
        git::review_change(&repo, "work", git::Verdict::ChangesRequested, "name the route", &bob).unwrap();
        git::review_change(&repo, "work", git::Verdict::Approved, "", &bob).unwrap();

        let events: Vec<serde_json::Value> = git::change_timeline(&repo, "work")
            .unwrap()
            .into_iter()
            .skip(2)
            .map(|e| serde_json::to_value(TimelineEventOut::from(e)).unwrap())
            .collect();
        let time = |i: usize| events[i]["time"].clone();
        let id = |i: usize| events[i]["id"].clone();
        assert_eq!(
            events,
            vec![
                serde_json::json!({"kind": "changes-requested", "id": id(0), "time": time(0), "author": "Bob", "authorId": "u-bob", "text": "name the route"}),
                serde_json::json!({"kind": "approved", "id": id(1), "time": time(1), "author": "Bob", "authorId": "u-bob", "text": ""}),
            ]
        );
    }

    #[test]
    fn a_review_request_names_its_verdict_in_kebab_case() {
        let req: ReviewRequest = serde_json::from_str(r#"{"verdict": "request-changes", "body": "x"}"#).unwrap();
        assert!(matches!(req.verdict, VerdictIn::RequestChanges));
        let req: ReviewRequest = serde_json::from_str(r#"{"verdict": "approve"}"#).unwrap();
        assert!(matches!(req.verdict, VerdictIn::Approve));
        assert_eq!(req.body, "");
        assert!(serde_json::from_str::<ReviewRequest>(r#"{"verdict": "reject"}"#).is_err());
    }

    #[test]
    fn editing_two_groups_own_subtrees_names_both() {
        let data = temp_dir("two-groups");
        seed_main(&data, &["west", "east", "south"]);
        save(
            &data,
            "work",
            &[("groups/west/routes.json", b"[]"), ("groups/east/routes.json", b"[]")],
            "edit west and east",
        );
        assert_eq!(
            scopes_touched(&data, "work").unwrap(),
            vec!["east".to_string(), "west".to_string()]
        );
    }

    /// Every group merges `shared/`, so an edit there reaches every group that exists, not just `shared`
    /// itself -- the case the design brief calls out by name.
    #[test]
    fn editing_shared_names_shared_and_every_existing_group() {
        let data = temp_dir("shared-edit");
        seed_main(&data, &["west", "east"]);
        save(&data, "work", &[("shared/routes.json", b"[]")], "edit shared");
        assert_eq!(
            scopes_touched(&data, "work").unwrap(),
            vec!["east".to_string(), "shared".to_string(), "west".to_string()]
        );
    }

    /// "Every group" is read off the branch's own tree, so a group the branch itself adds is named too --
    /// not just what `main` already held.
    #[test]
    fn editing_shared_names_a_group_the_branch_itself_adds() {
        let data = temp_dir("shared-plus-new-group");
        seed_main(&data, &["west"]);
        save(
            &data,
            "work",
            &[("shared/routes.json", b"[]"), ("groups/south/system.json", MANIFEST)],
            "edit shared and add south",
        );
        assert_eq!(
            scopes_touched(&data, "work").unwrap(),
            vec!["shared".to_string(), "south".to_string(), "west".to_string()]
        );
    }

    // -- lacking_in_change, lacking_for_fleet ---------------------------

    fn holding(areas: &[(&str, Level)]) -> Access {
        Access::Areas(areas.iter().map(|(a, l)| (a.to_string(), *l)).collect())
    }

    /// A change to `shared/` is judged as shared: deploying it needs deployer there, not in every group that
    /// draws on it -- the expansion a test run makes is about whose records it reads.
    #[test]
    fn a_shared_change_is_judged_as_shared() {
        let data = temp_dir("lacking-shared");
        seed_main(&data, &["west", "east"]);
        save(&data, "work", &[("shared/routes.json", b"[]")], "edit shared");
        let shared_deployer = holding(&[("shared", Level::Deployer)]);
        assert_eq!(
            lacking_in_change(&shared_deployer, &data, "work", Level::Deployer).unwrap(),
            None
        );
        let west_deployer = holding(&[("west", Level::Deployer), ("east", Level::Deployer)]);
        assert!(
            lacking_in_change(&west_deployer, &data, "work", Level::Deployer)
                .unwrap()
                .unwrap()
                .contains("shared")
        );
    }

    #[test]
    fn a_change_needs_the_level_in_every_area_it_touches() {
        let data = temp_dir("lacking-groups");
        seed_main(&data, &["west", "east"]);
        save(
            &data,
            "work",
            &[("groups/west/routes.json", b"[]"), ("groups/east/routes.json", b"[]")],
            "edit west and east",
        );
        let west_only = holding(&[("west", Level::Deployer), ("east", Level::Editor)]);
        let lacking = lacking_in_change(&west_only, &data, "work", Level::Deployer)
            .unwrap()
            .unwrap();
        assert!(lacking.contains("east"), "{lacking}");
        let both = holding(&[("west", Level::Deployer), ("east", Level::Deployer)]);
        assert_eq!(lacking_in_change(&both, &data, "work", Level::Deployer).unwrap(), None);
        assert_eq!(
            lacking_in_change(&Access::Administrator, &data, "work", Level::Deployer).unwrap(),
            None
        );
    }

    #[test]
    fn a_path_in_no_area_needs_an_administrator() {
        let data = temp_dir("lacking-outside");
        seed_main(&data, &["west"]);
        save(&data, "work", &[("README.md", b"hi")], "outside every area");
        let everywhere = holding(&[("shared", Level::Deployer), ("west", Level::Deployer)]);
        let lacking = lacking_in_change(&everywhere, &data, "work", Level::Deployer)
            .unwrap()
            .unwrap();
        assert!(lacking.contains("administrator"), "{lacking}");
    }

    /// A change is shown only to someone who sees every area it touches; shared is seen by anyone holding an area.
    #[test]
    fn a_change_is_seen_only_whole() {
        let payments = holding(&[("payments", Level::Viewer)]);
        let paths = |p: &'static [&'static str]| p.iter().copied();
        assert!(sees_all(
            &payments,
            paths(&["groups/payments/sources.json", "shared/routes.json"])
        ));
        assert!(!sees_all(
            &payments,
            paths(&["groups/payments/sources.json", "groups/search/routes.json"])
        ));
        assert!(!sees_all(&payments, paths(&["README.md"])));
        assert!(sees_all(&payments, paths(&[])));
        assert!(sees_all(&Access::Administrator, paths(&["README.md"])));
    }

    /// `main`'s head, deployed.
    fn deploy_head(data: &Path) -> String {
        let head = git::main_head(&repo_at(data).unwrap()).unwrap();
        git::deploy_commit(data, &head, &Actor::system()).unwrap();
        head
    }

    /// With nothing deployed, deploying a commit starts every area it holds.
    #[test]
    fn a_first_deploy_needs_deployer_in_every_area_the_commit_holds() {
        let data = temp_dir("lacking-fleet");
        seed_main(&data, &["west", "east"]);
        let head = git::main_head(&repo_at(&data).unwrap()).unwrap();
        let most = holding(&[("shared", Level::Deployer), ("west", Level::Deployer)]);
        let lacking = lacking_for_fleet(&most, &data, &head).unwrap().unwrap();
        assert!(lacking.contains("east"), "{lacking}");
        let all = holding(&[
            ("shared", Level::Deployer),
            ("west", Level::Deployer),
            ("east", Level::Deployer),
        ]);
        assert_eq!(lacking_for_fleet(&all, &data, &head).unwrap(), None);
        assert_eq!(lacking_for_fleet(&Access::Administrator, &data, &head).unwrap(), None);
    }

    /// A rollback is judged by what it changes: a team can roll back a change to its own area, and cannot roll back
    /// one to another team's (W7).
    #[test]
    fn rolling_back_needs_deployer_in_the_areas_it_changes() {
        let data = temp_dir("lacking-rollback");
        seed_main(&data, &["west", "east"]);
        let target = deploy_head(&data);
        save(&data, git::MAIN_BRANCH, &[("groups/west/x.json", b"1")], "west");
        deploy_head(&data);
        let west = holding(&[("west", Level::Deployer)]);
        let east = holding(&[("east", Level::Deployer)]);
        assert_eq!(lacking_for_fleet(&west, &data, &target).unwrap(), None);
        let lacking = lacking_for_fleet(&east, &data, &target).unwrap().unwrap();
        assert!(lacking.contains("west"), "{lacking}");

        save(&data, git::MAIN_BRANCH, &[("groups/east/x.json", b"1")], "east");
        deploy_head(&data);
        let lacking = lacking_for_fleet(&west, &data, &target).unwrap().unwrap();
        assert!(lacking.contains("east"), "{lacking}");
    }

    /// Rolling back to a commit that still has a group `main` has since removed starts that group again, so it is
    /// judged too.
    #[test]
    fn rolling_back_needs_deployer_in_the_groups_the_target_has() {
        let data = temp_dir("lacking-removed");
        seed_main(&data, &["west", "east"]);
        let repo = repo_at(&data).unwrap();
        let target = git::main_head(&repo).unwrap();
        let removed = git::FileEdit {
            path: "groups/east/system.json".into(),
            content: None,
        };
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &target,
            Some(&target),
            &[removed],
            "remove east",
            &Actor::system(),
        )
        .unwrap();
        deploy_head(&data);
        let west = holding(&[("shared", Level::Deployer), ("west", Level::Deployer)]);
        let lacking = lacking_for_fleet(&west, &data, &target).unwrap().unwrap();
        assert!(lacking.contains("east"), "{lacking}");
    }

    /// Opening, renaming, closing, bringing current and deleting change the change, so each needs editor in every
    /// area it touches; a change the person cannot see is answered as a branch that is not there.
    #[test]
    fn changing_a_change_needs_editor_in_all_of_it() {
        let data = temp_dir("editor-change");
        seed_main(&data, &["west", "east"]);
        save(
            &data,
            "work",
            &[("groups/west/routes.json", b"[]"), ("groups/east/routes.json", b"[]")],
            "edit west and east",
        );
        let viewer = holding(&[("west", Level::Viewer), ("east", Level::Viewer)]);
        let west_editor = holding(&[("west", Level::Editor), ("east", Level::Viewer)]);
        let editor = holding(&[("west", Level::Editor), ("east", Level::Editor)]);
        for lacking in [&viewer, &west_editor] {
            let refused = refused_to_change(lacking, &data, "work", Level::Editor);
            assert_eq!(status_of(refused), StatusCode::FORBIDDEN);
        }
        assert!(refused_to_change(&editor, &data, "work", Level::Editor).is_ok());

        let west_only = holding(&[("west", Level::Editor)]);
        let hidden = refused_to_change(&west_only, &data, "work", Level::Editor);
        assert_eq!(status_of(hidden), StatusCode::NOT_FOUND);
        let missing = refused_to_change(&Access::Administrator, &data, "gone", Level::Editor);
        assert_eq!(status_of(missing), StatusCode::NOT_FOUND);
        assert_eq!(
            seen(&west_only, &data, "work").unwrap_err(),
            Refusal::not_found("there is no branch work")
        );
        assert_eq!(
            seen(&editor, &data, "gone").unwrap_err(),
            Refusal::not_found("there is no branch gone")
        );
        assert_eq!(
            git::delete_branch(&data, "gone", None).unwrap_err().to_string(),
            seen(&editor, &data, "gone").unwrap_err().message(),
            "a missing branch reads the same at every step"
        );
    }

    /// History answers `limit` commits the caller sees, reading past the ones it does not.
    #[test]
    fn history_answers_the_limit_of_what_is_seen() {
        let data = temp_dir("history-seen");
        seed_main(&data, &["west", "east"]);
        save(
            &data,
            git::MAIN_BRANCH,
            &[("groups/west/routes.json", b"[]")],
            "west one",
        );
        save(
            &data,
            git::MAIN_BRANCH,
            &[("groups/west/routes.json", b"[1]")],
            "west two",
        );
        for n in 0..3 {
            let body = format!("[{n}]");
            save(
                &data,
                git::MAIN_BRANCH,
                &[("groups/east/routes.json", body.as_bytes())],
                "east",
            );
        }
        let repo = repo_at(&data).unwrap();
        let west = holding(&[("west", Level::Viewer)]);
        let subjects = |limit| -> Vec<String> {
            seen_history(&repo, &west, None, limit)
                .unwrap()
                .0
                .into_iter()
                .map(|c| c.subject)
                .collect()
        };
        assert_eq!(subjects(2), ["west two", "west one"]);
        assert_eq!(subjects(1), ["west two"]);
    }

    /// The commits of every page of `limit` that `access` reads from `cursor` on, and how many each page had.
    fn read_on(repo: &Path, access: &Access, mut cursor: Option<String>, limit: usize) -> (Vec<String>, Vec<usize>) {
        let (mut read, mut pages) = (Vec::new(), Vec::new());
        loop {
            let (commits, next) = seen_history(repo, access, cursor.as_deref(), limit).unwrap();
            pages.push(commits.len());
            read.extend(commits.into_iter().map(|c| c.commit));
            match next {
                Some(_) => cursor = next,
                None => return (read, pages),
            }
        }
    }

    /// Following the cursor reads each commit the caller sees once, down to the first, and the last page has none.
    #[test]
    fn history_pages_to_the_first_commit() {
        let data = temp_dir("history-pages");
        seed_main(&data, &["west", "east"]);
        let mut west_saves = Vec::new();
        for n in 0..4 {
            let body = format!("[{n}]");
            let file = |area: &str| format!("groups/{area}/routes.json");
            west_saves.insert(
                0,
                save(&data, git::MAIN_BRANCH, &[(&file("west"), body.as_bytes())], "west"),
            );
            save(&data, git::MAIN_BRANCH, &[(&file("east"), body.as_bytes())], "east");
        }
        let repo = repo_at(&data).unwrap();
        let whole: Vec<String> = (git::log(&repo, git::MAIN_BRANCH, 100).unwrap().into_iter())
            .map(|c| c.commit)
            .collect();
        for limit in 1..=whole.len() + 1 {
            let (read, pages) = read_on(&repo, &Access::Administrator, None, limit);
            assert_eq!(read, whole, "pages of {limit}");
            assert_eq!(pages.len(), whole.len().div_ceil(limit), "no page is empty: {pages:?}");
        }
        let west = holding(&[("west", Level::Viewer)]);
        let (read, pages) = read_on(&repo, &west, None, 2);
        assert_eq!(read[..4], west_saves, "the cursor passes what the caller does not see");
        assert!(pages.iter().all(|&held| held > 0), "{pages:?}");
    }

    /// A merge that lands on `main` between two pages, of commits as old as those already read or older than their
    /// parents, neither hides a commit from the next page nor repeats one.
    #[test]
    fn a_merge_between_two_pages_moves_no_commit_past_the_cursor() {
        let data = temp_dir("history-merge");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        let git = |time: i64, args: &[&str]| {
            let date = format!("@{time} +0000");
            let out = std::process::Command::new("git")
                .args(["-c", "user.name=host", "-c", "user.email=host@example.com"])
                .args(args)
                .current_dir(&repo)
                .env("GIT_AUTHOR_DATE", &date)
                .env("GIT_COMMITTER_DATE", &date)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        let commit = |time, message, parents: &[&str]| {
            let mut args = vec!["commit-tree", "main^{tree}", "-m", message];
            args.extend(parents.iter().flat_map(|parent| ["-p", parent]));
            git(time, &args)
        };
        // The second and third share a time, and the fourth is older than its parent.
        let mut line = vec![commit(5_000, "line", &[])];
        for time in [6_000, 6_000, 1_000, 7_000, 7_000] {
            let parent = line.last().unwrap().clone();
            line.push(commit(time, "line", &[&parent]));
        }
        let newest_first: Vec<String> = line.iter().rev().cloned().collect();
        for fork in 0..line.len() {
            for read in 1..line.len() {
                git(0, &["update-ref", "refs/heads/main", line.last().unwrap()]);
                let (first, next) = seen_history(&repo, &Access::Administrator, None, read).unwrap();
                let side = commit(7_000, "side", &[&line[fork]]);
                // The side first, as a pull merges `main` into the branch it is on.
                let merge = commit(8_000, "merge", &[&side, line.last().unwrap()]);
                git(0, &["update-ref", "refs/heads/main", &merge]);
                let mut all: Vec<String> = first.into_iter().map(|c| c.commit).collect();
                all.extend(read_on(&repo, &Access::Administrator, next, 2).0);
                assert_eq!(
                    all, newest_first,
                    "a side from commit {fork}, landing after {read} were read"
                );
            }
        }
    }

    /// A cursor that names no page of `main`'s history is refused, so a reader never takes it for the end.
    #[test]
    fn a_cursor_off_mains_history_is_refused() {
        let data = temp_dir("history-cursor");
        seed_main(&data, &["west"]);
        let repo = repo_at(&data).unwrap();
        let main = git::main_head(&repo).unwrap();
        let work = save(&data, "work", &[("groups/west/routes.json", b"[]")], "edit");
        for cursor in [
            "",
            &main,
            &format!("{main}-"),
            &format!("{main}-{work}"),
            &format!("{work}-{main}"),
            &format!("0123456-{main}"),
            // A revision git would resolve, which could say what is in a commit the caller does not see.
            &format!("main-{main}"),
            &format!(":/edit-{main}"),
            &format!(":/nothing says this-{main}"),
        ] {
            let refused = seen_history(&repo, &Access::Administrator, Some(cursor), 5).unwrap_err();
            assert_eq!(Refusal::from(refused), git::no_such_page().into(), "{cursor:?}");
        }
    }

    /// A deploy squashes the tip it judged: a save landing after the judgment refuses the deploy rather than
    /// deploying what nobody judged.
    #[test]
    fn a_deploy_squashes_the_tip_it_judged() {
        let data = temp_dir("deploy-tip");
        seed_main(&data, &["west", "east"]);
        let repo = repo_at(&data).unwrap();
        save(&data, "work", &[("groups/west/routes.json", b"[]")], "edit west");
        git::open_change(&repo, "work", "West", "", &Actor::system()).unwrap();
        let west = holding(&[("west", Level::Deployer), ("east", Level::Viewer)]);
        let tip = judged_tip(&west, &data, "work").unwrap();
        save(&data, "work", &[("groups/east/routes.json", b"[]")], "edit east");
        assert_eq!(status_of(judged_tip(&west, &data, "work")), StatusCode::FORBIDDEN);

        let main = git::main_head(&repo);
        let err = git::deploy_change_at(&data, "work", &tip, &Actor::system()).unwrap_err();
        assert!(err.to_string().contains("moved"), "{err}");
        assert_eq!(git::main_head(&repo), main, "nothing deployed");
        let now = git::branch_tip(&repo, "work").unwrap();
        git::deploy_change_at(&data, "work", &now, &Actor::system()).unwrap();
    }

    #[test]
    fn a_branch_touching_nothing_reaches_no_scope() {
        let data = temp_dir("no-touch");
        seed_main(&data, &["west"]);
        git::create_branch(&data, "work", None).unwrap();
        assert!(scopes_touched(&data, "work").unwrap().is_empty());
    }
}
