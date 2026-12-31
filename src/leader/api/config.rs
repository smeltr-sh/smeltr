//! The REST API behind the GUI's sources, destinations, routes and pipelines pages, over a branch in the leader's
//! repository (`leader::git`, `config_file::bundle`).
//!
//! Nothing is checked out. A read is a commit (`Reading`, over `leader::tree::TreeFiles`); a save builds its tree
//! from that commit and swaps the branch onto it (`Writing`). The swap is a compare-and-swap on what was read, so a
//! save against a branch that moved underneath it is refused rather than overwriting whoever moved it -- which is
//! the reviewer committing a fix to an author's branch, as much as two authors on one -- and no writer holds a lock.
//!
//! Reads are lenient (`read_raw_from`): one broken file must not blank every other page. `errors` on a read is
//! advisory.
//!
//! Writes re-read the bundle, apply one change, and save it, answering the errors it adds (`added_errors`). A
//! top-level file that failed to parse is overwritten only by the mutation that replaces that section; a pipeline
//! file that failed to parse is touched only by the PUT or DELETE naming its id.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Json;
use axum::extract::Extension;
use axum::extract::Path as AxPath;
use axum::extract::{FromRequestParts, RawPathParams};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::IntoResponse;

use crate::config_file::{self, DestinationDto, FileConfig, FileSet, PipelineDto, RawBundle, RouteDto, SourceDto};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types, refusing};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::tree::TreeFiles;
use crate::leader::{AppState, blocking, git};
use crate::startup_config::leader_data_dir;
use crate::topology::TopologyConfig;

pub(crate) const NO_GROUP: &str =
    "The branch has no such worker group. List its worker groups with `GET /api/worker-groups`.";
pub(crate) const NO_PIPELINE: &str =
    "There is no pipeline with this ID in the area. Look it up in `GET /api/areas/{area}/pipelines`.";
pub(crate) const BRANCH_MOVED: &str = "The branch moved after you read it. Read the `commit` in `GET \
                                       /api/areas/{area}` again, with the same `branch`. Check your change against \
                                       what is on the branch now. Then send that `commit` as `x-smeltr-base-commit`.";
pub(crate) const NOT_IN_HISTORY: &str =
    "The commit in `at` is not on the branch or on main. Leave out `at` to read the newest commit.";
pub(crate) const BAD_NAME: &str = "The area or `branch` is not a valid name. Look up a branch in `GET /api/branches`.";
pub(crate) const BAD_NAME_OR_COMMIT: &str =
    "The area or `branch` is not a valid name, or `at` is not a full commit ID of 40 characters.";
pub(crate) const BAD_WRITE: &str = "The area or `branch` is not a valid name, or `branch` is missing or is main. Name \
                                    a work branch.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}",
            Methods::new().get(
                "Read an area's whole configuration",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `config` \
                 has the area's sources, routes, pipelines, destinations, lookup tables, grok \
                 patterns and schemas. To replace one of those lists, start from the one here \
                 and change it. Samples and tests are not included. If a file cannot be read, \
                 the answer is 500. `errors` then names the file, and `config` has what is in \
                 the other files. The leader refuses to save a list whose file cannot be read. \
                 Repair or delete the file first.",
                refusing!(get_config, 404 => NOT_IN_HISTORY, 422 => BAD_NAME_OR_COMMIT),
            ),
        )
        .route(
            "/api/areas/{area}/sources-and-routes",
            Methods::new().put(
                "Replace an area's sources, routes or exception answers on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send one or \
                 more of `sources`, `routes` and `exceptions`. They are saved in one commit. A \
                 part you leave out stays as it is. Each list you send replaces the whole list, \
                 so an object you leave out of it is removed. Start from the lists in `GET \
                 /api/areas/{area}`. Set `exceptions` to null to go back to the built-in \
                 answers. `shared` takes no `exceptions`. The save goes through even if it \
                 breaks something, and `errors` then says what is broken.",
                refusing!(put_sources_and_routes, 404 => NO_GROUP, 409 => BRANCH_MOVED),
            ),
        )
        .route(
            "/api/areas/{area}/destinations",
            Methods::new().put(
                "Replace an area's destinations on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 destination that the area should have; any omitted destinations will be \
                 removed. Start from `config.destinations` in `GET /api/areas/{area}`. The save \
                 goes through even if it breaks something, and `errors` then says what is \
                 broken.",
                refusing!(put_destinations, 404 => NO_GROUP, 409 => BRANCH_MOVED),
            ),
        )
        .route(
            "/api/areas/{area}/grok-patterns",
            Methods::new().put(
                "Replace an area's grok patterns on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 pattern that the area should have; any omitted patterns will be removed. Start \
                 from `config.grokPatterns` in `GET /api/areas/{area}`. The save goes through \
                 even if it breaks something, and `errors` then says what is broken.",
                refusing!(put_grok_patterns, 404 => NO_GROUP, 409 => BRANCH_MOVED),
            ),
        )
        .route(
            "/api/areas/{area}/schemas",
            Methods::new().put(
                "Replace an area's schemas on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 schema that the area should have, including all its fields; any omitted \
                 schemas will be removed. Start from `config.schemas` in `GET \
                 /api/areas/{area}`.",
                refusing!(put_schemas, 404 => NO_GROUP, 409 => BRANCH_MOVED),
            ),
        )
        .route(
            "/api/areas/{area}/pipelines",
            Methods::new().get(
                "List an area's pipelines, with their steps",
                "Leave out `branch` to read main. The answer lists only the area's own \
                 pipelines. The routes of a worker group can also use the pipelines of \
                 `shared`. To list those, use `shared` as the area. If a file cannot be read, \
                 the answer is 500. `errors` then names the file, and the pipelines from the \
                 other files are still listed.",
                refusing!(list_pipelines, 422 => BAD_NAME),
            ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}",
            Methods::new()
                .get(
                    "Read a pipeline by its ID, and the commit it was read at",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. A 404 with a \
                     commit means that the commit does not have the pipeline.",
                    refusing! { get_pipeline,
                        404 => NO_PIPELINE,
                        404 => NOT_IN_HISTORY,
                        422 => BAD_NAME_OR_COMMIT,
                    },
                )
                .put(
                    "Create or replace a pipeline on a branch",
                    "Send the whole pipeline, with its steps in the form GET returns them. A field you leave \
                     out is removed, so send `folder`, `steps` and `produces` when you rename a pipeline. \
                     The ID in the path wins over the ID in the body.",
                    refusing!(put_pipeline, 404 => NO_GROUP, 409 => BRANCH_MOVED),
                )
                .delete(
                    "Delete a pipeline on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. To see which \
                     routes and pipelines use it, read `GET \
                     /api/areas/{area}/pipelines/{id}/connections` first. The pipeline is deleted \
                     even if something still uses it, and `errors` then says what is broken.",
                    refusing!(delete_pipeline, 404 => NO_GROUP, 409 => BRANCH_MOVED, 422 => BAD_WRITE),
                ),
        )
        .route(
            "/api/preview/certificate",
            Methods::new().post(
                "Read the certificates in a PEM",
                "Send the PEM text in `pem`, without a private key. The answer lists \
                 the certificates in the same order as the PEM. `names` has the DNS \
                 names and IP addresses that the certificate is for. `fingerprint` is \
                 the certificate's SHA-256 fingerprint. `notAfterMillis` is when the \
                 certificate expires, in milliseconds since 1970. If the PEM has a \
                 private key or anything else that is not a certificate, the answer is \
                 422.",
                describe_certificates,
            ),
        )
}

/// What a request that names no branch acts on: `main`, so it reads what the fleet runs, and a write is refused by
/// [`Writing::open`] the same as one aimed at `main` by name.
pub(crate) const UNNAMED_BRANCH: &str = git::MAIN_BRANCH;

/// The header carrying the commit an editor read. Absent means "I did not look", which is how a first write and a
/// scripted caller both behave, and both skip the staleness check.
const BASE_COMMIT_HEADER: &str = "x-smeltr-base-commit";

#[derive(serde::Deserialize, Default, schemars::JsonSchema)]
pub(crate) struct BranchQuery {
    pub(super) branch: Option<String>,
}

impl BranchQuery {
    pub(crate) fn name(&self) -> &str {
        self.branch.as_deref().unwrap_or(UNNAMED_BRANCH)
    }
}

/// Which bundle a request names: the one every group draws on, or one group's own subtree (design doc, Control
/// plane). The single point the area in a request's path becomes a path in the repository, so an id
/// `git::group_subtree` would refuse can never reach one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Scope(String);

impl Scope {
    /// `raw` as a request's path names the area: `"shared"`, or a group id. Refuses whatever `git::group_subtree`
    /// would, with the same message.
    fn parse(raw: &str) -> Result<Scope, Refusal> {
        if raw == crate::config_file::SHARED_DIR {
            return Ok(Scope(crate::config_file::SHARED_DIR.to_string()));
        }
        Ok(Scope(git::group_subtree(raw)?))
    }

    /// Where this scope's bundle sits within the repository: `shared` or `groups/<id>`.
    fn prefix(&self) -> &str {
        &self.0
    }
}

/// The commit the editor read, as a save's headers give it.
pub(crate) struct BaseCommit(pub Option<String>);

impl<S: Send + Sync> FromRequestParts<S> for BaseCommit {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        let named = parts.headers.get(BASE_COMMIT_HEADER);
        Ok(BaseCommit(named.and_then(|v| v.to_str().ok()).map(str::to_string)))
    }
}

impl Shaped for BaseCommit {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.header = Some(BASE_COMMIT_HEADER);
        // A save that names no branch goes to `main`, and is refused.
        if let Some(query) = &mut shapes.query {
            query["required"] = serde_json::json!(["branch"]);
        }
    }
}

/// Where a request writes: the area in its path, the branch its query names and the commit its headers say the
/// editor read. One extractor, so a handler takes the three together and opens its `Writing` from them.
pub(crate) struct Addressed {
    pub area: String,
    pub branch: String,
    pub base: Option<String>,
}

impl<S: Send + Sync> FromRequestParts<S> for Addressed {
    type Rejection = axum::response::Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let params = RawPathParams::from_request_parts(parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let area = params
            .iter()
            .find(|(name, _)| *name == "area")
            .map(|(_, area)| area.to_string());
        // A route under `/api/areas/{area}` always has one; its absence is the router's mistake, not the caller's.
        let area = area.ok_or_else(|| Refusal::internal("Route is missing an area parameter").into_response())?;
        let Query(q) = Query::<BranchQuery>::from_request_parts(parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let Ok(BaseCommit(base)) = BaseCommit::from_request_parts(parts, state).await;
        Ok(Addressed {
            area,
            branch: q.name().to_string(),
            base,
        })
    }
}

impl Shaped for Addressed {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        Query::<BranchQuery>::shape(types, shapes);
        BaseCommit::shape(types, shapes);
    }
}

impl Addressed {
    /// The `Writing` this request's save goes through. It reads the repository from disk, so it runs under `blocking`.
    pub fn open(&self) -> Result<Writing, NotWritten> {
        Writing::open(&self.branch, self.base.as_deref(), &self.area)
    }

    /// One section's save on the branch and area this request names, as `Writing::save` makes it.
    async fn save(
        self,
        actor: Actor,
        touches: Touches,
        message: String,
        mutate: impl FnOnce(&mut FileConfig) + Send + 'static,
    ) -> Result<Envelope<Save>, Refusal> {
        blocking(move || {
            self.open()
                .map_or_else(Save::refused, |writing| writing.save(touches, &message, &actor, mutate))
        })
        .await
    }
}

/// The bundle a request reads: a commit, and where in it the edited group's bundle sits. A commit is immutable, so
/// nothing can move under a reader and no lock is needed; nothing is checked out either, so a read never makes a
/// working tree.
///
/// `main` is readable -- it is what deploys move. A branch nobody has saved on reads as `main`, which is what it
/// would be branched from. The first edit is what starts a branch (design doc, Config plane), so a read must not:
/// otherwise a
/// mistyped `?branch=` becomes a branch on everybody's list, and the reader is shown an empty bundle rather than
/// what they would be editing.
pub struct Reading {
    pub(super) repo: PathBuf,
    /// The branch this resolved to, which is `main` for one nobody has saved on.
    pub branch: String,
    pub commit: String,
    pub(super) prefix: String,
}

impl Reading {
    /// The worker group this reads the subtree of. `None` for `shared/`.
    pub(crate) fn group_id(&self) -> Option<&str> {
        group_of(&self.prefix)
    }

    pub fn open(branch: &str, scope: &str) -> Result<Reading, Refusal> {
        Reading::open_in(&leader_data_dir(), branch, scope)
    }

    /// `data_dir` explicit rather than read from the environment -- what a test needs to run against a scratch
    /// repository.
    pub(crate) fn open_in(data_dir: &Path, branch: &str, scope: &str) -> Result<Reading, Refusal> {
        let prefix = Scope::parse(scope)?.prefix().to_string();
        let repo = git::repo_path(data_dir);
        if !git::repo_ready(&repo) {
            git::init_bare_repo(&repo)?;
            git::ensure_main_commit(&repo)?;
        }
        let started = branch == git::MAIN_BRANCH || git::branch_exists(&repo, branch)?;
        let branch = if started { branch } else { git::MAIN_BRANCH };
        let commit = git::branch_tip(&repo, branch)
            .ok_or_else(|| Refusal::not_found(format!("Branch {branch:?} does not exist")))?;
        Ok(Reading {
            repo,
            branch: branch.to_string(),
            commit,
            prefix,
        })
    }

    /// The scope as it was at `commit`, a full commit id in `branch`'s history or `main`'s: one save, or where the
    /// branch left `main`. A commit in neither is refused, so a reader sees only what was on the branch it names
    /// or what that branch could have started from. `data_dir` explicit, as for `open_in`.
    pub(crate) fn open_commit_in(data_dir: &Path, branch: &str, scope: &str, commit: &str) -> Result<Reading, Refusal> {
        git::check_commit_id(commit)?;
        if commit.len() != 40 {
            return Err(Refusal::invalid(format!(
                "{commit:?} is not a whole commit id: 40 hexadecimal characters"
            )));
        }
        let reading = Reading::open_in(data_dir, branch, scope)?;
        let commit = commit.to_ascii_lowercase();
        let in_history = |rev: &str| git::reachable_from(&reading.repo, &commit, rev);
        // The tip just read, not the branch's name: a deploy deletes the branch, and its commits outlive it.
        if !in_history(&reading.commit)? && !in_history(git::MAIN_BRANCH)? {
            return Err(Refusal::not_found(format!(
                "{commit} is not in the history of {branch:?} or of {}",
                git::MAIN_BRANCH
            )));
        }
        Ok(Reading {
            branch: reading.branch,
            ..Reading::at_commit_in(data_dir, scope, &commit)?
        })
    }

    /// The scope at `commit`, a whole commit id the leader itself names, such as the deployed one. Unlike
    /// [`Reading::open_commit_in`], which reads a commit a caller asked for, it is not checked against any history.
    pub(crate) fn at_commit_in(data_dir: &Path, scope: &str, commit: &str) -> Result<Reading, Refusal> {
        Ok(Reading {
            repo: git::repo_path(data_dir),
            branch: git::MAIN_BRANCH.to_string(),
            commit: commit.to_string(),
            prefix: Scope::parse(scope)?.prefix().to_string(),
        })
    }

    pub(crate) fn files(&self) -> TreeFiles<'_> {
        TreeFiles::new(&self.repo, &self.commit, self.prefix.clone())
    }

    /// A second scope at the exact commit this one already resolved to, not a fresh branch-tip lookup: a caller
    /// merging two scopes together (`load_group_from`'s merge, restated for a group's own read) must not have the
    /// branch move between the two reads and see a hybrid that never existed on either commit.
    pub(crate) fn sibling(&self, scope: &str) -> Result<Reading, Refusal> {
        Ok(Reading {
            repo: self.repo.clone(),
            branch: self.branch.clone(),
            commit: self.commit.clone(),
            prefix: Scope::parse(scope)?.prefix().to_string(),
        })
    }

    /// Where a lookup path in this bundle resolves.
    pub(crate) fn at(&self) -> config_file::BundleAt {
        config_file::BundleAt::Commit {
            repo: self.repo.clone(),
            commit: self.commit.clone(),
            prefix: self.prefix.clone(),
        }
    }

    pub(crate) fn raw(&self) -> RawBundle {
        config_file::read_raw_from(&mut self.files())
    }

    /// `own`, the scope's bundle, as it runs. A group's bundle is merged with `shared/` at the commit this reading
    /// read, as `load_group_from` merges it for a deployment, so a pipeline may use a source or lookup table declared
    /// only in `shared/`. The `shared/` bundle runs as it is.
    pub(crate) fn runnable(&self, own: RawBundle) -> Result<Runnable, Refusal> {
        let (file, declared_at, shared) = match self.group_id() {
            Some(group) => {
                let shared_reading = self.sibling(config_file::SHARED_DIR)?;
                let shared = shared_reading.raw();
                (
                    crate::leader::map::merged_file(&shared, &own, group),
                    crate::leader::map::merged_declared_at(&shared, &shared_reading.at(), &own, &self.at()),
                    Some(shared),
                )
            }
            None => {
                let declared_at = (own.file.lookup_tables.iter())
                    .map(|t| (t.id.clone(), self.at()))
                    .collect();
                (own.file, declared_at, None)
            }
        };
        let config = serde_json::to_string(&file).map_err(|e| Refusal::internal(e.to_string()))?;
        Ok(Runnable {
            file,
            config,
            declared_at,
            shared,
        })
    }
}

/// A scope's bundle as it runs ([`Reading::runnable`]).
pub(crate) struct Runnable {
    pub file: FileConfig,
    /// `file`, as `config_file` JSON.
    pub config: String,
    /// Where each lookup table resolves: a shared table under `shared/`, a group's own under its subtree.
    pub declared_at: config_file::DeclaredAt,
    /// `shared/`'s own bundle, for a group.
    pub shared: Option<RawBundle>,
}

/// A branch open for writing: the commit a save is based on, and what the branch must still be for it to land.
///
/// `main` is refused here rather than by asking callers not to: only a deploy moves it, and an administrator who
/// edits it anyway is reported rather than prevented (design doc, Config plane).
#[derive(Debug)]
pub(crate) struct Writing {
    repo: PathBuf,
    pub(super) branch: String,
    prefix: String,
    /// The commit the save is applied to. A branch nobody has saved on starts at `main`.
    pub parent: String,
    /// What the branch must currently be. `None` is a first save, which must create the branch rather than move it.
    expected: Option<String>,
    /// Files that land in the same commit as the config a `save` writes (`stage`).
    staged: Vec<git::FileEdit>,
}

/// A branch that is not where the writer read it, said as two commits rather than as a sentence. The editor holds
/// the only copy of the change, so it has to be able to offer to carry it somewhere -- which means knowing what it
/// has and what the branch became, without reading the message.
#[derive(Debug, Clone, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Conflict {
    /// The commit the editor read and saved against.
    pub base: String,
    /// Where the branch is now. Absent when it is gone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub now: Option<String>,
}

/// A save that was not written: why, at its status, and the two commits when the branch moving is why.
#[derive(Debug)]
pub(crate) struct NotWritten {
    pub refusal: Refusal,
    pub conflict: Option<Conflict>,
}

impl From<Refusal> for NotWritten {
    fn from(refusal: Refusal) -> Self {
        NotWritten {
            refusal,
            conflict: None,
        }
    }
}

impl From<crate::leader::Panicked> for NotWritten {
    fn from(panicked: crate::leader::Panicked) -> Self {
        Refusal::from(panicked).into()
    }
}

impl From<git::GitError> for NotWritten {
    fn from(e: git::GitError) -> Self {
        Refusal::from(e).into()
    }
}

/// For a route that answers with no `conflict` of its own: an upload, a capture being saved.
impl From<NotWritten> for Refusal {
    fn from(not_written: NotWritten) -> Self {
        not_written.refusal
    }
}

impl Writing {
    /// `base` is the commit the editor read. It is checked here so the answer can name it, and again by the swap,
    /// which is what makes the answer true.
    pub fn open(branch: &str, base: Option<&str>, scope: &str) -> Result<Writing, NotWritten> {
        Writing::open_in(&leader_data_dir(), branch, base, scope)?.of_existing_area()
    }

    /// `data_dir` explicit rather than read from the environment -- what a test needs to run against a scratch
    /// repository, and what `api::worker_groups` uses in production since it is handed `AppState`'s `data_dir`
    /// rather than reading the environment itself.
    pub(crate) fn open_in(
        data_dir: &Path,
        branch: &str,
        base: Option<&str>,
        scope: &str,
    ) -> Result<Writing, NotWritten> {
        // Before the branch: a write that names neither is answered for the scope it forgot.
        let prefix = Scope::parse(scope)?.prefix().to_string();
        if branch == git::MAIN_BRANCH {
            return Err(Refusal::invalid(format!(
                "{} is what deploys move and is not edited directly -- edit a branch and deploy it",
                git::MAIN_BRANCH
            ))
            .into());
        }
        let repo = git::repo_path(data_dir);
        if !git::repo_ready(&repo) {
            git::init_bare_repo(&repo)?;
            git::ensure_main_commit(&repo)?;
        }
        let expected = git::branch_tip(&repo, branch);
        let parent = expected
            .clone()
            .or_else(|| git::main_head(&repo))
            .ok_or_else(|| Refusal::internal(format!("{} has no commit to save onto", git::MAIN_BRANCH)))?;
        if let Some(base) = base
            && base != parent
        {
            return Err(moved_since_you_loaded_it(base, Some(&parent)));
        }
        Ok(Writing {
            prefix,
            repo,
            branch: branch.to_string(),
            parent,
            expected,
            staged: Vec::new(),
        })
    }

    /// This, refused when it would write a group the branch does not have, since the save would create that group.
    pub(crate) fn of_existing_area(self) -> Result<Writing, NotWritten> {
        if let Some(group) = group_of(&self.prefix)
            && !crate::leader::tree::has_group(&self.repo, &self.parent, group)?
        {
            return Err(Refusal::not_found(format!("this branch has no worker group {group:?}")).into());
        }
        Ok(self)
    }

    pub(crate) fn read(&self) -> RawBundle {
        config_file::read_raw_from(&mut TreeFiles::new(&self.repo, &self.parent, self.prefix.clone()))
    }

    /// The commit a save is based on, as a `FileSet` -- what a check that must agree with the write itself reads
    /// from.
    pub(crate) fn files(&self) -> TreeFiles<'_> {
        TreeFiles::new(&self.repo, &self.parent, self.prefix.clone())
    }

    /// The repository saved into, and so the one whose lookup store an upload goes to.
    pub(crate) fn repo(&self) -> &Path {
        &self.repo
    }

    /// The bundle saved into, as a directory of the repository.
    pub(crate) fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Commit `edits`, each named relative to the bundle, and answer where the branch ends up. A save that changed
    /// nothing leaves it where it was -- and a first save that changed nothing does not start it.
    ///
    /// `author` is the account the gate resolved, which is what the commit records. Every caller takes it from an
    /// `Extension`, so no handler can name an author of its own.
    pub(crate) fn commit(
        &self,
        edits: Vec<git::FileEdit>,
        message: &str,
        author: &Actor,
    ) -> Result<String, NotWritten> {
        self.commit_in_repo(self.in_repo(edits), message, author)
    }

    /// [`Writing::commit`] with each edit's path already named from the repository's root, so one commit can write
    /// more than this bundle.
    fn commit_in_repo(&self, edits: Vec<git::FileEdit>, message: &str, author: &Actor) -> Result<String, NotWritten> {
        match git::commit_edits(
            &self.repo,
            &self.branch,
            &self.parent,
            self.expected.as_deref(),
            &edits,
            message,
            author,
        )? {
            git::Committed::At(commit) => Ok(commit),
            git::Committed::Unchanged => Ok(self.parent.clone()),
            git::Committed::Moved(now) => Err(moved_since_you_loaded_it(&self.parent, now.as_deref())),
        }
    }

    /// Sets the files the next `save` commits beside the config, each named relative to the bundle. The save judges
    /// the config with them, so a table is checked against a file this save adds.
    pub(crate) fn stage(&mut self, files: Vec<git::FileEdit>) {
        // Once per Writing: a second staging would replace the first.
        debug_assert!(self.staged.is_empty(), "a Writing stages once");
        self.staged = files;
    }

    pub(super) fn in_repo(&self, edits: Vec<git::FileEdit>) -> Vec<git::FileEdit> {
        edits
            .into_iter()
            .map(|e| git::FileEdit {
                path: format!("{}/{}", self.prefix, e.path),
                content: e.content,
            })
            .collect()
    }

    /// Removes this whole bundle in one commit -- every path under it, not named one by one. `git::commit_edits`
    /// removes a tree the same way it removes a blob: one path, gone, whatever it holds.
    pub(crate) fn remove_scope(&self, message: &str, author: &Actor) -> Result<String, NotWritten> {
        let edit = git::FileEdit {
            path: self.prefix.clone(),
            content: None,
        };
        match git::commit_edits(
            &self.repo,
            &self.branch,
            &self.parent,
            self.expected.as_deref(),
            &[edit],
            message,
            author,
        )? {
            git::Committed::At(commit) => Ok(commit),
            git::Committed::Unchanged => Ok(self.parent.clone()),
            git::Committed::Moved(now) => Err(moved_since_you_loaded_it(&self.parent, now.as_deref())),
        }
    }
}

/// `config_file::validation_errors` for a bundle read from `at`. A lookup path in a bundle is relative to the
/// bundle, so validating one needs to say where it was read from.
pub(crate) fn errors_in(file: FileConfig, at: &config_file::BundleAt) -> Vec<config_file::ValidationError> {
    let declared_at = file.lookup_tables.iter().map(|t| (t.id.clone(), at.clone())).collect();
    config_file::validation_errors_at(file, &declared_at)
}

/// The problems a read reports, over the bundle that scope actually runs. For a group that is `shared/` merged
/// with its own subtree, the same thing a save is judged by: a route of its own naming a source `shared/`
/// declares is not a problem, and the subtree read alone calls it unknown.
///
/// Advisory either way. A read is lenient so one broken file cannot blank every page, and what this returns is
/// what the GUI shows beside the pages it could still draw.
fn errors_of_read(reading: &Reading) -> Vec<config_file::ValidationError> {
    let judge = Judge::open(&reading.repo, &reading.commit);
    match reading.group_id() {
        None => judge.shared().judged.errors.clone(),
        Some(group) => judge.group(group).map(|g| g.errors.clone()).unwrap_or_default(),
    }
}

/// The worker group whose subtree `prefix` is. `None` for `shared/`.
pub(crate) fn group_of(prefix: &str) -> Option<&str> {
    prefix.strip_prefix(&format!("{}/", config_file::GROUPS_DIR))
}

/// The bundle that group `group_id` runs: `shared/`'s file merged with the group's own, shared first. `system.json`
/// comes from the group's own alone.
pub(crate) fn merged_file(shared: &FileConfig, own: &FileConfig, group_id: &str) -> FileConfig {
    let mut merged = FileConfig {
        version: own.version,
        on_exception: own.on_exception.clone(),
        name: own.name.clone(),
        sources: [&shared.sources[..], &own.sources[..]].concat(),
        destinations: [&shared.destinations[..], &own.destinations[..]].concat(),
        pipelines: [&shared.pipelines[..], &own.pipelines[..]].concat(),
        routes: [&shared.routes[..], &own.routes[..]].concat(),
        lookup_tables: [&shared.lookup_tables[..], &own.lookup_tables[..]].concat(),
        grok_patterns: [&shared.grok_patterns[..], &own.grok_patterns[..]].concat(),
        schemas: [&shared.schemas[..], &own.schemas[..]].concat(),
    };
    config_file::fill_default_group_ids(&mut merged.sources, group_id);
    merged
}

/// Reports a broken config at startup without refusing to serve: the GUI is how a human fixes it.
pub fn startup_validate(reading: &Reading) {
    // A commit with nothing authored in it is not a broken config.
    if !matches!(
        config_file::FileSet::read(&mut reading.files(), "system.json"),
        Ok(Some(_))
    ) {
        return;
    }
    let raw = reading.raw();
    let shown = format!("{}/{}", reading.branch, reading.prefix);
    if !raw.unreadable.is_empty() {
        tracing::warn!(
            name: "files_unreadable", target: "deploy",
            subject = %shown,
            files = raw.unreadable.len(),
            detail = %raw.unreadable.iter().map(|(p, m)| format!("{p}: {m}")).collect::<Vec<_>>().join("; "),
            "files in the branch the fleet runs could not be read"
        );
    }
    let errors = errors_in(raw.file, &reading.at());
    if !errors.is_empty() {
        tracing::warn!(
            name: "does_not_compile", target: "deploy",
            subject = %shown,
            errors = errors.len(),
            detail = %errors.iter().map(|e| e.to_string()).collect::<Vec<_>>().join("; "),
            "the deployed branch has errors; fix them in the GUI"
        );
    }
}

/// What a save answers with.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Save {
    /// The commit this save produced, so the editor can send it as its base on the next one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) commit: Option<String>,
    /// Present when the branch moved: what the editor had and where the branch went.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) conflict: Option<Conflict>,
}

impl Save {
    /// The commit this save produced, when it was written.
    pub(crate) fn commit(&self) -> Option<&str> {
        self.commit.as_deref()
    }

    /// The answer for a commit that was tried. `added` are the problems it added to the bundles it reaches, which the
    /// author sees as warnings.
    pub(crate) fn answer(
        written: Result<String, NotWritten>,
        added: &[config_file::ValidationError],
    ) -> Result<Envelope<Save>, Refusal> {
        let commit = match written {
            Ok(commit) => Some(commit),
            Err(e) => return Save::refused(e),
        };
        let save = Save { commit, conflict: None };
        let warnings = added.iter().map(ApiError::from_validation).collect();
        Ok(Envelope::with(save, StatusCode::OK, warnings))
    }

    /// The answer for a save that was not written: the refusal or, when the branch has moved, a body with the two
    /// commits.
    pub(crate) fn refused(not_written: NotWritten) -> Result<Envelope<Save>, Refusal> {
        let NotWritten { refusal, conflict } = not_written;
        match conflict {
            None => Err(refusal),
            Some(_) => {
                let save = Save { commit: None, conflict };
                Ok(Envelope::with(save, refusal.status, refusal.errors))
            }
        }
    }
}

/// The section a mutation replaces, and so the only file `edits_for` writes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Touches {
    Sources,
    Destinations,
    Routes,
    LookupTables,
    GrokPatterns,
    Schemas,
    OnlyPipelines,
    OnlyManifest,
    /// Every section, each written only if it changed. An import uses it, since it adds to several sections at once,
    /// and so does a save of sources and routes together.
    Every,
}

pub(super) fn json_bytes<T: serde::Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec_pretty(value).expect("a config_file DTO always serializes")
}

/// The edits that turn `old` into `file`, each path relative to the bundle. A save writes only the file its section
/// owns, so every other file keeps its bytes and an absent one stays absent: rewriting what a save did not touch
/// would make two branches that edited different sections conflict on files neither of them changed.
///
/// A pipeline or schema save writes the ones that changed and removes the ones that are gone. A file is removed
/// only if it was readable in `old`; one that was not is not in `old.file` to compare against.
///
/// `Err` when two ids name one file. Every writer asks `slugged_pipelines` the same question, so a save
/// that could not be read back is refused rather than keeping whichever was written last.
fn edits_for(file: &FileConfig, old: &RawBundle, touches: Touches) -> Result<Vec<git::FileEdit>, Refusal> {
    let section = |name: &str, bytes: Vec<u8>| {
        Ok(vec![git::FileEdit {
            path: name.to_string(),
            content: Some(bytes),
        }])
    };
    match touches {
        Touches::Sources => return section("sources.json", json_bytes(&file.sources)),
        Touches::Destinations => return section("destinations.json", json_bytes(&file.destinations)),
        Touches::Routes => return section("routes.json", json_bytes(&file.routes)),
        Touches::GrokPatterns => {
            return section(config_file::GROK_PATTERNS_FILE, json_bytes(&file.grok_patterns));
        }
        Touches::Schemas => {
            let schemas = config_file::slugged_schemas(file).map_err(|e| Refusal::invalid(e.to_string()))?;
            return Ok(per_file_edits(
                config_file::SCHEMAS_DIR,
                &schemas,
                &old.file.schemas,
                |s| &s.id,
            ));
        }
        Touches::LookupTables => {
            let mut edits = section("lookup-tables.json", json_bytes(&file.lookup_tables))?;
            // Only a table names a lookup file, so one the old tables named and the new ones do not is named by
            // nothing. A commit that still names it keeps its own copy of the pointer, so a rollback is unharmed.
            let named: HashSet<_> = file.lookup_tables.iter().filter_map(|t| t.source.file()).collect();
            let unnamed: HashSet<_> = old.file.lookup_tables.iter().filter_map(|t| t.source.file()).collect();
            edits.extend(unnamed.difference(&named).map(|path| git::FileEdit {
                path: path.to_string(),
                content: None,
            }));
            return Ok(edits);
        }
        Touches::OnlyManifest => return section("system.json", config_file::manifest_bytes(file, old.files_at)),
        Touches::OnlyPipelines => {}
        Touches::Every => {
            let changed = |of: fn(&FileConfig) -> Vec<u8>| of(file) != of(&old.file);
            let sections = [
                (Touches::Sources, changed(|f| json_bytes(&f.sources))),
                (Touches::Destinations, changed(|f| json_bytes(&f.destinations))),
                (Touches::Routes, changed(|f| json_bytes(&f.routes))),
                (Touches::LookupTables, changed(|f| json_bytes(&f.lookup_tables))),
                (Touches::GrokPatterns, changed(|f| json_bytes(&f.grok_patterns))),
                (Touches::OnlyManifest, changed(|f| json_bytes(&f.on_exception))),
                (Touches::Schemas, true),
                (Touches::OnlyPipelines, true),
            ];
            let mut edits = Vec::new();
            for (touches, changed) in sections {
                if changed {
                    edits.extend(edits_for(file, old, touches)?);
                }
            }
            return Ok(edits);
        }
    }

    let pipelines = config_file::slugged_pipelines(file).map_err(|e| Refusal::invalid(e.to_string()))?;
    Ok(per_file_edits(
        config_file::PIPELINES_DIR,
        &pipelines,
        &old.file.pipelines,
        |p| &p.id,
    ))
}

/// The edits under `dir` that turn `old` into `new`: a file for each object that changed, a removal for each that is
/// gone. Compared as JSON values: the DTOs have no `PartialEq`, and the serialized form is what the file holds.
fn per_file_edits<T: serde::Serialize>(
    dir: &str,
    new: &[(String, &T)],
    old: &[T],
    id_of: impl Fn(&T) -> &str,
) -> Vec<git::FileEdit> {
    let before: HashMap<&str, serde_json::Value> = old
        .iter()
        .map(|p| (id_of(p), serde_json::to_value(p).expect("a config_file DTO serializes")))
        .collect();
    let mut edits = Vec::new();
    for (slug, p) in new {
        let unchanged = before
            .get(id_of(p))
            .is_some_and(|was| *was == serde_json::to_value(p).expect("a config_file DTO serializes"));
        if !unchanged {
            edits.push(git::FileEdit {
                path: format!("{dir}/{slug}.json"),
                content: Some(json_bytes(p)),
            });
        }
    }
    let new_slugs: HashSet<&str> = new.iter().map(|(slug, _)| slug.as_str()).collect();
    for p in old {
        let slug = config_file::slugify(id_of(p));
        if !new_slugs.contains(slug.as_str()) {
            edits.push(git::FileEdit {
                path: format!("{dir}/{slug}.json"),
                content: None,
            });
        }
    }
    edits
}

/// The problems a commit of `edits`, each named from the repository's root, adds to the bundles it reaches (design
/// doc, Config plane): to `shared/` alone and to every group, then every group against every other, for one consumer
/// group read from two starts (`config_file::check_shared_group_starts`). A save lands whatever this says, and
/// answers it, so the author sees what the save broke without being stopped by a fix that needs two saves.
///
/// The edits are judged as an unnamed commit, so a lookup file this commit adds is read where its table names it.
/// A bundle the commit does not change holds what it held, and is judged once ([`Judge`]).
pub(super) fn added_errors(
    writing: &Writing,
    edits: &[git::FileEdit],
) -> Result<Vec<config_file::ValidationError>, Refusal> {
    let after = git::stage_edits(&writing.repo, &writing.parent, edits)?;
    let (before, after) = (
        Judge::open(&writing.repo, &writing.parent),
        Judge::open(&writing.repo, &after),
    );

    let shared = |judge: &Judge| judge.shared().judged.all();
    let mut added = new_in(shared(&after), shared(&before));
    let in_shared = added.len();
    // A group this commit creates or removes is judged on both sides, absent on one. A group list that cannot be read
    // leaves nothing to judge.
    let mut groups = crate::leader::tree::groups_at(&writing.repo, &writing.parent).unwrap_or_default();
    for group in crate::leader::tree::groups_at(&writing.repo, after.commit).unwrap_or_default() {
        if !groups.contains(&group) {
            groups.push(group);
        }
    }
    let (mut befores, mut afters) = (Vec::new(), Vec::new());
    for group in groups {
        let (Some(was), Some(is)) = (before.group(&group), after.group(&group)) else {
            continue;
        };
        // Named, because on a `shared/` write the group that breaks is not the one being edited. What `shared/`
        // alone already answered is answered once.
        let fresh: Vec<_> = new_in(is.all(), was.all())
            .into_iter()
            .filter(|e| !added[..in_shared].iter().any(|a| a.message == e.message))
            .collect();
        added.extend(fresh.into_iter().map(|mut e| {
            e.message = format!("worker group {group:?}: {}", e.message);
            e
        }));
        befores.extend(was.topology.clone().map(|t| (group.clone(), t)));
        afters.extend(is.topology.clone().map(|t| (group, t)));
    }
    let starts = |groups: &[(String, TopologyConfig)]| {
        config_file::check_shared_group_starts(groups)
            .into_iter()
            .map(|(_, e)| e)
            .collect()
    };
    added.extend(new_in(starts(&afters), starts(&befores)));
    Ok(added)
}

/// What a bundle's files say is wrong with it, judged over a lenient read, as a page reads: a strict load stops at the
/// first file it cannot parse, so mending that file would bring the next file's problem into view as if a save had
/// made it.
struct Judged {
    /// The bundle's own files that did not parse, each named from the repository's root.
    unreadable: Vec<config_file::ValidationError>,
    /// The rest. A group's are the bundle it runs: `shared/` merged with its own subtree, so `shared/`'s unreadable
    /// files are among them.
    errors: Vec<config_file::ValidationError>,
    /// What a group resolves to when nothing stops it. `None` for `shared/`.
    topology: Option<TopologyConfig>,
    /// The lookup store's files the bundle's tables name, and whether each was there when it was judged. The store
    /// is this host's, outside git: a file arrives with an upload and leaves with retention, and the judgment holds
    /// only while each is as it was.
    stored: Vec<(PathBuf, bool)>,
}

impl Judged {
    fn all(&self) -> Vec<config_file::ValidationError> {
        [&self.unreadable[..], &self.errors[..]].concat()
    }

    fn holds(&self) -> bool {
        self.stored.iter().all(|(file, was)| file.exists() == *was)
    }
}

/// `shared/` judged on its own, and what every group merged over it starts from.
struct SharedJudged {
    raw: RawBundle,
    resolved: config_file::Resolved,
    judged: Judged,
}

/// The bundles judged last, by what they hold. A bundle's problems follow from its files, this build and the lookup
/// files the store holds, so a kept judgment is used only while those lookup files are as they were
/// (`Judged::stored`): a save judges only what it changed, and a page reads what the last save judged.
struct Judgments<K, V> {
    kept: HashMap<K, Arc<V>>,
    /// Oldest first, so the oldest is the first to go.
    order: std::collections::VecDeque<K>,
}

/// How many bundles of each kind [`Judgments`] keeps: those of a few commits, which is what saves and reads in a row
/// ask for.
const JUDGMENTS_KEPT: usize = 64;

/// A judgment is inserted whole, so one a panic interrupted is simply missing.
type Kept<K, V> = std::sync::LazyLock<crate::sync::Mutex<Judgments<K, V>>>;

static SHARED_JUDGED: Kept<git::ContentId, SharedJudged> = std::sync::LazyLock::new(Default::default);
/// By the group's id too, which its Kafka sources take as their consumer group when they name none.
static GROUPS_JUDGED: Kept<(String, git::ContentId), Judged> = std::sync::LazyLock::new(Default::default);

impl<K, V> Default for Judgments<K, V> {
    fn default() -> Self {
        Judgments {
            kept: HashMap::new(),
            order: Default::default(),
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash, V> Judgments<K, V> {
    /// The judgment `kept` holds for `holding` while it `holds`, or `judge`'s, which it then keeps. A bundle whose
    /// content git cannot name is judged and not kept. Two callers that miss at once both judge, and the second keeps
    /// the same answer.
    fn get_or(
        kept: &crate::sync::Mutex<Self>,
        holding: Option<K>,
        holds: impl Fn(&V) -> bool,
        judge: impl FnOnce() -> V,
    ) -> Arc<V> {
        let Some(holding) = holding else {
            return Arc::new(judge());
        };
        let found = kept.lock().kept.get(&holding).cloned();
        if let Some(judged) = found.filter(|j| holds(j)) {
            return judged;
        }
        let judged = Arc::new(judge());
        let mut judgments = kept.lock();
        if judgments.kept.insert(holding.clone(), judged.clone()).is_none() {
            judgments.order.push_back(holding);
        }
        while judgments.order.len() > JUDGMENTS_KEPT {
            let oldest = judgments.order.pop_front().expect("longer than the bound");
            judgments.kept.remove(&oldest);
        }
        judged
    }
}

/// One commit's bundles, each judged once for what it holds ([`Judgments`]).
struct Judge<'a> {
    repo: &'a Path,
    commit: &'a str,
}

impl<'a> Judge<'a> {
    fn open(repo: &'a Path, commit: &'a str) -> Judge<'a> {
        Judge { repo, commit }
    }

    /// What `group_id` runs at this commit, or `None` where git cannot say.
    fn content(&self, group_id: &str) -> Option<git::ContentId> {
        git::content_id(self.repo, self.commit, group_id).ok()
    }

    fn at(&self, prefix: &str) -> config_file::BundleAt {
        config_file::BundleAt::Commit {
            repo: self.repo.to_path_buf(),
            commit: self.commit.to_string(),
            prefix: prefix.to_string(),
        }
    }

    /// The bundle at `prefix`, and its files that did not parse, named from the repository's root.
    fn read(&self, prefix: &str) -> (RawBundle, Vec<config_file::ValidationError>) {
        let raw = config_file::read_raw_from(&mut TreeFiles::new(self.repo, self.commit, prefix.to_string()));
        let unreadable = (raw.unreadable.iter())
            .map(|(path, message)| format!("{prefix}/{path}: {message}").into())
            .collect();
        (raw, unreadable)
    }

    fn shared(&self) -> Arc<SharedJudged> {
        let shared = config_file::SHARED_DIR;
        let holding = self.content(shared).map(|c| c.shared_alone());
        Judgments::get_or(
            &SHARED_JUDGED,
            holding,
            |s| s.judged.holds(),
            || {
                let (raw, unreadable) = self.read(shared);
                let stored = self.stored(&raw, shared);
                let resolved = config_file::resolve(&raw.file);
                let declared_at = (raw.file.lookup_tables.iter())
                    .map(|t| (t.id.clone(), self.at(shared)))
                    .collect();
                let errors = config_file::validated_at(raw.file.clone(), &declared_at, &resolved)
                    .err()
                    .unwrap_or_default();
                SharedJudged {
                    raw,
                    resolved,
                    judged: Judged {
                        unreadable,
                        errors,
                        topology: None,
                        stored,
                    },
                }
            },
        )
    }

    /// The group `id` as it runs: `shared/` merged with its own subtree. `None` for an id no group can have.
    fn group(&self, id: &str) -> Option<Arc<Judged>> {
        let prefix = config_file::group_subtree(id).ok()?;
        let shared = self.shared();
        let holding = self.content(id).map(|c| (id.to_string(), c));
        Some(Judgments::get_or(&GROUPS_JUDGED, holding, Judged::holds, || {
            let (raw, unreadable) = self.read(&prefix);
            let mut stored = shared.judged.stored.clone();
            stored.extend(self.stored(&raw, &prefix));
            let declared_at = crate::leader::map::merged_declared_at(
                &shared.raw,
                &self.at(config_file::SHARED_DIR),
                &raw,
                &self.at(&prefix),
            );
            let merged = merged_file(&shared.raw.file, &raw.file, id);
            // A file `shared/` could not parse breaks this group too.
            let mut errors = shared.judged.unreadable.clone();
            let topology = match config_file::validated_at(merged, &declared_at, &shared.resolved) {
                Ok(topology) => Some(topology),
                Err(found) => {
                    errors.extend(found);
                    None
                }
            };
            Judged {
                unreadable,
                errors,
                topology,
                stored,
            }
        }))
    }

    /// The lookup store's files `raw`'s tables name, and whether each is there. Read before the bundle is judged, so
    /// a file that arrives while it is judged is found absent, and the judgment is made again.
    fn stored(&self, raw: &RawBundle, prefix: &str) -> Vec<(PathBuf, bool)> {
        (raw.file.lookup_tables.iter())
            .filter_map(|t| t.source.file())
            .filter_map(|path| self.at(prefix).lookup(path).ok()?.pointer().ok().flatten())
            .map(|pointer| {
                let file = crate::lookup::store::path_of(self.repo, &pointer.oid);
                let here = file.exists();
                (file, here)
            })
            .collect()
    }
}

impl Writing {
    /// The edits that turn `old` into `file`, as [`edits_for`] gives them. `Err` when one would replace a file that cannot
    /// be read: `old` lacks what that file contains, so writing it would lose it. `system.json` is the exception: saving
    /// it is how the GUI repairs an unknown key in it.
    fn edits(&self, file: &FileConfig, old: &RawBundle, touches: Touches) -> Result<Vec<git::FileEdit>, Refusal> {
        let edits = edits_for(file, old, touches)?;
        let replaced = |path: &str| path != "system.json" && edits.iter().any(|edit| edit.path == path);
        match old.unreadable.iter().find(|(path, _)| replaced(path)) {
            Some((path, why)) => Err(Refusal::invalid(format!(
                "Repair or delete {}/{path} first; saving would overwrite the unreadable file: {why}.",
                self.prefix
            ))),
            None => Ok(edits),
        }
    }

    /// One save: read the branch's commit, apply `mutate`, validate, and swap the branch onto the result with the
    /// files staged. The swap is a compare-and-swap on the commit that was read, so a writer who lost a race is
    /// refused rather than overwriting the winner, and no lock is held. It reads and writes git's files, which is why every
    /// caller runs it through `blocking`.
    pub(crate) fn save(
        &self,
        touches: Touches,
        message: &str,
        author: &Actor,
        mutate: impl FnOnce(&mut FileConfig),
    ) -> Result<Envelope<Save>, Refusal> {
        let old = self.read();

        let mut file = old.file.clone();
        mutate(&mut file);

        let mut edits = self.edits(&file, &old, touches)?;
        edits.extend(self.staged.iter().cloned());
        let added = added_errors(self, &self.in_repo(edits.clone()))?;
        Save::answer(self.commit(edits, message, author), &added)
    }

    /// Refused when the branch moved between the two reads, of this area and of the area `to`.
    pub(crate) fn can_move_to(&self, to: &Writing) -> Result<(), NotWritten> {
        if to.parent != self.parent {
            return Err(moved_since_you_loaded_it(&self.parent, Some(&to.parent)));
        }
        Ok(())
    }

    /// `shared`, or the group this writes.
    pub(crate) fn area(&self) -> &str {
        group_of(&self.prefix).unwrap_or(config_file::SHARED_DIR)
    }

    /// The edits that move `going` out of this area into `to`, each named from the repository's root, and the problems
    /// they add, as a save answers them. Each object replaces whatever `to` holds under its id, and a lookup table's
    /// file goes with it. `to` must pass [`Writing::can_move_to`].
    pub(crate) fn move_edits(
        &mut self,
        to: &mut Writing,
        written: config_file::Objects,
    ) -> Result<(Vec<git::FileEdit>, Vec<config_file::ValidationError>), Refusal> {
        use config_file::Part;
        let going = written.ids();
        let (old_from, old_to) = (self.read(), to.read());
        let mut from = old_from.file.clone();
        config_file::retain_file(&mut from, &|part, id| !going.contains(&(part, id.to_string())));
        let mut into = old_to.file.clone();
        crate::leader::api::import::upsert(&mut into, written.file.clone());

        // Each table's file, copied to the same path under `to`, where its table names it.
        let mut files = self.files();
        let mut lookups = Vec::new();
        for path in written.file.lookup_tables.iter().filter_map(|t| t.source.file()) {
            match files.read(path) {
                Ok(Some(content)) => lookups.push(git::FileEdit {
                    path: path.to_string(),
                    content: Some(content),
                }),
                Ok(None) => {}
                Err(e) => return Err(Refusal::internal(e.to_string())),
            }
        }

        let mut from_edits = self.edits(&from, &old_from, Touches::Every)?;
        let mut to_edits = to.edits(&into, &old_to, Touches::Every)?;
        to_edits.extend(lookups);

        let path = |p: Result<String, config_file::BundleError>| p.map_err(|e| Refusal::invalid(e.to_string()));
        for (part, id) in &going {
            let gone = match part {
                Part::Sample => config_file::sample_path(id),
                Part::Test => config_file::test_path(id),
                _ => continue,
            };
            from_edits.push(git::FileEdit {
                path: path(gone)?,
                content: None,
            });
        }
        for sample in &written.samples {
            to_edits.push(git::FileEdit {
                path: path(config_file::sample_path(&sample.id))?,
                content: Some(config_file::sample_bytes(sample)),
            });
        }
        for test in &written.tests {
            to_edits.push(git::FileEdit {
                path: path(config_file::test_path(&test.id))?,
                content: Some(config_file::test_bytes(test)),
            });
        }

        let mut edits = self.in_repo(from_edits);
        edits.extend(to.in_repo(to_edits));
        let added = added_errors(self, &edits)?;
        Ok((edits, added))
    }

    /// Commits `edits` from [`Writing::move_edits`] in one commit, answering the problems they add.
    pub(crate) fn commit_move(
        &self,
        (edits, added): (Vec<git::FileEdit>, Vec<config_file::ValidationError>),
        message: &str,
        author: &Actor,
    ) -> Result<Envelope<Save>, Refusal> {
        Save::answer(self.commit_in_repo(edits, message, author), &added)
    }
}

/// What a writer is told when the branch is not where they read it. Their change is the one thing here that is *not*
/// in git, so the message must not send them to reload before they have carried it over.
fn moved_since_you_loaded_it(base: &str, now: Option<&str>) -> NotWritten {
    let where_now = match now {
        Some(now) => format!("it is now at {}", git::short(now)),
        None => "it is gone".to_string(),
    };
    NotWritten {
        refusal: Refusal::conflict(format!(
            "this branch moved since you loaded it: you have {}, {where_now}. This save was not written, so your \
             change is in this editor and nowhere else -- carry it over before reloading past it. Whoever moved \
             the branch has theirs in a commit.",
            git::short(base)
        )),
        conflict: Some(Conflict {
            base: base.to_string(),
            now: now.map(str::to_string),
        }),
    }
}

/// Returns the problems in `now` that `before` did not have, compared by message: what a write added.
fn new_in(
    now: Vec<config_file::ValidationError>,
    before: Vec<config_file::ValidationError>,
) -> Vec<config_file::ValidationError> {
    let before: HashSet<String> = before.into_iter().map(|e| e.message).collect();
    now.into_iter().filter(|e| !before.contains(&e.message)).collect()
}

// -- GET /api/areas/{area} -------------------------------------------------

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Config {
    config: FileConfig,
    /// The commit this was read at. An editor sends it back on the save, and a save is refused if the branch has
    /// moved past it.
    commit: String,
}

fn unreadable_errors(raw: &RawBundle) -> Vec<ApiError> {
    raw.unreadable
        .iter()
        .map(|(path, message)| ApiError::new(format!("{path}: {message}")))
        .collect()
}

pub(super) fn open_for_read(branch: &str, scope: &str) -> Result<Reading, Refusal> {
    Reading::open(branch, scope)
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct ConfigQuery {
    #[serde(flatten)]
    pub(super) branch: BranchQuery,
    /// A commit to read at instead of the branch's tip (`Reading::open_commit_in`).
    pub(super) at: Option<String>,
}

impl ConfigQuery {
    /// `area` at `at`, or at the branch's tip where none is named.
    pub(crate) fn open_in(&self, data_dir: &Path, area: &str) -> Result<Reading, Refusal> {
        let branch = self.branch.name();
        match &self.at {
            Some(at) => Reading::open_commit_in(data_dir, branch, area, at),
            None => Reading::open_in(data_dir, branch, area),
        }
    }
}

async fn get_config(AxPath(area): AxPath<String>, Query(q): Query<ConfigQuery>) -> Result<Envelope<Config>, Refusal> {
    blocking(move || config_in(&leader_data_dir(), &area, &q)).await
}

fn config_in(data_dir: &Path, area: &str, q: &ConfigQuery) -> Result<Envelope<Config>, Refusal> {
    let reading = q.open_in(data_dir, area)?;
    let raw = reading.raw();
    let mut errors = unreadable_errors(&raw);
    errors.extend(errors_of_read(&reading).iter().map(ApiError::from_validation));
    let status = read_status(&raw.unreadable);
    Ok(Envelope::with(
        Config {
            config: raw.file,
            commit: reading.commit,
        },
        status,
        errors,
    ))
}

/// What a read answers at: a file it could not read is the leader's to fix, and the read still answers what it
/// read beside it. Validation errors alone are warnings, since a branch may be broken while it is worked on.
pub(crate) fn read_status<T>(unreadable: &[T]) -> StatusCode {
    match unreadable.is_empty() {
        true => StatusCode::OK,
        false => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

// -- sources / destinations / routes ---------------------------------------

async fn refuse_unlisted_source_certificates(
    state: &crate::leader::AppState,
    sources: &[SourceDto],
) -> Result<(), Refusal> {
    let named = (sources.iter())
        .flat_map(|s| {
            s.certificates()
                .into_iter()
                .map(|(_, name)| (format!("source {:?}", s.id), name))
        })
        .collect();
    refuse_unlisted_certificates(state, named).await
}

/// Any of an area's sources, its routes and, in a group, its `exceptions` setting. A part left out stays as it is; a
/// `null` `exceptions` gives the built-in answers. An unknown key is refused: a misspelt part would otherwise be left out.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourcesAndRoutes {
    sources: Option<Vec<SourceDto>>,
    routes: Option<Vec<RouteDto>>,
    #[serde(default, deserialize_with = "sent")]
    exceptions: Option<Option<config_file::OnExceptionDto>>,
}

/// Tells a field sent as `null` (`Some(None)`) from one left out (`None`, by `serde(default)`).
fn sent<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(d: D) -> Result<Option<Option<T>>, D::Error> {
    serde::Deserialize::deserialize(d).map(Some)
}

impl SourcesAndRoutes {
    /// Returns the commit message, which names the parts given. `Err` when none is given, or `exceptions` is given for
    /// `shared/`, which every group draws on while each answers for its own rows.
    fn message_in(&self, area: &str) -> Result<String, Refusal> {
        let parts = [
            ("sources", self.sources.is_some()),
            ("routes", self.routes.is_some()),
            ("exceptions", self.exceptions.is_some()),
        ];
        let given: Vec<&str> = parts
            .iter()
            .filter(|(_, given)| *given)
            .map(|(name, _)| *name)
            .collect();
        if given.is_empty() {
            return Err(Refusal::invalid("give at least one of sources, routes or exceptions"));
        }
        if self.exceptions.is_some() && area == config_file::SHARED_DIR {
            return Err(Refusal::invalid(
                "shared/ has no exceptions setting: each worker group answers for its own rows. Leave `exceptions` out.",
            ));
        }
        Ok(format!("edit {}", given.join(" and ")))
    }

    fn apply(self, file: &mut FileConfig) {
        if let Some(sources) = self.sources {
            file.sources = sources;
        }
        if let Some(routes) = self.routes {
            file.routes = routes;
        }
        if let Some(exceptions) = self.exceptions {
            file.on_exception = exceptions;
        }
    }
}

/// One commit for every part given, so no commit has a route that names a source it lacks, and a refusal saves none of
/// them.
async fn put_sources_and_routes(
    State(state): State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(body): Json<SourcesAndRoutes>,
) -> Result<Envelope<Save>, Refusal> {
    let message = body.message_in(&at.area)?;
    if let Some(sources) = &body.sources {
        refuse_unlisted_source_certificates(&state, sources).await?;
    }
    at.save(actor, Touches::Every, message, |file| body.apply(file)).await
}

async fn put_destinations(
    State(state): State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(destinations): Json<Vec<DestinationDto>>,
) -> Result<Envelope<Save>, Refusal> {
    let named = (destinations.iter())
        .flat_map(|d| {
            d.certificates()
                .into_iter()
                .map(|(_, name)| (format!("destination {:?}", d.id), name))
        })
        .collect();
    refuse_unlisted_certificates(&state, named).await?;
    at.save(actor, Touches::Destinations, "edit destinations".into(), |file| {
        file.destinations = destinations
    })
    .await
}

/// The refusal of a save whose connectors name a certificate the leader's list does not hold, each a `(what, name)`
/// pair. The connector would not open anyway; refusing here says so to the person who typed the name.
async fn refuse_unlisted_certificates(
    state: &crate::leader::AppState,
    named: Vec<(String, String)>,
) -> Result<(), Refusal> {
    if named.is_empty() {
        return Ok(());
    }
    let store = state.store.clone();
    let listed = blocking(move || {
        let records = store.list_secrets()?;
        Ok::<_, Refusal>(
            records
                .into_iter()
                .filter(|r| r.certificate)
                .map(|r| r.name)
                .collect::<Vec<_>>(),
        )
    })
    .await?;
    let unlisted: Vec<ApiError> = (named.into_iter())
        .filter(|(_, name)| !listed.contains(name))
        .map(|(what, name)| {
            ApiError::new(format!(
                "{what} names the certificate {name:?}, which is not in Admin → Certificates. Choose one from the list"
            ))
        })
        .collect();
    match unlisted.is_empty() {
        true => Ok(()),
        false => Err(Refusal::all(StatusCode::UNPROCESSABLE_ENTITY, unlisted)),
    }
}

/// What a PEM says about itself, so the editor can show a subject and an expiry beside the field it was pasted
/// into. The leader reads it because `leader::tls` already does; a second implementation in the browser would
/// drift from the one that decides whether a certificate is usable.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct DescribeRequest {
    pub pem: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct DescribeResponse {
    pub certificates: Vec<crate::leader::tls::Described>,
}

/// Refused with why the PEM could not be read, in the words the save would use.
async fn describe_certificates(Json(req): Json<DescribeRequest>) -> Result<Envelope<DescribeResponse>, Refusal> {
    crate::leader::tls::describe_each(req.pem.as_bytes(), "this")
        .map(|certificates| DescribeResponse { certificates })
        .map_err(Refusal::invalid)
        .map(Envelope::ok)
}

async fn put_grok_patterns(
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(patterns): Json<Vec<config_file::GrokPatternDto>>,
) -> Result<Envelope<Save>, Refusal> {
    at.save(actor, Touches::GrokPatterns, "edit grokPatterns".into(), |file| {
        file.grok_patterns = patterns
    })
    .await
}

async fn put_schemas(
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(schemas): Json<Vec<config_file::SchemaDto>>,
) -> Result<Envelope<Save>, Refusal> {
    at.save(actor, Touches::Schemas, "edit schemas".into(), |file| {
        file.schemas = schemas
    })
    .await
}

// -- pipelines --------------------------------------------------------------

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Pipelines {
    pipelines: Vec<PipelineDto>,
    commit: String,
}

async fn list_pipelines(
    AxPath(area): AxPath<String>,
    Query(branch): Query<BranchQuery>,
) -> Result<Envelope<Pipelines>, Refusal> {
    let q = ConfigQuery { branch, at: None };
    blocking(move || pipelines_in(&leader_data_dir(), &area, &q)).await
}

/// The area's pipelines, read as [`config_in`] reads the whole area, with the same problems beside them, at the same
/// status.
fn pipelines_in(data_dir: &Path, area: &str, q: &ConfigQuery) -> Result<Envelope<Pipelines>, Refusal> {
    let read = config_in(data_dir, area, q)?;
    let body = Pipelines {
        pipelines: read.body.config.pipelines,
        commit: read.body.commit,
    };
    Ok(Envelope::with(body, read.status, read.errors))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Pipeline {
    pipeline: Option<PipelineDto>,
    commit: String,
}

async fn get_pipeline(
    AxPath((area, id)): AxPath<(String, String)>,
    Query(q): Query<ConfigQuery>,
) -> Result<Envelope<Pipeline>, Refusal> {
    blocking(move || pipeline_in(&leader_data_dir(), &area, &id, &q)).await
}

/// Pipeline `id` as `q` reads the area. Missing, it answers not found with the commit read, which a read that failed
/// does not: a caller comparing two commits tells "not there yet" from "could not look".
fn pipeline_in(data_dir: &Path, area: &str, id: &str, q: &ConfigQuery) -> Result<Envelope<Pipeline>, Refusal> {
    let reading = q.open_in(data_dir, area)?;
    let raw = reading.raw();
    match raw.file.pipelines.iter().find(|p| p.id == id).cloned() {
        Some(pipeline) => Ok(Envelope::ok(Pipeline {
            pipeline: Some(pipeline),
            commit: reading.commit,
        })),
        None => {
            let mut errors = vec![ApiError::new(format!("no pipeline {id:?}"))];
            errors.extend(unreadable_errors(&raw));
            let body = Pipeline {
                pipeline: None,
                commit: reading.commit,
            };
            Ok(Envelope::with(body, StatusCode::NOT_FOUND, errors))
        }
    }
}

/// Create-or-replace by the stable `{id}`. Display names may repeat or change; the path owns the identity.
async fn put_pipeline(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
    Json(pipeline): Json<PipelineDto>,
) -> Result<Envelope<Save>, Refusal> {
    // The History page shows this; a person knows a pipeline by its name, not its id.
    let message = format!("edit pipeline {}", pipeline.name);
    at.save(actor, Touches::OnlyPipelines, message, move |file| {
        replace_pipeline(file, &id, pipeline)
    })
    .await
}

/// Normalize a client's body to the resource it addressed, preserving identity on rename.
fn replace_pipeline(file: &mut FileConfig, id: &str, mut pipeline: PipelineDto) {
    pipeline.id = id.to_string();
    match file.pipelines.iter().position(|p| p.id == id) {
        Some(i) => file.pipelines[i] = pipeline,
        None => file.pipelines.push(pipeline),
    }
}

async fn delete_pipeline(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
) -> Result<Envelope<Save>, Refusal> {
    blocking(move || {
        // The history names what was deleted, and a pipeline's id is not shown to its author.
        let name = open_for_read(&at.branch, &at.area)
            .ok()
            .and_then(|r| {
                r.raw()
                    .file
                    .pipelines
                    .iter()
                    .find(|p| p.id == id)
                    .map(|p| p.name.clone())
            })
            .unwrap_or_else(|| id.clone());
        let message = format!("delete pipeline {name}");
        at.open().map_or_else(Save::refused, |writing| {
            writing.save(Touches::OnlyPipelines, &message, &actor, |file| {
                file.pipelines.retain(|p| p.id != id);
            })
        })
    })
    .await
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config_file::{MetricsSourceDto, Part};
    use std::path::PathBuf;

    /// The shape the GUI places a save's error by (`api/client.ts`, `ApiError`).
    #[test]
    fn a_validation_error_reaches_the_editor_with_its_item_and_field() {
        let error = config_file::ValidationError {
            item: Some(config_file::ItemRef {
                section: "destinations",
                id: "archive".into(),
            }),
            field: Some("bucket"),
            ..config_file::ValidationError::from("destination \"archive\" names no bucket".to_string())
        };
        assert_eq!(
            serde_json::to_value(ApiError::from_validation(&error)).unwrap(),
            serde_json::json!({
                "pipeline": null, "function": null, "step": null, "assignmentIndex": null,
                "item": { "section": "destinations", "id": "archive" },
                "field": "bucket", "rule": null, "span": null,
                "message": "destination \"archive\" names no bucket",
            })
        );
    }

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "smeltr-config-api-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Returns what a save of `edits` to `writing`'s area would add, compared by message; `Err` when it adds anything.
    fn added(writing: &Writing, edits: &[git::FileEdit]) -> Result<(), Vec<String>> {
        let found: Vec<String> = (added_errors(writing, &writing.in_repo(edits.to_vec()))
            .unwrap()
            .into_iter())
        .map(|e| e.message)
        .collect();
        if found.is_empty() { Ok(()) } else { Err(found) }
    }

    /// A branch is allowed to be broken, and has to be: bringing `main` in can leave a reference dangling, and the
    /// edit that repairs it names what only `main` held. A save answers what it introduces, never what it inherited.
    #[test]
    fn a_save_answers_only_the_errors_it_introduces() {
        let inherited: Vec<config_file::ValidationError> =
            vec![r#"route "r1" references unknown pipeline "orders""#.to_string().into()];

        assert!(
            new_in(inherited.clone(), inherited.clone()).is_empty(),
            "an unrelated fix adds nothing"
        );
        assert!(
            new_in(vec![], inherited.clone()).is_empty(),
            "and nor does the one that repairs it"
        );

        let mut worse = inherited.clone();
        worse.push(r#"route "r2" references unknown pipeline "gone""#.to_string().into());
        let said: Vec<String> = new_in(worse, inherited).into_iter().map(|e| e.message).collect();
        assert_eq!(
            said,
            vec![r#"route "r2" references unknown pipeline "gone""#],
            "only the new one"
        );
    }

    /// A `shared/` write that breaks `shared/` alone is answered once, not again for each group it merges into.
    #[test]
    fn what_breaks_shared_alone_is_answered_once() {
        let data = a_repo("shared-once");
        Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "system.json".to_string(),
                    content: Some(br#"{"version":1}"#.to_vec()),
                }],
                "a group",
                &Actor::system(),
            )
            .unwrap();
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let said = added(
            &writing,
            &[git::FileEdit {
                path: "routes.json".to_string(),
                content: Some(br#"[{"id":"r1","source":"m","pipeline":"gone"}]"#.to_vec()),
            }],
        )
        .expect_err("the route names what is not there");
        assert!(said.iter().all(|m| !m.starts_with("worker group")), "{said:?}");
    }

    /// A bundle is judged once for what it holds: a save to one group judges that group again, and the group it does
    /// not reach is the judgment already made, whatever commit it is read at.
    #[test]
    fn a_group_a_save_does_not_reach_is_judged_once() {
        let data = a_repo("judged-once");
        for group in ["west", "east"] {
            let writing = Writing::open_in(
                &data,
                "work",
                git::branch_tip(&git::repo_path(&data), "work").as_deref(),
                group,
            );
            (writing.unwrap())
                .commit(
                    vec![git::FileEdit {
                        path: "system.json".to_string(),
                        content: Some(br#"{"version":1}"#.to_vec()),
                    }],
                    "a group",
                    &Actor::system(),
                )
                .unwrap();
        }
        let repo = git::repo_path(&data);
        let before = git::branch_tip(&repo, "work").unwrap();
        let writing = Writing::open_in(&data, "work", None, "west").unwrap();
        let edits = writing.in_repo(vec![git::FileEdit {
            path: "routes.json".to_string(),
            content: Some(br#"[{"id":"r1","source":"m","pipeline":"gone"}]"#.to_vec()),
        }]);
        let after = git::stage_edits(&repo, &before, &edits).unwrap();
        let (was, is) = (Judge::open(&repo, &before), Judge::open(&repo, &after));

        let same = |group: &str| Arc::ptr_eq(&was.group(group).unwrap(), &is.group(group).unwrap());
        assert!(same("east"), "the group the save does not reach is judged once");
        assert!(!same("west"), "the group the save writes is judged again");
        assert!(Arc::ptr_eq(&was.shared(), &is.shared()), "shared/ is judged once");
    }

    /// A pipeline's file is named by slugifying its id, so two ids that slugify the same name one file. Writing
    /// both kept whichever went last and lost the other -- with `ok: true` and a real commit, so nothing anywhere
    /// said a pipeline had gone.
    #[test]
    fn two_pipeline_names_that_slugify_the_same_are_refused() {
        let pipeline = |id: &str| crate::config_file::PipelineDto {
            folder: None,
            id: id.to_string(),
            name: id.to_string(),
            steps: vec![],
            produces: vec![],
        };
        let file = FileConfig {
            version: config_file::CURRENT_VERSION,
            on_exception: None,
            name: None,
            sources: vec![],
            destinations: vec![],
            pipelines: vec![pipeline("Orders"), pipeline("orders")],
            routes: vec![],
            lookup_tables: vec![],
            grok_patterns: vec![],
            schemas: vec![],
        };
        let old = RawBundle::current(file.clone());

        let err = edits_for(&file, &old, Touches::OnlyPipelines).expect_err("one file, two pipelines");
        assert!(
            err.message().contains("Orders") && err.message().contains("orders"),
            "it names both: {err}"
        );
        assert!(
            err.message().contains("pipelines/orders.json"),
            "and the file they collide on: {err}"
        );
    }

    /// A repository with `main`, and `work` started off it.
    pub(crate) fn a_repo(label: &str) -> PathBuf {
        let data = temp_dir(label);
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).expect("a repository");
        git::ensure_main_commit(&repo).expect("a commit to branch from");
        data
    }

    /// A branch holding one of each kind of file that does not load -- a manifest `shared/` cannot parse, a group
    /// manifest of a version this build does not read, a pipeline that is not JSON -- beside a file that parses.
    pub(crate) fn a_repo_with_files_that_do_not_load(label: &str) -> PathBuf {
        let data = a_repo(label);
        let put = |scope: &str, path: &str, body: &[u8]| {
            Writing::open_in(&data, "work", None, scope)
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: path.to_string(),
                        content: Some(body.to_vec()),
                    }],
                    "seed",
                    &Actor::system(),
                )
                .expect("seeded");
        };
        put("shared", "system.json", b"{ not json");
        put("west", "system.json", br#"{"version":99}"#);
        put("west", "pipelines/x.json", b"{ broken");
        put("west", "sources.json", b"[]");
        data
    }

    /// The pipeline list answers what a read of the whole area answers: its pipelines, its commit, and every problem
    /// beside them at the same status.
    #[test]
    fn a_pipeline_list_answers_as_the_area_s_read_does() {
        let data = a_repo_with_files_that_do_not_load("pipelines-listed");
        let work = read_of("work", None);
        let area = config_in(&data, "west", &work).unwrap();
        let listed = pipelines_in(&data, "west", &work).unwrap();
        assert_eq!(listed.status, area.status);
        assert!(!listed.errors.is_empty());
        assert_eq!(listed.errors, area.errors);
        assert_eq!(listed.body.commit, area.body.commit);
        assert_eq!(as_json(&listed.body.pipelines), as_json(&area.body.config.pipelines));

        assert!(pipelines_in(&data, ".hidden", &work).is_err());
        std::fs::remove_dir_all(&data).ok();
    }

    /// Each problem names the file it is in, so a group's `system.json` and `shared/`'s do not read as one.
    #[test]
    fn a_group_s_read_names_shared_s_files_with_their_subtree() {
        let data = a_repo_with_files_that_do_not_load("unreadable-named");
        let reading = Reading::open_in(&data, "work", "west").unwrap();
        let raw = reading.raw();
        let said: Vec<String> = unreadable_errors(&raw)
            .into_iter()
            .map(|e| e.message)
            .chain(errors_of_read(&reading).into_iter().map(|e| e.message))
            .collect();
        assert!(
            said.iter().any(|m| m.starts_with("shared/system.json: invalid JSON")),
            "{said:?}"
        );
        assert!(
            said.iter()
                .any(|m| m.starts_with("system.json: unsupported config version 99")),
            "{said:?}"
        );
        assert!(!said.iter().any(|m| m.starts_with("unsupported")), "{said:?}");
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn pipeline_saves_keep_unique_ids_when_names_repeat_or_change() {
        let data = a_repo("pipeline-stable-ids");
        let pipeline = |name: &str, steps| PipelineDto {
            folder: None,
            // A stale or conflicting body ID cannot replace the resource named by the path.
            id: "New Pipeline".into(),
            name: name.into(),
            steps,
            produces: vec![],
        };
        let save = |id: &str, pipeline| {
            let response = Writing::open_in(&data, "work", None, "west")
                .unwrap()
                .save(Touches::OnlyPipelines, "save pipeline", &Actor::system(), |file| {
                    replace_pipeline(file, id, pipeline)
                })
                .unwrap();
            assert!(response.succeeded(), "{response:?}");
        };
        let steps = vec![config_file::StepDto::Comment {
            id: "keep-me".into(),
            text: "Original pipeline".into(),
        }];
        save("pipeline-a", pipeline("New Pipeline", steps.clone()));
        save("pipeline-b", pipeline("New Pipeline", vec![]));
        let raw = Reading::open_in(&data, "work", "west").unwrap().raw();
        assert_eq!(raw.file.pipelines.len(), 2);
        let first = raw.file.pipelines.iter().find(|p| p.id == "pipeline-a").unwrap();
        assert_eq!(first.name, "New Pipeline");
        assert_eq!(
            serde_json::to_value(&first.steps).unwrap(),
            serde_json::to_value(&steps).unwrap()
        );
        assert!(
            raw.file
                .pipelines
                .iter()
                .find(|p| p.id == "pipeline-b")
                .unwrap()
                .steps
                .is_empty()
        );

        // A route continues addressing the first pipeline after its display name changes.
        let route = config_file::RouteDto {
            id: "route-a".into(),
            source: "source-a".into(),
            condition: None,
            pipeline: "pipeline-a".into(),
            deliver: vec![],
            on_exception: None,
        };
        let response = Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .save(Touches::Routes, "add reference", &Actor::system(), |file| {
                file.sources.push(SourceDto {
                    folder: None,
                    id: "source-a".into(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                });
                file.routes.push(route);
            })
            .unwrap();
        assert!(response.succeeded(), "{response:?}");
        save("pipeline-a", pipeline("Renamed", steps));
        let raw = Reading::open_in(&data, "work", "west").unwrap().raw();
        assert_eq!(raw.file.pipelines.len(), 2);
        assert_eq!(raw.file.routes[0].pipeline, "pipeline-a");
        assert_eq!(
            raw.file.pipelines.iter().find(|p| p.id == "pipeline-a").unwrap().name,
            "Renamed"
        );
        assert_eq!(
            raw.file.pipelines.iter().find(|p| p.id == "pipeline-b").unwrap().name,
            "New Pipeline"
        );
        assert!(
            !raw.file
                .pipelines
                .iter()
                .any(|p| p.id == "New Pipeline" || p.id == "Renamed")
        );
        std::fs::remove_dir_all(data).ok();
    }

    /// A save of one section must keep every manifest field it did not touch.
    #[test]
    fn a_sources_save_keeps_the_rest_of_the_manifest() {
        let data = a_repo("partial-save");
        let exceptions = r#"{"kinds":{"Unmatched":{"deliver":["leftovers"]}}}"#;
        let manifest = format!(r#"{{"version":1,"exceptions":{exceptions}}}"#).into_bytes();
        Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "system.json".to_string(),
                    content: Some(manifest),
                }],
                "the group",
                &Actor::system(),
            )
            .expect("seeded");

        let response = Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .save(Touches::Sources, "a sources save", &Actor::system(), |file| {
                file.sources = vec![SourceDto {
                    folder: None,
                    id: "source-1".to_string(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                }]
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");

        let saved = Reading::open_in(&data, "work", "west").unwrap().raw().file;
        assert_eq!(saved.sources.len(), 1, "the save landed");
        assert_eq!(saved.on_exception, Some(serde_json::from_str(exceptions).unwrap()));
        std::fs::remove_dir_all(&data).ok();
    }

    /// A source renamed on its routes in one save leaves no commit where a route names a source that is not there.
    #[test]
    fn a_source_renamed_with_its_routes_saves_without_errors() {
        let data = main_with_routes("rename-with-routes");
        let response = Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .save(Touches::Every, "a rename", &Actor::system(), |file| {
                file.sources = vec![a_source("s2")];
                for route in &mut file.routes {
                    route.source = "s2".to_string();
                }
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");
        assert!(
            response.errors.is_empty(),
            "no route names a missing source: {:?}",
            response.errors
        );
        let saved = Reading::open_in(&data, "work", "shared").unwrap().raw().file;
        assert!(saved.routes.iter().all(|r| r.source == "s2"));
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save of every section writes a group's answer to exceptions when it changed.
    #[test]
    fn a_save_of_every_section_writes_a_changed_manifest() {
        let data = a_repo("every-manifest");
        let exceptions: config_file::OnExceptionDto =
            serde_json::from_str(r#"{"kinds":{"Unmatched":"drop"}}"#).unwrap();
        let response = Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .save(Touches::Every, "exceptions", &Actor::system(), |file| {
                file.on_exception = Some(exceptions.clone())
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");
        let saved = Reading::open_in(&data, "work", "west").unwrap().raw().file;
        assert_eq!(saved.on_exception, Some(exceptions));
        std::fs::remove_dir_all(&data).ok();
    }

    /// `shared/` takes no `exceptions` setting; a group does.
    #[test]
    fn only_a_group_takes_an_answer_to_exceptions() {
        let body = |json: &str| serde_json::from_str::<SourcesAndRoutes>(json).unwrap();
        let exceptions = r#"{"exceptions":null}"#;
        assert!(body(exceptions).message_in(config_file::SHARED_DIR).is_err());
        assert_eq!(body(exceptions).message_in("west").unwrap(), "edit exceptions");
        assert_eq!(
            body(r#"{"sources":[]}"#).message_in(config_file::SHARED_DIR).unwrap(),
            "edit sources"
        );
    }

    /// A body that gives no part would make a commit that changes nothing, so it is refused.
    #[test]
    fn a_save_of_sources_and_routes_takes_at_least_one_part() {
        let body: SourcesAndRoutes = serde_json::from_str("{}").unwrap();
        assert!(body.message_in("west").is_err());
        assert!(
            serde_json::from_str::<SourcesAndRoutes>(r#"{"manifest":{}}"#).is_err(),
            "an unknown part is refused"
        );
    }

    /// A part left out stays as it is, and a `null` `exceptions` gives the built-in answers.
    #[test]
    fn a_part_left_out_of_a_save_stays_as_it_is() {
        let data = a_repo("parts-left-out");
        let save = |json: &str| {
            let body: SourcesAndRoutes = serde_json::from_str(json).unwrap();
            let response = Writing::open_in(&data, "work", None, "west")
                .unwrap()
                .save(Touches::Every, "a part", &Actor::system(), |file| body.apply(file))
                .unwrap();
            assert!(response.succeeded(), "saved: {response:?}");
            Reading::open_in(&data, "work", "west").unwrap().raw().file
        };
        save(r#"{"sources":[{"id":"s1","type":"metrics","bucketSeconds":10}]}"#);
        let saved = save(r#"{"exceptions":{"kinds":{"Unmatched":"drop"}}}"#);
        assert_eq!(saved.sources.len(), 1, "the sources stay");
        assert!(saved.on_exception.is_some());
        let saved = save(r#"{"routes":[]}"#);
        assert!(saved.on_exception.is_some(), "the exceptions stay");
        let saved = save(r#"{"exceptions":null}"#);
        assert_eq!((saved.sources.len(), saved.on_exception), (1, None));
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save of another section leaves an unreadable manifest as it was. Rewriting it would quietly drop the key the
    /// load refuses.
    #[test]
    fn a_sources_save_leaves_an_unreadable_manifest_alone() {
        let data = a_repo("unreadable-manifest");
        let manifest = br#"{"version":1,"name":"West","unmatchedDlq":"leftovers"}"#.to_vec();
        Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "system.json".to_string(),
                    content: Some(manifest.clone()),
                }],
                "the group",
                &Actor::system(),
            )
            .expect("seeded");

        let response = Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .save(Touches::Sources, "a sources save", &Actor::system(), |file| {
                file.sources = vec![SourceDto {
                    folder: None,
                    id: "source-1".to_string(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                }]
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");

        let reading = Reading::open_in(&data, "work", "west").unwrap();
        assert_eq!(reading.raw().file.sources.len(), 1, "the save landed");
        assert_eq!(
            config_file::FileSet::read(&mut reading.files(), "system.json").unwrap(),
            Some(manifest),
            "the manifest is as it was"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save of a list whose file cannot be read is refused, and the file stays as it was. What it has in it is not in
    /// the list that was read, so a save would lose it.
    #[test]
    fn a_save_over_a_file_that_does_not_read_is_refused() {
        let data = a_repo("save-over-unreadable");
        let broken = b"[{ broken".to_vec();
        for (touches, path) in [
            (Touches::Sources, "sources.json"),
            (Touches::Destinations, "destinations.json"),
            (Touches::Routes, "routes.json"),
            (Touches::LookupTables, "lookup-tables.json"),
            (Touches::GrokPatterns, config_file::GROK_PATTERNS_FILE),
            (Touches::OnlyPipelines, "pipelines/new.json"),
            (Touches::Schemas, "schemas/new.json"),
        ] {
            let write = |content| {
                let edit = git::FileEdit {
                    path: path.to_string(),
                    content,
                };
                let writing = Writing::open_in(&data, "work", None, "west").unwrap();
                writing.commit(vec![edit], "seed", &Actor::system()).expect("seeded");
            };
            write(Some(broken.clone()));
            let writing = Writing::open_in(&data, "work", None, "west").unwrap();
            let refused = writing
                .save(touches, "a save", &Actor::system(), |file| {
                    let new = serde_json::json!([{ "id": "new", "name": "new", "steps": [] }]);
                    file.pipelines = serde_json::from_value(new).unwrap();
                    file.schemas = serde_json::from_value(serde_json::json!([{ "id": "new" }])).unwrap();
                })
                .unwrap_err();
            assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY, "{path}: {refused:?}");
            let said = &refused.errors[0].message;
            assert!(
                said.starts_with(&format!(
                    "Repair or delete groups/west/{path} first; saving would overwrite the unreadable file: "
                )),
                "{said}"
            );
            let reading = Reading::open_in(&data, "work", "west").unwrap();
            let kept = config_file::FileSet::read(&mut reading.files(), path).unwrap();
            assert_eq!(kept.as_ref(), Some(&broken), "{path}");
            write(None);
        }
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save writes its own section and nothing else: another section keeps its bytes, however they are laid out,
    /// and a section the bundle never had stays absent. Two branches that edit different sections then merge cleanly.
    #[test]
    fn a_save_writes_only_its_own_section() {
        let data = a_repo("owned-save");
        let untouched = [
            ("system.json", "{ \"version\": 1, \"name\": \"West\" }\n"),
            ("destinations.json", "[ ]\n"),
            ("lookup-tables.json", "[]"),
            (
                "pipelines/orders.json",
                "{\"id\":\"orders\",\"name\":\"orders\",\"steps\":[]}\n",
            ),
        ];
        Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .commit(
                untouched
                    .iter()
                    .map(|(path, content)| git::FileEdit {
                        path: path.to_string(),
                        content: Some(content.as_bytes().to_vec()),
                    })
                    .collect(),
                "the group",
                &Actor::system(),
            )
            .expect("seeded");
        let save = |touches, mutate: &dyn Fn(&mut FileConfig)| {
            let response = Writing::open_in(&data, "work", None, "west")
                .unwrap()
                .save(touches, "a save", &Actor::system(), mutate)
                .unwrap();
            assert!(response.succeeded(), "saved: {response:?}");
        };
        save(Touches::Sources, &|file| {
            file.sources = vec![SourceDto {
                folder: None,
                id: "source-1".to_string(),
                kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
            }]
        });
        save(Touches::OnlyPipelines, &|file| {
            file.pipelines.push(config_file::PipelineDto {
                folder: None,
                id: "new".to_string(),
                name: "new".to_string(),
                steps: vec![],
                produces: vec![],
            })
        });

        let reading = Reading::open_in(&data, "work", "west").unwrap();
        let mut files = reading.files();
        for (path, content) in untouched {
            assert_eq!(
                config_file::FileSet::read(&mut files, path).unwrap(),
                Some(content.as_bytes().to_vec()),
                "{path} is as it was"
            );
        }
        assert_eq!(
            config_file::FileSet::read(&mut files, "routes.json").unwrap(),
            None,
            "routes.json stays absent"
        );
        let raw = reading.raw().file;
        assert_eq!((raw.sources.len(), raw.pipelines.len()), (1, 2), "both saves landed");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A pipeline save writes the pipelines that changed and removes the ones that are gone.
    #[test]
    fn a_pipeline_save_writes_what_changed_and_removes_what_went() {
        let pipeline = |id: &str| config_file::PipelineDto {
            folder: None,
            id: id.to_string(),
            name: id.to_string(),
            steps: vec![],
            produces: vec![],
        };
        let file = FileConfig {
            version: config_file::CURRENT_VERSION,
            on_exception: None,
            name: None,
            sources: vec![],
            destinations: vec![],
            pipelines: vec![pipeline("keep"), pipeline("edit"), pipeline("remove")],
            routes: vec![],
            lookup_tables: vec![],
            grok_patterns: vec![],
            schemas: vec![],
        };
        let old = RawBundle::current(file.clone());
        let mut changed = file;
        changed.pipelines.retain(|p| p.id != "remove");
        changed.pipelines[1].name = "edited".to_string();
        changed.pipelines.push(pipeline("add"));

        let mut edits: Vec<_> = edits_for(&changed, &old, Touches::OnlyPipelines)
            .unwrap()
            .into_iter()
            .map(|e| (e.path, e.content.is_some()))
            .collect();
        edits.sort();
        assert_eq!(
            edits,
            [
                ("pipelines/add.json".to_string(), true),
                ("pipelines/edit.json".to_string(), true),
                ("pipelines/remove.json".to_string(), false),
            ]
        );
    }

    /// An edit of the manifest is how the GUI repairs one with an unknown key: the save keeps every field the read
    /// recovered and drops the key.
    #[test]
    fn a_manifest_save_repairs_a_manifest_with_an_unknown_key() {
        let data = a_repo("repair-manifest");
        let manifest = br#"{"version":1,"name":"West","unmatchedDlq":"leftovers"}"#.to_vec();
        Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "system.json".to_string(),
                    content: Some(manifest),
                }],
                "the group",
                &Actor::system(),
            )
            .expect("seeded");

        let body: SourcesAndRoutes =
            serde_json::from_str(r#"{"exceptions":{"categories":{"math":"drop"}}}"#).expect("an exceptions body");
        let response = Writing::open_in(&data, "work", None, "west")
            .unwrap()
            .save(Touches::OnlyManifest, "edit manifest", &Actor::system(), |file| {
                body.apply(file)
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");

        let raw = Reading::open_in(&data, "work", "west").unwrap().raw();
        assert!(raw.unreadable.is_empty(), "the key is gone: {:?}", raw.unreadable);
        assert_eq!(raw.file.name.as_deref(), Some("West"));
        assert_eq!(
            raw.file.on_exception,
            Some(config_file::OnExceptionDto {
                categories: [("math".to_string(), config_file::AnswerDto::Drop)].into(),
                ..Default::default()
            }),
            "the edit landed"
        );
        let system = config_file::FileSet::read(
            &mut Reading::open_in(&data, "work", "west").unwrap().files(),
            "system.json",
        )
        .unwrap()
        .expect("a manifest");
        let system: serde_json::Value = serde_json::from_slice(&system).unwrap();
        assert_eq!(
            system["exceptions"],
            serde_json::json!({"categories": {"math": "drop"}})
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A read says what is wrong with the bundle that scope runs. For a group that is the merge, so a route of
    /// its own onto a shared source reads as fine. It is fine, and it runs.
    #[test]
    fn a_read_of_a_group_does_not_report_its_own_use_of_shared() {
        let data = a_repo("read-merged");
        let put = |scope: &str, path: &str, body: Vec<u8>| {
            Writing::open_in(&data, "work", None, scope)
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: path.to_string(),
                        content: Some(body),
                    }],
                    "seed",
                    &Actor::system(),
                )
                .expect("seeded");
        };

        put("west", "system.json", br#"{"version":1}"#.to_vec());
        put(
            "shared",
            "sources.json",
            serde_json::to_vec(&vec![SourceDto {
                folder: None,
                id: "fleet-audit".to_string(),
                kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
            }])
            .unwrap(),
        );
        put(
            "west",
            "pipelines/passthrough.json",
            serde_json::to_vec(&PipelineDto {
                folder: None,
                id: "passthrough".to_string(),
                name: "passthrough".to_string(),
                steps: vec![],
                produces: vec![],
            })
            .unwrap(),
        );
        put(
            "west",
            "routes.json",
            serde_json::to_vec(&vec![config_file::RouteDto {
                id: "route-1".to_string(),
                source: "fleet-audit".to_string(),
                condition: None,
                pipeline: "passthrough".to_string(),
                deliver: vec![],
                on_exception: None,
            }])
            .unwrap(),
        );

        let reading = Reading::open_in(&data, "work", "west").unwrap();
        let said: Vec<String> = errors_of_read(&reading).into_iter().map(|e| e.message).collect();
        assert!(said.is_empty(), "the merged bundle resolves the source: {said:?}");
    }

    /// A read is lenient so one broken file cannot blank every page. Judging a group by a strict merged load
    /// gave that up: the load stops at the first file it cannot parse, so every other problem in the bundle --
    /// and every page that could still have been drawn from what did parse -- went with it.
    #[test]
    fn one_unparseable_file_does_not_hide_a_group_s_other_problems() {
        let data = a_repo("lenient-merge");
        let put = |scope: &str, path: &str, body: Vec<u8>| {
            Writing::open_in(&data, "work", None, scope)
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: path.to_string(),
                        content: Some(body),
                    }],
                    "seed",
                    &Actor::system(),
                )
                .expect("seeded");
        };

        put("west", "system.json", br#"{"version":1}"#.to_vec());
        // One file the reader cannot parse at all.
        put("west", "destinations.json", b"{ this is not json".to_vec());
        // And, separately, a route naming a pipeline nothing declares.
        put(
            "west",
            "routes.json",
            serde_json::to_vec(&vec![config_file::RouteDto {
                id: "route-1".to_string(),
                source: "nowhere".to_string(),
                condition: None,
                pipeline: "also-nowhere".to_string(),
                deliver: vec![],
                on_exception: None,
            }])
            .unwrap(),
        );

        let reading = Reading::open_in(&data, "work", "west").unwrap();
        let raw = reading.raw();
        let said: Vec<String> = errors_of_read(&reading).into_iter().map(|e| e.message).collect();

        assert!(
            said.iter().any(|m| m.contains("nowhere")),
            "the route's dangling reference still has to be reported: {said:?}"
        );
        // The caller reports the unparseable file itself, from `raw.unreadable`.
        assert!(
            !raw.unreadable.is_empty(),
            "the lenient read names the file it could not parse"
        );
    }

    /// Commits each of `files` into `area` on branch `work`: a JSON body as JSON, a string as its bytes.
    fn seed(data: &Path, area: &str, files: serde_json::Value) {
        let edits = (files.as_object().unwrap().iter())
            .map(|(path, body)| git::FileEdit {
                path: path.clone(),
                content: Some(match body {
                    serde_json::Value::String(text) => text.clone().into_bytes(),
                    body => serde_json::to_vec(body).unwrap(),
                }),
            })
            .collect();
        (Writing::open_in(data, "work", None, area).unwrap())
            .commit(edits, "seed", &Actor::system())
            .expect("seeded");
    }

    /// A branch where `shared/` holds source `fleet-audit`, pipeline `passthrough`, route `r1` from one to the
    /// other, sample `logins`, test `t1` over it and test `t2` over another sample, beside groups `west` and `east`.
    fn a_shared_repo(label: &str) -> PathBuf {
        let data = a_repo(label);
        seed(&data, "west", serde_json::json!({"system.json": {"version": 1}}));
        seed(&data, "east", serde_json::json!({"system.json": {"version": 1}}));
        let test = |id: &str, sample: &str| {
            serde_json::json!({
                "id": id, "name": id, "pipeline": "passthrough", "sample": sample,
                "rowsIn": 1, "table": {"columns": [], "rows": []}, "shown": [],
            })
        };
        let sample: config_file::SampleDto =
            serde_json::from_str(r#"{"id":"logins","name":"logins","columns":[{"name":"...","type":"variant"}],"rows":[{"values":[{"_raw":"{}"}]}]}"#).unwrap();
        seed(
            &data,
            "shared",
            serde_json::json!({
                "sources.json": [a_source("fleet-audit")],
                "pipelines/passthrough.json": {"id": "passthrough", "name": "passthrough", "steps": []},
                "routes.json": [{"id": "r1", "source": "fleet-audit", "pipeline": "passthrough"}],
                "samples/logins.json": String::from_utf8(config_file::sample_bytes(&sample)).unwrap(),
                "tests/t1.json": test("t1", "logins"),
                "tests/t2.json": test("t2", "other"),
            }),
        );
        data
    }

    /// A shared pipeline reads a column that only `west`'s source gives. It is checked in `west`, whose route names
    /// it, and is no problem in `shared/` or in `east`.
    #[test]
    fn a_shared_pipeline_is_checked_only_where_a_route_names_it() {
        let data = a_repo("shared-pipeline-routed");
        seed(&data, "east", serde_json::json!({"system.json": {"version": 1}}));
        seed(
            &data,
            "west",
            serde_json::json!({
                "system.json": {"version": 1},
                "sources.json": [{"id": "staff", "type": "postgres", "host": "db", "database": "d", "user": "u",
                                  "query": "SELECT action_id FROM staff", "mode": {"type": "everyPoll"},
                                  "fields": [{"name": "action_id", "type": "i64"}]}],
                "routes.json": [{"id": "r", "source": "staff", "pipeline": "p"}],
            }),
        );
        let save = |expr: &str| {
            let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
            let edit = git::FileEdit {
                path: "pipelines/p.json".to_string(),
                content: Some(json_bytes(&pipeline_p(Some(expr)))),
            };
            let answer = added(&writing, std::slice::from_ref(&edit));
            writing.commit(vec![edit], "edit p", &Actor::system()).expect("saved");
            answer
        };
        let read = |area: &str| {
            let reading = Reading::open_in(&data, "work", area).unwrap();
            let said: Vec<String> = errors_of_read(&reading).into_iter().map(|e| e.message).collect();
            said
        };

        assert_eq!(save("action_id + 1"), Ok(()));
        for area in ["shared", "west", "east"] {
            assert!(read(area).is_empty(), "{area}: {:?}", read(area));
        }

        let wrong = "`action_ids` is not a field";
        assert_eq!(
            save("action_ids + 1"),
            Err(vec![format!("worker group \"west\": {wrong}")])
        );
        assert_eq!(read("west"), [wrong]);
        for area in ["shared", "east"] {
            assert!(read(area).is_empty(), "{area}: {:?}", read(area));
        }
        std::fs::remove_dir_all(&data).ok();
    }

    /// Moves `id` from `from` to `to` with the least it takes.
    fn move_to(
        data: &Path,
        from: &str,
        to: &str,
        part: Part,
        id: &str,
    ) -> Result<Envelope<crate::leader::api::moves::MoveAnswer>, Refusal> {
        let from = Writing::open_in(data, "work", None, from).unwrap();
        let to_writing = Writing::open_in(data, "work", None, to).unwrap();
        let ask = crate::leader::api::moves::MoveAsk {
            part,
            id: id.to_string(),
            to: to.to_string(),
            also: Vec::new(),
            ticked: None,
        };
        crate::leader::api::moves::move_between(
            from,
            to_writing,
            ask,
            crate::leader::api::moves::Go::Write,
            &Actor::system(),
        )
    }

    /// The ids of `part` that `area` holds.
    fn ids_in(data: &Path, area: &str, part: Part) -> Vec<String> {
        let reading = Reading::open_in(data, "work", area).unwrap();
        let file = reading.raw().file;
        match part {
            Part::Source => file.sources.into_iter().map(|s| s.id).collect(),
            Part::Route => file.routes.into_iter().map(|r| r.id).collect(),
            Part::Destination => file.destinations.into_iter().map(|d| d.id).collect(),
            Part::Sample => (config_file::list_samples(&mut reading.files()).0.into_iter())
                .map(|s| s.id)
                .collect(),
            Part::Test => (config_file::list_tests(&mut reading.files()).0.into_iter())
                .map(|t| t.id)
                .collect(),
            _ => unreachable!("not asked"),
        }
    }

    /// The last commit on `work`: its subject and the files it changed, sorted.
    fn last_commit(data: &Path) -> (String, Vec<String>) {
        let log = git::log(&git::repo_path(data), "work", 1).unwrap();
        let mut files = log[0].files.clone();
        files.sort();
        (log[0].subject.clone(), files)
    }

    /// A source leaves `shared/` for a group with the route that starts at it, in one commit, so no commit on the
    /// branch has it in both areas or in neither.
    #[test]
    fn a_source_moves_with_its_routes_in_one_commit() {
        let data = a_shared_repo("move-source");
        let before = Reading::open_in(&data, "work", "shared").unwrap().commit;
        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit").unwrap();
        assert!(response.succeeded(), "moved: {response:?}");

        assert_eq!(ids_in(&data, "shared", Part::Source), Vec::<String>::new());
        assert_eq!(ids_in(&data, "shared", Part::Route), Vec::<String>::new());
        assert_eq!(ids_in(&data, "west", Part::Source), ["fleet-audit"]);
        assert_eq!(ids_in(&data, "west", Part::Route), ["r1"]);
        let log = git::log(&git::repo_path(&data), "work", 2).unwrap();
        assert_eq!(log[1].commit, before, "one commit");
        assert_eq!(
            last_commit(&data),
            (
                "move source fleet-audit to west".to_string(),
                vec![
                    "groups/west/routes.json".to_string(),
                    "groups/west/sources.json".to_string(),
                    "shared/routes.json".to_string(),
                    "shared/sources.json".to_string()
                ]
            )
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// Another group's own route from the shared source is left naming nothing: the move lands, and says so.
    #[test]
    fn a_move_that_leaves_a_route_behind_lands_and_says_so() {
        let data = a_shared_repo("move-left-behind");
        let route = serde_json::json!([{"id": "r2", "source": "fleet-audit", "pipeline": "passthrough"}]);
        seed(&data, "east", serde_json::json!({ "routes.json": route }));

        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit").unwrap();
        assert!(response.succeeded(), "moved: {response:?}");
        assert_eq!(ids_in(&data, "west", Part::Source), ["fleet-audit"]);
        let said = format!("{:?}", response.errors);
        assert!(
            said.contains("east") && said.contains("fleet-audit"),
            "it names the group and the source: {said}"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A sample leaves `shared/` for a group with the test that runs over it, in one commit, replacing west's own test
    /// of the same id, and a test over another sample stays.
    #[test]
    fn a_sample_moves_with_its_tests_in_one_commit() {
        let data = a_shared_repo("move-sample");
        let own = serde_json::json!({
            "id": "t1", "name": "west's t1", "pipeline": "passthrough", "sample": "logins",
            "rowsIn": 1, "table": {"columns": [], "rows": []}, "shown": [],
        });
        seed(&data, "west", serde_json::json!({ "tests/t1.json": own }));
        let response = move_to(&data, "shared", "west", Part::Sample, "logins").unwrap();
        assert!(response.succeeded(), "moved: {response:?}");

        assert_eq!(ids_in(&data, "shared", Part::Sample), Vec::<String>::new());
        assert_eq!(ids_in(&data, "shared", Part::Test), ["t2"]);
        assert_eq!(ids_in(&data, "west", Part::Sample), ["logins"]);
        assert_eq!(ids_in(&data, "west", Part::Test), ["t1"]);
        let (subject, files) = last_commit(&data);
        assert_eq!(subject, "move sample logins to west");
        assert_eq!(
            files,
            [
                "groups/west/samples/logins.json",
                "groups/west/tests/t1.json",
                "shared/samples/logins.json",
                "shared/tests/t1.json"
            ]
        );
        let reading = Reading::open_in(&data, "work", "west").unwrap();
        let t1 = config_file::read_test(&mut reading.files(), "t1").unwrap().unwrap();
        assert_eq!(t1.name, "t1", "shared's, not west's own");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Between groups, a source takes its route, the route's pipeline and the table it looks up in, with the table's
    /// file, in one commit: east sees nothing of west's.
    #[test]
    fn between_groups_a_source_takes_what_its_route_needs_and_a_table_its_file() {
        let data = a_shared_repo("move-between-groups");
        let mut incoming = crate::lookup::store::Incoming::new(&git::repo_path(&data)).unwrap();
        std::io::Write::write_all(&mut incoming, b"ip,site\n10.0.0.1,hq\n").unwrap();
        seed(
            &data,
            "west",
            serde_json::json!({
                "sources.json": [{"id": "fw", "type": "metrics", "bucketSeconds": 10}],
                "pipelines/sites.json": {"id": "sites", "name": "sites", "steps": [
                    {"type": "lookup", "id": "site", "input": "_raw", "table": "sites", "matchKind": "exact",
                     "multiplicity": "first", "keyColumn": "ip", "outputs": ["site"]}]},
                "routes.json": [{"id": "r-fw", "source": "fw", "pipeline": "sites"}],
                "lookup-tables.json": [{"id": "sites", "type": "csv", "path": "lookups/sites.csv", "delimiter": ","}],
                "lookups/sites.csv": incoming.finish(None).unwrap().text(),
            }),
        );

        let response = move_to(&data, "west", "east", Part::Source, "fw").unwrap();
        assert!(response.succeeded(), "moved: {response:?}");
        let (subject, files) = last_commit(&data);
        assert_eq!(subject, "move source fw to east");
        assert_eq!(
            files,
            [
                "groups/east/lookup-tables.json",
                "groups/east/lookups/sites.csv",
                "groups/east/pipelines/sites.json",
                "groups/east/routes.json",
                "groups/east/sources.json",
                "groups/west/lookup-tables.json",
                "groups/west/lookups/sites.csv",
                "groups/west/pipelines/sites.json",
                "groups/west/routes.json",
                "groups/west/sources.json",
            ]
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save to a group the branch deleted is refused, where it would bring the group back.
    #[test]
    fn a_save_to_a_deleted_group_is_refused() {
        let data = a_shared_repo("deleted-group");
        let open = || Writing::open_in(&data, "work", None, "west").and_then(Writing::of_existing_area);
        let west = open().unwrap();
        west.remove_scope("delete west", &Actor::system()).unwrap();
        let refusal = open().expect_err("a save").refusal;
        assert_eq!(refusal.status, StatusCode::NOT_FOUND);
        assert_eq!(refusal.message(), "this branch has no worker group \"west\"");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A move into an area whose list cannot be read is refused, because it would replace that list with what moves.
    #[test]
    fn a_move_into_a_list_that_does_not_read_is_refused() {
        let data = a_shared_repo("move-into-unreadable");
        seed(&data, "west", serde_json::json!({ "sources.json": "[{ broken" }));
        let before = Reading::open_in(&data, "work", "shared").unwrap().commit;
        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit").unwrap();
        let after = Reading::open_in(&data, "work", "shared").unwrap().commit;
        assert_eq!(after, before, "nothing written: {response:?}");
        let said = &response.errors[0].message;
        assert!(
            said.starts_with(
                "Repair or delete groups/west/sources.json first; saving would overwrite the unreadable file: "
            ),
            "{said}"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_move_names_what_it_cannot_find_and_where_it_already_is() {
        let data = a_shared_repo("move-refusals");
        let response = move_to(&data, "shared", "west", Part::Source, "nowhere").unwrap_err();
        assert_eq!(
            response.errors[0].message, "shared has no source \"nowhere\"",
            "{response:?}"
        );
        let response = move_to(&data, "shared", "shared", Part::Source, "fleet-audit").unwrap_err();
        assert_eq!(
            response.errors[0].message, "source \"fleet-audit\" is in shared already",
            "{response:?}"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// What `shared/` exists for: a group wiring its own route to a source declared once, fleet-wide. A group's
    /// save is judged against the merge, where that source is known.
    #[test]
    fn a_group_may_route_from_a_source_shared_declares() {
        let data = a_repo("route-into-shared");
        let manifest = br#"{"version":1}"#.to_vec();

        let put = |scope: &str, path: &str, body: Vec<u8>, msg: &str| {
            Writing::open_in(&data, "work", None, scope)
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: path.to_string(),
                        content: Some(body),
                    }],
                    msg,
                    &Actor::system(),
                )
                .unwrap_or_else(|e| panic!("{msg}: {e:?}"));
        };

        put("west", "system.json", manifest.clone(), "the group");
        put(
            "shared",
            "sources.json",
            serde_json::to_vec(&vec![SourceDto {
                folder: None,
                id: "fleet-audit".to_string(),
                kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
            }])
            .unwrap(),
            "a source every group draws on",
        );
        put(
            "west",
            "pipelines/passthrough.json",
            serde_json::to_vec(&PipelineDto {
                folder: None,
                id: "passthrough".to_string(),
                name: "passthrough".to_string(),
                steps: vec![],
                produces: vec![],
            })
            .unwrap(),
            "the group's own pipeline",
        );

        // The group's own route, onto the shared source. Nothing in `groups/west` declares it.
        let route = serde_json::to_vec(&vec![config_file::RouteDto {
            id: "r1".to_string(),
            source: "fleet-audit".to_string(),
            condition: None,
            pipeline: "passthrough".to_string(),
            deliver: vec![],
            on_exception: None,
        }])
        .unwrap();

        let writing = Writing::open_in(&data, "work", None, "west").unwrap();
        let edits = vec![git::FileEdit {
            path: "routes.json".to_string(),
            content: Some(route),
        }];
        added(&writing, &edits).expect("the merged bundle resolves the source, so the route lands");

        // And a route onto a source neither subtree has is still reported as added, so this is the merge and not a hole.
        let dangling = serde_json::to_vec(&vec![config_file::RouteDto {
            id: "r2".to_string(),
            source: "nowhere".to_string(),
            condition: None,
            pipeline: "passthrough".to_string(),
            deliver: vec![],
            on_exception: None,
        }])
        .unwrap();
        let refused = added(
            &writing,
            &[git::FileEdit {
                path: "routes.json".to_string(),
                content: Some(dangling),
            }],
        )
        .expect_err("a source no subtree declares is still unknown");
        assert!(
            refused[0].contains("nowhere"),
            "it names what is missing: {}",
            refused[0]
        );
    }

    /// A group runs `shared/` merged with its own subtree, so an id that is free in each on its own is a
    /// collision in the only bundle that is ever executed -- and neither scope's own validation can see the
    /// other. Both ways in are held to it: the group first then `shared/`, and the reverse.
    #[test]
    fn an_id_the_other_subtree_already_holds_is_refused() {
        // Built rather than written out, so the fixture cannot drift from the shape the loader expects.
        let source = |id: &str| {
            serde_json::to_vec(&vec![SourceDto {
                folder: None,
                id: id.to_string(),
                kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
            }])
            .unwrap()
        };
        let manifest = br#"{"version":1}"#.to_vec();

        // An area is a group's id, or `shared`, the subtree every group draws on.
        for (first, second) in [("west", "shared"), ("shared", "west")] {
            let data = a_repo(&format!("merge-{first}-first"));

            // The group has to exist for either side to merge into it.
            Writing::open_in(&data, "work", None, "west")
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: "system.json".to_string(),
                        content: Some(manifest.clone()),
                    }],
                    "the group",
                    &Actor::system(),
                )
                .expect("a group to merge into");

            Writing::open_in(&data, "work", None, first)
                .unwrap()
                .commit(
                    vec![git::FileEdit {
                        path: "sources.json".to_string(),
                        content: Some(source("source-1")),
                    }],
                    "the first source-1",
                    &Actor::system(),
                )
                .expect("the first one lands: nothing holds that id yet");

            let writing = Writing::open_in(&data, "work", None, second).unwrap();
            let edits = vec![git::FileEdit {
                path: "sources.json".to_string(),
                content: Some(source("source-1")),
            }];
            let refused =
                added(&writing, &edits).expect_err(&format!("source-1 in {first} then {second} must be refused"));
            let said = &refused[0];
            assert!(said.contains("source-1"), "it names the id: {said}");
            assert!(said.contains("west"), "and the group it breaks: {said}");

            // An id nothing else holds still lands, so the check refuses the collision and not the save.
            let free = vec![git::FileEdit {
                path: "sources.json".to_string(),
                content: Some(source("source-2")),
            }];
            added(&writing, &free).expect("an id free in both subtrees is not a collision");
        }
    }

    /// Two worker groups reading one topic in one consumer group share its offsets, so given different starts each
    /// deploy of one would move the other's partitions. Only that pair is refused: one start, or a group of its own,
    /// lands.
    #[test]
    fn one_consumer_group_read_from_two_starts_in_two_worker_groups_is_refused() {
        let source = |group: &str, start: &str| {
            format!(
                r#"[{{"id":"orders","type":"kafka","brokers":"127.0.0.1:9","topics":["orders"],"groupId":"{group}"{start}}}]"#
            )
            .into_bytes()
        };
        let latest = r#","start":{"type":"latest"}"#;
        let data = a_repo("shared-group-starts");
        for (group, sources) in [("west", Some(source("orders", latest))), ("east", None)] {
            let mut edits = vec![git::FileEdit {
                path: "system.json".to_string(),
                content: Some(br#"{"version":1}"#.to_vec()),
            }];
            edits.extend(sources.map(|content| git::FileEdit {
                path: "sources.json".to_string(),
                content: Some(content),
            }));
            Writing::open_in(&data, "work", None, group)
                .unwrap()
                .commit(edits, "a group", &Actor::system())
                .expect("each group lands on its own");
        }

        let writing = Writing::open_in(&data, "work", None, "east").unwrap();
        let save = |content: Vec<u8>| {
            added(
                &writing,
                &[git::FileEdit {
                    path: "sources.json".to_string(),
                    content: Some(content),
                }],
            )
        };
        let refused = save(source("orders", "")).expect_err("earliest against west's latest must be refused");
        let said = &refused[0];
        assert!(
            said.contains("west") && said.contains("east"),
            "it names both groups: {said}"
        );
        save(source("orders", latest)).expect("one start moves nothing back");
        save(source("orders-east", "")).expect("a group of its own shares no offsets");

        // A group the branch does not hold yet is checked the same as one it does.
        let north = Writing::open_in(&data, "work", None, "north").unwrap();
        let refused = added(
            &north,
            &[
                git::FileEdit {
                    path: "system.json".to_string(),
                    content: Some(br#"{"version":1}"#.to_vec()),
                },
                git::FileEdit {
                    path: "sources.json".to_string(),
                    content: Some(source("orders", "")),
                },
            ],
        )
        .expect_err("a new group's earliest against west's latest must be refused");
        assert!(refused[0].contains("north"), "{}", refused[0]);
    }

    /// The second of two editors on one branch is refused rather than overwriting the first.
    #[test]
    fn a_save_against_a_commit_the_branch_has_moved_past_is_refused() {
        let data = a_repo("base-stale");
        let repo = git::repo_path(&data);
        let read_at = git::main_head(&repo).unwrap();

        let writing = Writing::open_in(&data, "work", Some(&read_at), "shared").unwrap();
        let moved = writing
            .commit(
                vec![git::FileEdit {
                    path: "sources.json".to_string(),
                    content: Some(b"[]".to_vec()),
                }],
                "somebody else's save",
                &Actor::system(),
            )
            .expect("the first save lands");
        assert_ne!(moved, read_at);

        let err = Writing::open_in(&data, "work", Some(&read_at), "shared").expect_err("the branch moved");
        assert!(err.refusal.message().contains(&read_at[..8]), "{err:?}");
        assert!(err.refusal.message().contains(&moved[..8]), "{err:?}");
        // The refused change is the one thing here that is not in git, so the message must say so rather than
        // reassuring the reader that every save is a commit -- this one was not.
        assert!(err.refusal.message().contains("was not written"), "{err:?}");
        assert!(err.refusal.message().contains("nowhere else"), "{err:?}");
        // And both commits without reading the sentence, so the editor can offer to carry the change onto a
        // branch of its own rather than parse English for the one it would start from.
        let conflict = err.conflict.expect("a branch that moved says which commits");
        assert_eq!(conflict.base, read_at);
        assert_eq!(conflict.now.as_deref(), Some(moved.as_str()));
        std::fs::remove_dir_all(&data).ok();
    }

    /// An editor that never read is a first write or a script, and both save without one.
    #[test]
    fn a_save_that_names_no_commit_is_not_checked() {
        let data = a_repo("base-absent");
        Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "sources.json".to_string(),
                    content: Some(b"[]".to_vec()),
                }],
                "somebody else's save",
                &Actor::system(),
            )
            .expect("the first save lands");
        assert!(Writing::open_in(&data, "work", None, "shared").is_ok());
        std::fs::remove_dir_all(&data).ok();
    }

    /// A read is a commit and nothing else: it never starts a branch. That is what lets a reader run with no lock
    /// at all, and what a mistyped `?branch=` must not cost.
    #[test]
    fn reading_a_branch_nobody_saved_on_reads_main_and_makes_nothing() {
        let data = temp_dir("read-unstarted");
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();

        let reading = Reading::open_in(&data, "no-such-branch", "shared").expect("an unstarted branch reads");
        assert_eq!(reading.branch, git::MAIN_BRANCH);
        assert_eq!(Some(reading.commit.clone()), git::main_head(&repo));
        assert!(
            !git::branch_exists(&repo, "no-such-branch").unwrap(),
            "a read started a branch"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// `main` moves by deploy, never by an editor.
    #[test]
    fn main_is_not_editable() {
        let err = Writing::open(git::MAIN_BRANCH, None, "shared").expect_err("main is refused");
        assert!(err.refusal.message().contains("deploy"), "{err:?}");
        // Not a conflict: nothing moved, and there is nothing to carry anywhere.
        assert!(err.conflict.is_none(), "{err:?}");
    }

    /// A repository whose `work` branch holds `files` in `shared/`, each in the lookup store and committed as its
    /// pointer, as an upload leaves it.
    pub(crate) fn a_repo_holding(label: &str, files: &[(&str, &[u8])]) -> PathBuf {
        use std::io::Write;
        let data = a_repo(label);
        let repo = git::repo_path(&data);
        let edits = files.iter().map(|(path, bytes)| {
            let mut incoming = crate::lookup::store::Incoming::new(&repo).unwrap();
            incoming.write_all(bytes).unwrap();
            git::FileEdit {
                path: path.to_string(),
                content: Some(incoming.finish(None).unwrap().text().into_bytes()),
            }
        });
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        writing.commit(edits.collect(), "seed", &Actor::system()).unwrap();
        data
    }

    /// A judgment holds while the lookup store's files its tables name are as they were: one that leaves the store,
    /// or arrives in it, has the bundle judged again.
    #[test]
    fn a_judgment_is_made_again_once_a_file_it_names_leaves_or_reaches_the_store() {
        let data = a_repo_holding("judged-store", &[("lookups/a.csv", b"ip,host\n")]);
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let tables = br#"[{"id": "a", "type": "csv", "path": "lookups/a.csv", "delimiter": ","}]"#;
        let edits = vec![git::FileEdit {
            path: "lookup-tables.json".to_string(),
            content: Some(tables.to_vec()),
        }];
        let commit = writing.commit(edits, "a table", &Actor::system()).unwrap();
        let repo = git::repo_path(&data);
        let judge = Judge::open(&repo, &commit);
        let first = judge.shared();
        let [(file, true)] = first.judged.stored.as_slice() else {
            panic!("the table's file is in the store: {:?}", first.judged.stored);
        };
        assert!(
            Arc::ptr_eq(&first, &judge.shared()),
            "judged once while the store is as it was"
        );

        let bytes = std::fs::read(file).unwrap();
        std::fs::remove_file(file).unwrap();
        let gone = judge.shared();
        assert!(!Arc::ptr_eq(&first, &gone), "judged again once the file left the store");
        assert_eq!(gone.judged.stored, [(file.clone(), false)]);

        std::fs::write(file, bytes).unwrap();
        assert_eq!(
            judge.shared().judged.stored,
            [(file.clone(), true)],
            "judged again once it is back"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A request that names no branch reads `main`, and a write is refused rather than landing on a branch nobody
    /// chose.
    #[test]
    fn a_write_that_names_no_branch_is_refused() {
        let data = a_repo("unnamed-branch");
        let unnamed = BranchQuery::default();
        assert_eq!(unnamed.name(), git::MAIN_BRANCH);
        assert!(Writing::open_in(&data, unnamed.name(), None, config_file::SHARED_DIR).is_err());
        std::fs::remove_dir_all(&data).ok();
    }

    /// A manifest save writes `system.json` alone, so it keeps the version the files beside it were written at,
    /// and they are still brought to this build's when read.
    #[test]
    fn a_manifest_save_keeps_the_version_its_files_were_written_at() {
        let data = a_repo("manifest-version");
        commit_to(
            &data,
            "work",
            &[
                ("system.json", br#"{"version":4}"#.to_vec()),
                (
                    "lookup-tables.json",
                    br#"[{"id":"hosts","type":"csv","path":"lookups/h.csv","delimiter":",","headers":["ip"]}]"#
                        .to_vec(),
                ),
                ("lookups/h.csv", b"ip\n".to_vec()),
            ],
        );
        let body: SourcesAndRoutes =
            serde_json::from_str(r#"{"exceptions":{"categories":{"math":"drop"}}}"#).expect("an exceptions body");
        let response = Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .save(Touches::OnlyManifest, "edit manifest", &Actor::system(), |file| {
                body.apply(file)
            })
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");

        let raw = Reading::open_in(&data, "work", "shared").unwrap().raw();
        assert!(raw.unreadable.is_empty(), "{:?}", raw.unreadable);
        assert_eq!(raw.files_at, 4);
        assert_eq!(raw.file.lookup_tables[0].id, "hosts");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Commits `files` into `shared/` on `branch`, which starts at `main` if it has no saves. `main` too, which no
    /// `Writing` moves: it is how a test has somebody deploy.
    pub(crate) fn commit_to(data: &Path, branch: &str, files: &[(&str, Vec<u8>)]) -> String {
        let repo = git::repo_path(data);
        let expected = git::branch_tip(&repo, branch);
        let parent = expected.clone().or_else(|| git::main_head(&repo)).unwrap();
        let edits: Vec<git::FileEdit> = files
            .iter()
            .map(|(path, content)| git::FileEdit {
                path: format!("shared/{path}"),
                content: Some(content.clone()),
            })
            .collect();
        match git::commit_edits(
            &repo,
            branch,
            &parent,
            expected.as_deref(),
            &edits,
            "seed",
            &Actor::system(),
        )
        .unwrap()
        {
            git::Committed::At(commit) => commit,
            _ => panic!("the seed did not land"),
        }
    }

    pub(crate) fn a_source(id: &str) -> SourceDto {
        SourceDto {
            folder: None,
            id: id.to_string(),
            kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
        }
    }

    fn a_route(id: &str) -> RouteDto {
        RouteDto {
            id: id.to_string(),
            source: "s1".to_string(),
            condition: None,
            pipeline: "p".to_string(),
            deliver: vec![],
            on_exception: None,
        }
    }

    /// Pipeline `p`, with one eval step assigning `expr` when there is one.
    pub(crate) fn pipeline_p(expr: Option<&str>) -> PipelineDto {
        let steps = match expr {
            Some(expr) => {
                serde_json::json!([{"id": "e", "type": "eval", "assignments": [{"target": "x", "expr": expr}]}])
            }
            None => serde_json::json!([]),
        };
        serde_json::from_value(serde_json::json!({"id": "p", "name": "p", "steps": steps})).unwrap()
    }

    pub(crate) fn as_json<T: serde::Serialize>(value: &T) -> serde_json::Value {
        serde_json::to_value(value).unwrap()
    }

    /// `main` holding source `s1`, routes `r1`, `r2`, `r3` and pipeline `p`; no `work` yet.
    pub(crate) fn main_with_routes(label: &str) -> PathBuf {
        let data = a_repo(label);
        commit_to(
            &data,
            git::MAIN_BRANCH,
            &[
                ("sources.json", json_bytes(&vec![a_source("s1")])),
                (
                    "routes.json",
                    json_bytes(&vec![a_route("r1"), a_route("r2"), a_route("r3")]),
                ),
                ("pipelines/p.json", json_bytes(&pipeline_p(None))),
            ],
        );
        data
    }

    pub(crate) fn save_work(data: &Path, touches: Touches, mutate: impl FnOnce(&mut FileConfig)) {
        let response = Writing::open_in(data, "work", None, "shared")
            .unwrap()
            .save(touches, "an edit", &Actor::system(), mutate)
            .unwrap();
        assert!(response.succeeded(), "saved: {response:?}");
    }

    /// A save on a `Writing` whose branch moved since it was opened is not written: the swap on the commit that was
    /// read refuses it and names both commits. Undo relies on this, reading and saving on one `Writing`.
    #[test]
    fn a_save_on_a_writing_the_branch_moved_past_is_refused_with_both_commits() {
        let data = main_with_routes("undo-moved");
        save_work(&data, Touches::OnlyPipelines, |file| {
            file.pipelines = vec![pipeline_p(Some("1"))]
        });
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let read_at = writing.parent.clone();
        save_work(&data, Touches::OnlyPipelines, |file| {
            file.pipelines = vec![pipeline_p(Some("2"))]
        });
        let moved = git::branch_tip(&git::repo_path(&data), "work").unwrap();

        let refused = writing
            .save(Touches::OnlyPipelines, "undo", &Actor::system(), |file| {
                file.pipelines = vec![pipeline_p(None)]
            })
            .unwrap();
        assert!(!refused.succeeded(), "{refused:?}");
        let conflict = refused.body.conflict.expect("a branch that moved says which commits");
        assert_eq!((conflict.base, conflict.now), (read_at, Some(moved)));
        assert_eq!(
            as_json(&work(&data).pipelines),
            as_json(&vec![pipeline_p(Some("2"))]),
            "the save in between stands"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    pub(crate) fn work(data: &Path) -> FileConfig {
        Reading::open_in(data, "work", "shared").unwrap().raw().file
    }

    /// A read of `branch`, at `at` where one is named.
    fn read_of(branch: &str, at: Option<&str>) -> ConfigQuery {
        ConfigQuery {
            branch: BranchQuery {
                branch: Some(branch.to_string()),
            },
            at: at.map(str::to_string),
        }
    }

    fn config_at(data: &Path, branch: &str, at: Option<&str>) -> Result<Envelope<Config>, Refusal> {
        config_in(data, config_file::SHARED_DIR, &read_of(branch, at))
    }

    /// A read at a commit is the scope as that commit holds it, for any commit of the branch or of `main`.
    #[test]
    fn a_config_read_at_a_commit_is_that_commit() {
        let data = main_with_routes("config-at");
        let repo = git::repo_path(&data);
        let left_at = git::main_head(&repo).unwrap();
        save_work(&data, Touches::Sources, |file| file.sources.push(a_source("s2")));
        let deployed = commit_to(&data, git::MAIN_BRANCH, &[("destinations.json", b"[]".to_vec())]);
        commit_to(&data, "other", &[("sources.json", b"[]".to_vec())]);
        let elsewhere = git::branch_tip(&repo, "other").unwrap();

        let tip = config_at(&data, "work", None).unwrap();
        assert_eq!(Some(tip.commit.as_str()), git::branch_tip(&repo, "work").as_deref());
        assert_eq!(tip.body.config.sources.len(), 2);

        let base = config_at(&data, "work", Some(&left_at)).unwrap();
        assert_eq!(base.commit, left_at);
        assert_eq!(base.body.config.sources.len(), 1, "as the branch started");
        assert!(
            config_at(&data, "work", Some(&deployed)).is_ok(),
            "main's history is readable"
        );

        for refused in [elsewhere.as_str(), &left_at[..12], "main"] {
            assert!(config_at(&data, "work", Some(refused)).is_err(), "{refused}");
        }
        std::fs::remove_dir_all(&data).ok();
    }

    /// One pipeline reads at a commit as the whole area does, and one the commit lacks is not found at that commit.
    #[test]
    fn a_pipeline_read_at_a_commit_is_that_commit() {
        let data = main_with_routes("pipeline-at");
        let repo = git::repo_path(&data);
        let left_at = git::main_head(&repo).unwrap();
        save_work(&data, Touches::OnlyPipelines, |file| {
            file.pipelines = vec![
                pipeline_p(Some("1")),
                PipelineDto {
                    id: "q".to_string(),
                    ..pipeline_p(None)
                },
            ]
        });
        let read = |id: &str, at: Option<&str>| pipeline_in(&data, config_file::SHARED_DIR, id, &read_of("work", at));

        let tip = read("p", None).unwrap();
        assert_eq!(Some(tip.commit.as_str()), git::branch_tip(&repo, "work").as_deref());
        assert_eq!(as_json(&tip.body.pipeline), as_json(&Some(pipeline_p(Some("1")))));
        let base = read("p", Some(&left_at)).unwrap();
        assert_eq!(base.commit, left_at);
        assert_eq!(
            as_json(&base.body.pipeline),
            as_json(&Some(pipeline_p(None))),
            "as the branch started"
        );

        let not_yet = read("q", Some(&left_at)).unwrap();
        assert!(!not_yet.succeeded() && not_yet.body.pipeline.is_none());
        assert_eq!(not_yet.commit, left_at, "missing at a commit it read");
        assert!(read("p", Some("main")).is_err(), "a read that failed names no commit");
        std::fs::remove_dir_all(&data).ok();
    }

    // -- Scope ----------------------------------------------------------

    /// `Scope::parse` refuses exactly what `git::group_subtree` would -- the safety check has one place to live,
    /// and a scope cannot get around it by a different path in.
    #[test]
    fn an_unsafe_group_id_is_refused_as_a_scope() {
        for unsafe_id in ["../../escaped", "a/b", ".hidden"] {
            let err = Scope::parse(unsafe_id).expect_err("not a safe path component");
            assert!(err.message().contains(unsafe_id), "names what was wrong: {err}");
        }
    }
}
