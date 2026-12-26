//! The REST API behind the GUI's sources, destinations, routes, lookup tables and pipelines pages, over a branch in
//! the leader's repository (`leader::git`, `config_file::bundle`).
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
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::config_file::{
    self, DestinationDto, FileConfig, FileSet, LookupSourceDto, LookupTableDto, PipelineDto, RawBundle, RouteDto,
    SourceDto,
};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::tree::TreeFiles;
use crate::leader::{AppState, blocking, blocking_answer, git, streamed};
use crate::lookup::mmdb::{MmdbTable, Survey};
use crate::plan::config::LookupFile;
use crate::startup_config::leader_data_dir;
use crate::topology::TopologyConfig;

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
                get_config,
            ),
        )
        .route(
            "/api/areas/{area}/unreadable",
            Methods::new().get(
                "List an area's configuration files that cannot be read",
                "Leave out `branch` to read main. Set `at` to read a specific commit. For a \
                 worker group, the list includes the files of `shared`. `why` says what is \
                 wrong with a file. Its `path` starts with `shared/`, or with `groups/` and the \
                 worker group's ID. To read or repair the file, use \
                 `/api/areas/{area}/files/{path}`. For `groups/east/pipelines/broken.json`, \
                 `area` is `east` and `path` is `pipelines/broken.json`. You can delete the \
                 file only if `deletable` is true.",
                get_unreadable,
            ),
        )
        .route(
            "/api/areas/{area}/files/{*path}",
            Methods::new()
                .get(
                    "Read a configuration file that cannot be read as configuration",
                    "`GET /api/areas/{area}/unreadable` lists these files. Leave out `shared/`, or \
                     `groups/` and the worker group's ID, from the start of the path. For \
                     `groups/east/pipelines/broken.json`, `area` is `east` and `path` is \
                     `pipelines/broken.json`. For a file under `shared/`, `area` is `shared`, even \
                     if a worker group's list names it. Any other file is refused with 404. Leave \
                     out `branch` to read main. To repair the file, use PUT on the same path.",
                    get_file,
                )
                .put(
                    "Repair a configuration file that cannot be read",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send the whole \
                     corrected file in `text`. Only a file that `GET /api/areas/{area}/unreadable` \
                     lists for the branch can be repaired this way. The file is saved even if it \
                     still cannot be read, so read that list again afterwards.",
                    put_file,
                )
                .delete(
                    "Delete a configuration file that cannot be read",
                    "Name a work branch in `branch`. Main cannot be edited directly. Only a file \
                     that `GET /api/areas/{area}/unreadable` lists for the branch can be deleted \
                     this way, and only if its `deletable` is true.",
                    delete_file,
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
                put_sources_and_routes,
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
                put_destinations,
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
                put_grok_patterns,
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
                put_schemas,
            ),
        )
        .route(
            "/api/areas/{area}/lookups",
            Methods::new().put(
                "Replace an area's lookup tables on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 table that the area should have; any omitted tables will be removed. Start \
                 from `config.lookupTables` in `GET /api/areas/{area}`. To replace the rows of \
                 a `csv` table, send the entire file text in `contents`. For a new `csv` \
                 table, also set `path` to an empty string. To use a file you uploaded, set \
                 `path` to the path that `POST /api/areas/{area}/lookups/upload` returns.",
                put_lookup_tables,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/file",
            Methods::new().get(
                "Read a CSV lookup file's text",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/sites.csv`.",
                get_lookup_file,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/columns",
            Methods::new().get(
                "List a lookup file's columns, with a guess at each type",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/sites.csv`. Set \
                 `delimiter` if the CSV does not use commas. A lookup step can read each column \
                 that `columns` names.",
                get_lookup_columns,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/mmdb",
            Methods::new().get(
                "Read what a MaxMind database contains, and look up an IP address in it",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/geo.mmdb`. Set `ip` to \
                 look up an address. `record` is then what the database has for it, or null if \
                 it has nothing. `networks` is how many networks the database has. `buildEpoch` \
                 is when it was built, in seconds since the Unix epoch.",
                get_lookup_mmdb,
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
                list_pipelines,
            ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}",
            Methods::new()
                .get(
                    "Read a pipeline by its ID, and the commit it was read at",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. A 404 with a \
                     commit means that the commit does not have the pipeline.",
                    get_pipeline,
                )
                .put(
                    "Create or replace a pipeline on a branch",
                    "Send the whole pipeline, with its steps in the form GET returns them. A field you leave \
                     out is removed, so send `folder`, `steps` and `produces` when you rename a pipeline. \
                     The ID in the path wins over the ID in the body.",
                    put_pipeline,
                )
                .delete(
                    "Delete a pipeline on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. To see which \
                     routes and pipelines use it, read `GET \
                     /api/areas/{area}/pipelines/{id}/connections` first. The pipeline is deleted \
                     even if something still uses it, and `errors` then says what is broken.",
                    delete_pipeline,
                ),
        )
        .route(
            "/api/areas/{area}/samples",
            Methods::new().get(
                "List an area's samples",
                "Leave out `branch` to read main. `records` is how many records the sample has, \
                 and `source` is the source they stand for. `written` is when the sample was \
                 last saved, in seconds since the Unix epoch. `captured` is when its records \
                 were captured or pasted. If a file cannot be read, the answer is 500. `errors` \
                 then names the file, and the samples from the other files are still listed.",
                list_samples,
            ),
        )
        .route(
            "/api/areas/{area}/samples/{id}",
            Methods::new()
                .get(
                    "Read a sample and its records",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. \
                     Each of `rows` is a record, with its `values` in the order of \
                     `columns`. A column with a `value` has that value in every row, and \
                     the rows leave it out. A 404 with a commit means that the commit does \
                     not have the sample.",
                    get_sample,
                )
                .put(
                    "Create or replace a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send \
                     the whole sample, with `columns` and `rows` in the form GET returns \
                     them. A sample has from 1 to 1000 records. The ID in the path wins \
                     over the ID in the body. A test of the sample fails when the number \
                     of records changes.",
                    put_sample,
                )
                .delete(
                    "Delete a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. The sample's \
                     tests cannot run without it. Delete them as well, as they will otherwise remain.",
                    delete_sample,
                ),
        )
        .route(
            "/api/areas/{area}/undo",
            Methods::new().post(
                "Undo a branch's changes to one object or file",
                "Name a work branch in `branch`. Main cannot be edited directly. The \
                 object goes back to how it was when the branch left main, in a new \
                 commit. An object that the branch added is removed. For a sample, a \
                 test, a lookup file or a file that cannot be read, send only `path`, \
                 its path in the area, such as `samples/example.json`. If nothing \
                 changed, the answer is 409.",
                undo,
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
    branch: Option<String>,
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
        let area = area.ok_or_else(|| {
            Envelope::<Save>::refused(Refusal::internal("Route is missing an area parameter")).into_response()
        })?;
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
    ) -> Envelope<Save> {
        blocking_answer(move || {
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
    repo: PathBuf,
    /// The branch this resolved to, which is `main` for one nobody has saved on.
    pub branch: String,
    pub commit: String,
    prefix: String,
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
    branch: String,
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
        ) {
            Ok(git::Committed::At(commit)) => Ok(commit),
            Ok(git::Committed::Unchanged) => Ok(self.parent.clone()),
            Ok(git::Committed::Moved(now)) => Err(moved_since_you_loaded_it(&self.parent, now.as_deref())),
            Err(e) => Err(e.into()),
        }
    }

    /// Sets the files the next `save` commits beside the config, each named relative to the bundle. The save judges
    /// the config with them, so a table is checked against a file this save adds.
    pub(crate) fn stage(&mut self, files: Vec<git::FileEdit>) {
        // Once per Writing: a second staging would replace the first.
        debug_assert!(self.staged.is_empty(), "a Writing stages once");
        self.staged = files;
    }

    fn in_repo(&self, edits: Vec<git::FileEdit>) -> Vec<git::FileEdit> {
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
        ) {
            Ok(git::Committed::At(commit)) => Ok(commit),
            Ok(git::Committed::Unchanged) => Ok(self.parent.clone()),
            Ok(git::Committed::Moved(now)) => Err(moved_since_you_loaded_it(&self.parent, now.as_deref())),
            Err(e) => Err(e.into()),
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
#[derive(Debug, Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Save {
    /// The commit this save produced, so the editor can send it as its base on the next one.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    /// Present when the branch moved: what the editor had and where the branch went.
    #[serde(skip_serializing_if = "Option::is_none")]
    conflict: Option<Conflict>,
}

impl Save {
    /// The commit this save produced, when it was written.
    pub(crate) fn commit(&self) -> Option<&str> {
        self.commit.as_deref()
    }

    pub(crate) fn done(commit: String) -> Envelope<Save> {
        Save::done_with(commit, Vec::new())
    }

    /// A save that was written, with the problems it added to the bundles it reaches, which the author sees as
    /// warnings.
    pub(crate) fn done_with(commit: String, added: Vec<config_file::ValidationError>) -> Envelope<Save> {
        let save = Save {
            commit: Some(commit),
            conflict: None,
        };
        Envelope::with(
            save,
            StatusCode::OK,
            added.iter().map(ApiError::from_validation).collect(),
        )
    }

    /// A save that was not written, with the two commits when the branch moving is why.
    pub(crate) fn refused(not_written: NotWritten) -> Envelope<Save> {
        let NotWritten { refusal, conflict } = not_written;
        Envelope::with(Save { commit: None, conflict }, refusal.status, refusal.errors)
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

fn json_bytes<T: serde::Serialize>(value: &T) -> Vec<u8> {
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
fn added_errors(writing: &Writing, edits: &[git::FileEdit]) -> Result<Vec<config_file::ValidationError>, Refusal> {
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

/// The bundles judged last, by what they hold. A bundle's problems follow from its files and this build alone, so a
/// judgment kept is never stale: a save judges only what it changed, and a page reads what the last save judged.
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
    ) -> Envelope<Save> {
        let old = self.read();

        let mut file = old.file.clone();
        mutate(&mut file);

        let mut edits = match self.edits(&file, &old, touches) {
            Ok(edits) => edits,
            Err(e) => return Envelope::refused(e),
        };
        edits.extend(self.staged.iter().cloned());
        let added = match added_errors(self, &self.in_repo(edits.clone())) {
            Ok(added) => added,
            Err(e) => return Envelope::refused(e),
        };
        match self.commit(edits, message, author) {
            Ok(commit) => Save::done_with(commit, added),
            Err(e) => Save::refused(e),
        }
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
    ) -> Result<(Vec<git::FileEdit>, Vec<config_file::ValidationError>), Envelope<Save>> {
        use config_file::Part;
        let going = written.ids();
        let refused = |e: Refusal| Envelope::refused(e);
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
                Err(e) => return Err(refused(Refusal::internal(e.to_string()))),
            }
        }

        let mut from_edits = self.edits(&from, &old_from, Touches::Every).map_err(refused)?;
        let mut to_edits = to.edits(&into, &old_to, Touches::Every).map_err(refused)?;
        to_edits.extend(lookups);

        let path =
            |p: Result<String, config_file::BundleError>| p.map_err(|e| refused(Refusal::invalid(e.to_string())));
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
        let added = added_errors(self, &edits).map_err(refused)?;
        Ok((edits, added))
    }

    /// Commits `edits` from [`Writing::move_edits`] in one commit, answering the problems they add.
    pub(crate) fn commit_move(
        &self,
        (edits, added): (Vec<git::FileEdit>, Vec<config_file::ValidationError>),
        message: &str,
        author: &Actor,
    ) -> Envelope<Save> {
        match self.commit_in_repo(edits, message, author) {
            Ok(commit) => Save::done_with(commit, added),
            Err(e) => Save::refused(e),
        }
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

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Config {
    config: Option<FileConfig>,
    /// The commit this was read at. An editor sends it back on the save, and a save is refused if the branch has
    /// moved past it.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

fn unreadable_errors(raw: &RawBundle) -> Vec<ApiError> {
    raw.unreadable
        .iter()
        .map(|(path, message)| ApiError::new(format!("{path}: {message}")))
        .collect()
}

fn open_for_read(branch: &str, scope: &str) -> Result<Reading, Refusal> {
    Reading::open(branch, scope)
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct ConfigQuery {
    #[serde(flatten)]
    branch: BranchQuery,
    /// A commit to read at instead of the branch's tip (`Reading::open_commit_in`).
    at: Option<String>,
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

async fn get_config(AxPath(area): AxPath<String>, Query(q): Query<ConfigQuery>) -> Envelope<Config> {
    blocking_answer(move || config_in(&leader_data_dir(), &area, &q)).await
}

fn config_in(data_dir: &Path, area: &str, q: &ConfigQuery) -> Envelope<Config> {
    let reading = match q.open_in(data_dir, area) {
        Ok(reading) => reading,
        Err(e) => return Envelope::refused(e),
    };
    let raw = reading.raw();
    let mut errors = unreadable_errors(&raw);
    errors.extend(errors_of_read(&reading).iter().map(ApiError::from_validation));
    let status = read_status(&raw.unreadable);
    Envelope::with(
        Config {
            config: Some(raw.file),
            commit: Some(reading.commit),
        },
        status,
        errors,
    )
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
) -> Option<Envelope<Save>> {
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
) -> Envelope<Save> {
    let message = match body.message_in(&at.area) {
        Ok(message) => message,
        Err(refusal) => return Envelope::refused(refusal),
    };
    if let Some(sources) = &body.sources
        && let Some(refused) = refuse_unlisted_source_certificates(&state, sources).await
    {
        return refused;
    }
    at.save(actor, Touches::Every, message, |file| body.apply(file)).await
}

async fn put_destinations(
    State(state): State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(destinations): Json<Vec<DestinationDto>>,
) -> Envelope<Save> {
    let named = (destinations.iter())
        .flat_map(|d| {
            d.certificates()
                .into_iter()
                .map(|(_, name)| (format!("destination {:?}", d.id), name))
        })
        .collect();
    if let Some(refused) = refuse_unlisted_certificates(&state, named).await {
        return refused;
    }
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
) -> Option<Envelope<Save>> {
    if named.is_empty() {
        return None;
    }
    let store = state.store.clone();
    let listed = blocking(move || {
        let records = store.list_secrets().map_err(|e| e.to_string())?;
        Ok::<_, String>(
            records
                .into_iter()
                .filter(|r| r.certificate)
                .map(|r| r.name)
                .collect::<Vec<_>>(),
        )
    })
    .await;
    let listed = match listed {
        Ok(listed) => listed,
        Err(e) => return Some(Envelope::refused(Refusal::internal(e))),
    };
    let unlisted: Vec<ApiError> = (named.into_iter())
        .filter(|(_, name)| !listed.contains(name))
        .map(|(what, name)| {
            ApiError::new(format!(
                "{what} names the certificate {name:?}, which is not in Admin → Certificates. Choose one from the list"
            ))
        })
        .collect();
    (!unlisted.is_empty()).then(|| Envelope::refused(Refusal::all(StatusCode::UNPROCESSABLE_ENTITY, unlisted)))
}

/// What a PEM says about itself, so the editor can show a subject and an expiry beside the field it was pasted
/// into. The leader reads it because `leader::tls` already does; a second implementation in the browser would
/// drift from the one that decides whether a certificate is usable.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct DescribeRequest {
    pub pem: String,
}

#[derive(serde::Serialize, Default, schemars::JsonSchema)]
pub(crate) struct DescribeResponse {
    pub certificates: Vec<crate::leader::tls::Described>,
}

/// Refused with why the PEM could not be read, in the words the save would use.
async fn describe_certificates(Json(req): Json<DescribeRequest>) -> Envelope<DescribeResponse> {
    crate::leader::tls::describe_each(req.pem.as_bytes(), "this")
        .map(|certificates| DescribeResponse { certificates })
        .map_err(Refusal::invalid)
        .into()
}

async fn put_grok_patterns(
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(patterns): Json<Vec<config_file::GrokPatternDto>>,
) -> Envelope<Save> {
    at.save(actor, Touches::GrokPatterns, "edit grokPatterns".into(), |file| {
        file.grok_patterns = patterns
    })
    .await
}

async fn put_schemas(
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(schemas): Json<Vec<config_file::SchemaDto>>,
) -> Envelope<Save> {
    at.save(actor, Touches::Schemas, "edit schemas".into(), |file| {
        file.schemas = schemas
    })
    .await
}

/// A table as the editor sends it. A CSV table may carry its file's new text in `contents`, which is committed under
/// `lookups/` in the same commit as the table and never stored in the table itself.
#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct LookupTableEdit {
    #[serde(flatten)]
    table: LookupTableDto,
    contents: Option<String>,
}

async fn put_lookup_tables(
    State(state): State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Json(tables): Json<Vec<LookupTableEdit>>,
) -> Envelope<Save> {
    let saved = blocking_answer(move || {
        at.open()
            .map_or_else(Save::refused, |writing| save_lookup_tables(writing, tables, &actor))
    })
    .await;
    // A table's contents are stored as an upload is, so retention runs after it as after an upload.
    crate::leader::prune_lookups(&state).await;
    saved
}

fn save_lookup_tables(mut writing: Writing, edits: Vec<LookupTableEdit>, author: &Actor) -> Envelope<Save> {
    let (repo, prefix) = (writing.repo().to_path_buf(), writing.prefix().to_string());
    let (mut tables, contents): (Vec<_>, Vec<_>) = edits.into_iter().map(|e| (e.table, e.contents)).unzip();
    let mut files = Vec::new();
    for (i, text) in contents.into_iter().enumerate() {
        let Some(text) = text else { continue };
        let naming = match own_file(&tables[i].id) {
            // Another table naming that path, or a file under it, would have its rows changed under it.
            Some(own)
                if !tables.iter().enumerate().any(|(j, t)| {
                    j != i
                        && t.source
                            .file()
                            .is_some_and(|p| *p == own || p.starts_with(&format!("{own}/")))
                }) =>
            {
                Naming::AsGiven
            }
            _ => Naming::ByContent,
        };
        match with_contents(&repo, &prefix, &mut tables[i], text, naming) {
            Ok(file) => files.push(file),
            Err(e) => {
                let message = format!("lookup table {:?}: {}", tables[i].id, e.message());
                return Envelope::refused(Refusal::new(e.status, message));
            }
        }
    }
    writing.stage(files);
    writing.save(Touches::LookupTables, "edit lookupTables", author, |file| {
        file.lookup_tables = tables
    })
}

/// The path a table's rows are saved at: one per table, so each save rewrites the same pointer and git's history of
/// that path is the table's. `None` for an id that is not a file name as it stands: cleaning it could give two ids
/// one path, and two branches could each add one.
fn own_file(id: &str) -> Option<config_file::LookupPath> {
    let name = format!("{id}.csv");
    (sanitize_filename(&name) == name).then(|| format!("{}/{name}", config_file::LOOKUPS_DIR).try_into().ok())?
}

/// Points `table` at `text`, put in `repo`'s store as the file of the bundle at `prefix`, and answers its pointer.
fn with_contents(
    repo: &Path,
    prefix: &str,
    table: &mut LookupTableDto,
    text: String,
    naming: Naming,
) -> Result<git::FileEdit, Refusal> {
    let LookupSourceDto::Csv { path, delimiter } = &mut table.source else {
        return Err(Refusal::invalid("only a csv table carries `contents`"));
    };
    let delimiter = config_file::to_byte(delimiter, "delimiter").map_err(Refusal::invalid)?;
    let stored_error = |e: std::io::Error| Refusal::internal(format!("couldn't store the file: {e}"));
    let mut incoming = crate::lookup::store::Incoming::new(repo).map_err(stored_error)?;
    std::io::Write::write_all(&mut incoming, text.as_bytes()).map_err(stored_error)?;
    let stored = store_lookup_file(repo, prefix, &format!("{}.csv", table.id), incoming, delimiter, naming)?;
    *path = Some(stored.path);
    Ok(stored.edit)
}

/// A lookup file named in the store, ready for the save that points a table at it.
pub(crate) struct StoredLookup {
    /// Where a table names it: `lookups/<name>`, relative to its bundle.
    pub path: config_file::LookupPath,
    /// The pointer to commit at `path`.
    pub edit: git::FileEdit,
}

/// How a stored lookup file's pointer is named in the bundle.
pub(crate) enum Naming {
    /// `filename` itself, replacing whatever pointer is there.
    AsGiven,
    /// `filename` behind the start of the file's hash, so it replaces nothing but the same bytes.
    ByContent,
}

/// Names `incoming` in `repo`'s store as the file `filename` of the bundle at `prefix`, reading a CSV with `delimiter`.
/// Blocking.
pub(crate) fn store_lookup_file(
    repo: &Path,
    prefix: &str,
    filename: &str,
    incoming: crate::lookup::store::Incoming,
    delimiter: u8,
    naming: Naming,
) -> Result<StoredLookup, Refusal> {
    let pointer = incoming.finish(None).map_err(|e| Refusal::internal(e.to_string()))?;
    // Recorded before anything can refuse it, so that a file this leaves in the store is one retention counts.
    let name = format!("{prefix}/{}", sanitize_filename(filename));
    crate::leader::lookups::record_upload(repo, &pointer.oid, &name)
        .map_err(|e| Refusal::internal(format!("couldn't store the upload: {e}")))?;
    // An upload is named by content, not by a counter: a counter restarts at zero with the process, so the next
    // upload of a file called the same thing would silently overwrite a committed one that some other table still
    // names. Two uploads of the same bytes are the same file, which is the one collision worth having.
    let unique_name = match naming {
        Naming::AsGiven => sanitize_filename(filename),
        Naming::ByContent => format!("{}-{}", &pointer.oid[..16], sanitize_filename(filename)),
    };

    // A CSV is read whole here, so a file a table could not load is refused before anything names it.
    if !unique_name.to_ascii_lowercase().ends_with(".mmdb") {
        let stored = crate::lookup::store::path_of(repo, &pointer.oid);
        crate::lookup::store::map(&stored)
            .map_err(|e| crate::lookup::LookupError(e.to_string()))
            .and_then(|map| crate::lookup::csv_columns(&unique_name, &map, delimiter))
            .map_err(|e| Refusal::invalid(format!("couldn't read it as a lookup table: {e}")))?;
    }

    // Relative to the bundle that will name it: the same commit is checked out at a different absolute path on the
    // leader and on every worker, so an absolute path here would resolve nowhere on a worker.
    let path = config_file::LookupPath::try_from(format!("{}/{unique_name}", config_file::LOOKUPS_DIR))
        .map_err(Refusal::internal)?;
    let edit = git::FileEdit {
        path: path.to_string(),
        content: Some(pointer.text().into_bytes()),
    };
    Ok(StoredLookup { path, edit })
}

/// Only characters safe in a filename everywhere; the rest become `_`.
fn sanitize_filename(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned.starts_with('.') {
        format!("upload{cleaned}")
    } else {
        cleaned
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct LookupFileQuery {
    #[serde(flatten)]
    read: ConfigQuery,
    path: String,
}

/// A CSV lookup file's text, for the editor to page, search and change, and the commit it was read at.
async fn get_lookup_file(
    AxPath(area): AxPath<String>,
    Query(q): Query<LookupFileQuery>,
) -> Result<LookupFileText, Refusal> {
    blocking(move || lookup_text_in(&leader_data_dir(), &area, &q)).await
}

/// A CSV lookup file, mapped and checked to be UTF-8, and the commit it was read at.
#[derive(Debug)]
pub(crate) struct LookupFileText {
    map: memmap2::Mmap,
    commit: String,
}

/// [`LookupFileText`] as it is sent.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct SentText<'a> {
    text: &'a str,
    commit: &'a str,
}

/// The text is written into the answer from the mapped file as it is sent, so the leader holds no copy of it.
impl IntoResponse for LookupFileText {
    fn into_response(self) -> Response {
        let body = streamed(move |out| {
            let text = std::str::from_utf8(&self.map).map_err(std::io::Error::other)?;
            let commit = &self.commit;
            Ok(Envelope::ok(SentText { text, commit }).write_json(out)?)
        });
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

impl Shaped for LookupFileText {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        Envelope::<SentText>::shape(types, shapes);
    }
}

fn lookup_text_in(data_dir: &Path, area: &str, q: &LookupFileQuery) -> Result<LookupFileText, Refusal> {
    let (file, commit) = read_lookup_file_in(data_dir, area, q)?;
    let map = file.map().map_err(|e| Refusal::internal(e.to_string()))?;
    std::str::from_utf8(&map).map_err(|e| {
        Refusal::invalid(format!(
            "`{}` is not UTF-8 text, so it cannot be edited as a table: {e}",
            q.path
        ))
    })?;
    Ok(LookupFileText { map, commit })
}

/// A lookup file at the branch's current commit or at `at`, and that commit. Only a path in `lookups/` is read.
fn read_lookup_file_in(data_dir: &Path, area: &str, q: &LookupFileQuery) -> Result<(LookupFile, String), Refusal> {
    let path = &config_file::LookupPath::try_from(q.path.clone()).map_err(Refusal::invalid)?;
    let reading = q.read.open_in(data_dir, area)?;
    let at = format!("{}/{path}", reading.prefix);
    if git::open_tree(&reading.repo, &reading.commit)?.size(&at)?.is_none() {
        let missing = format!("lookup file `{path}` is not in commit {}", reading.commit);
        return Err(Refusal::not_found(missing));
    }
    let file = reading
        .at()
        .lookup(path)
        .map_err(|e| Refusal::not_found(e.to_string()))?;
    Ok((file, reading.commit))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct MmdbQuery {
    #[serde(flatten)]
    file: LookupFileQuery,
    ip: Option<String>,
}

/// What an MMDB file says about itself.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MmdbInfo {
    database_type: String,
    build_epoch: u64,
    ip_version: u16,
    languages: Vec<String>,
    networks: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// The record for the `ip` asked for: null when no network has it, and absent when none was asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    record: Option<serde_json::Value>,
}

/// The file is read-only here.
async fn get_lookup_mmdb(AxPath(area): AxPath<String>, Query(q): Query<MmdbQuery>) -> Envelope<MmdbInfo> {
    blocking_answer(move || mmdb_info_in(&leader_data_dir(), &area, &q).into()).await
}

/// Surveys by the stored file's hash. A survey walks the whole trie, so each file is walked once per process.
static SURVEYS: std::sync::LazyLock<crate::sync::Mutex<std::collections::HashMap<String, Survey>>> =
    std::sync::LazyLock::new(Default::default);

/// The MMDB file `q` names, opened, and its survey.
fn surveyed_mmdb(data_dir: &Path, area: &str, q: &LookupFileQuery) -> Result<(MmdbTable, Survey), Refusal> {
    let (file, _) = read_lookup_file_in(data_dir, area, q)?;
    let internal = |e: String| Refusal::internal(e);
    let oid = file.pointer().map_err(|e| internal(e.to_string()))?.map(|p| p.oid);
    let map = file.map().map_err(|e| internal(e.to_string()))?;
    let table = MmdbTable::from_map(&q.path, map).map_err(|e| Refusal::invalid(e.to_string()))?;
    // Only a stored file has a hash to key the cache by; a file committed raw is surveyed each time.
    let cached = oid.as_ref().and_then(|oid| SURVEYS.lock().get(oid).cloned());
    let survey = match cached {
        Some(survey) => survey,
        None => table.survey().map_err(|e| internal(e.to_string()))?,
    };
    if let Some(oid) = oid {
        SURVEYS.lock().insert(oid, survey.clone());
    }
    Ok((table, survey))
}

fn mmdb_info_in(data_dir: &Path, area: &str, q: &MmdbQuery) -> Result<MmdbInfo, Refusal> {
    let ip: Option<std::net::IpAddr> = (q.ip.as_deref())
        .map(|ip| {
            ip.trim()
                .parse()
                .map_err(|_| Refusal::invalid(format!("{ip:?} is not an IP address")))
        })
        .transpose()?;
    let (table, survey) = surveyed_mmdb(data_dir, area, &q.file)?;
    let meta = table.metadata();
    let record = |ip| {
        let record = table.find(ip)?;
        record.decode::<serde_json::Value>().ok().flatten()
    };
    Ok(MmdbInfo {
        database_type: meta.database_type.clone(),
        build_epoch: meta.build_epoch,
        ip_version: meta.ip_version,
        languages: meta.languages.clone(),
        networks: survey.networks,
        description: meta.description.get("en").cloned(),
        record: ip.map(|ip| record(ip).unwrap_or_default()),
    })
}

/// What a file-backed lookup table is read as.
#[derive(serde::Deserialize, Clone, Copy, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub(crate) enum LookupFileKind {
    Csv,
    Mmdb,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct LookupColumnsQuery {
    #[serde(flatten)]
    file: LookupFileQuery,
    #[serde(rename = "type")]
    kind: LookupFileKind,
    /// A CSV's delimiter, one character; a comma when absent.
    delimiter: Option<String>,
}

/// The columns a lookup step can read from a lookup file: a CSV's header row, or every path an MMDB file's records
/// give a value at. `guessed` gives each one the type its values are guessed to have, as a table's `fields` would.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct LookupColumns {
    columns: Vec<String>,
    guessed: Vec<GuessedColumn>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct GuessedColumn {
    name: String,
    #[serde(rename = "type")]
    ty: String,
}

async fn get_lookup_columns(
    AxPath(area): AxPath<String>,
    Query(q): Query<LookupColumnsQuery>,
) -> Envelope<LookupColumns> {
    blocking_answer(move || columns_in(&leader_data_dir(), &area, &q).into()).await
}

fn columns_in(data_dir: &Path, area: &str, q: &LookupColumnsQuery) -> Result<LookupColumns, Refusal> {
    let columns = match q.kind {
        LookupFileKind::Mmdb => surveyed_mmdb(data_dir, area, &q.file)?.1.paths,
        LookupFileKind::Csv => {
            let delimiter =
                config_file::to_byte(q.delimiter.as_deref().unwrap_or(","), "delimiter").map_err(Refusal::invalid)?;
            let (file, _) = read_lookup_file_in(data_dir, area, &q.file)?;
            let map = file.map().map_err(|e| Refusal::internal(e.to_string()))?;
            crate::lookup::csv_columns(&q.file.path, &map, delimiter).map_err(|e| Refusal::invalid(e.to_string()))?
        }
    };
    let guessed = |column: crate::lookup::Guessed| GuessedColumn {
        ty: column.ty.to_string(),
        name: column.name,
    };
    Ok(LookupColumns {
        columns: columns.iter().map(|c| c.name.clone()).collect(),
        guessed: columns.into_iter().map(guessed).collect(),
    })
}

// -- pipelines --------------------------------------------------------------

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Pipelines {
    pipelines: Vec<PipelineDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

async fn list_pipelines(AxPath(area): AxPath<String>, Query(branch): Query<BranchQuery>) -> Envelope<Pipelines> {
    let q = ConfigQuery { branch, at: None };
    blocking_answer(move || pipelines_in(&leader_data_dir(), &area, &q)).await
}

/// The area's pipelines, read as [`config_in`] reads the whole area, with the same problems beside them, at the same
/// status.
fn pipelines_in(data_dir: &Path, area: &str, q: &ConfigQuery) -> Envelope<Pipelines> {
    let read = config_in(data_dir, area, q);
    let body = Pipelines {
        pipelines: read.body.config.map(|file| file.pipelines).unwrap_or_default(),
        commit: read.body.commit,
    };
    Envelope::with(body, read.status, read.errors)
}

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Pipeline {
    pipeline: Option<PipelineDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

async fn get_pipeline(
    AxPath((area, id)): AxPath<(String, String)>,
    Query(q): Query<ConfigQuery>,
) -> Envelope<Pipeline> {
    blocking_answer(move || pipeline_in(&leader_data_dir(), &area, &id, &q)).await
}

/// Pipeline `id` as `q` reads the area. Missing, it answers not found with the commit read, which a read that failed
/// does not: a caller comparing two commits tells "not there yet" from "could not look".
fn pipeline_in(data_dir: &Path, area: &str, id: &str, q: &ConfigQuery) -> Envelope<Pipeline> {
    let reading = match q.open_in(data_dir, area) {
        Ok(reading) => reading,
        Err(e) => return Envelope::refused(e),
    };
    let raw = reading.raw();
    match raw.file.pipelines.iter().find(|p| p.id == id).cloned() {
        Some(pipeline) => Envelope::ok(Pipeline {
            pipeline: Some(pipeline),
            commit: Some(reading.commit),
        }),
        None => {
            let mut errors = vec![ApiError::new(format!("no pipeline {id:?}"))];
            errors.extend(unreadable_errors(&raw));
            let body = Pipeline {
                pipeline: None,
                commit: Some(reading.commit),
            };
            Envelope::with(body, StatusCode::NOT_FOUND, errors)
        }
    }
}

/// Create-or-replace by the stable `{id}`. Display names may repeat or change; the path owns the identity.
async fn put_pipeline(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
    Json(pipeline): Json<PipelineDto>,
) -> Envelope<Save> {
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
) -> Envelope<Save> {
    blocking_answer(move || {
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

// -- POST /api/areas/{area}/undo ---------------------------------------------

/// A section an object is undone in, as the editor names it.
#[derive(Clone, Copy, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Section {
    Sources,
    Destinations,
    Routes,
    LookupTables,
    GrokPatterns,
    Schemas,
    Pipelines,
}

impl Section {
    fn touches(self) -> Touches {
        match self {
            Section::Sources => Touches::Sources,
            Section::Destinations => Touches::Destinations,
            Section::Routes => Touches::Routes,
            Section::LookupTables => Touches::LookupTables,
            Section::GrokPatterns => Touches::GrokPatterns,
            Section::Schemas => Touches::Schemas,
            Section::Pipelines => Touches::OnlyPipelines,
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Section::Sources => "source",
            Section::Destinations => "destination",
            Section::Routes => "route",
            Section::LookupTables => "lookup table",
            Section::GrokPatterns => "grok pattern",
            Section::Schemas => "schema",
            Section::Pipelines => "pipeline",
        }
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "send a known `section` and its `id`, or a `path`, and no other field"
)]
pub(crate) enum UndoRequest {
    Object {
        section: Section,
        id: String,
    },
    /// A file no section owns, by its path within the bundle.
    File {
        path: String,
    },
}

/// Puts one object, or one file no section owns, back the way it was where the branch left `main`, as one save on
/// the branch.
async fn undo(Extension(actor): Extension<Actor>, at: Addressed, Json(req): Json<UndoRequest>) -> Envelope<Save> {
    blocking_answer(move || undo_in(&leader_data_dir(), &at.branch, at.base, &at.area, req, &actor)).await
}

/// `now` with the object `id` as `was` holds it, after the object it followed there, or removed when `was` has
/// none. `None` when neither holds it.
struct PutBack<T> {
    objects: Vec<T>,
    /// Whether the undo leaves the section as it is: the object is the same, and where it was.
    same: bool,
    /// Its `name`, else its id.
    name: String,
    /// The copy the undo restores. `None` when it removes the object.
    restored: Option<T>,
}

fn put_back<T: serde::Serialize + Clone>(was: &[T], now: &[T], id: &str, id_of: fn(&T) -> &str) -> Option<PutBack<T>> {
    let as_json = |object: &T| serde_json::to_value(object).expect("a config_file DTO always serializes");
    let at_base = was.iter().position(|o| id_of(o) == id);
    let at_tip = now.iter().position(|o| id_of(o) == id);
    let shown = at_base.map(|i| &was[i]).or(at_tip.map(|i| &now[i]))?;
    let name = match as_json(shown).get("name").and_then(|n| n.as_str()) {
        Some(name) => name.to_string(),
        None => id.to_string(),
    };
    let mut objects = now.to_vec();
    if let Some(t) = at_tip {
        objects.remove(t);
    }
    if let Some(b) = at_base {
        // Order is meaning in some sections -- routes are tried in it -- so it goes back after the nearest
        // object that preceded it and is still there, or first when none is.
        let after = was[..b]
            .iter()
            .rev()
            .find_map(|o| objects.iter().position(|p| id_of(p) == id_of(o)));
        objects.insert(after.map_or(0, |i| i + 1), was[b].clone());
    }
    let same = objects.iter().map(as_json).eq(now.iter().map(as_json));
    Some(PutBack {
        objects,
        same,
        name,
        restored: at_base.map(|b| was[b].clone()),
    })
}

/// The file at `path`, relative to the repository, in `commit`; `None` where the commit has none.
fn blob_at(repo: &Path, commit: &str, path: &str) -> Result<Option<Vec<u8>>, git::GitError> {
    git::read_blobs(repo, commit, &[path.to_string()]).map(|mut blobs| blobs.remove(0))
}

/// `put_back` written into `now`: whether that left it as it was, and the object's name.
fn put_back_into<T: serde::Serialize + Clone>(
    was: &[T],
    now: &mut Vec<T>,
    id: &str,
    id_of: fn(&T) -> &str,
) -> Option<(bool, String)> {
    let p = put_back(was, now, id, id_of)?;
    *now = p.objects;
    Some((p.same, p.name))
}

fn undo_in(
    data_dir: &Path,
    branch: &str,
    base: Option<String>,
    scope: &str,
    req: UndoRequest,
    author: &Actor,
) -> Envelope<Save> {
    let mut writing = match Writing::open_in(data_dir, branch, base.as_deref(), scope) {
        Ok(writing) => writing,
        Err(e) => return Save::refused(e),
    };
    let repo = writing.repo().to_path_buf();
    match git::branch_exists(&repo, branch) {
        Ok(true) => {}
        Ok(false) => {
            return Envelope::refused(Refusal::conflict(format!(
                "{branch:?} has no saves, so there is nothing to undo"
            )));
        }
        Err(e) => return Envelope::refused(e),
    }
    let left_at = match git::branch_base(&repo, branch) {
        Ok(left_at) => left_at,
        Err(e) => return Envelope::refused(e),
    };
    let (section, id) = match req {
        UndoRequest::Object { section, id } => (section, id),
        UndoRequest::File { path } => return undo_file_in(data_dir, branch, scope, &writing, &left_at, &path, author),
    };
    let id = id.as_str();
    let was = match Reading::open_commit_in(data_dir, branch, scope, &left_at) {
        Ok(reading) => reading.raw().file,
        Err(e) => return Envelope::refused(e),
    };
    let mut file = writing.read().file;

    let missing = || {
        Envelope::refused(Refusal::not_found(format!(
            "there is no {} {id:?} on {branch:?} or where it left {}",
            section.noun(),
            git::MAIN_BRANCH
        )))
    };
    let mut files = Vec::new();
    let found = match section {
        Section::Sources => put_back_into(&was.sources, &mut file.sources, id, |o| &o.id),
        Section::Destinations => put_back_into(&was.destinations, &mut file.destinations, id, |o| &o.id),
        Section::Routes => put_back_into(&was.routes, &mut file.routes, id, |o| &o.id),
        Section::GrokPatterns => put_back_into(&was.grok_patterns, &mut file.grok_patterns, id, |o| &o.id),
        Section::Schemas => put_back_into(&was.schemas, &mut file.schemas, id, |o| &o.id),
        Section::Pipelines => put_back_into(&was.pipelines, &mut file.pipelines, id, |o| &o.id),
        Section::LookupTables => match put_back(&was.lookup_tables, &file.lookup_tables, id, |o| &o.id) {
            Some(p) => {
                // The table names its file, and the branch may have changed the bytes under the same name.
                if let Some(path) = p.restored.as_ref().and_then(|t| t.source.file()) {
                    let in_repo = format!("{}/{path}", writing.prefix());
                    let read = |commit: &str| blob_at(&repo, commit, &in_repo);
                    match (read(&left_at), read(&writing.parent)) {
                        (Ok(Some(then)), Ok(now)) if now.as_ref() != Some(&then) => files.push(git::FileEdit {
                            path: path.to_string(),
                            content: Some(then),
                        }),
                        (Ok(_), Ok(_)) => {}
                        (Err(e), _) | (_, Err(e)) => return Envelope::refused(e),
                    }
                }
                file.lookup_tables = p.objects;
                Some((p.same && files.is_empty(), p.name))
            }
            None => None,
        },
    };
    let Some((same, name)) = found else {
        return missing();
    };
    // A route has no name of its own: it goes by its `route_name`, on the side that still holds it.
    let name = match section {
        Section::Routes => (file.route_names().remove(id))
            .or_else(|| was.route_names().remove(id))
            .unwrap_or(name),
        _ => name,
    };
    // Messages quote an id or a name; a route's name reads as the phrase it is, as load messages give it.
    let shown = if matches!(section, Section::Routes) {
        name.clone()
    } else {
        format!("{name:?}")
    };
    if same {
        return Envelope::refused(Refusal::conflict(format!(
            "{} {shown} is as it was where {branch:?} left {}: there is nothing to undo",
            section.noun(),
            git::MAIN_BRANCH
        )));
    }

    // On the commit `file` was read from, so the save differs from it in this one section and in nothing a save in
    // between could have brought.
    writing.stage(files);
    let message = format!("undo changes to {} {name}", section.noun());
    writing.save(section.touches(), &message, author, |into| *into = file)
}

/// Puts `within`, a path in the scope's bundle, back as it was at `left_at`, or removes it where `left_at` has none.
///
/// Only a file no section owns -- a sample, a test, a lookup file -- or one that does not read at either end: a
/// section's objects go back one at a time, each judged as a save of its section is. The bytes it writes are the
/// ones `main` held there, so it is not refused for a file that does not read: putting such a file back is the point.
fn undo_file_in(
    data_dir: &Path,
    branch: &str,
    scope: &str,
    writing: &Writing,
    left_at: &str,
    within: &str,
    author: &Actor,
) -> Envelope<Save> {
    let path = format!("{}/{within}", writing.prefix);
    // A `..` would reach past the bundle the checks below read.
    if within
        .split('/')
        .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Envelope::refused(Refusal::invalid(format!("{path:?} is not a path within the bundle")));
    }
    let unowned = [
        config_file::SAMPLES_DIR,
        config_file::TESTS_DIR,
        config_file::LOOKUPS_DIR,
    ]
    .iter()
    .any(|dir| within.starts_with(&format!("{dir}/")));
    if !unowned && !does_not_load(&mut writing.files(), within) {
        let did_not_load = match Reading::open_commit_in(data_dir, branch, scope, left_at) {
            Ok(reading) => does_not_load(&mut reading.files(), within),
            Err(e) => return Envelope::refused(e),
        };
        if !did_not_load {
            return Envelope::refused(Refusal::invalid(format!(
                "{path} reads as objects: undo the changes to each object instead"
            )));
        }
    }
    let read = |commit: &str| blob_at(&writing.repo, commit, &path);
    let (then, now) = match (read(left_at), read(&writing.parent)) {
        (Ok(then), Ok(now)) => (then, now),
        (Err(e), _) | (_, Err(e)) => return Envelope::refused(e),
    };
    if then == now {
        return Envelope::refused(Refusal::conflict(format!(
            "{path} is as it was where {branch:?} left {}: there is nothing to undo",
            git::MAIN_BRANCH
        )));
    }
    if then.is_none()
        && let Err(e) = refuse_removing_manifest(writing, within, &path)
    {
        return Envelope::refused(e);
    }
    let edits = vec![git::FileEdit {
        path: within.to_string(),
        content: then,
    }];
    // Named as the save that made the change names it: `delete sample keep`.
    let stem = |dir: &str| within.strip_prefix(&format!("{dir}/"))?.strip_suffix(".json");
    let named = match (stem(config_file::SAMPLES_DIR), stem(config_file::TESTS_DIR)) {
        (Some(id), _) => format!("sample {id}"),
        (_, Some(id)) => format!("test {id}"),
        _ => format!("file {path}"),
    };
    match writing.commit(edits, &format!("undo changes to {named}"), author) {
        Ok(commit) => Save::done(commit),
        Err(e) => Save::refused(e),
    }
}

// -- samples ------------------------------------------------------------
//
// Records under a name (`config_file::sample`). A sample is a file in the bundle like any other, so it is written by
// one commit on a branch and a rollback restores the samples the previous deploy ran with. It is not part of the
// configuration a deployment loads, so a write skips `Writing::save`'s whole-bundle validation: no sample can make
// a bundle invalid, and refusing to save records because an unrelated pipeline is mid-edit would be answering for
// the wrong thing.

#[derive(Debug, Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Samples {
    samples: Vec<config_file::SampleSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

#[derive(Debug, Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Sample {
    #[serde(skip_serializing_if = "Option::is_none")]
    sample: Option<config_file::SampleDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

/// Fill in when each of `samples`, as `reading` listed them, was last written.
fn fill_written(reading: &Reading, samples: &mut [config_file::SampleSummary]) -> Result<(), Refusal> {
    let in_repo = |s: &config_file::SampleSummary| format!("{}/{}", reading.prefix, s.path);
    let paths: Vec<String> = samples.iter().map(in_repo).collect();
    let written = git::last_changed(&reading.repo, &reading.commit, &paths)?;
    for sample in samples {
        sample.written = written.get(&in_repo(sample)).copied();
    }
    Ok(())
}

async fn list_samples(AxPath(area): AxPath<String>, Query(q): Query<BranchQuery>) -> Envelope<Samples> {
    let branch = q.name().to_string();
    let read = blocking(move || {
        let reading = open_for_read(&branch, &area)?;
        let (mut samples, unreadable) = config_file::list_samples(&mut reading.files());
        fill_written(&reading, &mut samples)?;
        Ok::<_, Refusal>((samples, unreadable, reading.commit))
    })
    .await;
    match read {
        Ok((samples, unreadable, commit)) => {
            let status = read_status(&unreadable);
            let errors = (unreadable.into_iter())
                .map(|(path, message)| ApiError::new(format!("{path}: {message}")))
                .collect();
            let body = Samples {
                samples,
                commit: Some(commit),
            };
            Envelope::with(body, status, errors)
        }
        Err(e) => Envelope::refused(e),
    }
}

/// A sample at the branch's tip, or at the commit `at` names.
async fn get_sample(AxPath((area, id)): AxPath<(String, String)>, Query(q): Query<ConfigQuery>) -> Envelope<Sample> {
    let read = blocking(move || {
        let reading = q.open_in(&leader_data_dir(), &area)?;
        let sample =
            config_file::read_sample(&mut reading.files(), &id).map_err(|e| Refusal::internal(e.to_string()))?;
        Ok::<_, Refusal>((sample, reading.commit))
    })
    .await;
    match read {
        Ok((Some(sample), commit)) => Envelope::ok(Sample {
            sample: Some(sample),
            commit: Some(commit),
        }),
        Ok((None, commit)) => {
            let body = Sample {
                sample: None,
                commit: Some(commit),
            };
            let errors = vec![ApiError::new("there is no sample by that name on this branch")];
            Envelope::with(body, StatusCode::NOT_FOUND, errors)
        }
        Err(e) => Envelope::refused(e),
    }
}

/// Create-or-replace by the `{id}` in the path, which is the sample's id whatever the body says.
async fn put_sample(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
    Json(mut sample): Json<config_file::SampleDto>,
) -> Envelope<Save> {
    sample.id = id;
    if let Err(message) = config_file::refuse_sample_size(sample.table.rows.len()) {
        return Envelope::refused(Refusal::invalid(message));
    }
    blocking_answer(move || {
        let message = format!("save sample {}", sample.name);
        at.open().map_or_else(Save::refused, |writing| {
            write_sample_file(
                writing,
                &sample.id,
                Some(config_file::sample_bytes(&sample)),
                &message,
                &actor,
            )
        })
    })
    .await
}

/// Removing it from the branch. The blob stays reachable in history, which is what makes a rollback restore it.
async fn delete_sample(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
) -> Envelope<Save> {
    blocking_answer(move || {
        let message = format!("delete sample {id}");
        at.open().map_or_else(Save::refused, |writing| {
            write_sample_file(writing, &id, None, &message, &actor)
        })
    })
    .await
}

/// `Err` naming the existing sample when `path` already holds one whose id differs from `id`. `slugify` can put two
/// different ids at one path (`config_file::bundle::slugify`), and a commit overwrites unconditionally, so this is
/// the one place either save learns about the other.
///
/// `content` is what the caller is about to write: `None` is a delete, which never collides -- there is nothing left
/// to protect once the file is gone. `files` must read the same base commit the write itself lands on, so the check
/// and the write agree on what is there.
pub(crate) fn refuse_sample_collision(
    files: &mut dyn config_file::FileSet,
    path: &str,
    id: &str,
    content: &Option<Vec<u8>>,
) -> Result<(), String> {
    refuse_slug_collision(files, path, id, content, "sample", |bytes| {
        serde_json::from_slice::<config_file::SampleDto>(bytes)
            .ok()
            .map(|s| s.id)
    })
}

/// The same for a test, which shares the slug rule and everything under it.
pub(crate) fn refuse_test_collision(
    files: &mut dyn config_file::FileSet,
    path: &str,
    id: &str,
    content: &Option<Vec<u8>>,
) -> Result<(), String> {
    refuse_slug_collision(files, path, id, content, "test", |bytes| {
        serde_json::from_slice::<config_file::TestDto>(bytes).ok().map(|t| t.id)
    })
}

/// What refuses a write whose slug is already held by a different id, for one kind of bundle file.
type RefuseCollision = fn(&mut dyn config_file::FileSet, &str, &str, &Option<Vec<u8>>) -> Result<(), String>;

/// `id_of` reads back what a file of this kind calls itself. `None` is a file that does not parse as one, which
/// occupies the slug just the same.
fn refuse_slug_collision(
    files: &mut dyn config_file::FileSet,
    path: &str,
    id: &str,
    content: &Option<Vec<u8>>,
    kind: &str,
    id_of: fn(&[u8]) -> Option<String>,
) -> Result<(), String> {
    if content.is_none() {
        return Ok(());
    }
    let existing = match files.read(path) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Ok(()),
        // The write itself will surface a read failure; this check only refuses a proven collision.
        Err(_) => return Ok(()),
    };
    match id_of(&existing) {
        // An unreadable file is not a license to destroy it: the slug is occupied either way.
        None => Err(format!(
            "{path} already holds a file that is not a readable {kind} -- rename this one"
        )),
        Some(other) if other != id => Err(format!("`{other}` and `{id}` both save as {path} -- rename one")),
        Some(_) => Ok(()),
    }
}

/// One commit setting `samples/<slug>.json` to `content`, or removing it when that is `None`.
fn write_sample_file(
    writing: Writing,
    id: &str,
    content: Option<Vec<u8>>,
    message: &str,
    author: &Actor,
) -> Envelope<Save> {
    match config_file::sample_path(id) {
        Ok(path) => write_one_file(writing, path, id, content, message, author, refuse_sample_collision),
        Err(e) => Envelope::refused(Refusal::invalid(e.to_string())),
    }
}

/// One commit setting `tests/<slug>.json` to `content`, or removing it when that is `None`.
pub(crate) fn write_test_file(
    writing: Writing,
    id: &str,
    content: Option<Vec<u8>>,
    message: &str,
    author: &Actor,
) -> Envelope<Save> {
    match config_file::test_path(id) {
        Ok(path) => write_one_file(writing, path, id, content, message, author, refuse_test_collision),
        Err(e) => Envelope::refused(Refusal::invalid(e.to_string())),
    }
}

/// One commit over one bundle file the deployment does not read, so no whole-bundle validation runs -- see the
/// section comment above.
fn write_one_file(
    writing: Writing,
    path: String,
    id: &str,
    content: Option<Vec<u8>>,
    message: &str,
    author: &Actor,
    refuse: RefuseCollision,
) -> Envelope<Save> {
    if let Err(e) = refuse(&mut writing.files(), &path, id, &content) {
        return Envelope::refused(Refusal::conflict(e));
    }
    match writing.commit(vec![git::FileEdit { path, content }], message, author) {
        Ok(commit) => Save::done(commit),
        Err(e) => Save::refused(e),
    }
}

// -- /api/areas/{area}/unreadable, /api/areas/{area}/files/{*path} -------------
//
// A file the lenient read could not parse has no page to edit it on, so it is edited as text. Only a file the read
// names is reachable here, which keeps these routes from opening any other file in the repository.

/// One file that does not load, by its path in the repository.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UnreadableFile {
    path: String,
    why: String,
    /// False for a group's `system.json`: it is what makes the subtree a group, so removing it breaks the group.
    deletable: bool,
}

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Unreadable {
    files: Vec<UnreadableFile>,
    /// The commit this was read at, which a write of a listed file sends back. Absent when the read failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

/// Every file of a bundle that does not load, by its path within the bundle, with why: what the lenient read
/// skipped, and the samples the library skipped. A directory that could not be listed is not among them, since it
/// is not a file there is anything to open.
fn unreadable_in_bundle(files: &mut dyn config_file::FileSet) -> Vec<(String, String)> {
    let skipped = config_file::read_raw_from(files).unreadable;
    let samples = config_file::list_samples(files).1;
    skipped
        .into_iter()
        .filter(|(path, _)| !path.ends_with('/'))
        .chain(samples.into_iter().filter(|(path, _)| path != config_file::SAMPLES_DIR))
        .collect()
}

/// The files of `prefix`'s bundle in `unreadable`. A file with two problems is listed once, with both.
fn unreadable_files_of(prefix: &str, unreadable: &[(String, String)]) -> Vec<UnreadableFile> {
    let mut files: Vec<UnreadableFile> = Vec::new();
    for (path, why) in unreadable {
        let full = format!("{prefix}/{path}");
        match files.iter_mut().find(|f| f.path == full) {
            Some(listed) => listed.why = format!("{}; {why}", listed.why),
            None => files.push(UnreadableFile {
                deletable: prefix == config_file::SHARED_DIR || path != "system.json",
                path: full,
                why: why.clone(),
            }),
        }
    }
    files
}

/// What `scope` runs that does not load: its own files, and for a group `shared/`'s as well. With the commit they
/// were read at.
#[cfg(test)]
fn unreadable_in(data_dir: &Path, branch: &str, scope: &str) -> Result<(Vec<UnreadableFile>, String), Refusal> {
    unreadable_of(Reading::open_in(data_dir, branch, scope)?)
}

/// `unreadable_in`, of a scope already opened: at a branch's tip, or at a commit a review compares.
fn unreadable_of(reading: Reading) -> Result<(Vec<UnreadableFile>, String), Refusal> {
    let mut files = unreadable_files_of(&reading.prefix, &unreadable_in_bundle(&mut reading.files()));
    if reading.prefix != config_file::SHARED_DIR {
        let shared = reading.sibling(config_file::SHARED_DIR)?;
        files.extend(unreadable_files_of(
            &shared.prefix,
            &unreadable_in_bundle(&mut shared.files()),
        ));
    }
    Ok((files, reading.commit))
}

/// What does not load at the branch's tip, or at the commit `at` names.
async fn get_unreadable(AxPath(area): AxPath<String>, Query(q): Query<ConfigQuery>) -> Envelope<Unreadable> {
    let read = move || {
        let (files, commit) = unreadable_of(q.open_in(&leader_data_dir(), &area)?)?;
        Ok::<_, Refusal>(Unreadable {
            files,
            commit: Some(commit),
        })
    };
    blocking(read).await.into()
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileBody {
    text: String,
}

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct File {
    path: String,
    text: String,
    /// The commit `text` was read at, which the write sends back. Absent when the read failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

/// Whether `within` is a file of `files` that does not load.
fn does_not_load(files: &mut dyn config_file::FileSet, within: &str) -> bool {
    unreadable_in_bundle(files).iter().any(|(p, _)| p == within)
}

/// `Err` when removing `within` would remove a group's manifest, which is what makes its directory a group.
fn refuse_removing_manifest(writing: &Writing, within: &str, path: &str) -> Result<(), Refusal> {
    if writing.prefix != config_file::SHARED_DIR && within == "system.json" {
        return Err(Refusal::invalid(format!(
            "{path} is what makes its directory a worker group: deleting it breaks the worker group -- edit it instead"
        )));
    }
    Ok(())
}

/// Refuses `within` unless it is a file of `files` that does not load.
fn refuse_unlisted(
    files: &mut dyn config_file::FileSet,
    within: &str,
    path: &str,
    branch: &str,
) -> Result<(), Refusal> {
    if does_not_load(files, within) {
        return Ok(());
    }
    Err(Refusal::not_found(format!(
        "{path} is not a file that fails to load on {branch} -- only those are edited as text"
    )))
}

/// The text of `within`, a path in `area`'s bundle, and the commit it was read at.
fn read_listed_file(data_dir: &Path, branch: &str, area: &str, within: &str) -> Result<(String, String), Refusal> {
    let reading = Reading::open_in(data_dir, branch, area)?;
    let path = &format!("{}/{within}", reading.prefix);
    refuse_unlisted(&mut reading.files(), within, path, branch)?;
    match config_file::FileSet::read(&mut reading.files(), within) {
        Ok(Some(bytes)) => Ok((String::from_utf8_lossy(&bytes).into_owned(), reading.commit)),
        Ok(None) => Err(Refusal::not_found(format!("{path} is not on {branch}"))),
        Err(e) => Err(Refusal::internal(format!("{path}: {e}"))),
    }
}

async fn get_file(AxPath((area, within)): AxPath<(String, String)>, Query(q): Query<BranchQuery>) -> Envelope<File> {
    let path = within.clone();
    let read = blocking(move || read_listed_file(&leader_data_dir(), q.name(), &area, &within)).await;
    match read {
        Ok((text, commit)) => Envelope::ok(File {
            path,
            text,
            commit: Some(commit),
        }),
        Err(e) => {
            let Refusal { status, errors, .. } = e;
            let body = File {
                path,
                ..File::default()
            };
            Envelope::with(body, status, errors)
        }
    }
}

async fn put_file(
    Extension(actor): Extension<Actor>,
    AxPath((_, within)): AxPath<(String, String)>,
    at: Addressed,
    Json(body): Json<FileBody>,
) -> Envelope<Save> {
    blocking_answer(move || {
        let content = Some(body.text.into_bytes());
        at.open().map_or_else(Save::refused, |writing| {
            write_listed_file(writing, &within, content, &actor)
        })
    })
    .await
}

async fn delete_file(
    Extension(actor): Extension<Actor>,
    AxPath((_, within)): AxPath<(String, String)>,
    at: Addressed,
) -> Envelope<Save> {
    blocking_answer(move || {
        at.open().map_or_else(Save::refused, |writing| {
            write_listed_file(writing, &within, None, &actor)
        })
    })
    .await
}

/// One commit setting `within`, a path in `writing`'s bundle, to `content`, or removing it when that is `None`, if
/// the branch's read lists it as a file that does not load.
fn write_listed_file(writing: Writing, within: &str, content: Option<Vec<u8>>, author: &Actor) -> Envelope<Save> {
    let path = &format!("{}/{within}", writing.prefix);
    if let Err(e) = refuse_unlisted(&mut writing.files(), within, path, &writing.branch) {
        return Envelope::refused(e);
    }
    if content.is_none()
        && let Err(e) = refuse_removing_manifest(&writing, within, path)
    {
        return Envelope::refused(e);
    }
    let message = match content {
        Some(_) => format!("edit {path}"),
        None => format!("delete {path}"),
    };
    let edits = vec![git::FileEdit {
        path: within.to_string(),
        content,
    }];
    let added = match added_errors(&writing, &writing.in_repo(edits.clone())) {
        Ok(added) => added,
        Err(e) => return Envelope::refused(e),
    };
    match writing.commit(edits, &message, author) {
        Ok(commit) => Save::done_with(commit, added),
        Err(e) => Save::refused(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_file::{MetricsSourceDto, Part};
    use std::path::PathBuf;

    /// The shape the GUI places a save's error by (`api.ts`, `ApiError`).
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
    fn a_repo(label: &str) -> PathBuf {
        let data = temp_dir(label);
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).expect("a repository");
        git::ensure_main_commit(&repo).expect("a commit to branch from");
        data
    }

    /// A branch holding one of each kind of file that does not load -- a manifest `shared/` cannot parse, a group
    /// manifest of a version this build does not read, a pipeline that is not JSON -- beside a file that parses.
    fn a_repo_with_files_that_do_not_load(label: &str) -> PathBuf {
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

    /// A review lists what did not load at each end of a change, so a file a later commit fixed is still listed at
    /// the commit before it.
    #[test]
    fn a_file_a_later_commit_fixed_is_listed_at_the_commit_before() {
        let data = a_repo_with_files_that_do_not_load("unreadable-at");
        let broken = Reading::open_in(&data, "work", "west").unwrap().commit;
        let fix = git::FileEdit {
            path: "pipelines/x.json".to_string(),
            content: Some(br#"{"id": "x", "name": "x", "steps": []}"#.to_vec()),
        };
        let writing = Writing::open_in(&data, "work", None, "west").unwrap();
        writing.commit(vec![fix], "fix", &Actor::system()).unwrap();
        let at = |commit: Option<&str>| -> Vec<String> {
            let q: ConfigQuery = serde_json::from_value(serde_json::json!({ "branch": "work", "at": commit })).unwrap();
            unreadable_of(q.open_in(&data, "west").unwrap())
                .unwrap()
                .0
                .into_iter()
                .map(|f| f.path)
                .collect()
        };
        assert!(!at(None).contains(&"groups/west/pipelines/x.json".to_string()));
        assert!(at(Some(&broken)).contains(&"groups/west/pipelines/x.json".to_string()));
        std::fs::remove_dir_all(&data).ok();
    }

    fn listed(data: &Path, scope: &str) -> Vec<(String, bool)> {
        unreadable_in(data, "work", scope)
            .unwrap()
            .0
            .into_iter()
            .map(|f| (f.path, f.deletable))
            .collect()
    }

    #[test]
    fn a_group_lists_its_own_files_that_do_not_load_and_shared_s() {
        let data = a_repo_with_files_that_do_not_load("unreadable-list");

        let (files, commit) = unreadable_in(&data, "work", "west").unwrap();
        assert_eq!(commit, Reading::open_in(&data, "work", "west").unwrap().commit);
        let by_path: Vec<(&str, bool)> = files.iter().map(|f| (f.path.as_str(), f.deletable)).collect();
        assert_eq!(
            by_path,
            vec![
                ("groups/west/system.json", false),
                ("groups/west/pipelines/x.json", true),
                ("shared/system.json", true),
            ]
        );
        assert_eq!(files[0].why, config_file::LoadError::UnsupportedVersion(99).to_string());
        assert!(files[1].why.starts_with("invalid JSON:"), "{}", files[1].why);

        assert_eq!(listed(&data, "shared"), vec![("shared/system.json".to_string(), true)]);
        std::fs::remove_dir_all(&data).ok();
    }

    /// The pipeline list answers what a read of the whole area answers: its pipelines, its commit, and every problem
    /// beside them at the same status.
    #[test]
    fn a_pipeline_list_answers_as_the_area_s_read_does() {
        let data = a_repo_with_files_that_do_not_load("pipelines-listed");
        let work = read_of("work", None);
        let area = config_in(&data, "west", &work);
        let listed = pipelines_in(&data, "west", &work);
        assert_eq!(listed.status, area.status);
        assert!(!listed.errors.is_empty());
        assert_eq!(listed.errors, area.errors);
        assert_eq!(listed.body.commit, area.body.commit);
        assert_eq!(
            as_json(&listed.body.pipelines),
            as_json(&area.body.config.as_ref().map(|file| &file.pipelines))
        );

        let refused = pipelines_in(&data, ".hidden", &work);
        assert!(!refused.succeeded() && refused.body.commit.is_none() && refused.body.pipelines.is_empty());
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
    fn a_listed_file_is_read_and_written_as_text_and_leaves_the_list_once_it_loads() {
        let data = a_repo_with_files_that_do_not_load("unreadable-edit");
        let (path, within) = ("groups/west/pipelines/x.json", "pipelines/x.json");
        let (text, commit) = read_listed_file(&data, "work", "west", within).unwrap();
        assert_eq!(text, "{ broken");

        let fixed = serde_json::to_string(&PipelineDto {
            folder: None,
            id: "x".to_string(),
            name: "x".to_string(),
            steps: vec![],
            produces: vec![],
        })
        .unwrap();
        let stale = Some("0".repeat(40));
        let response = write_listed(&data, stale, "west", within, Some(fixed.clone().into_bytes()));
        assert!(
            !response.succeeded(),
            "a write against a commit the branch is not at is refused"
        );
        let response = write_listed(&data, Some(commit), "west", within, Some(fixed.into_bytes()));
        assert!(response.succeeded(), "saved: {response:?}");

        let still: Vec<String> = listed(&data, "west").into_iter().map(|(p, _)| p).collect();
        assert!(!still.iter().any(|p| p == path), "{still:?}");
        assert!(
            read_listed_file(&data, "work", "west", within).is_err(),
            "it loads now, so it is not listed"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A sample the library skips is listed with the rest, so it can be opened as text and deleted.
    #[test]
    fn a_sample_that_does_not_load_is_listed_and_can_be_deleted() {
        let data = a_repo("unreadable-sample");
        let path = "groups/west/samples/old.json";
        let writing = Writing::open_in(&data, "work", None, "west").unwrap();
        let old = git::FileEdit {
            path: "samples/old.json".to_string(),
            content: Some(br#"{"id": "old", "name": "old", "records": ["x"]}"#.to_vec()),
        };
        writing.commit(vec![old], "seed", &Actor::system()).unwrap();

        assert!(listed(&data, "west").contains(&(path.to_string(), true)));
        let within = "samples/old.json";
        assert!(
            read_listed_file(&data, "work", "west", within)
                .unwrap()
                .0
                .contains(r#"["x"]"#)
        );
        let response = write_listed(&data, None, "west", within, None);
        assert!(response.succeeded(), "deleted: {response:?}");
        assert!(!listed(&data, "west").iter().any(|(p, _)| p == path));
        std::fs::remove_dir_all(&data).ok();
    }

    /// Mending `shared/` while the group's own manifest still does not load is not refused for what that brings
    /// into view: only what a write introduces counts against it.
    #[test]
    fn a_listed_file_other_than_a_group_s_manifest_can_be_deleted() {
        let data = a_repo_with_files_that_do_not_load("unreadable-delete");
        let response = write_listed(&data, None, "shared", "system.json", None);
        assert!(response.succeeded(), "deleted: {response:?}");
        assert_eq!(
            listed(&data, "shared"),
            Vec::<(String, bool)>::new(),
            "shared/ has no manifest left to fail"
        );

        let response = write_listed(&data, None, "west", "system.json", None);
        assert!(!response.succeeded(), "a group's manifest is what makes it a group");
        assert!(
            listed(&data, "west")
                .iter()
                .any(|(p, _)| p == "groups/west/system.json")
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// Only a file the read names is reachable, so these routes open nothing else in the repository.
    #[test]
    fn a_file_that_loads_is_neither_read_nor_written_nor_deleted_as_text() {
        let data = a_repo_with_files_that_do_not_load("unreadable-unlisted");
        for (area, within) in [
            ("west", "sources.json"),
            ("west", "../west/pipelines/x.json"),
            ("west", ""),
            ("..", "README.md"),
        ] {
            assert!(read_listed_file(&data, "work", area, within).is_err(), "{within} read");
            for content in [Some(b"[]".to_vec()), None] {
                let response = write_listed(&data, None, area, within, content);
                assert!(!response.succeeded(), "{within} written: {response:?}");
            }
        }
        let reading = Reading::open_in(&data, "work", "west").unwrap();
        assert_eq!(
            config_file::FileSet::read(&mut reading.files(), "sources.json").unwrap(),
            Some(b"[]".to_vec()),
            "untouched"
        );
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
            let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
                Touches::OnlyPipelines,
                "save pipeline",
                &Actor::system(),
                |file| replace_pipeline(file, id, pipeline),
            );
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
        let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
            Touches::Routes,
            "add reference",
            &Actor::system(),
            |file| {
                file.sources.push(SourceDto {
                    folder: None,
                    id: "source-a".into(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                });
                file.routes.push(route);
            },
        );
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

        let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
            Touches::Sources,
            "a sources save",
            &Actor::system(),
            |file| {
                file.sources = vec![SourceDto {
                    folder: None,
                    id: "source-1".to_string(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                }]
            },
        );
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
        let response = Writing::open_in(&data, "work", None, "shared").unwrap().save(
            Touches::Every,
            "a rename",
            &Actor::system(),
            |file| {
                file.sources = vec![a_source("s2")];
                for route in &mut file.routes {
                    route.source = "s2".to_string();
                }
            },
        );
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
        let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
            Touches::Every,
            "exceptions",
            &Actor::system(),
            |file| file.on_exception = Some(exceptions.clone()),
        );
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
            let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
                Touches::Every,
                "a part",
                &Actor::system(),
                |file| body.apply(file),
            );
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

        let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
            Touches::Sources,
            "a sources save",
            &Actor::system(),
            |file| {
                file.sources = vec![SourceDto {
                    folder: None,
                    id: "source-1".to_string(),
                    kind: config_file::SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 10 }),
                }]
            },
        );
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
            let refused = writing.save(touches, "a save", &Actor::system(), |file| {
                let new = serde_json::json!([{ "id": "new", "name": "new", "steps": [] }]);
                file.pipelines = serde_json::from_value(new).unwrap();
                file.schemas = serde_json::from_value(serde_json::json!([{ "id": "new" }])).unwrap();
            });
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
            let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
                touches,
                "a save",
                &Actor::system(),
                mutate,
            );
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
        let response = Writing::open_in(&data, "work", None, "west").unwrap().save(
            Touches::OnlyManifest,
            "edit manifest",
            &Actor::system(),
            |file| body.apply(file),
        );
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

    /// Moves `id` from `from` to `to` with the least it takes.
    fn move_to(
        data: &Path,
        from: &str,
        to: &str,
        part: Part,
        id: &str,
    ) -> Envelope<crate::leader::api::moves::MoveAnswer> {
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
        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit");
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

        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit");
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
        let response = move_to(&data, "shared", "west", Part::Sample, "logins");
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

        let response = move_to(&data, "west", "east", Part::Source, "fw");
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
        let response = move_to(&data, "shared", "west", Part::Source, "fleet-audit");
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
        let response = move_to(&data, "shared", "west", Part::Source, "nowhere");
        assert_eq!(
            response.errors[0].message, "shared has no source \"nowhere\"",
            "{response:?}"
        );
        let response = move_to(&data, "shared", "shared", Part::Source, "fleet-audit");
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

    /// A sample is written and read back through the same commit machinery as any other bundle file, and the
    /// records that come out are the ones that went in.
    #[test]
    fn a_sample_round_trips_through_a_branch() {
        let data = a_repo("sample-roundtrip");
        let sample = config_file::SampleDto {
            id: "orders-west, ordinary hour".to_string(),
            name: "orders-west, ordinary hour".to_string(),
            source: Some("orders-west".to_string()),
            table: crate::heartbeat::CaptureBatch::pasted(vec![crate::io::raw_object(
                r#"{"order_id":"A-88120"}"#.to_string(),
            )]),
            unknown: Default::default(),
        };

        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let path = config_file::sample_path(&sample.id).unwrap();
        writing
            .commit(
                vec![git::FileEdit {
                    path,
                    content: Some(config_file::sample_bytes(&sample)),
                }],
                "save sample",
                &Actor::system(),
            )
            .expect("the sample lands");

        let reading = Reading::open_in(&data, "work", "shared").unwrap();
        let read = config_file::read_sample(&mut reading.files(), &sample.id)
            .unwrap()
            .expect("the sample reads back");
        // Stamped with the instant it was written at, which every run over it reads as `now()`.
        let at = read.table.instant().expect("a written sample says when it was taken");
        assert_eq!(read.table, sample.table.clone().stamped(at));
        assert_eq!(read.source.as_deref(), Some("orders-west"));

        let (mut listed, unreadable) = config_file::list_samples(&mut reading.files());
        fill_written(&reading, &mut listed).unwrap();
        assert!(unreadable.is_empty());
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].records, 1);
        let saved = git::log(&reading.repo, &reading.commit, 1).unwrap();
        assert_eq!(
            listed[0].written,
            Some(saved[0].time),
            "written when the leader saved it"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A deployment reads the files it names and every pipeline. A sample is neither, so committing one leaves what
    /// a worker would load untouched.
    #[test]
    fn a_sample_does_not_reach_a_deployment() {
        let data = a_repo("sample-not-deployed");
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        writing
            .commit(
                vec![git::FileEdit {
                    path: config_file::sample_path("some records").unwrap(),
                    content: Some(br#"{"id":"some records","name":"some records","columns":[{"name":"...","type":"variant"}],"rows":[{"values":[{"_raw":"{}"}]}]}"#.to_vec()),
                }],
                "save sample",
                &Actor::system(),
            )
            .expect("the sample lands");

        let reading = Reading::open_in(&data, "work", "shared").unwrap();
        let raw = reading.raw();
        assert!(raw.unreadable.is_empty(), "a sample is not read as configuration");
        assert!(raw.file.pipelines.is_empty(), "and not as a pipeline");
        std::fs::remove_dir_all(&data).ok();
    }

    fn sample(id: &str) -> config_file::SampleDto {
        config_file::SampleDto {
            id: id.to_string(),
            name: id.to_string(),
            source: None,
            table: crate::heartbeat::CaptureBatch::pasted(vec![]),
            unknown: Default::default(),
        }
    }

    /// `slugify` collapses "Orders: West" and "orders_WEST!" onto one file. Writing the second over the first would
    /// keep whichever went last with `ok: true`, and nothing anywhere would say the first sample had gone.
    #[test]
    fn a_sample_whose_id_slugs_onto_another_is_refused() {
        let data = a_repo("sample-collision");
        let west = sample("Orders: West");
        let path = config_file::sample_path(&west.id).unwrap();
        Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: path.clone(),
                    content: Some(config_file::sample_bytes(&west)),
                }],
                "save sample",
                &Actor::system(),
            )
            .expect("the first sample lands");

        let collide = sample("orders_WEST!");
        assert_eq!(
            config_file::sample_path(&collide.id).unwrap(),
            path,
            "both slug to one file"
        );
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let content = Some(config_file::sample_bytes(&collide));
        let err = refuse_sample_collision(&mut writing.files(), &path, &collide.id, &content)
            .expect_err("a different id at the same path is refused");
        assert!(err.contains("Orders: West") && err.contains("orders_WEST!"), "{err}");
        assert!(err.contains(&path), "{err}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Saving the same sample again -- its id unchanged -- is an ordinary update, not a collision.
    #[test]
    fn a_same_id_resave_is_not_refused() {
        let data = a_repo("sample-same-id-resave");
        let original = sample("orders-west");
        let path = config_file::sample_path(&original.id).unwrap();
        Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: path.clone(),
                    content: Some(config_file::sample_bytes(&original)),
                }],
                "save sample",
                &Actor::system(),
            )
            .expect("the sample lands");

        let mut updated = original;
        updated.table.rows.push(Default::default());
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let content = Some(config_file::sample_bytes(&updated));
        refuse_sample_collision(&mut writing.files(), &path, &updated.id, &content)
            .expect("the same id re-saving over itself is not a collision");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A delete never collides: there is nothing left at the path to protect once the content is `None`.
    #[test]
    fn a_delete_is_not_blocked_by_the_collision_check() {
        let data = a_repo("sample-delete-not-blocked");
        let original = sample("orders-west");
        let path = config_file::sample_path(&original.id).unwrap();
        Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: path.clone(),
                    content: Some(config_file::sample_bytes(&original)),
                }],
                "save sample",
                &Actor::system(),
            )
            .expect("the sample lands");

        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        refuse_sample_collision(&mut writing.files(), &path, "some other id", &None)
            .expect("deleting is never refused as a collision");
        std::fs::remove_dir_all(&data).ok();
    }

    /// An existing file that does not parse as a sample is treated as occupied: an unreadable file is not a license
    /// to destroy it.
    #[test]
    fn an_unparseable_existing_file_is_treated_as_occupied() {
        let data = a_repo("sample-unparseable");
        let path = config_file::sample_path("orders-west").unwrap();
        Writing::open_in(&data, "work", None, "shared")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: path.clone(),
                    content: Some(b"not json".to_vec()),
                }],
                "seed a broken file",
                &Actor::system(),
            )
            .expect("the broken file lands");

        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let content = Some(config_file::sample_bytes(&sample("orders-west")));
        let err = refuse_sample_collision(&mut writing.files(), &path, "orders-west", &content)
            .expect_err("an unreadable file is not a license to destroy it");
        assert!(err.contains(&path), "{err}");
        std::fs::remove_dir_all(&data).ok();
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

    // -- lookup files ----------------------------------------------------

    /// A repository whose `work` branch holds `files` in `shared/`, each in the lookup store and committed as its
    /// pointer, as an upload leaves it.
    fn a_repo_holding(label: &str, files: &[(&str, &[u8])]) -> PathBuf {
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

    fn query(path: &str) -> LookupFileQuery {
        LookupFileQuery {
            // Where `a_repo_holding` seeds its files.
            read: ConfigQuery {
                branch: BranchQuery {
                    branch: Some("work".to_string()),
                },
                at: None,
            },
            path: path.to_string(),
        }
    }

    /// Each query of a lookup file reads `branch` and `at` as any config read does, and `path`; the MMDB query also reads
    /// `ip`.
    #[test]
    fn a_lookup_files_address_names_its_branch_and_commit() {
        let uri: axum::http::Uri = "/x?branch=work&at=c0ffee&path=lookups%2Fa.csv&ip=10.0.0.1"
            .parse()
            .unwrap();
        let axum::extract::Query(q) = axum::extract::Query::<MmdbQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.file.read.branch.name(), "work");
        assert_eq!(q.file.read.at.as_deref(), Some("c0ffee"));
        assert_eq!(
            (q.file.path.as_str(), q.ip.as_deref()),
            ("lookups/a.csv", Some("10.0.0.1"))
        );
        let uri: axum::http::Uri = "/x?at=c0ffee&path=lookups%2Fa.csv&type=csv".parse().unwrap();
        let axum::extract::Query(q) = axum::extract::Query::<LookupColumnsQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(q.file.read.at.as_deref(), Some("c0ffee"));
        assert_eq!(q.file.read.branch.name(), git::MAIN_BRANCH);
    }

    /// A review compares a file a change replaced with the one it replaced it with, so the old one is read at the
    /// commit that still names it.
    #[test]
    fn a_lookup_file_a_later_commit_removed_is_read_at_one_that_holds_it() {
        let data = a_repo_holding("lookup-at", &[("lookups/a.csv", b"ip,host\n")]);
        let held = Reading::open_in(&data, "work", "shared").unwrap().commit;
        let writing = Writing::open_in(&data, "work", None, "shared").unwrap();
        let removed = git::FileEdit {
            path: "lookups/a.csv".to_string(),
            content: None,
        };
        writing.commit(vec![removed], "remove", &Actor::system()).unwrap();
        let work = |at: Option<&str>| {
            let mut q = query("lookups/a.csv");
            q.read.at = at.map(str::to_string);
            q
        };
        lookup_text_in(&data, config_file::SHARED_DIR, &work(None)).expect_err("gone at the tip");
        assert_eq!(
            lookup_text_in(&data, config_file::SHARED_DIR, &work(Some(&held)))
                .unwrap()
                .map[..],
            *b"ip,host\n"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// The answer is the whole file's text and the commit it was read at, with `ok` and `errors` as every answer has;
    /// a file that is not text is refused with 422 instead of answered 200.
    #[tokio::test]
    async fn a_lookup_file_answers_its_text_and_commit() {
        let data = a_repo_holding(
            "lookup-answer",
            &[
                ("lookups/a.csv", b"ip,host\n10.0.0.1,\"a \\\"b\\\"\"\n"),
                ("lookups/b.bin", b"\xff"),
            ],
        );
        let commit = Reading::open_in(&data, "work", "shared").unwrap().commit;
        let answer = |path| lookup_text_in(&data, config_file::SHARED_DIR, &query(path)).into_response();
        let read = answer("lookups/a.csv");
        assert_eq!(read.status(), StatusCode::OK);
        let body = axum::body::to_bytes(read.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"ok": true, "errors": [], "text": "ip,host\n10.0.0.1,\"a \\\"b\\\"\"\n", "commit": commit})
        );
        assert_eq!(
            answer("lookups/b.bin").status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "refused before the answer starts"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_lookup_file_is_read_from_lookups_and_nowhere_else() {
        let data = a_repo_holding(
            "lookup-read",
            &[("lookups/a.csv", b"ip,host\n"), ("lookups/b.bin", b"\xff")],
        );
        assert_eq!(
            lookup_text_in(&data, config_file::SHARED_DIR, &query("lookups/a.csv"))
                .unwrap()
                .map[..],
            *b"ip,host\n"
        );
        for refused in ["system.json", "lookups/../system.json", "/etc/passwd", "lookups/b.bin"] {
            lookup_text_in(&data, config_file::SHARED_DIR, &query(refused)).expect_err(refused);
        }
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn an_mmdb_shows_its_metadata_its_networks_and_a_probe() {
        let data = a_repo_holding(
            "lookup-mmdb",
            &[(
                "lookups/city.mmdb",
                include_bytes!("../../lookup/test-data/test-city.mmdb"),
            )],
        );
        let info = |ip: Option<&str>| {
            let q = MmdbQuery {
                file: query("lookups/city.mmdb"),
                ip: ip.map(str::to_string),
            };
            mmdb_info_in(&data, config_file::SHARED_DIR, &q).map(|info| serde_json::to_value(info).unwrap())
        };
        let started = std::time::Instant::now();
        let all = info(None).unwrap();
        eprintln!("walked {} networks in {:?}", all["networks"], started.elapsed());
        assert!(all["networks"].as_u64() > Some(0) && all["databaseType"].is_string() && all.get("record").is_none());
        assert!(info(Some("10.1.5.5")).unwrap()["record"].is_object(), "a hit");
        assert!(info(Some("8.8.8.8")).unwrap()["record"].is_null(), "a miss");
        assert!(
            info(Some("10.1.5"))
                .expect_err("not an IP")
                .message()
                .contains("10.1.5")
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A CSV's columns are its header row, read with the table's delimiter; an MMDB's are the paths its survey
    /// finds. Each is guessed a type. A file that is neither is refused with its reason.
    #[test]
    fn a_lookup_files_columns_are_read_from_the_file() {
        let data = a_repo_holding(
            "lookup-columns",
            &[
                ("lookups/hosts.csv", b"ip;host;port\n10.0.0.1;web;443\n"),
                (
                    "lookups/city.mmdb",
                    include_bytes!("../../lookup/test-data/test-city.mmdb"),
                ),
            ],
        );
        let columns = |path: &str, kind, delimiter: Option<&str>| {
            columns_in(
                &data,
                config_file::SHARED_DIR,
                &LookupColumnsQuery {
                    file: query(path),
                    kind,
                    delimiter: delimiter.map(str::to_string),
                },
            )
            .map(|columns| serde_json::to_value(columns).unwrap())
        };
        let csv = columns("lookups/hosts.csv", LookupFileKind::Csv, Some(";")).unwrap();
        assert_eq!(csv["columns"], serde_json::json!(["ip", "host", "port"]));
        assert_eq!(
            csv["guessed"],
            serde_json::json!([
                { "name": "ip", "type": "str" },
                { "name": "host", "type": "str" },
                { "name": "port", "type": "i64" },
            ])
        );
        let comma = columns("lookups/hosts.csv", LookupFileKind::Csv, None).unwrap();
        assert_eq!(
            comma["columns"],
            serde_json::json!(["ip;host;port"]),
            "a comma when none is named"
        );
        let mmdb = columns("lookups/city.mmdb", LookupFileKind::Mmdb, None).unwrap();
        let paths = mmdb["columns"].as_array().unwrap();
        assert!(paths.contains(&"country.iso_code".into()), "{paths:?}");
        let guessed = mmdb["guessed"].as_array().unwrap();
        assert!(
            guessed.contains(&serde_json::json!({ "name": "country.iso_code", "type": "str" })),
            "{guessed:?}"
        );
        assert!(columns("lookups/hosts.csv", LookupFileKind::Mmdb, None).is_err());
        assert!(columns("lookups/nosuch.csv", LookupFileKind::Csv, None).is_err());
        std::fs::remove_dir_all(&data).ok();
    }

    fn save_hosts(data: &Path, contents: &str) -> Envelope<Save> {
        let edit =
            serde_json::json!({ "id": "hosts", "type": "csv", "path": "", "delimiter": ";", "contents": contents });
        let edits = vec![serde_json::from_value(edit).unwrap()];
        save_lookup_tables(
            Writing::open_in(data, "work", None, "shared").unwrap(),
            edits,
            &Actor::system(),
        )
    }

    /// A lookup-table save to an area that is not one is refused as every save is, before its contents are read:
    /// no commit, the area's reason, and nothing moved to carry a change over from.
    #[test]
    fn a_lookup_table_save_to_an_area_that_is_not_one_is_refused_like_any_save() {
        let data = a_repo("lookup-no-scope");
        let edit = serde_json::json!({ "id": "hosts", "type": "csv", "path": "", "delimiter": ";", "contents": "x" });
        // As `put_lookup_tables` answers it.
        let refused = Writing::open_in(&data, "work", None, "../escaped").map_or_else(Save::refused, |writing| {
            save_lookup_tables(writing, vec![serde_json::from_value(edit).unwrap()], &Actor::system())
        });
        assert!(!refused.succeeded());
        assert!(
            refused.errors[0].message.contains("../escaped"),
            "{}",
            refused.errors[0].message
        );
        assert!(refused.body.commit.is_none() && refused.body.conflict.is_none());
        std::fs::remove_dir_all(&data).ok();
    }

    /// The file and the table that names it land in one commit, and a pipeline that looks the table up is compiled
    /// against the new file, which its parent does not hold.
    #[test]
    fn a_csv_saved_with_its_contents_is_one_commit_even_when_a_pipeline_reads_it() {
        let pipeline = br#"{"id": "p", "name": "p", "steps": [
            {"id": "e", "type": "eval", "assignments": [{"target": "ip", "expr": "\"10.0.0.1\""}]},
            {"id": "l", "type": "lookup", "input": "ip", "table": "hosts", "matchKind": "exact", "keyColumn": "ip",
             "outputs": ["host"]}]}"#;
        let tables = br#"[{"id": "hosts", "type": "csv", "path": "lookups/old.csv", "delimiter": ";"}]"#;
        let data = a_repo("lookup-contents");
        commit_to(
            &data,
            "work",
            &[
                ("pipelines/p.json", pipeline.to_vec()),
                ("lookup-tables.json", tables.to_vec()),
                ("lookups/old.csv", b"ip;host\n".to_vec()),
            ],
        );
        let saved = save_hosts(&data, "ip;host\n10.0.0.1;web\n");
        assert!(saved.succeeded(), "{saved:?}");

        let log = git::log(&git::repo_path(&data), "work", 10).unwrap();
        assert_eq!(log.len(), 3, "main's first commit, the seed, and this save");
        let raw = Reading::open_in(&data, "work", "shared").unwrap().raw();
        let path = raw.file.lookup_tables[0].source.file().unwrap();
        assert_eq!(&**path, "lookups/hosts.csv");
        for file in [
            "shared/lookup-tables.json",
            "shared/lookups/hosts.csv",
            "shared/lookups/old.csv",
        ] {
            assert!(log[0].files.iter().any(|f| f == file), "{file} in {:?}", log[0].files);
        }
        let tree = git::read_blobs(
            &git::repo_path(&data),
            &log[0].commit,
            &["shared/lookups/old.csv".to_string()],
        )
        .unwrap();
        assert_eq!(tree, vec![None], "the file the table no longer names is gone");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Each save rewrites the table's one pointer, so the branch holds no file that nothing names.
    #[test]
    fn saving_a_table_again_rewrites_its_own_file() {
        let data = a_repo("lookup-contents-again");
        assert!(save_hosts(&data, "ip;host\n10.0.0.1;web\n").succeeded());
        let saved = save_hosts(&data, "ip;host\n10.0.0.1;db\n");
        assert!(saved.succeeded(), "{saved:?}");

        let repo = git::repo_path(&data);
        let log = git::log(&repo, "work", 10).unwrap();
        assert_eq!(log[0].files, ["shared/lookups/hosts.csv"], "only the pointer changed");
        let files: Vec<String> = git::list_tree(&repo, &log[0].commit, "shared/lookups")
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(files, ["hosts.csv"]);
        std::fs::remove_dir_all(&data).ok();
    }

    /// The rows a save replaces in place are judged against the commit before it, so a pipeline the new rows break
    /// is reported as added rather than read as broken already.
    #[test]
    fn rows_that_break_a_lookup_are_answered_though_saved_in_place() {
        let pipeline = br#"{"id": "p", "name": "p", "steps": [
            {"id": "e", "type": "eval", "assignments": [{"target": "ip", "expr": "\"10.0.0.1\""}]},
            {"id": "l", "type": "lookup", "input": "ip", "table": "hosts", "matchKind": "exact", "keyColumn": "ip",
             "outputs": ["host"]}]}"#;
        let data = a_repo("lookup-contents-break");
        commit_to(&data, "work", &[("pipelines/p.json", pipeline.to_vec())]);
        let first = save_hosts(&data, "ip;host\n10.0.0.1;web\n");
        assert!(first.succeeded(), "{first:?}");

        let saved = save_hosts(&data, "ip;owner\n10.0.0.1;web\n");
        assert!(saved.succeeded(), "{saved:?}");
        assert!(
            !saved.errors.is_empty(),
            "the lookup reads a column the new rows dropped"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// An id that is not a file name as it stands, or one whose path holds another table's file, is saved by
    /// content: two ids must never share a path.
    #[test]
    fn a_table_with_no_path_of_its_own_is_saved_by_content() {
        let data = a_repo("lookup-contents-odd");
        commit_to(
            &data,
            "work",
            &[(
                "lookup-tables.json",
                br#"[{"id": "under", "type": "csv", "path": "lookups/b.csv/rows.csv", "delimiter": ";"}]"#.to_vec(),
            )],
        );
        let table = |id: &str, contents: Option<&str>| {
            let mut t =
                serde_json::json!({ "id": id, "type": "csv", "path": "lookups/b.csv/rows.csv", "delimiter": ";" });
            if let Some(c) = contents {
                t["path"] = "".into();
                t["contents"] = c.into();
            }
            serde_json::from_value(t).unwrap()
        };
        let edits = vec![
            table("under", None),
            table("a b", Some("ip;host\n")),
            table("b", Some("ip;host\n")),
        ];
        let saved = save_lookup_tables(
            Writing::open_in(&data, "work", None, "shared").unwrap(),
            edits,
            &Actor::system(),
        );
        assert!(saved.succeeded(), "{saved:?}");

        let raw = Reading::open_in(&data, "work", "shared").unwrap().raw();
        let paths: Vec<_> = raw.file.lookup_tables.iter().filter_map(|t| t.source.file()).collect();
        assert_eq!(&**paths[0], "lookups/b.csv/rows.csv");
        assert!(paths[1].ends_with("-a_b.csv"), "{paths:?}");
        assert!(paths[2].ends_with("-b.csv"), "{paths:?}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A table whose own file another table names leaves that table's rows alone.
    #[test]
    fn a_table_whose_file_another_names_is_saved_by_content() {
        let tables = br#"[{"id": "other", "type": "csv", "path": "lookups/hosts.csv", "delimiter": ";"}]"#;
        let data = a_repo("lookup-contents-shared");
        commit_to(
            &data,
            "work",
            &[
                ("lookup-tables.json", tables.to_vec()),
                ("lookups/hosts.csv", b"ip;host\n".to_vec()),
            ],
        );
        let other = serde_json::json!({ "id": "other", "type": "csv", "path": "lookups/hosts.csv", "delimiter": ";" });
        let hosts = serde_json::json!({ "id": "hosts", "type": "csv", "path": "", "delimiter": ";",
                                        "contents": "ip;host\n10.0.0.1;web\n" });
        let edits = vec![
            serde_json::from_value(other).unwrap(),
            serde_json::from_value(hosts).unwrap(),
        ];
        let saved = save_lookup_tables(
            Writing::open_in(&data, "work", None, "shared").unwrap(),
            edits,
            &Actor::system(),
        );
        assert!(saved.succeeded(), "{saved:?}");

        let raw = Reading::open_in(&data, "work", "shared").unwrap().raw();
        let paths: Vec<_> = raw.file.lookup_tables.iter().filter_map(|t| t.source.file()).collect();
        assert_eq!(&**paths[0], "lookups/hosts.csv");
        assert!(paths[1].ends_with("-hosts.csv"), "{paths:?}");
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_csv_whose_contents_do_not_parse_is_refused_by_name() {
        let data = a_repo("lookup-contents-bad");
        let refused = save_hosts(&data, "");
        assert!(
            !refused.succeeded() && refused.errors[0].message.contains("\"hosts\""),
            "{refused:?}"
        );
        assert!(!git::branch_exists(&git::repo_path(&data), "work").unwrap());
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
        let response = Writing::open_in(&data, "work", None, "shared").unwrap().save(
            Touches::OnlyManifest,
            "edit manifest",
            &Actor::system(),
            |file| body.apply(file),
        );
        assert!(response.succeeded(), "saved: {response:?}");

        let raw = Reading::open_in(&data, "work", "shared").unwrap().raw();
        assert!(raw.unreadable.is_empty(), "{:?}", raw.unreadable);
        assert_eq!(raw.files_at, 4);
        assert_eq!(raw.file.lookup_tables[0].id, "hosts");
        std::fs::remove_dir_all(&data).ok();
    }

    // -- reading at a commit, and undo -------------------------------------

    /// Commits `files` into `shared/` on `branch`, which starts at `main` if it has no saves. `main` too, which no
    /// `Writing` moves: it is how a test has somebody deploy.
    fn commit_to(data: &Path, branch: &str, files: &[(&str, Vec<u8>)]) -> String {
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

    fn a_source(id: &str) -> SourceDto {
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
    fn pipeline_p(expr: Option<&str>) -> PipelineDto {
        let steps = match expr {
            Some(expr) => {
                serde_json::json!([{"id": "e", "type": "eval", "assignments": [{"target": "x", "expr": expr}]}])
            }
            None => serde_json::json!([]),
        };
        serde_json::from_value(serde_json::json!({"id": "p", "name": "p", "steps": steps})).unwrap()
    }

    fn as_json<T: serde::Serialize>(value: &T) -> serde_json::Value {
        serde_json::to_value(value).unwrap()
    }

    /// `main` holding source `s1`, routes `r1`, `r2`, `r3` and pipeline `p`; no `work` yet.
    fn main_with_routes(label: &str) -> PathBuf {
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

    /// `write_listed_file` as the handlers call it: on `work` at `base`, in `area`.
    fn write_listed(
        data: &Path,
        base: Option<String>,
        area: &str,
        within: &str,
        content: Option<Vec<u8>>,
    ) -> Envelope<Save> {
        Writing::open_in(data, "work", base.as_deref(), area).map_or_else(Save::refused, |writing| {
            write_listed_file(writing, within, content, &Actor::system())
        })
    }

    fn save_work(data: &Path, touches: Touches, mutate: impl FnOnce(&mut FileConfig)) {
        let response =
            Writing::open_in(data, "work", None, "shared")
                .unwrap()
                .save(touches, "an edit", &Actor::system(), mutate);
        assert!(response.succeeded(), "saved: {response:?}");
    }

    fn undo_on_work(data: &Path, section: Section, id: &str) -> Envelope<Save> {
        let req = UndoRequest::Object {
            section,
            id: id.to_string(),
        };
        undo_in(data, "work", None, "shared", req, &Actor::system())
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

        let refused = writing.save(Touches::OnlyPipelines, "undo", &Actor::system(), |file| {
            file.pipelines = vec![pipeline_p(None)]
        });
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

    fn work(data: &Path) -> FileConfig {
        Reading::open_in(data, "work", "shared").unwrap().raw().file
    }

    fn saves_on_work(data: &Path) -> Vec<git::CommitSummary> {
        git::log(&git::repo_path(data), "work", 20).unwrap()
    }

    #[test]
    fn an_edited_pipeline_goes_back_as_one_save() {
        let data = main_with_routes("undo-pipeline");
        save_work(&data, Touches::OnlyPipelines, |file| {
            file.pipelines = vec![pipeline_p(Some("1"))]
        });
        let before = saves_on_work(&data).len();

        let undone = undo_on_work(&data, Section::Pipelines, "p");
        assert!(undone.succeeded(), "{undone:?}");
        let saves = saves_on_work(&data);
        assert_eq!(saves.len(), before + 1, "one new save");
        assert_eq!(saves[0].subject, "undo changes to pipeline p");
        assert_eq!(saves[0].files, vec!["shared/pipelines/p.json".to_string()]);
        assert_eq!(as_json(&work(&data).pipelines), as_json(&vec![pipeline_p(None)]));
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_source_the_branch_added_is_removed() {
        let data = main_with_routes("undo-added");
        save_work(&data, Touches::Sources, |file| file.sources.push(a_source("s2")));

        let undone = undo_on_work(&data, Section::Sources, "s2");
        assert!(undone.succeeded(), "{undone:?}");
        assert_eq!(as_json(&work(&data).sources), as_json(&vec![a_source("s1")]));
        assert_eq!(saves_on_work(&data)[0].subject, "undo changes to source s2");
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_route_the_branch_removed_comes_back_at_its_place() {
        let data = main_with_routes("undo-removed");
        save_work(&data, Touches::Routes, |file| file.routes.retain(|r| r.id != "r2"));

        let undone = undo_on_work(&data, Section::Routes, "r2");
        assert!(undone.succeeded(), "{undone:?}");
        let ids: Vec<String> = work(&data).routes.into_iter().map(|r| r.id).collect();
        assert_eq!(ids, ["r1", "r2", "r3"]);
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_route_the_branch_edited_and_moved_goes_back_as_and_where_it_was() {
        let data = main_with_routes("undo-moved");
        save_work(&data, Touches::Routes, |file| {
            let mut r1 = file.routes.remove(0);
            r1.condition = Some("true".to_string());
            file.routes.push(r1);
        });

        let undone = undo_on_work(&data, Section::Routes, "r1");
        assert!(undone.succeeded(), "{undone:?}");
        let routes = work(&data).routes;
        let ids: Vec<&str> = routes.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, ["r1", "r2", "r3"]);
        assert_eq!(routes[0].condition, None);
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_route_the_branch_only_moved_has_something_to_undo() {
        let data = main_with_routes("undo-reordered");
        save_work(&data, Touches::Routes, |file| file.routes.rotate_left(1));

        let undone = undo_on_work(&data, Section::Routes, "r1");
        assert!(undone.succeeded(), "{undone:?}");
        let ids: Vec<String> = work(&data).routes.into_iter().map(|r| r.id).collect();
        assert_eq!(ids, ["r1", "r2", "r3"]);
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn an_object_as_it_was_or_in_neither_has_nothing_to_undo() {
        let data = main_with_routes("undo-nothing");
        save_work(&data, Touches::Sources, |file| file.sources.push(a_source("s2")));
        let tip = git::branch_tip(&git::repo_path(&data), "work");

        let same = undo_on_work(&data, Section::Routes, "r1");
        assert!(
            !same.succeeded() && same.errors[0].message.contains("nothing to undo"),
            "{same:?}"
        );
        let neither = undo_on_work(&data, Section::Routes, "r9");
        assert!(
            !neither.succeeded() && neither.errors[0].message.contains("no route \"r9\""),
            "{neither:?}"
        );
        assert_eq!(
            git::branch_tip(&git::repo_path(&data), "work"),
            tip,
            "nothing was saved"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// `path`, within `shared/`, set to `content` on `work`, or removed when that is `None`.
    fn edit_work(data: &Path, path: &str, content: Option<&[u8]>) {
        let writing = Writing::open_in(data, "work", None, "shared").unwrap();
        let edit = git::FileEdit {
            path: path.to_string(),
            content: content.map(<[u8]>::to_vec),
        };
        writing.commit(vec![edit], "an edit", &Actor::system()).unwrap();
    }

    fn undo_file_on_work(data: &Path, path: &str) -> Envelope<Save> {
        let req = UndoRequest::File { path: path.to_string() };
        undo_in(data, "work", None, "shared", req, &Actor::system())
    }

    fn on_work(data: &Path, path: &str) -> Option<Vec<u8>> {
        let repo = git::repo_path(data);
        let tip = git::branch_tip(&repo, "work").unwrap();
        git::read_blobs(&repo, &tip, &[format!("shared/{path}")])
            .unwrap()
            .remove(0)
    }

    #[test]
    fn a_sample_the_branch_deleted_comes_back_as_one_save() {
        let data = main_with_routes("undo-sample");
        let sample = br#"{"id": "s", "name": "s", "columns": [], "rows": []}"#;
        commit_to(&data, git::MAIN_BRANCH, &[("samples/s.json", sample.to_vec())]);
        edit_work(&data, "samples/s.json", None);

        let undone = undo_file_on_work(&data, "samples/s.json");
        assert!(undone.succeeded(), "{undone:?}");
        assert_eq!(on_work(&data, "samples/s.json").as_deref(), Some(&sample[..]));
        let saves = saves_on_work(&data);
        assert_eq!(saves[0].subject, "undo changes to sample s");
        assert_eq!(saves[0].files, vec!["shared/samples/s.json".to_string()]);
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_test_the_branch_added_is_removed() {
        let data = main_with_routes("undo-test");
        edit_work(&data, "tests/t.json", Some(b"{}"));

        let undone = undo_file_on_work(&data, "tests/t.json");
        assert!(undone.succeeded(), "{undone:?}");
        assert_eq!(on_work(&data, "tests/t.json"), None);
        std::fs::remove_dir_all(&data).ok();
    }

    /// The file is gone from the branch, so only the read where the branch left `main` lists it as not loading.
    #[test]
    fn a_file_that_does_not_read_and_was_deleted_comes_back() {
        let data = main_with_routes("undo-unreadable");
        commit_to(&data, git::MAIN_BRANCH, &[("destinations.json", b"{".to_vec())]);
        edit_work(&data, "destinations.json", None);

        let undone = undo_file_on_work(&data, "destinations.json");
        assert!(undone.succeeded(), "{undone:?}");
        assert_eq!(on_work(&data, "destinations.json").as_deref(), Some(&b"{"[..]));
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn a_file_that_reads_as_objects_or_is_unchanged_or_outside_the_bundle_is_refused() {
        let data = main_with_routes("undo-file-refused");
        save_work(&data, Touches::Routes, |file| file.routes.truncate(2));
        edit_work(&data, "samples/s.json", Some(b"{}"));
        let tip = git::branch_tip(&git::repo_path(&data), "work");

        let objects = undo_file_on_work(&data, "routes.json");
        assert!(
            !objects.succeeded() && objects.errors[0].message.contains("reads as objects"),
            "{objects:?}"
        );
        let same = undo_file_on_work(&data, "samples/other.json");
        assert!(
            !same.succeeded() && same.errors[0].message.contains("nothing to undo"),
            "{same:?}"
        );
        let outside = undo_file_on_work(&data, "samples/../../groups/west/system.json");
        assert!(
            !outside.succeeded() && outside.errors[0].message.contains("not a path within the bundle"),
            "{outside:?}"
        );
        assert_eq!(
            git::branch_tip(&git::repo_path(&data), "work"),
            tip,
            "nothing was saved"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// The copy put back is the one the branch started from, not what `main` became after it.
    #[test]
    fn an_undo_restores_where_the_branch_left_main_not_main_s_tip() {
        let data = main_with_routes("undo-base");
        let left_at = git::main_head(&git::repo_path(&data)).unwrap();
        save_work(&data, Touches::OnlyPipelines, |file| {
            file.pipelines = vec![pipeline_p(Some("1"))]
        });
        commit_to(
            &data,
            git::MAIN_BRANCH,
            &[("pipelines/p.json", json_bytes(&pipeline_p(Some("2"))))],
        );

        let undone = undo_on_work(&data, Section::Pipelines, "p");
        assert!(undone.succeeded(), "{undone:?}");
        assert_eq!(as_json(&work(&data).pipelines), as_json(&vec![pipeline_p(None)]));
        assert_eq!(git::branch_base(&git::repo_path(&data), "work").unwrap(), left_at);
        std::fs::remove_dir_all(&data).ok();
    }

    /// A table's file can change under the same name, and the undo puts its bytes back too.
    #[test]
    fn an_undone_lookup_table_gets_its_file_back() {
        use std::io::Write;
        let data = main_with_routes("undo-lookup");
        let repo = git::repo_path(&data);
        let pointer = |bytes: &[u8]| {
            let mut incoming = crate::lookup::store::Incoming::new(&repo).unwrap();
            incoming.write_all(bytes).unwrap();
            incoming.finish(None).unwrap().text().into_bytes()
        };
        let tables = br#"[{"id": "hosts", "type": "csv", "path": "lookups/hosts.csv", "delimiter": ";"}]"#.to_vec();
        let was = pointer(b"ip;host\n");
        commit_to(
            &data,
            git::MAIN_BRANCH,
            &[("lookup-tables.json", tables), ("lookups/hosts.csv", was.clone())],
        );
        commit_to(
            &data,
            "work",
            &[("lookups/hosts.csv", pointer(b"ip;host\n10.0.0.1;web\n"))],
        );

        let undone = undo_on_work(&data, Section::LookupTables, "hosts");
        assert!(undone.succeeded(), "{undone:?}");
        let tip = git::branch_tip(&repo, "work").unwrap();
        let file = git::read_blobs(&repo, &tip, &["shared/lookups/hosts.csv".to_string()]).unwrap();
        assert_eq!(file[0].as_ref(), Some(&was));
        assert_eq!(saves_on_work(&data)[0].subject, "undo changes to lookup table hosts");

        let again = undo_on_work(&data, Section::LookupTables, "hosts");
        assert!(
            !again.succeeded() && again.errors[0].message.contains("nothing to undo"),
            "{again:?}"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn an_undone_added_lookup_table_takes_its_file_with_it() {
        use std::io::Write;
        let data = main_with_routes("undo-lookup-added");
        let repo = git::repo_path(&data);
        let mut incoming = crate::lookup::store::Incoming::new(&repo).unwrap();
        incoming.write_all(b"ip;host\n").unwrap();
        let pointer = incoming.finish(None).unwrap().text().into_bytes();
        let tables = br#"[{"id": "hosts", "type": "csv", "path": "lookups/hosts.csv", "delimiter": ";"}]"#.to_vec();
        commit_to(
            &data,
            "work",
            &[("lookup-tables.json", tables), ("lookups/hosts.csv", pointer)],
        );

        let undone = undo_on_work(&data, Section::LookupTables, "hosts");
        assert!(undone.succeeded(), "{undone:?}");
        let tip = git::branch_tip(&repo, "work").unwrap();
        let file = git::read_blobs(&repo, &tip, &["shared/lookups/hosts.csv".to_string()]).unwrap();
        assert_eq!(file[0], None);
        assert!(work(&data).lookup_tables.is_empty());
        std::fs::remove_dir_all(&data).ok();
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

    fn config_at(data: &Path, branch: &str, at: Option<&str>) -> Envelope<Config> {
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

        let tip = config_at(&data, "work", None);
        assert_eq!(tip.commit, git::branch_tip(&repo, "work"));
        assert_eq!(tip.body.config.unwrap().sources.len(), 2);

        let base = config_at(&data, "work", Some(&left_at));
        assert_eq!(base.commit.as_deref(), Some(left_at.as_str()));
        assert_eq!(base.body.config.unwrap().sources.len(), 1, "as the branch started");
        assert!(
            config_at(&data, "work", Some(&deployed)).config.is_some(),
            "main's history is readable"
        );

        for refused in [elsewhere.as_str(), &left_at[..12], "main"] {
            let read = config_at(&data, "work", Some(refused));
            assert!(
                !read.succeeded() && read.config.is_none() && read.commit.is_none(),
                "{refused}"
            );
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

        let tip = read("p", None);
        assert_eq!(tip.commit, git::branch_tip(&repo, "work"));
        assert_eq!(as_json(&tip.body.pipeline), as_json(&Some(pipeline_p(Some("1")))));
        let base = read("p", Some(&left_at));
        assert_eq!(base.commit.as_deref(), Some(left_at.as_str()));
        assert_eq!(
            as_json(&base.body.pipeline),
            as_json(&Some(pipeline_p(None))),
            "as the branch started"
        );

        let not_yet = read("q", Some(&left_at));
        assert!(!not_yet.succeeded() && not_yet.body.pipeline.is_none());
        assert_eq!(
            not_yet.commit.as_deref(),
            Some(left_at.as_str()),
            "missing at a commit it read"
        );
        let refused = read("p", Some("main"));
        assert!(
            !refused.succeeded() && refused.commit.is_none(),
            "a read that failed names no commit"
        );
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
