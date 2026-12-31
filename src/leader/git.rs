//! Bundle distribution over git: one bare repo at `<data-dir>/repos/config.git`, holding every worker group's bundle
//! under `groups/<group-id>/` and the `shared/` one they all draw on (`config_file::bundle`). What the fleet runs is
//! the commit [`DEPLOYED_REF`] names, a commit in `main`'s history, and what one group runs is its own subtree of that
//! commit merged with `shared/`.
//!
//! Served to workers by `upload_pack`, git's own protocol from this process. Read-only: a push is refused by the
//! server itself.
//!
//! Nothing is ever checked out, and nothing spawns git: reads, writes and packing go through the object database in
//! this process (`gix`). A read is of a commit, a save
//! builds its tree in memory, and every ref moves by compare-and-swap on what the caller read -- so writers cannot
//! interleave and none of them waits on another. A repack waits until no handle is open before it removes anything
//! (`packs::repack`).

use crate::sync::{Mutex, RwLockReadGuard};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::envelope::ErrorKind;
use super::store::Actor;

mod changes;
mod deploys;
mod history;
mod merge;
mod packs;

pub use changes::*;
pub use deploys::*;
pub use history::*;
pub use merge::{BringCurrent, BroughtCurrent, Choices, Conflict, Conflicts, Pick, bring_current};
pub(crate) use packs::*;

/// A git operation that did not do what it was asked. `kind` says whether it failed or the repository's state
/// refused it, which is what a route answers it at (`envelope::Refusal`).
#[derive(Debug, PartialEq, Eq)]
pub struct GitError {
    pub(crate) kind: ErrorKind,
    pub(crate) message: String,
}

impl GitError {
    pub(crate) fn failed(message: impl Into<String>) -> Self {
        GitError {
            kind: ErrorKind::Failed,
            message: message.into(),
        }
    }

    pub(crate) fn conflict(message: impl Into<String>) -> Self {
        GitError::of(ErrorKind::Conflict, message)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        GitError::of(ErrorKind::NotFound, message)
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        GitError::of(ErrorKind::Invalid, message)
    }

    pub(crate) fn remote(message: impl Into<String>) -> Self {
        GitError::of(ErrorKind::Remote, message)
    }

    pub(crate) fn of(kind: ErrorKind, message: impl Into<String>) -> Self {
        GitError {
            kind,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for GitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for GitError {}

impl From<GitError> for String {
    fn from(e: GitError) -> String {
        e.message
    }
}

/// The repository, opened for this call. Opening reads config and nothing more -- refs and objects are found on
/// demand -- so a handle is not worth holding across threads, and `gix::Repository` is `!Sync` anyway. Every handle
/// on it is opened here, and holds [`OBJECTS`] shared for as long as it is open.
pub(crate) fn open(repo_path: &Path) -> Result<Repo, GitError> {
    let objects = OBJECTS.read();
    let repo = gix::open(repo_path).map_err(|e| GitError::failed(format!("opening {}: {e}", repo_path.display())))?;
    Ok(Repo {
        repo,
        _objects: objects,
    })
}

/// An open handle on the repository, from [`open`].
pub(crate) struct Repo {
    repo: gix::Repository,
    // Held so long as the handle is open, and used for nothing else ([`OBJECTS`]).
    _objects: RwLockReadGuard<'static, ()>,
}

impl std::ops::Deref for Repo {
    type Target = gix::Repository;

    fn deref(&self) -> &gix::Repository {
        &self.repo
    }
}

/// What a rev names here: a branch, a commit id, or a tree id -- the same spec git would take.
fn resolve(repo: &gix::Repository, rev: &str) -> Result<gix::ObjectId, GitError> {
    repo.rev_parse_single(rev)
        .map(|id| id.detach())
        .map_err(|e| GitError::not_found(format!("{rev:?} not found: {e}")))
}

/// The commit a rev names. A tree is not one.
fn commit_at(repo: &gix::Repository, rev: &str) -> Result<gix::ObjectId, GitError> {
    resolve(repo, &format!("{rev}^{{commit}}"))
}

/// The tree a rev holds. Readers are handed both kinds: a commit for what a branch is at, and a bare tree for a
/// merge that has not been committed yet.
fn tree_at(repo: &gix::Repository, rev: &str) -> Result<gix::ObjectId, GitError> {
    resolve(repo, &format!("{rev}^{{tree}}"))
}

/// Git's own mode text, as `ls-tree` writes it: six octal digits.
fn mode_text(mode: gix::objs::tree::EntryMode) -> String {
    let mut backing = [0u8; 6];
    let text = mode.as_bytes(&mut backing).to_string();
    format!("{:0>6}", text)
}

/// The leader's one repository. Every group's bundle is a subtree of it (`config_file::bundle`), so shared logic is
/// one file rather than a copy per group.
pub fn repo_path(data_dir: &Path) -> PathBuf {
    data_dir.join("repos").join("config.git")
}

/// A group's subtree within the repository, refusing an id that is not safe as a path component. The check itself
/// lives beside the loader that also joins one (`config_file::group_subtree`), so both ways in agree.
pub fn group_subtree(group_id: &str) -> Result<String, GitError> {
    crate::config_file::group_subtree(group_id).map_err(GitError::invalid)
}

/// A bare repository whose `HEAD` names `main`, idempotent. Pinning the branch here rather than taking the host's
/// `init.defaultBranch` is what makes a clone of it land on the branch a deploy moves.
///
/// Built whole beside `path` and renamed into place, so a leader stopped part way leaves nothing at `path`: `gix`
/// writes `HEAD` before `config`, and a `HEAD` alone reads as a repository that is there.
pub fn init_bare_repo(path: &Path) -> Result<(), GitError> {
    if repo_ready(path) {
        return Ok(());
    }
    // Two requests creating it at once would build in one directory, and one could move the other's half into place.
    static CREATING: Mutex<()> = Mutex::new(());
    let _creating = CREATING.lock();
    if repo_ready(path) {
        return Ok(());
    }
    let mut partial = path.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    // What a start stopped part way left.
    if partial.exists() {
        std::fs::remove_dir_all(&partial)
            .map_err(|e| GitError::failed(format!("removing the half-made {}: {e}", partial.display())))?;
    }
    std::fs::create_dir_all(&partial).map_err(|e| GitError::failed(e.to_string()))?;
    build_bare_repo(&partial).inspect_err(|_| {
        let _ = std::fs::remove_dir_all(&partial);
    })?;
    // An empty directory at `path` is not a repository; a rename onto a directory needs it gone first on Windows.
    if path.exists() {
        std::fs::remove_dir(path).map_err(|e| GitError::failed(format!("{} is in the way: {e}", path.display())))?;
    }
    // A scanner reading a file inside it holds the rename off on Windows until it lets go.
    retry_denied(cfg!(windows), || std::fs::rename(&partial, path))
        .map_err(|e| GitError::failed(format!("moving {} into place: {e}", partial.display())))
}

/// How long a rename refused for a file held open inside it is tried again.
const RENAME_DENIED_FOR_AT_MOST: Duration = Duration::from_secs(1);
const RENAME_DENIED_POLL: Duration = Duration::from_millis(10);

/// `rename`'s result, tried again while it is denied, when `retry`, for up to [`RENAME_DENIED_FOR_AT_MOST`].
fn retry_denied(retry: bool, mut rename: impl FnMut() -> std::io::Result<()>) -> std::io::Result<()> {
    let deadline = std::time::Instant::now() + RENAME_DENIED_FOR_AT_MOST;
    loop {
        match rename() {
            Err(e)
                if retry
                    && e.kind() == std::io::ErrorKind::PermissionDenied
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(RENAME_DENIED_POLL)
            }
            done => return done,
        }
    }
}

fn build_bare_repo(path: &Path) -> Result<(), GitError> {
    let repo = gix::init_bare(path).map_err(|e| GitError::failed(format!("creating {}: {e}", path.display())))?;

    use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit};
    edit_refs(
        &repo,
        vec![RefEdit {
            change: Change::Update {
                log: LogChange::default(),
                expected: PreviousValue::Any,
                new: gix::refs::Target::Symbolic(full_name(&format!("refs/heads/{MAIN_BRANCH}"))?),
            },
            name: full_name("HEAD")?,
            deref: false,
        }],
    )
    .map_err(|e| GitError::failed(format!("pointing HEAD at {MAIN_BRANCH}: {e}")))?;
    // Unstamped with commits in it reads as pre-release on the next start, so it is stamped before it is in place.
    super::steps::stamp_new_repo(path).map_err(GitError::failed)
}

/// Whether the repository has been created. `HEAD` is what `init_bare_repo` writes, so a directory that exists and
/// holds nothing does not count.
pub fn repo_ready(repo_path: &Path) -> bool {
    repo_path.join("HEAD").is_file()
}

/// Whether every ref reads, every commit in their history reads, and every object in each ref's tree reads, or
/// the first that does not. A repository not created yet passes.
///
/// For the start, before anything acts on the repository: a ref that does not read is otherwise taken for one that
/// is not there, so a damaged `DEPLOYED_REF` reads as nothing deployed. Each object is read whole and hashed, so a
/// damaged one fails its zlib checksum or its name. History is read to its commits and not their trees, which
/// rollback and the deploy log need and which would otherwise cost every tree ever saved.
pub fn check_repo(repo_path: &Path) -> Result<(), GitError> {
    if !repo_ready(repo_path) {
        // `init_bare_repo` moves a repository into place whole, so one with files and no `HEAD` lost it.
        if std::fs::read_dir(repo_path).is_ok_and(|mut entries| entries.next().is_some()) {
            return Err(GitError::failed(format!(
                "{} does not read back whole: it has no HEAD",
                repo_path.display()
            )));
        }
        return Ok(());
    }
    let repo = open(repo_path)?;
    let damaged = |what: String| GitError::failed(format!("{} does not read back whole: {what}", repo_path.display()));
    let references = repo.references().map_err(|e| damaged(e.to_string()))?;
    let mut tips = Vec::new();
    for reference in references.all().map_err(|e| damaged(e.to_string()))? {
        let reference = reference.map_err(|e| damaged(format!("a ref does not read: {e}")))?;
        let name = reference.name().as_bstr().to_string();
        let tip = reference
            .into_fully_peeled_id()
            .map_err(|e| damaged(format!("{name} does not read: {e}")))?
            .detach();
        tips.push((name, tip));
    }

    // Hashed as well as read: a damaged loose file can inflate cleanly into some other object.
    let read = |id: gix::ObjectId, what: &str| -> Result<gix::Object<'_>, GitError> {
        let object = repo
            .find_object(id)
            .map_err(|e| damaged(format!("{what} {id} does not read: {e}")))?;
        let hash = gix::objs::compute_hash(id.kind(), object.kind, &object.data)
            .map_err(|e| damaged(format!("{what} {id} does not hash: {e}")))?;
        if hash != id {
            return Err(damaged(format!("{what} {id} reads back as {hash}")));
        }
        Ok(object)
    };
    let mut seen = std::collections::HashSet::new();
    for (name, tip) in &tips {
        let what = format!("{name}'s commit");
        let tree = read(*tip, &what)?
            .try_into_commit()
            .map_err(|e| damaged(format!("{what} {tip} is not a commit: {e}")))?
            .tree_id()
            .map_err(|e| damaged(format!("{what} {tip} does not read: {e}")))?
            .detach();
        let what = format!("a tree in {name}");
        let mut trees = vec![tree];
        while let Some(id) = trees.pop() {
            if !seen.insert(id) {
                continue;
            }
            let tree = read(id, &what)?
                .try_into_tree()
                .map_err(|e| damaged(format!("{what} {id} is not a tree: {e}")))?;
            for entry in tree.iter() {
                let entry = entry.map_err(|e| damaged(format!("{what} {id} does not read: {e}")))?;
                let id = entry.oid().to_owned();
                if entry.mode().is_tree() {
                    trees.push(id);
                } else if entry.mode().is_blob() && seen.insert(id) {
                    read(id, &format!("a blob in {name}"))?;
                }
            }
        }
        // A walk of its own rather than `rev_walk`, so history two refs share is read once.
        let what = format!("a commit in {name}'s history");
        let mut commits = vec![*tip];
        while let Some(id) = commits.pop() {
            if !seen.insert(id) {
                continue;
            }
            let commit = read(id, &what)?
                .try_into_commit()
                .map_err(|e| damaged(format!("{what} {id} is not a commit: {e}")))?;
            commits.extend(commit.parent_ids().map(|parent| parent.detach()));
        }
    }
    Ok(())
}

/// The branch every deploy moves the fleet along, and the only one a deploy moves.
pub const MAIN_BRANCH: &str = "main";

/// Give `main` a commit if it has none, so there is something for a branch to start at and a save to build on.
///
/// A fresh repository has an unborn `HEAD`, and every write here is against a commit. This is the empty tree, a
/// commit of it, and a ref pointing there.
pub fn ensure_main_commit(repo_path: &Path) -> Result<(), GitError> {
    let repo = open(repo_path)?;
    let reference = format!("refs/heads/{MAIN_BRANCH}");
    if repo.find_reference(&reference).is_ok() {
        return Ok(());
    }
    // Written rather than named: the empty tree is well known, but a commit of one nothing has stored is a commit
    // pointing at an object that is not there.
    let tree = repo
        .write_object(gix::objs::Tree::empty())
        .map_err(|e| GitError::failed(format!("writing the empty tree: {e}")))?
        .detach();
    let commit = commit_tree_in(
        &repo,
        tree,
        &[],
        &["empty configuration"],
        &Actor::system(),
        Ordered::Clock,
    )?;
    deploy_in(
        &repo,
        commit,
        None,
        Main::Created,
        "Deploy the empty configuration",
        false,
        &Actor::system(),
    )
}

/// Put `edits` in `main`'s first commit, and answer whether this was the install that did it.
///
/// The one write to `main` that is not a deploy, and it is the same write `ensure_main_commit` already makes -- a
/// repository with no history has nothing to deploy from. Doing nothing once `main` has a commit is what keeps it
/// that way: any history at all is somebody's, and what their fleet runs is theirs to move.
pub fn seed_first_commit(repo_path: &Path, edits: &[FileEdit], message: &str) -> Result<bool, GitError> {
    init_bare_repo(repo_path)?;
    let repo = open(repo_path)?;
    let reference = format!("refs/heads/{MAIN_BRANCH}");
    if repo.find_reference(&reference).is_ok() {
        return Ok(false);
    }

    let failed = |e: String| GitError::failed(format!("seeding {MAIN_BRANCH}: {e}"));
    let empty = repo
        .write_object(gix::objs::Tree::empty())
        .map_err(|e| failed(e.to_string()))?
        .detach();
    let mut editor = repo
        .find_tree(empty)
        .map_err(|e| failed(e.to_string()))?
        .edit()
        .map_err(|e| failed(e.to_string()))?;
    for edit in edits {
        let Some(bytes) = &edit.content else {
            // Nothing to remove from a tree that holds nothing.
            continue;
        };
        let blob = repo.write_blob(bytes).map_err(|e| failed(e.to_string()))?.detach();
        editor
            .upsert(edit.path.as_str(), gix::object::tree::EntryKind::Blob, blob)
            .map_err(|e| failed(e.to_string()))?;
    }
    let tree = editor.write().map_err(|e| failed(e.to_string()))?.detach();

    let commit = commit_tree_in(&repo, tree, &[], &[message], &Actor::system(), Ordered::Clock)?;
    // `None`: the ref must still not exist. Another writer that got here first wins and this seeds nothing.
    match deploy_in(&repo, commit, None, Main::Created, message, false, &Actor::system()) {
        Ok(()) => Ok(true),
        Err(_) => Ok(false),
    }
}

/// A branch name becomes path components under `refs/heads/` and reaches git as an argument, so every segment is
/// held to the shape a group id is (`config_file::is_safe_group_id`) -- stricter than git's own ref rules, and the
/// strictness is the point.
///
/// A slash separates segments and nothing else: `owner/what-they-are-doing` is how a fleet with more than one
/// author keeps names apart, and it is what the storyboards draw. Every segment is checked on its own, so a
/// separator can never smuggle in a `..` or an empty component that a joined path would collapse.
pub(crate) fn check_branch_name(branch: &str) -> Result<(), GitError> {
    let refused = || {
        Err(GitError::invalid(format!(
            "unsafe branch name {branch:?}: only letters, digits, '-', '_', '.' and '/' as a separator are \
             allowed, no part may start with '.' or '-' or be empty, and it must be 1-100 characters"
        )))
    };
    if branch.is_empty() || branch.len() > 100 {
        return refused();
    }
    for segment in branch.split('/') {
        // A leading '-' is refused on top of the group-id shape: a name is a bare argument to `git branch -D`, and
        // one that starts with a dash would be read there as an option rather than a branch. `is_safe_group_id`
        // refuses an empty segment and a leading '.', which is what keeps `..` and `//` out.
        if !crate::config_file::is_safe_group_id(segment) || segment.starts_with('-') {
            return refused();
        }
    }
    // Git stores a ref as a file, and one ending in `.lock` collides with the lock it takes to write another.
    if branch.ends_with(".lock") {
        return refused();
    }
    Ok(())
}

/// Whether `branch` is a ref here. A branch nobody has saved on does not exist yet.
pub fn branch_exists(repo_path: &Path, branch: &str) -> Result<bool, GitError> {
    check_branch_name(branch)?;
    let ref_name = format!("refs/heads/{branch}");
    Ok(open(repo_path)?.find_reference(&ref_name).is_ok())
}

/// Start a branch at the commit whose id is `from`, or at `main`, and answer where it starts. A ref is the whole of a
/// branch.
///
/// An empty old value means "only if it does not exist", so the check and the creation are one operation rather than
/// a look followed by a write that something else could get between.
pub fn create_branch(data_dir: &Path, branch: &str, from: Option<&str>) -> Result<String, GitError> {
    check_branch_name(branch)?;
    if branch == MAIN_BRANCH {
        return Err(GitError::invalid(format!(
            "{MAIN_BRANCH} is what deploys move -- it is not a branch to start"
        )));
    }
    let repo = repo_path(data_dir);
    init_bare_repo(&repo)?;
    ensure_main_commit(&repo)?;
    let head = match from {
        // Only an id is taken. Taking a name would tell a caller which branches exist, including those hidden from
        // the caller.
        Some(from) => {
            let repo = open(&repo)?;
            gix::ObjectId::from_hex(from.as_bytes())
                .ok()
                .and_then(|id| commit_at(&repo, &id.to_string()).ok())
                .ok_or_else(|| GitError::not_found(format!("there is no commit {from}")))?
                .to_string()
        }
        None => main_head(&repo)
            .ok_or_else(|| GitError::failed(format!("{MAIN_BRANCH} has no commit to start a branch from")))?,
    };

    // One branch with no history in common with `main` makes the list of branches fail for everyone.
    branch_base(&repo, &head)?;
    if let Some(other) = name_collision(&repo, branch)? {
        return Err(GitError::conflict(format!(
            "branch {branch:?} cannot be started while {other:?} exists: a name and a namespace are the same \
             path, so one of them has to be renamed"
        )));
    }

    let reference = format!("refs/heads/{branch}");
    if let Err(e) = swap_ref(&repo, &reference, &head, None) {
        return Err(if branch_exists(&repo, branch)? {
            GitError::conflict(format!("branch {branch:?} is already there"))
        } else {
            e
        });
    }
    Ok(head)
}

/// A branch whose name makes `branch` impossible. A ref is a file under `refs/heads/`, so `al` and `al/work`
/// cannot both exist: one wants a file where the other wants a directory. Git refuses the second either way; this
/// is so the refusal names the branch in the way.
fn name_collision(repo_path: &Path, branch: &str) -> Result<Option<String>, GitError> {
    let inside = format!("{branch}/");
    Ok(branch_tips(repo_path)?
        .into_keys()
        .find(|name| name.starts_with(&inside) || branch.starts_with(&format!("{name}/"))))
}

/// Delete a branch, and the change that was about it.
/// Delete `branch`, and with `at`, only while it is still at that commit: a save since keeps it.
pub fn delete_branch(data_dir: &Path, branch: &str, at: Option<&str>) -> Result<(), GitError> {
    check_branch_name(branch)?;
    if branch == MAIN_BRANCH {
        return Err(GitError::invalid(format!(
            "{MAIN_BRANCH} is what deploys move and is not deleted"
        )));
    }
    let repo = repo_path(data_dir);
    if !branch_exists(&repo, branch)? {
        // `update-ref -d` is content to delete what is not there, so this is said here or not at all.
        return Err(GitError::not_found(format!("there is no branch {branch}")));
    }
    let git = open(&repo)?;
    let at = at.map(|at| resolve(&git, at)).transpose()?;
    delete_ref(&git, &format!("refs/heads/{branch}"), at)?;
    // The change was about this branch, so it goes with it rather than being left pointing at a name nothing holds.
    delete_change(&repo, branch)?;
    Ok(())
}

// -- writing a commit -------------------------------------------------------
//
// A save builds its tree from the commit it read and swaps the branch onto it in one operation, so two writers
// cannot interleave and neither needs a lock: the loser is told the branch moved, which is what it was going to be
// told anyway.

/// One path in a commit: the bytes to put there, or `None` to remove it.
#[derive(Clone, Debug)]
pub struct FileEdit {
    pub path: String,
    pub content: Option<Vec<u8>>,
}

/// What a compare-and-swap commit did.
pub enum Committed {
    /// The branch is at this new commit.
    At(String),
    /// The edits changed nothing, so nothing was written and the branch did not move.
    Unchanged,
    /// The branch was not where the caller expected, so nothing was written. It is at this instead, or at nothing.
    Moved(Option<String>),
}

/// Apply `edits` to `parent`'s tree and point `branch` at the result.
///
/// `expected` is what `branch` must currently be for this to land -- `None` for "it must not exist", which is a
/// first save. The check and the write are one ref update, so no writer can get between them.
pub fn commit_edits(
    repo_path: &Path,
    branch: &str,
    parent: &str,
    expected: Option<&str>,
    edits: &[FileEdit],
    message: &str,
    author: &Actor,
) -> Result<Committed, GitError> {
    check_branch_name(branch)?;
    let repo = open(repo_path)?;
    let parent_id = resolve(&repo, parent)?;
    let (parent_tree, tree) = tree_with(&repo, parent, edits)?;
    if tree == parent_tree {
        return Ok(Committed::Unchanged);
    }

    let commit = commit_tree_in(&repo, tree, &[parent_id], &[message], author, Ordered::Clock)?;
    let expected = expected.map(|expected| resolve(&repo, expected)).transpose()?;
    match swap_ref_in(&repo, &format!("refs/heads/{branch}"), commit, expected) {
        Ok(()) => Ok(Committed::At(commit.to_string())),
        Err(_) => Ok(Committed::Moved(branch_tip(repo_path, branch))),
    }
}

/// `edits` applied to `parent` as a commit no ref names, for a check that has to read a file before the save that
/// adds it has landed. Nothing reaches it, so it moves no branch and is collected with the rest of git's garbage.
pub fn stage_edits(repo_path: &Path, parent: &str, edits: &[FileEdit]) -> Result<String, GitError> {
    let repo = open(repo_path)?;
    let parent_id = resolve(&repo, parent)?;
    let (_, tree) = tree_with(&repo, parent, edits)?;
    Ok(commit_tree_in(
        &repo,
        tree,
        &[parent_id],
        &["staged for a check"],
        &Actor::system(),
        Ordered::Clock,
    )?
    .to_string())
}

/// `parent`'s tree, and that tree with `edits` applied.
fn tree_with(
    repo: &gix::Repository,
    parent: &str,
    edits: &[FileEdit],
) -> Result<(gix::ObjectId, gix::ObjectId), GitError> {
    let parent_tree = tree_at(repo, parent)?;
    let failed = |e: String| GitError::failed(format!("building a commit on {parent}: {e}"));

    let base = repo.find_tree(parent_tree).map_err(|e| failed(e.to_string()))?;
    let mut editor = base.edit().map_err(|e| failed(e.to_string()))?;
    for edit in edits {
        match &edit.content {
            Some(bytes) => {
                let blob = repo.write_blob(bytes).map_err(|e| failed(e.to_string()))?.detach();
                editor
                    .upsert(edit.path.as_str(), gix::object::tree::EntryKind::Blob, blob)
                    .map_err(|e| failed(e.to_string()))?;
            }
            // A path the parent does not hold is already gone, which is what removing it asked for.
            None => {
                editor.remove(edit.path.as_str()).map_err(|e| failed(e.to_string()))?;
            }
        }
    }
    let tree = editor.write().map_err(|e| failed(e.to_string()))?.detach();
    Ok((parent_tree, tree))
}

/// The tree a commit holds.
fn tree_of(repo_path: &Path, commit: &str) -> Result<String, GitError> {
    Ok(tree_at(&*open(repo_path)?, commit)?.to_string())
}

/// Whether `commit` is reachable from `rev`. A commit with no ancestry in common is not, which is the same answer
/// `merge-base --is-ancestor` gives by failing.
fn is_ancestor(repo_path: &Path, commit: &str, rev: &str) -> Result<bool, GitError> {
    let repo = open(repo_path)?;
    let commit = resolve(&repo, commit)?;
    let rev = resolve(&repo, rev)?;
    Ok(repo
        .merge_base(commit, rev)
        .is_ok_and(|base| base.is_some_and(|base| base.detach() == commit)))
}

/// A commit's first line.
fn commit_subject(repo_path: &Path, commit: &str) -> Result<String, GitError> {
    let repo = open(repo_path)?;
    let id = resolve(&repo, commit)?;
    let commit = repo
        .find_commit(id)
        .map_err(|e| GitError::failed(format!("reading {id}: {e}")))?;
    let message = commit
        .message_raw()
        .map_err(|e| GitError::failed(format!("reading {id}: {e}")))?
        .to_string();
    Ok(message.lines().next().unwrap_or_default().trim().to_string())
}

/// A ref name, refused here rather than reaching the ref store as something else.
fn full_name(reference: &str) -> Result<gix::refs::FullName, GitError> {
    gix::refs::FullName::try_from(reference)
        .map_err(|e| GitError::failed(format!("{reference:?} is not a ref name: {e}")))
}

/// Now, as a commit carries it: unix seconds at UTC, and no earlier than `after`. The leader is the only committer its
/// commits have, so there is no local zone to record.
fn signature_time(after: i64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or(0);
    format!("{} +0000", now.max(after))
}

/// A second after the latest of `parents`' committer times, so a commit is always newer than what it follows, even
/// within one second or after the leader's clock went back. A Kafka source's `start` is ordered by it
/// (`io::kafka::client::resolve_starts`).
fn after_parents(repo: &gix::Repository, parents: &[gix::ObjectId]) -> Result<i64, GitError> {
    let mut latest = 0;
    for parent in parents {
        let unreadable = |e: &dyn std::fmt::Display| GitError::failed(format!("reading commit {parent}: {e}"));
        let commit = repo.find_commit(*parent).map_err(|e| unreadable(&e))?;
        let time = commit
            .committer()
            .map_err(|e| unreadable(&e))?
            .time()
            .map_err(|e| unreadable(&e))?;
        latest = latest.max(time.seconds + 1);
    }
    Ok(latest)
}

/// The author of a commit, as git records one.
///
/// Two fields out of an [`Actor`]: the display name it had when the commit was written, and an address derived
/// from its immutable id. The address is synthetic and undeliverable on purpose -- `.invalid` can never be a real
/// domain (RFC 2606) -- because smeltr knows who somebody is without knowing how to write to them, and a name
/// that looks like an email address invites someone to use it as one.
///
/// The id is what survives: a person renamed tomorrow keeps every commit they wrote, under the name they had and
/// the address they still have.
fn signature_for(actor: &Actor) -> (String, String) {
    actor.recorded.mark();
    (
        sanitize_identity(&actor.display_name),
        format!("{}@smeltr.invalid", sanitize_identity(&actor.id)),
    )
}

/// What git allows in an identity. `<`, `>` and a newline end the author line and start whatever came next, so a
/// display name carrying one could forge the rest of a commit's headers.
///
/// Validation refuses these long before here (`api::accounts`). This is the second line, in the one place where
/// getting it wrong produces a commit object that lies.
fn sanitize_identity(raw: &str) -> String {
    // A space rather than nothing: dropping the character outright would run the words on either side of it
    // together, so a name arriving with a stray newline would read as one word nobody is called.
    let spaced: String = raw
        .chars()
        .map(|c| match c {
            '<' | '>' => ' ',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    let collapsed = spaced.split_whitespace().collect::<Vec<_>>().join(" ");
    match collapsed.is_empty() {
        true => "unknown".to_string(),
        false => collapsed,
    }
}

/// A commit written to the object database and pointed at by nothing.
///
/// `messages` are paragraphs of one message, separated by a blank line, as `commit-tree -m` joins them.
fn commit_tree(
    repo_path: &Path,
    tree: &str,
    parents: &[&str],
    messages: &[&str],
    author: &Actor,
    ordered: Ordered,
) -> Result<String, GitError> {
    let repo = open(repo_path)?;
    let tree = resolve(&repo, tree)?;
    let parents = parents
        .iter()
        .map(|parent| resolve(&repo, parent))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(commit_tree_in(&repo, tree, &parents, messages, author, ordered)?.to_string())
}

/// When a commit says it was made. A deployed commit's time orders a Kafka source's `start` against the one each
/// partition carries (`io::kafka::client::resolve_starts`), so a commit `main` takes is always newer than its parent.
/// Every other commit keeps the clock: a change's timeline orders its saves and its comments by it.
#[derive(Clone, Copy)]
enum Ordered {
    AfterParents,
    Clock,
}

/// The committer is always the leader; the author is whoever asked.
///
/// That is git's own distinction and it is the true one here: the leader wrote every object in this repository,
/// and a person decided what it should say. It also means an operator reading `git log` sees who to ask about a
/// change, without the leader claiming a person ran a command they never ran.
fn commit_tree_in(
    repo: &gix::Repository,
    tree: gix::ObjectId,
    parents: &[gix::ObjectId],
    messages: &[&str],
    author: &Actor,
    ordered: Ordered,
) -> Result<gix::ObjectId, GitError> {
    let when = signature_time(match ordered {
        Ordered::AfterParents => after_parents(repo, parents)?,
        Ordered::Clock => 0,
    });
    let (name, email) = signature_for(author);
    let who = gix::actor::SignatureRef {
        name: name.as_str().into(),
        email: email.as_str().into(),
        time: when.as_str(),
    };
    let who = who
        .to_owned()
        .map_err(|e| GitError::failed(format!("writing a commit: {e}")))?;
    let (leader_name, leader_email) = signature_for(&Actor::system());
    let leader = gix::actor::SignatureRef {
        name: leader_name.as_str().into(),
        email: leader_email.as_str().into(),
        time: when.as_str(),
    };
    let leader = leader
        .to_owned()
        .map_err(|e| GitError::failed(format!("writing a commit: {e}")))?;
    let message = format!("{}\n", messages.join("\n\n").trim_end_matches('\n'));

    let commit = gix::objs::Commit {
        tree,
        parents: parents.iter().copied().collect(),
        author: who,
        committer: leader,
        encoding: None,
        message: message.into(),
        extra_headers: Vec::new(),
    };
    let id = repo
        .write_object(&commit)
        .map(|id| id.detach())
        .map_err(|e| GitError::failed(format!("writing a commit: {e}")))?;
    tracing::trace!(
        name: "commit_written", target: "git",
        commit = %id,
        %tree,
        parents = parents.len(),
        author = %author.display_name,
        author_id = %author.id,
        "a commit was written"
    );
    Ok(id)
}

/// Point `reference` at `new`, but only while it still holds `old` -- `None` for "only if it does not exist". The
/// check and the write are one operation, so nothing can get between them.
///
/// `Err` is the swap being refused: the ref moved, and what that means is the caller's to say.
fn swap_ref(repo_path: &Path, reference: &str, new: &str, old: Option<&str>) -> Result<(), GitError> {
    let repo = open(repo_path)?;
    let new = resolve(&repo, new)?;
    let old = old.map(|old| resolve(&repo, old)).transpose()?;
    swap_ref_in(&repo, reference, new, old)
}

fn swap_ref_in(
    repo: &gix::Repository,
    reference: &str,
    new: gix::ObjectId,
    old: Option<gix::ObjectId>,
) -> Result<(), GitError> {
    use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit};

    // `MustNotExist` lets a ref that already holds `new` through, where git refuses whatever it holds. Asking
    // first restores that. What the check cannot close is two callers creating the same ref at the same object,
    // which is both of them getting what they asked for.
    if old.is_none() && repo.find_reference(reference).is_ok() {
        return Err(GitError::conflict(format!("{reference} is already there")));
    }
    let expected = match old {
        Some(old) => PreviousValue::MustExistAndMatch(gix::refs::Target::Object(old)),
        None => PreviousValue::MustNotExist,
    };
    edit_refs(
        repo,
        vec![RefEdit {
            change: Change::Update {
                log: LogChange {
                    message: "smeltr".into(),
                    ..Default::default()
                },
                expected,
                new: gix::refs::Target::Object(new),
            },
            name: full_name(reference)?,
            deref: false,
        }],
    )
    .map_err(|e| GitError::failed(format!("{reference} did not move: {e}")))
}

/// Apply `edits` as one transaction. Every ref the leader moves moves here but the one a fetch from the git remote
/// moves (`remote::fetch` says that one), so each move is said once, at trace, and the advertisement a worker fetches
/// is made again. Pushes from git clients are refused, so nothing else moves a ref.
fn edit_refs(repo: &gix::Repository, edits: Vec<gix::refs::transaction::RefEdit>) -> Result<(), String> {
    use gix::refs::transaction::Change;
    fn named(target: &gix::refs::Target) -> String {
        match target {
            gix::refs::Target::Object(id) => id.to_string(),
            gix::refs::Target::Symbolic(name) => name.as_bstr().to_string(),
        }
    }
    for edit in repo.edit_references(edits).map_err(|e| e.to_string())? {
        let reference = edit.name.as_bstr().to_string();
        match &edit.change {
            Change::Update { new, expected, .. } => tracing::trace!(
                name: "ref_moved", target: "git",
                %reference,
                from = match expected {
                    gix::refs::transaction::PreviousValue::MustExistAndMatch(old)
                    | gix::refs::transaction::PreviousValue::ExistingMustMatch(old) => Some(named(old)),
                    _ => None,
                },
                to = %named(new),
                "a ref moved"
            ),
            Change::Delete { .. } => {
                tracing::trace!(name: "ref_deleted", target: "git", %reference, "a ref was deleted")
            }
        }
    }
    super::upload_pack::forget_listing();
    Ok(())
}

/// Drop `reference`, whatever it holds and whether or not it is there.
fn delete_ref(repo: &gix::Repository, reference: &str, at: Option<gix::ObjectId>) -> Result<(), GitError> {
    use gix::refs::transaction::{Change, PreviousValue, RefEdit, RefLog};

    edit_refs(
        repo,
        vec![RefEdit {
            change: Change::Delete {
                expected: at.map_or(PreviousValue::Any, |at| {
                    PreviousValue::MustExistAndMatch(gix::refs::Target::Object(at))
                }),
                log: RefLog::AndReference,
            },
            name: full_name(reference)?,
            deref: false,
        }],
    )
    .map_err(|e| GitError::failed(format!("{reference} was not deleted: {e}")))
}

// -- reading a commit -------------------------------------------------------
//
// A commit is immutable, so what it answers cannot change under a reader and the id it was asked for describes what
// came back.

/// One entry of a tree listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeEntry {
    /// Git's own mode: `100644` a file, `040000` a directory, `120000` a symlink.
    mode: String,
    pub name: String,
}

impl TreeEntry {
    /// Git stores a symlink as a blob holding its target text and never follows one resolving a path, so a symlink in
    /// a tree is not a way out of it -- but reading one hands back the target string as though it were the file, so it
    /// is refused where a file is wanted.
    pub(crate) fn is_symlink(&self) -> bool {
        self.mode == "120000"
    }

    pub(crate) fn is_dir(&self) -> bool {
        self.mode == "040000"
    }
}

/// Whether `commit` and its tree are in the repository. [`list_tree`] reads a commit or tree it does not have as
/// empty, which is not the same as a commit that holds nothing.
pub(crate) fn has_commit(repo_path: &Path, commit: &str) -> Result<bool, GitError> {
    let repo = open(repo_path)?;
    Ok(tree_at(&repo, commit).is_ok_and(|tree| repo.find_tree(tree).is_ok()))
}

/// List one directory of `commit`'s tree, or nothing where that directory is not in it. Not recursive: a bundle names
/// what it reads.
pub fn list_tree(repo_path: &Path, commit: &str, path: &str) -> Result<Vec<TreeEntry>, GitError> {
    open_tree(repo_path, commit)?.list(path)
}

/// Read several blobs out of `commit`, one answer per path in the order asked and `None` for a path the commit does
/// not hold. `commit` may name a tree instead, which is how a merge is read before anything points at it.
pub fn read_blobs(repo_path: &Path, commit: &str, paths: &[String]) -> Result<Vec<Option<Vec<u8>>>, GitError> {
    if paths.is_empty() {
        return Ok(vec![]);
    }
    let tree = open_tree(repo_path, commit)?;
    paths.iter().map(|path| tree.read(path)).collect()
}

/// `commit`'s tree, opened once for many reads: a bundle is read a file at a time, and opening the repository costs
/// more than reading a file out of it.
pub struct OpenTree {
    repo: Repo,
    commit: String,
    /// The root tree, or why `commit` names none.
    root: Result<gix::ObjectId, String>,
    /// Each directory read so far, by path. A directory is decoded once however many of its files are read, so
    /// reading every file of one costs its size rather than its size squared.
    dirs: std::cell::RefCell<HashMap<String, std::rc::Rc<Dir>>>,
}

/// One directory's entries, in the tree's order, and where each name sits among them.
#[derive(Default)]
struct Dir {
    entries: Vec<(String, gix::objs::tree::EntryMode, gix::ObjectId)>,
    by_name: HashMap<String, usize>,
}

/// Opens `commit`, which may name a tree instead, for [`OpenTree::read`] and [`OpenTree::list`].
pub fn open_tree(repo_path: &Path, commit: &str) -> Result<OpenTree, GitError> {
    let repo = open(repo_path)?;
    let root = tree_at(&repo, commit).map_err(|e| e.message);
    Ok(OpenTree {
        repo,
        commit: commit.to_string(),
        root,
        dirs: Default::default(),
    })
}

impl OpenTree {
    /// The blob at `path`, `None` when the commit does not hold it.
    pub fn read(&self, path: &str) -> Result<Option<Vec<u8>>, GitError> {
        let read = |id| self.repo.find_object(id).map(|object| object.detach().data);
        (self.id(path)?.map(read).transpose())
            .map_err(|e| GitError::failed(format!("reading {path:?} of {}: {e}", self.commit)))
    }

    /// The size in bytes of the blob at `path`, learned without reading it; `None` when the commit does not hold it.
    pub(crate) fn size(&self, path: &str) -> Result<Option<u64>, GitError> {
        let size = |id| self.repo.find_header(id).map(|header| header.size());
        (self.id(path)?.map(size).transpose())
            .map_err(|e| GitError::failed(format!("reading {path:?} of {}: {e}", self.commit)))
    }

    /// The id of the blob at `path`, `None` when the commit does not hold it.
    fn id(&self, path: &str) -> Result<Option<gix::ObjectId>, GitError> {
        self.root.as_ref().map_err(|e| GitError::failed(e.clone()))?;
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        let dir = self.dir(parent)?;
        Ok(dir.by_name.get(name).map(|&at| dir.entries[at].2))
    }

    /// The entries of the directory at `path`, the root when empty. A path that is not a directory here is
    /// "nothing here", which is how an absent `shared/` or `pipelines/` reads.
    pub(crate) fn list(&self, path: &str) -> Result<Vec<TreeEntry>, GitError> {
        if self.root.is_err() {
            return Ok(vec![]);
        }
        Ok(self
            .dir(path)?
            .entries
            .iter()
            .map(|(name, mode, _)| TreeEntry {
                mode: mode_text(*mode),
                name: name.clone(),
            })
            .collect())
    }

    /// The directory at `path`, decoded on its first read; empty where `path` is not a directory here.
    fn dir(&self, path: &str) -> Result<std::rc::Rc<Dir>, GitError> {
        if let Some(dir) = self.dirs.borrow().get(path) {
            return Ok(dir.clone());
        }
        let id = if path.is_empty() {
            self.root.as_ref().ok().copied()
        } else {
            let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
            let parent = self.dir(parent)?;
            parent
                .by_name
                .get(name)
                .map(|&at| &parent.entries[at])
                .filter(|(_, mode, _)| mode.is_tree())
                .map(|(_, _, id)| *id)
        };
        let mut dir = Dir::default();
        if let Some(tree) = id.and_then(|id| self.repo.find_tree(id).ok()) {
            for entry in tree.iter() {
                let entry = entry.map_err(|e| GitError::failed(format!("listing {path:?} of {}: {e}", self.commit)))?;
                let name = entry.inner.filename.to_string();
                dir.by_name.insert(name.clone(), dir.entries.len());
                dir.entries.push((name, entry.inner.mode, entry.inner.oid.to_owned()));
            }
        }
        let dir = std::rc::Rc::new(dir);
        self.dirs.borrow_mut().insert(path.to_string(), dir.clone());
        Ok(dir)
    }
}

/// When each of `paths` last changed on `commit`'s first-parent line: the committer time, in unix seconds, of the
/// newest commit whose tree holds a different version of it than its first parent's does. A path `commit` does not
/// hold is left out.
///
/// Walks back only until every path is placed, one lookup per path per commit.
pub fn last_changed(
    repo_path: &Path,
    commit: &str,
    paths: &[String],
) -> Result<std::collections::HashMap<String, i64>, GitError> {
    let mut placed = std::collections::HashMap::new();
    if paths.is_empty() {
        return Ok(placed);
    }
    let repo = open(repo_path)?;
    let failed = |e: String| GitError::failed(format!("reading the history of {commit}: {e}"));
    let version = |tree: &gix::Tree<'_>, path: &str| -> Result<Option<gix::ObjectId>, GitError> {
        Ok(tree
            .lookup_entry_by_path(path)
            .map_err(|e| failed(e.to_string()))?
            .map(|entry| entry.object_id()))
    };

    let mut at = repo
        .find_commit(resolve(&repo, commit)?)
        .map_err(|e| failed(e.to_string()))?;
    let tree = at.tree().map_err(|e| failed(e.to_string()))?;
    let mut pending: Vec<(&String, gix::ObjectId)> = Vec::new();
    for path in paths {
        if let Some(id) = version(&tree, path)? {
            pending.push((path, id));
        }
    }
    while !pending.is_empty() {
        let time = at.time().map_err(|e| failed(e.to_string()))?.seconds;
        let parent = match at.parent_ids().next() {
            Some(parent) => Some(repo.find_commit(parent.detach()).map_err(|e| failed(e.to_string()))?),
            None => None,
        };
        let Some(parent) = parent else {
            // The root commit wrote whatever is still unplaced.
            for (path, _) in pending.drain(..) {
                placed.insert(path.clone(), time);
            }
            break;
        };
        let parent_tree = parent.tree().map_err(|e| failed(e.to_string()))?;
        let mut still = Vec::with_capacity(pending.len());
        for (path, id) in pending {
            if version(&parent_tree, path)? == Some(id) {
                still.push((path, id));
            } else {
                placed.insert(path.clone(), time);
            }
        }
        pending = still;
        at = parent;
    }
    Ok(placed)
}

// -- branches here and on the host ----------------------------------------

/// What the leader knows of each branch on the remote it follows, under this prefix: `main` as last fetched, and every
/// other branch as last pushed (`leader::remote`). Hidden from workers.
const HOST_REFS: &str = "refs/remotes/origin/";

/// Where the `main` of the remote this leader follows lands when fetched (`leader::remote`).
pub(crate) const FETCHED_MAIN_REF: &str = "refs/remotes/origin/main";

/// Every branch the leader knows the host to have, `main` among them, and where.
pub fn host_branches(repo_path: &Path) -> Result<BTreeMap<String, String>, GitError> {
    tips_under(repo_path, HOST_REFS)
}

/// Every branch here, `main` among them, and where: [`list_branches`] without the walks that count commits.
pub(crate) fn branch_tips(repo_path: &Path) -> Result<BTreeMap<String, String>, GitError> {
    tips_under(repo_path, "refs/heads/")
}

/// Every ref under `prefix`, by the rest of its name in name order, and the commit it names.
fn tips_under(repo_path: &Path, prefix: &str) -> Result<BTreeMap<String, String>, GitError> {
    let repo = open(repo_path)?;
    let failed = |e: String| GitError::failed(format!("listing {prefix}: {e}"));
    let mut out = BTreeMap::new();
    for reference in repo
        .references()
        .map_err(|e| failed(e.to_string()))?
        .prefixed(prefix)
        .map_err(|e| failed(e.to_string()))?
    {
        let mut reference = reference.map_err(|e| failed(e.to_string()))?;
        let name = reference.name().as_bstr().to_string();
        let tip = reference.peel_to_id().map_err(|e| failed(e.to_string()))?;
        out.insert(name[prefix.len()..].to_string(), tip.to_string());
    }
    Ok(out)
}

/// Record that the host's `branch` is at `tip`, or that it has none. Only the leader's push and fetch write these.
pub(crate) fn record_host_branch(repo_path: &Path, branch: &str, tip: Option<&str>) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let repo = open(repo_path)?;
    let name = format!("{HOST_REFS}{branch}");
    match tip {
        Some(tip) => {
            use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit};
            edit_refs(
                &repo,
                vec![RefEdit {
                    change: Change::Update {
                        log: LogChange {
                            message: "smeltr".into(),
                            ..Default::default()
                        },
                        expected: PreviousValue::Any,
                        new: gix::refs::Target::Object(resolve(&repo, tip)?),
                    },
                    name: full_name(&name)?,
                    deref: false,
                }],
            )
            .map_err(|e| GitError::failed(format!("{name} did not move: {e}")))
        }
        None => delete_ref(&repo, &name, None),
    }
}

/// Forget everything the leader knew of a host: what it fetched and what it pushed. Called when the remote changes,
/// since none of it is about the new one.
pub(crate) fn forget_host(repo_path: &Path) -> Result<(), GitError> {
    for branch in host_branches(repo_path)?.into_keys() {
        record_host_branch(repo_path, &branch, None)?;
    }
    Ok(())
}

/// The commit the ref `name` is at, or `None` when there is no such ref.
fn tip_of(repo: &gix::Repository, name: &str) -> Option<gix::ObjectId> {
    let tip = repo.find_reference(name).ok()?.into_fully_peeled_id().ok()?;
    Some(tip.detach())
}

/// The commit `branch` points at. `None` when there is no such branch.
pub fn branch_tip(repo_path: &Path, branch: &str) -> Option<String> {
    check_branch_name(branch).ok()?;
    let repo = open(repo_path).ok()?;
    Some(tip_of(&repo, &format!("refs/heads/{branch}"))?.to_string())
}

/// `main`'s head: what a deploy moves the fleet to, and what a branch starts from. `None` when the repository has no
/// `main`, which is a leader nobody has authored anything on yet.
pub fn main_head(repo_path: &Path) -> Option<String> {
    branch_tip(repo_path, MAIN_BRANCH)
}

/// A commit holding one symlink, which nothing in smeltr writes: the API commits regular files, and this is how a
/// commit that arrived another way (an external host, a shell on the leader) reaches a reader. `120000` is git's
/// mode for one and the blob is its target text.
#[cfg(test)]
pub(crate) fn commit_a_symlink(repo_path: &Path, branch: &str, path: &str, target: &str) -> String {
    let repo = open(repo_path).unwrap();
    let parent = branch_tip(repo_path, branch).expect("a branch to add to");
    let parent_id = resolve(&repo, &parent).unwrap();

    // A symlink is a blob holding its target text, told apart by its mode alone.
    let blob = repo.write_blob(target.as_bytes()).unwrap().detach();
    let mut editor = repo
        .find_tree(tree_at(&repo, &parent).unwrap())
        .unwrap()
        .edit()
        .unwrap();
    editor.upsert(path, gix::object::tree::EntryKind::Link, blob).unwrap();
    let tree = editor.write().unwrap().detach();

    let commit = commit_tree_in(
        &repo,
        tree,
        &[parent_id],
        &["a symlink"],
        &Actor::system(),
        Ordered::Clock,
    )
    .unwrap();
    swap_ref_in(&repo, &format!("refs/heads/{branch}"), commit, Some(parent_id)).unwrap();
    commit.to_string()
}

#[cfg(test)]
mod tests {
    /// Every ref moves through `edit_refs`, so every move is said. A second way to move one would move it unsaid.
    #[test]
    fn every_ref_moves_through_one_place() {
        let call = concat!(".edit_", "reference");
        assert_eq!(calls_in_the_leader(call), 1, "only edit_refs calls {call}");
    }

    /// A handle holds `OBJECTS` only if `open` opened it, so a handle opened any other way would let a repack remove
    /// what its save is about to name. In the leader's code, only `open` and `repack` itself call `gix::open`.
    #[test]
    fn every_handle_opens_through_one_place() {
        let call = concat!("gix::", "open(");
        assert_eq!(calls_in_the_leader(call), 2, "only open and repack call {call}");
    }

    /// How many times the leader's code, without its tests, has `call`.
    fn calls_in_the_leader(call: &str) -> usize {
        let (mut calls, mut dirs) = (
            0,
            vec![PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/src/leader"))],
        );
        while let Some(dir) = dirs.pop() {
            for path in std::fs::read_dir(dir).unwrap().flatten().map(|e| e.path()) {
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|x| x == "rs") {
                    let source = std::fs::read_to_string(&path).unwrap();
                    calls += source[..source.rfind("\n#[cfg(test)]").unwrap_or(source.len())]
                        .matches(call)
                        .count();
                }
            }
        }
        calls
    }

    use super::*;

    use std::process::Command;

    pub(super) fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-git-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn git_ok(args: &[&str], cwd: &Path) {
        let status = Command::new("git").args(args).current_dir(cwd).status().unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    /// A rename denied while something holds a file inside the directory lands once it lets go.
    #[test]
    fn a_rename_denied_while_a_file_is_held_lands_once_it_is_let_go() {
        let mut denied = 3;
        let renamed = retry_denied(true, || {
            if denied == 0 {
                return Ok(());
            }
            denied -= 1;
            Err(std::io::ErrorKind::PermissionDenied.into())
        });
        assert!(renamed.is_ok());
        assert_eq!(denied, 0);
    }

    /// A leader stopped while it created the repository left `HEAD` and no `config` beside it. The next start builds
    /// a whole one in its place, and that one opens.
    #[test]
    fn a_repository_half_made_by_a_stopped_start_is_made_again() {
        let data = temp_dir("half-made");
        let repo = repo_path(&data);
        let partial = repo.with_extension("git.partial");
        std::fs::create_dir_all(partial.join("objects")).unwrap();
        std::fs::write(partial.join("HEAD"), "ref: refs/heads/master\n").unwrap();

        init_bare_repo(&repo).unwrap();
        assert!(!partial.exists());
        assert!(repo.join("config").is_file());
        super::super::steps::upgrade_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        std::fs::remove_dir_all(&data).ok();
    }

    /// A repository with a blob, a ref or its HEAD that does not read fails the check at start, rather than reading later as a
    /// file or a deploy that is not there.
    #[test]
    fn a_damaged_blob_or_ref_fails_the_check() {
        let seeded = || {
            let data = temp_dir("damaged");
            let repo = repo_path(&data);
            let edit = FileEdit {
                path: "groups/a/system.json".to_string(),
                content: Some(b"{\"damaged\": false}".to_vec()),
            };
            seed_first_commit(&repo, &[edit], "seed").unwrap();
            check_repo(&repo).unwrap();
            (data, repo)
        };

        let (data, repo) = seeded();
        let blob = open(&repo)
            .unwrap()
            .write_blob(b"{\"damaged\": false}")
            .unwrap()
            .to_string();
        let object = repo.join("objects").join(&blob[..2]).join(&blob[2..]);
        // Replaced, not rewritten: gix writes objects read-only.
        std::fs::remove_file(&object).unwrap();
        std::fs::write(&object, b"not zlib").unwrap();
        let damage = check_repo(&repo).unwrap_err().to_string();
        assert!(
            damage.contains("does not read back whole") && damage.contains(&blob),
            "{damage}"
        );
        std::fs::remove_dir_all(&data).ok();

        let (data, repo) = seeded();
        std::fs::write(repo.join("refs").join("heads").join(MAIN_BRANCH), b"").unwrap();
        let damage = check_repo(&repo).unwrap_err().to_string();
        assert!(damage.contains("does not read back whole"), "{damage}");
        std::fs::remove_dir_all(&data).ok();

        let (data, repo) = seeded();
        std::fs::remove_file(repo.join("HEAD")).unwrap();
        let damage = check_repo(&repo).unwrap_err().to_string();
        assert!(damage.contains("has no HEAD"), "{damage}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A directory with nothing in it is not a repository yet, and is no obstacle to making one there.
    #[test]
    fn a_repository_is_made_in_an_empty_directory() {
        let dir = temp_dir("into-empty");
        std::fs::create_dir_all(&dir).unwrap();
        init_bare_repo(&dir).unwrap();
        ensure_main_commit(&dir).unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A bare repo with one commit on `main`, pushed from a working clone.
    fn repo_with_one_commit(name: &str) -> PathBuf {
        let root = temp_dir(name);
        let bare = root.join("bare.git");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        init_bare_repo(&bare).unwrap();

        git_ok(&["init", "--quiet", "-b", "main"], &work);
        git_ok(&["config", "user.email", "test@example.com"], &work);
        git_ok(&["config", "user.name", "test"], &work);
        std::fs::write(work.join("sources.json"), b"[]").unwrap();
        git_ok(&["add", "sources.json"], &work);
        git_ok(&["commit", "--quiet", "-m", "initial"], &work);
        git_ok(
            &["push", "--quiet", bare.to_str().unwrap(), "HEAD:refs/heads/main"],
            &work,
        );
        bare
    }

    fn wrote(path: &str, body: &str) -> FileEdit {
        FileEdit {
            path: path.to_string(),
            content: Some(body.as_bytes().to_vec()),
        }
    }

    fn at(outcome: Committed) -> String {
        match outcome {
            Committed::At(c) => c,
            Committed::Unchanged => panic!("the edits changed nothing"),
            Committed::Moved(now) => panic!("the branch was at {now:?}"),
        }
    }

    /// A save needs no checkout: the tree is built from the commit it was based on, and the file lands in it.
    #[test]
    fn commit_edits_writes_a_file_without_a_working_tree() {
        let repo = repo_with_one_commit("edits-write");
        let main = main_head(&repo).unwrap();

        let commit = at(commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("groups/standalone/sources.json", "[1]")],
            "a save",
            &Actor::system(),
        )
        .unwrap());

        assert_eq!(branch_tip(&repo, "work").as_deref(), Some(commit.as_str()));
        let read = read_blobs(&repo, &commit, &["groups/standalone/sources.json".to_string()]).unwrap();
        assert_eq!(read[0].as_deref(), Some(&b"[1]"[..]));
        std::fs::remove_dir_all(repo.parent().unwrap()).ok();
    }

    /// The check and the write are one operation, so the second of two writers who read the same commit is refused
    /// rather than overwriting the first.
    #[test]
    fn commit_edits_refuses_a_save_the_branch_has_moved_past() {
        let repo = repo_with_one_commit("edits-cas");
        let main = main_head(&repo).unwrap();
        let read_at = at(commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("a.json", "1")],
            "first",
            &Actor::system(),
        )
        .unwrap());
        let moved = at(commit_edits(
            &repo,
            "work",
            &read_at,
            Some(&read_at),
            &[wrote("a.json", "2")],
            "second",
            &Actor::system(),
        )
        .unwrap());

        // A third writer still holding `read_at`.
        let outcome = commit_edits(
            &repo,
            "work",
            &read_at,
            Some(&read_at),
            &[wrote("a.json", "3")],
            "third",
            &Actor::system(),
        )
        .unwrap();
        match outcome {
            Committed::Moved(now) => assert_eq!(now.as_deref(), Some(moved.as_str())),
            Committed::At(c) => panic!("a stale save landed at {c}"),
            Committed::Unchanged => panic!("a stale save was read as a no-op"),
        }
        assert_eq!(branch_tip(&repo, "work").as_deref(), Some(moved.as_str()));
        std::fs::remove_dir_all(repo.parent().unwrap()).ok();
    }

    /// A first save is create-only, so two of them to one name is one branch and one refusal.
    #[test]
    fn commit_edits_refuses_a_first_save_onto_a_branch_that_now_exists() {
        let repo = repo_with_one_commit("edits-create");
        let main = main_head(&repo).unwrap();
        let first = at(commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("a.json", "1")],
            "first",
            &Actor::system(),
        )
        .unwrap());

        let outcome = commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("a.json", "2")],
            "also first",
            &Actor::system(),
        )
        .unwrap();
        assert!(matches!(outcome, Committed::Moved(Some(now)) if now == first));
        std::fs::remove_dir_all(repo.parent().unwrap()).ok();
    }

    /// A save that changes no bytes does not grow the branch.
    #[test]
    fn commit_edits_that_change_nothing_write_nothing() {
        let repo = repo_with_one_commit("edits-noop");
        let main = main_head(&repo).unwrap();

        let outcome = commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("sources.json", "[]")],
            "no change",
            &Actor::system(),
        )
        .unwrap();
        assert!(matches!(outcome, Committed::Unchanged));
        assert_eq!(branch_tip(&repo, "work"), None, "a no-op save started a branch");
        std::fs::remove_dir_all(repo.parent().unwrap()).ok();
    }

    /// Removing a pipeline is an edit like any other, and removing what is not there is not an error.
    #[test]
    fn commit_edits_removes_a_file() {
        let repo = repo_with_one_commit("edits-remove");
        let main = main_head(&repo).unwrap();
        let gone = FileEdit {
            path: "sources.json".to_string(),
            content: None,
        };
        let absent = FileEdit {
            path: "pipelines/never.json".to_string(),
            content: None,
        };
        let commit = at(commit_edits(&repo, "work", &main, None, &[gone, absent], "remove", &Actor::system()).unwrap());

        let read = read_blobs(&repo, &commit, &["sources.json".to_string()]).unwrap();
        assert_eq!(read[0], None);
        std::fs::remove_dir_all(repo.parent().unwrap()).ok();
    }

    // -- saving -------------------------------------------------------------

    /// A commit on `branch`, the way a save lands one: built from the commit it is based on, with nothing checked
    /// out anywhere. The repository is created on demand, as the API's first read or write creates it.
    pub(super) fn save(data: &Path, branch: &str, files: &[(&str, &str)], message: &str) -> String {
        let repo = repo_path(data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        let expected = branch_tip(&repo, branch);
        let parent = expected.clone().or_else(|| main_head(&repo)).unwrap();
        let edits: Vec<FileEdit> = files
            .iter()
            .map(|(path, body)| FileEdit {
                path: path.to_string(),
                content: Some(body.as_bytes().to_vec()),
            })
            .collect();
        match commit_edits(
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
            Committed::At(commit) => commit,
            Committed::Unchanged => panic!("the fixture's save changed nothing"),
            Committed::Moved(now) => panic!("the fixture's branch was at {now:?}"),
        }
    }

    /// A branch name reaches git as an argument, so every segment is held to the same shape a group id is.
    #[test]
    fn a_branch_name_that_is_not_safe_is_refused() {
        for branch in [
            "../escape",
            ".hidden",
            "with space",
            "",
            "-force",
            // A separator cannot smuggle past the shape each segment is held to.
            "al/../escape",
            "al//two",
            "/leading",
            "trailing/",
            "al/.hidden",
            "al/-force",
            "al/with space",
            // Git stores a ref as a file, and `.lock` is the name it takes to write another.
            "al/work.lock",
        ] {
            assert!(check_branch_name(branch).is_err(), "{branch:?} must not reach git");
        }
    }

    /// A slash separates segments, which is how a fleet with more than one author keeps names apart.
    #[test]
    fn a_branch_name_may_be_namespaced() {
        for branch in ["al/vendor-discount", "work", "team.payments/rotate_key", "a/b/c"] {
            check_branch_name(branch).unwrap_or_else(|e| panic!("{branch:?}: {e}"));
        }
    }

    /// A ref is a file under `refs/heads/`, so a name and a namespace of that name cannot both exist. Git refuses
    /// the second; the refusal has to name the first, or there is nothing to act on.
    #[test]
    fn a_branch_and_a_namespace_of_its_name_cannot_both_exist() {
        let data = temp_dir("branch-namespace-clash");
        create_branch(&data, "al/vendor-discount", None).unwrap();
        let err = create_branch(&data, "al", None).expect_err("a file where a directory is");
        assert!(err.to_string().contains("al/vendor-discount"), "{err}");

        let other = temp_dir("branch-namespace-clash-other");
        create_branch(&other, "al", None).unwrap();
        let err = create_branch(&other, "al/vendor-discount", None).expect_err("a directory where a file is");
        assert!(err.to_string().contains("\"al\""), "{err}");
    }

    /// The whole point of allowing one: a namespaced branch is started, saved on and read like any other.
    #[test]
    fn a_namespaced_branch_saves_and_reads_like_any_other() {
        let data = temp_dir("namespaced-branch");
        let repo = repo_path(&data);
        let head = save(
            &data,
            "al/vendor-discount",
            &[("sources.json", "[{\"id\":\"one\"}]")],
            "edit sources",
        );
        assert!(branch_exists(&repo, "al/vendor-discount").unwrap());
        assert_eq!(branch_tip(&repo, "al/vendor-discount").as_deref(), Some(head.as_str()));
        assert_eq!(ahead_behind(&repo, "al/vendor-discount").unwrap(), (1, 0));
        assert_eq!(changed_files(&repo, "al/vendor-discount").unwrap().len(), 1);
    }

    /// Two branches are two refs off one history, so a save on one is invisible to the other until it lands on
    /// `main`.
    #[test]
    fn two_branches_do_not_see_each_other_s_saves() {
        let data = temp_dir("two-branches");
        let repo = repo_path(&data);
        let mine = save(&data, "mine", &[("sources.json", "[]")], "edit sources");
        let yours = create_branch(&data, "yours", None).unwrap();

        assert_ne!(mine, yours);
        assert_eq!(Some(yours), main_head(&repo), "the other branch starts where main is");
        let read = read_blobs(
            &repo,
            &branch_tip(&repo, "yours").unwrap(),
            &["sources.json".to_string()],
        )
        .unwrap();
        assert_eq!(read[0], None, "and does not hold the other's save");
    }

    /// `bring_current` where no conflict is expected.
    fn brought_current(data: &Path, branch: &str) -> Result<BroughtCurrent, GitError> {
        match bring_current(data, branch, &Actor::system(), None)? {
            BringCurrent::Done(done) => Ok(done),
            BringCurrent::Conflicts(c) => panic!("unexpected conflicts: {c:?}"),
        }
    }

    /// A data directory whose repository has `main`, plus `branch` carrying one save.
    pub(super) fn data_with_branch(name: &str, branch: &str) -> PathBuf {
        let data = temp_dir(name);
        save(&data, branch, &[("sources.json", "[{\"id\":\"one\"}]")], "edit sources");
        data
    }

    #[test]
    fn last_changed_is_the_newest_commit_that_wrote_each_file() {
        let data = temp_dir("last-changed");
        save(
            &data,
            "work",
            &[("samples/a.json", "1"), ("samples/b.json", "1")],
            "both",
        );
        save(&data, "work", &[("samples/a.json", "2")], "a again");
        save(&data, "work", &[("sources.json", "[]")], "unrelated");
        let repo = repo_path(&data);

        let times: std::collections::HashMap<String, i64> = log(&repo, "work", 10)
            .unwrap()
            .into_iter()
            .map(|c| (c.subject, c.time))
            .collect();
        let tip = branch_tip(&repo, "work").unwrap();
        let paths = ["samples/a.json", "samples/b.json", "samples/gone.json"].map(String::from);
        let placed = last_changed(&repo, &tip, &paths).unwrap();
        assert_eq!(placed.get("samples/a.json"), Some(&times["a again"]));
        assert_eq!(placed.get("samples/b.json"), Some(&times["both"]));
        assert_eq!(
            placed.get("samples/gone.json"),
            None,
            "a file the commit lacks has no time"
        );
    }

    // -- starting and deleting a branch -----------------------------------

    #[test]
    fn a_branch_is_started_at_main_and_refused_the_second_time() {
        let data = temp_dir("create-branch");
        let head = create_branch(&data, "al-vendor", None).unwrap();
        let repo = repo_path(&data);

        assert_eq!(
            Some(head.as_str()),
            main_head(&repo).as_deref(),
            "a new branch starts where main is"
        );
        assert!(branch_exists(&repo, "al-vendor").unwrap());
        assert!(create_branch(&data, "al-vendor", None).is_err(), "the name is taken");
    }

    #[test]
    fn a_branch_is_started_at_the_commit_named_by_its_id_alone() {
        let data = temp_dir("create-branch-from");
        let first = create_branch(&data, "work", None).unwrap();
        let repo = repo_path(&data);
        let second = save(&data, "work", &[("sources.json", "[]")], "one");
        save(&data, "work", &[("sources.json", "[{}]")], "two");
        assert_ne!(first, second);

        assert_eq!(create_branch(&data, "fork", Some(&second)).unwrap(), second);
        assert_eq!(branch_tip(&repo, "fork"), Some(second));
        // A name, an id nothing has, and the id of a tree.
        for none in ["work", &"0".repeat(40), &tree_of(&repo, &first).unwrap()] {
            let err = create_branch(&data, "other", Some(none)).expect_err(none);
            assert_eq!(err.to_string(), format!("there is no commit {none}"));
        }
        let apart = commit_tree(
            &repo,
            &tree_of(&repo, &first).unwrap(),
            &[],
            &["apart"],
            &Actor::system(),
            Ordered::Clock,
        )
        .unwrap();
        let err = create_branch(&data, "other", Some(&apart)).expect_err("main does not share its history");
        assert!(err.to_string().contains(MAIN_BRANCH), "{err}");
        assert!(!branch_exists(&repo, "other").unwrap());
    }

    /// Both sides are valid on their own and the merge is clean, yet the result does not run: the branch deleted a
    /// pipeline nothing referenced, `main` added a route to it, and the two touched different files so git had no
    /// reason to object.
    #[test]
    fn a_merge_that_leaves_a_group_unable_to_load_lands_and_says_so() {
        let data = temp_dir("merge-dangling");
        let repo = repo_path(&data);
        let route = |rs: &str| format!("[{rs}]");
        let to = |id: &str| format!(r#"{{"id":"r-{id}","source":"m","pipeline":"{id}"}}"#);
        let pipeline = |id: &str| format!(r#"{{"id":"{id}","name":"{id}","steps":[]}}"#);

        save(
            &data,
            MAIN_BRANCH,
            &[
                ("groups/west/system.json", r#"{"version":1}"#),
                (
                    "groups/west/sources.json",
                    r#"[{"id":"m","type":"metrics","bucketSeconds":10}]"#,
                ),
                ("groups/west/routes.json", &route(&to("shipping"))),
                ("groups/west/pipelines/shipping.json", &pipeline("shipping")),
                ("groups/west/pipelines/orders.json", &pipeline("orders")),
            ],
            "a bundle for west",
        );

        // The branch drops a pipeline nothing routes to. Valid on its own.
        let main = main_head(&repo).unwrap();
        let tip = match commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[FileEdit {
                path: "groups/west/pipelines/orders.json".to_string(),
                content: None,
            }],
            "drop the unused orders pipeline",
            &Actor::system(),
        )
        .unwrap()
        {
            Committed::At(c) => c,
            _ => panic!("the deletion did not land"),
        };

        // `main` routes to it instead of dropping it, touching only routes.json. Also valid on its own.
        save(
            &data,
            MAIN_BRANCH,
            &[(
                "groups/west/routes.json",
                &route(&format!("{},{}", to("shipping"), to("orders"))),
            )],
            "route to orders as well",
        );

        // Git merged these two happily, which is the whole point: the failure is in the result, not the merge.
        let brought = brought_current(&data, "work").expect("the merge itself is clean");
        let said = brought.problem.expect("and the result does not load");
        assert!(said.contains("west"), "it names the group: {said}");
        assert!(said.contains("orders"), "and what is wrong: {said}");
        assert_ne!(
            branch_tip(&repo, "work").as_deref(),
            Some(tip.as_str()),
            "and the merge landed -- an author cannot fix what they cannot see"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A bundle for `group` whose one route names `pipeline`, and the pipeline file to match.
    pub(super) fn west(pipeline: &str) -> Vec<(String, String)> {
        vec![
            ("groups/west/system.json".into(), r#"{"version":1}"#.into()),
            (
                "groups/west/sources.json".into(),
                r#"[{"id":"m","type":"metrics","bucketSeconds":10}]"#.into(),
            ),
            (
                "groups/west/routes.json".into(),
                format!(r#"[{{"id":"r1","source":"m","pipeline":"{pipeline}"}}]"#),
            ),
            (
                format!("groups/west/pipelines/{pipeline}.json"),
                format!(r#"{{"id":"{pipeline}","name":"{pipeline}","steps":[]}}"#),
            ),
        ]
    }

    pub(super) fn put(data: &Path, branch: &str, files: &[(String, String)], message: &str) -> String {
        let borrowed: Vec<(&str, &str)> = files.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        save(data, branch, &borrowed, message)
    }

    /// The point of letting the merge land: the author fixes the branch it left them and deploys. `main` never
    /// holds the broken state, because the deploy is where this is a refusal.
    #[test]
    fn a_merge_that_breaks_a_branch_can_be_fixed_on_it_and_deployed() {
        let data = temp_dir("refused-then-fixed");
        let repo = repo_path(&data);
        let pipeline = |id: &str| format!(r#"{{"id":"{id}","name":"{id}","steps":[]}}"#);
        let route = |id: &str| format!(r#"{{"id":"r-{id}","source":"m","pipeline":"{id}"}}"#);

        save(
            &data,
            MAIN_BRANCH,
            &[
                ("groups/west/system.json", r#"{"version":1}"#),
                (
                    "groups/west/sources.json",
                    r#"[{"id":"m","type":"metrics","bucketSeconds":10}]"#,
                ),
                ("groups/west/routes.json", &format!("[{}]", route("shipping"))),
                ("groups/west/pipelines/shipping.json", &pipeline("shipping")),
                ("groups/west/pipelines/orders.json", &pipeline("orders")),
            ],
            "a bundle for west",
        );

        // The author drops a pipeline nothing routes to.
        create_branch(&data, "work", None).unwrap();
        let main = main_head(&repo).unwrap();
        commit_edits(
            &repo,
            "work",
            &main,
            Some(&main),
            &[
                FileEdit {
                    path: "groups/west/pipelines/orders.json".to_string(),
                    content: None,
                },
                // ...and the change they actually came to make, which has to survive all of this.
                FileEdit {
                    path: "groups/west/pipelines/shipping.json".to_string(),
                    content: Some(
                        r#"{"id":"shipping","name":"shipping","steps":[{"type":"comment","id":"c1","text":"why"}]}"#
                            .as_bytes()
                            .to_vec(),
                    ),
                },
            ],
            "drop the unused orders pipeline, and raise shipping",
            &Actor::system(),
        )
        .unwrap();

        // Meanwhile `main` routes to it.
        save(
            &data,
            MAIN_BRANCH,
            &[(
                "groups/west/routes.json",
                &format!("[{},{}]", route("shipping"), route("orders")),
            )],
            "route to orders as well",
        );

        let said = brought_current(&data, "work")
            .expect("the merge lands")
            .problem
            .expect("and reports what it left");
        assert!(said.contains("orders"), "the message names what is wrong: {said}");
        let merged = branch_tip(&repo, "work").unwrap();
        assert!(
            crate::leader::tree::load_group_at(&repo, &merged, "west").is_err(),
            "the branch is broken, and visibly so"
        );

        // Which is enough to act on: put the pipeline back.
        save(
            &data,
            "work",
            &[("groups/west/pipelines/orders.json", &pipeline("orders"))],
            "keep orders after all",
        );

        assert!(
            brought_current(&data, "work").unwrap().problem.is_none(),
            "and loads once it is fixed"
        );
        open_change(&repo, "work", "Keep orders", "", &Actor::system()).unwrap();
        let deployed = deploy_change(&data, "work", &Actor::system()).expect("and it deploys");

        assert_eq!(main_head(&repo).as_deref(), Some(deployed.as_str()));
        let landed = crate::leader::tree::load_group_at(&repo, &deployed, "west").expect("what landed runs");
        assert!(
            landed.pipelines.iter().any(|p| p.name == "shipping"),
            "and still carries the change they came to make"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    #[test]
    fn deleting_a_branch_that_is_not_there_is_refused() {
        let data = data_with_branch("delete-missing", "work");
        let err = delete_branch(&data, "never-existed", None).expect_err("there is no such branch");
        assert!(err.to_string().contains("no branch never-existed"), "{err}");
    }

    #[test]
    fn main_is_neither_started_nor_deleted() {
        let data = temp_dir("main-branch-guard");
        init_bare_repo(&repo_path(&data)).unwrap();
        assert!(create_branch(&data, MAIN_BRANCH, None).is_err());
        assert!(delete_branch(&data, MAIN_BRANCH, None).is_err());
    }

    #[test]
    fn deleting_a_branch_frees_its_name() {
        let data = data_with_branch("delete-branch", "parked");
        delete_branch(&data, "parked", None).unwrap();

        assert!(!branch_exists(&repo_path(&data), "parked").unwrap());
        create_branch(&data, "parked", None).expect("and the name is free again");
    }

    /// A name that starts with a dash reads as an option wherever it reaches a command line.
    #[test]
    fn no_segment_of_a_branch_name_may_start_with_a_dash() {
        for branch in ["-D", "--force", "al/-D"] {
            assert!(check_branch_name(branch).is_err(), "{branch:?}");
        }
        assert!(check_branch_name("al-vendor").is_ok(), "a dash inside one is fine");
    }

    /// Merging is deploying, so a review against a `main` that has moved would put untested config in front of live
    /// data (W4).
    #[test]
    fn a_change_behind_main_is_refused_until_it_is_brought_current() {
        let data = data_with_branch("deploy-stale", "work");
        let repo = repo_path(&data);
        save(
            &data,
            MAIN_BRANCH,
            &[("destinations.json", "[]")],
            "somebody else deployed",
        );
        open_change(&repo, "work", "Keep the vendor discount field", "", &Actor::system()).unwrap();

        let err = deploy_change(&data, "work", &Actor::system()).expect_err("main moved");
        assert!(err.to_string().contains("bring it current"), "{err}");

        assert!(
            brought_current(&data, "work").unwrap().commit.is_some(),
            "it was behind"
        );
        assert_eq!(ahead_behind(&repo, "work").unwrap().1, 0);
        deploy_change(&data, "work", &Actor::system()).expect("current now");
    }

    #[test]
    fn bringing_a_current_branch_current_does_nothing() {
        let data = data_with_branch("already-current", "work");
        assert_eq!(brought_current(&data, "work").unwrap().commit, None);
    }

    /// A conflict is shown, not merged: the branch is exactly as it was until the author has chosen a side.
    #[test]
    fn a_conflict_names_the_file_and_leaves_the_branch_alone_until_a_side_is_chosen() {
        let data = data_with_branch("conflict", "work");
        let repo = repo_path(&data);
        let tip = branch_tip(&repo, "work").unwrap();
        save(
            &data,
            MAIN_BRANCH,
            &[("sources.json", "[{\"id\":\"other\"}]")],
            "somebody else changed the same file",
        );

        let BringCurrent::Conflicts(conflicts) = bring_current(&data, "work", &Actor::system(), None).unwrap() else {
            panic!("both changed sources.json")
        };
        assert_eq!(conflicts.conflicts.len(), 1);
        assert_eq!(conflicts.conflicts[0].path, "sources.json");
        assert_eq!(branch_tip(&repo, "work"), Some(tip), "nothing was merged");
        assert_eq!(ahead_behind(&repo, "work").unwrap().1, 1, "still behind");

        let choices = Choices {
            main: conflicts.main.clone(),
            work: conflicts.work.clone(),
            picks: vec![Pick {
                path: "sources.json".to_string(),
                id: None,
                side: crate::config_file::Side::Main,
            }],
        };
        let BringCurrent::Done(done) = bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap() else {
            panic!("every conflict has a side")
        };
        assert!(done.commit.is_some());
        assert_eq!(ahead_behind(&repo, "work").unwrap().1, 0, "current now");
    }

    fn conflicts_of(data: &Path) -> Conflicts {
        match bring_current(data, "work", &Actor::system(), None).unwrap() {
            BringCurrent::Conflicts(c) => c,
            BringCurrent::Done(_) => panic!("expected conflicts"),
        }
    }

    fn choose(conflicts: &Conflicts, side: crate::config_file::Side) -> Choices {
        Choices {
            main: conflicts.main.clone(),
            work: conflicts.work.clone(),
            picks: conflicts
                .conflicts
                .iter()
                .map(|c| Pick {
                    path: c.path.clone(),
                    id: c.id.clone(),
                    side,
                })
                .collect(),
        }
    }

    fn read_on(data: &Path, branch: &str, path: &str) -> Option<String> {
        let repo = repo_path(data);
        read_blobs(&repo, &branch_tip(&repo, branch).unwrap(), &[path.to_string()])
            .unwrap()
            .remove(0)
            .map(|b| String::from_utf8(b).unwrap())
    }

    /// Two branches that each changed a different object of one section both keep their change.
    #[test]
    fn different_objects_of_one_section_merge_without_a_question() {
        let data = temp_dir("objects-merge");
        let path = "groups/west/sources.json";
        save(&data, MAIN_BRANCH, &[(path, r#"[{"id":"a","v":0}]"#)], "base");
        save(
            &data,
            "work",
            &[(path, r#"[{"id":"a","v":0},{"id":"w"}]"#)],
            "work adds w",
        );
        save(&data, MAIN_BRANCH, &[(path, r#"[{"id":"a","v":1}]"#)], "main edits a");
        let main = main_head(&repo_path(&data));

        brought_current(&data, "work").unwrap();
        assert_eq!(
            read_on(&data, "work", path).as_deref(),
            Some("[\n  {\"id\":\"a\",\"v\":1},\n  {\"id\":\"w\"}\n]")
        );
        assert_eq!(main_head(&repo_path(&data)), main, "main moves only on deploy");
    }

    /// An object both changed waits for a side, and the side chosen is what the branch gets.
    #[test]
    fn an_object_both_changed_takes_the_side_chosen() {
        let data = temp_dir("object-conflict");
        let path = "shared/routes.json";
        save(
            &data,
            MAIN_BRANCH,
            &[(path, r#"[{"id":"r","v":0},{"id":"s"}]"#)],
            "base",
        );
        save(
            &data,
            "work",
            &[(path, r#"[{"id":"r","v":2},{"id":"s"}]"#)],
            "work edits r",
        );
        save(
            &data,
            MAIN_BRANCH,
            &[(path, r#"[{"id":"r","v":1}]"#)],
            "main edits r, drops s",
        );

        let conflicts = conflicts_of(&data);
        assert_eq!(conflicts.conflicts.len(), 1);
        assert_eq!(conflicts.conflicts[0].id.as_deref(), Some("r"));
        let choices = choose(&conflicts, crate::config_file::Side::Work);
        assert!(matches!(
            bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap(),
            BringCurrent::Done(_)
        ));
        assert_eq!(
            read_on(&data, "work", path).as_deref(),
            Some("[\n  {\"id\":\"r\",\"v\":2}\n]")
        );
    }

    /// A choice made against tips that have since moved is refused, and nothing is written.
    #[test]
    fn choices_against_moved_tips_are_refused() {
        let data = temp_dir("stale-choices");
        let path = "shared/routes.json";
        save(&data, MAIN_BRANCH, &[(path, r#"[{"id":"r","v":0}]"#)], "base");
        save(&data, "work", &[(path, r#"[{"id":"r","v":2}]"#)], "work");
        save(&data, MAIN_BRANCH, &[(path, r#"[{"id":"r","v":1}]"#)], "main");
        let choices = choose(&conflicts_of(&data), crate::config_file::Side::Main);
        save(
            &data,
            MAIN_BRANCH,
            &[("shared/destinations.json", "[]")],
            "main moves on",
        );
        let tip = branch_tip(&repo_path(&data), "work");

        let err = bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap_err();
        assert!(err.to_string().contains("moved"), "{err}");
        assert_eq!(branch_tip(&repo_path(&data), "work"), tip);

        let mut forged = choose(&conflicts_of(&data), crate::config_file::Side::Main);
        forged.picks[0].id = Some("nothing".to_string());
        assert!(bring_current(&data, "work", &Actor::system(), Some(&forged)).is_err());
        assert_eq!(branch_tip(&repo_path(&data), "work"), tip);
    }

    /// A lookup table's file goes with the version of the table chosen, so the two always belong together.
    #[test]
    fn a_lookup_tables_file_follows_its_table() {
        let data = temp_dir("lookup-follows");
        let tables = "groups/west/lookup-tables.json";
        let file = "groups/west/lookups/t.csv";
        let table = |delimiter: &str| {
            format!(r#"[{{"id":"t","type":"csv","path":"lookups/t.csv","delimiter":"{delimiter}"}}]"#)
        };
        save(&data, MAIN_BRANCH, &[(tables, &table(",")), (file, "base")], "base");
        save(&data, "work", &[(tables, &table(";")), (file, "work")], "work");
        save(&data, MAIN_BRANCH, &[(tables, &table("|")), (file, "main")], "main");

        let conflicts = conflicts_of(&data);
        assert_eq!(
            conflicts.conflicts.len(),
            1,
            "the table is the one question: {conflicts:?}"
        );
        let choices = choose(&conflicts, crate::config_file::Side::Work);
        bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap();
        assert_eq!(read_on(&data, "work", file).as_deref(), Some("work"));
    }

    /// Choosing a side for a table takes only the file that side's version names: a file another table still names
    /// stays as the merge has it.
    #[test]
    fn a_tables_choice_takes_only_the_file_its_version_names() {
        let data = temp_dir("lookup-follows-one");
        let tables = "groups/west/lookup-tables.json";
        let table = |id: &str, file: &str, delimiter: &str| {
            format!(r#"{{"id":"{id}","type":"csv","path":"lookups/{file}","delimiter":"{delimiter}"}}"#)
        };
        let t = "groups/west/lookups/t.csv";
        let p2 = "groups/west/lookups/p2.csv";
        save(
            &data,
            MAIN_BRANCH,
            &[(tables, &format!("[{}]", table("t", "t.csv", ","))), (t, "t")],
            "base",
        );
        save(
            &data,
            "work",
            &[
                (
                    tables,
                    &format!("[{},{}]", table("t", "p2.csv", ","), table("u", "p2.csv", ",")),
                ),
                (p2, "p2"),
            ],
            "work points t and a new u at p2",
        );
        save(
            &data,
            MAIN_BRANCH,
            &[(tables, &format!("[{}]", table("t", "t.csv", ";")))],
            "main",
        );

        let conflicts = conflicts_of(&data);
        assert_eq!(conflicts.conflicts.len(), 1, "{conflicts:?}");
        let choices = choose(&conflicts, crate::config_file::Side::Main);
        bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap();
        assert_eq!(read_on(&data, "work", t).as_deref(), Some("t"));
        assert_eq!(read_on(&data, "work", p2).as_deref(), Some("p2"), "u still names it");
    }

    /// Tables that share a file need the same side: the file can come from only one.
    #[test]
    fn tables_sharing_a_file_are_refused_different_sides() {
        let data = temp_dir("lookup-shared");
        let tables = "groups/west/lookup-tables.json";
        let file = "groups/west/lookups/s.csv";
        let both = |delimiter: &str| {
            let table =
                |id: &str| format!(r#"{{"id":"{id}","type":"csv","path":"lookups/s.csv","delimiter":"{delimiter}"}}"#);
            format!("[{},{}]", table("t"), table("u"))
        };
        save(&data, MAIN_BRANCH, &[(tables, &both(",")), (file, "base")], "base");
        save(&data, "work", &[(tables, &both(";")), (file, "work")], "work");
        save(&data, MAIN_BRANCH, &[(tables, &both("|")), (file, "main")], "main");
        let tip = branch_tip(&repo_path(&data), "work");

        let mut mixed = choose(&conflicts_of(&data), crate::config_file::Side::Main);
        assert_eq!(mixed.picks.len(), 2, "{mixed:?}");
        mixed.picks[1].side = crate::config_file::Side::Work;
        let err = bring_current(&data, "work", &Actor::system(), Some(&mixed)).unwrap_err();
        assert!(err.to_string().contains("different sides"), "{err}");
        assert_eq!(branch_tip(&repo_path(&data), "work"), tip);

        let choices = choose(&conflicts_of(&data), crate::config_file::Side::Work);
        bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap();
        assert_eq!(read_on(&data, "work", file).as_deref(), Some("work"));
    }

    /// A line merge can call clean an edit it lined up with a copy of the lines it changed, landing it in another
    /// object. Here the branch adds a table whose rows repeat the base's: git's text puts main's edit to `table-11`
    /// into `table-22`. Merged by object, the edit both sides made to `table-11` is the author's to choose.
    #[test]
    fn an_edit_git_lines_up_with_another_object_is_merged_by_object() {
        let data = temp_dir("misplaced-edit");
        let path = "shared/lookup-tables.json";
        let table = |id: &str, value: &str| {
            serde_json::json!({"id": id, "type": "inline", "headers": ["key", "value"],
                "rows": [["k1", value], ["k2", "v2"]]})
        };
        let file = |tables: Vec<serde_json::Value>| serde_json::to_string_pretty(&tables).unwrap();
        save(
            &data,
            MAIN_BRANCH,
            &[(path, &file(vec![table("table-11", "v1")]))],
            "base",
        );
        save(
            &data,
            "work",
            &[(path, &file(vec![table("table-11", "mine"), table("table-22", "v1")]))],
            "work edits table-11 and adds table-22",
        );
        save(
            &data,
            MAIN_BRANCH,
            &[(path, &file(vec![table("table-11", "theirs")]))],
            "main edits table-11",
        );

        let conflicts = conflicts_of(&data);
        let asked: Vec<(&str, Option<&str>)> = conflicts
            .conflicts
            .iter()
            .map(|c| (c.path.as_str(), c.id.as_deref()))
            .collect();
        assert_eq!(asked, [(path, Some("table-11"))]);
        bring_current(
            &data,
            "work",
            &Actor::system(),
            Some(&choose(&conflicts, crate::config_file::Side::Main)),
        )
        .unwrap();
        let merged: Vec<serde_json::Value> = serde_json::from_str(&read_on(&data, "work", path).unwrap()).unwrap();
        assert_eq!(merged, [table("table-11", "theirs"), table("table-22", "v1")]);
    }

    /// Git merges these two edits cleanly but puts `main`'s edit to `s1` into the branch's copy of `s1`, so a
    /// pipeline both sides changed is the author's choice.
    #[test]
    fn a_pipeline_both_sides_changed_is_the_authors_choice() {
        let data = temp_dir("pipeline-both-changed");
        let path = "shared/pipelines/p.json";
        let step = |id: &str, edited: Option<(usize, &str)>| {
            let assignments: Vec<serde_json::Value> = (0..8)
                .map(|i| {
                    let expr = match edited {
                        Some((at, value)) if at == i => value.to_string(),
                        _ => format!("v{i}"),
                    };
                    serde_json::json!({"target": format!("f{i}"), "expr": expr})
                })
                .collect();
            serde_json::json!({"id": id, "type": "eval", "assignments": assignments})
        };
        let file = |steps: Vec<serde_json::Value>| {
            serde_json::to_string_pretty(&serde_json::json!({"id": "p", "steps": steps})).unwrap()
        };
        save(&data, MAIN_BRANCH, &[(path, &file(vec![step("s1", None)]))], "base");
        let work = file(vec![step("s2", None), step("s1", Some((0, "mine")))]);
        save(&data, "work", &[(path, &work)], "work copies s1 and edits it");
        save(
            &data,
            MAIN_BRANCH,
            &[(path, &file(vec![step("s1", Some((1, "theirs")))]))],
            "main edits s1",
        );

        let conflicts = conflicts_of(&data);
        let asked: Vec<(&str, Option<&str>)> = conflicts
            .conflicts
            .iter()
            .map(|c| (c.path.as_str(), c.id.as_deref()))
            .collect();
        assert_eq!(asked, [(path, None)]);
        bring_current(
            &data,
            "work",
            &Actor::system(),
            Some(&choose(&conflicts, crate::config_file::Side::Work)),
        )
        .unwrap();
        assert_eq!(read_on(&data, "work", path).unwrap(), work);
    }

    /// Git merges these edits cleanly, but an object both sides changed is the author's choice, whichever fields they
    /// changed.
    #[test]
    fn an_object_both_sides_changed_is_the_authors_choice() {
        let data = temp_dir("fields-merge");
        let path = "shared/sources.json";
        save(
            &data,
            MAIN_BRANCH,
            &[(
                path,
                "[\n  {\n    \"id\": \"a\",\n    \"x\": 0,\n    \"pad\": 0,\n    \"y\": 0\n  }\n]",
            )],
            "base",
        );
        save(
            &data,
            "work",
            &[(
                path,
                "[\n  {\n    \"id\": \"a\",\n    \"x\": 0,\n    \"pad\": 0,\n    \"y\": 2\n  }\n]",
            )],
            "work",
        );
        save(
            &data,
            MAIN_BRANCH,
            &[(
                path,
                "[\n  {\n    \"id\": \"a\",\n    \"x\": 1,\n    \"pad\": 0,\n    \"y\": 0\n  }\n]",
            )],
            "main",
        );

        let conflicts = conflicts_of(&data);
        let asked: Vec<(&str, Option<&str>)> = conflicts
            .conflicts
            .iter()
            .map(|c| (c.path.as_str(), c.id.as_deref()))
            .collect();
        assert_eq!(asked, [(path, Some("a"))]);
    }

    /// Once `main` and the branch have each merged the other, they have two merge bases. A section file that both then
    /// change is the author's choice, even where they changed different objects.
    #[test]
    fn a_section_with_two_merge_bases_is_a_choice_of_the_file() {
        let data = temp_dir("two-merge-bases");
        let sources = "shared/sources.json";
        save(&data, MAIN_BRANCH, &[(sources, r#"[{"id":"a","x":0}]"#)], "base");
        let work = save(&data, "work", &[("notes.txt", "work")], "work");
        let main = save(&data, MAIN_BRANCH, &[("other.txt", "main")], "main");
        let repo = repo_path(&data);
        let tree = tree_of(&repo, &main).unwrap();
        for (branch, tip, other) in [("work", &work, &main), (MAIN_BRANCH, &main, &work)] {
            let merge = commit_tree(
                &repo,
                &tree,
                &[tip, other],
                &["merge"],
                &Actor::system(),
                Ordered::Clock,
            )
            .unwrap();
            swap_ref(&repo, &format!("refs/heads/{branch}"), &merge, Some(tip)).unwrap();
        }
        save(
            &data,
            MAIN_BRANCH,
            &[(sources, r#"[{"id":"a","x":1}]"#)],
            "main edits a",
        );
        save(
            &data,
            "work",
            &[(sources, r#"[{"id":"a","x":0},{"id":"b"}]"#)],
            "work adds b",
        );

        let conflicts = conflicts_of(&data).conflicts;
        let asked: Vec<(&str, Option<&str>)> = conflicts.iter().map(|c| (c.path.as_str(), c.id.as_deref())).collect();
        assert_eq!(asked, [(sources, None)]);
    }

    /// A section of a group the branch deleted is the author's choice, never rebuilt from the other side's objects.
    #[test]
    fn a_section_a_side_deleted_is_a_choice_of_the_file() {
        let data = temp_dir("group-deleted");
        let sources = "groups/west/sources.json";
        save(&data, MAIN_BRANCH, &[(sources, r#"[{"id":"a"}]"#)], "base");
        save(&data, "work", &[("shared/routes.json", "[]")], "work starts");
        let repo = repo_path(&data);
        let tip = branch_tip(&repo, "work").unwrap();
        let removal = [FileEdit {
            path: sources.to_string(),
            content: None,
        }];
        commit_edits(
            &repo,
            "work",
            &tip,
            Some(&tip),
            &removal,
            "remove west",
            &Actor::system(),
        )
        .unwrap();
        save(
            &data,
            MAIN_BRANCH,
            &[(sources, r#"[{"id":"a"},{"id":"c"}]"#)],
            "main adds c",
        );

        let conflicts = conflicts_of(&data);
        assert_eq!(conflicts.conflicts.len(), 1, "{conflicts:?}");
        assert_eq!(
            (
                conflicts.conflicts[0].path.as_str(),
                conflicts.conflicts[0].id.as_deref()
            ),
            (sources, None)
        );
        let choices = choose(&conflicts, crate::config_file::Side::Work);
        bring_current(&data, "work", &Actor::system(), Some(&choices)).unwrap();
        assert_eq!(read_on(&data, "work", sources), None);
    }

    /// A file both sides removed is no conflict, whatever else either added.
    #[test]
    fn a_file_both_removed_is_no_conflict() {
        let data = temp_dir("both-removed");
        let pipeline = "shared/pipelines/x.json";
        save(&data, MAIN_BRANCH, &[(pipeline, "{}")], "base");
        save(&data, "work", &[("shared/sources.json", "[]")], "work starts");
        let repo = repo_path(&data);
        for (branch, extra) in [("work", None), (MAIN_BRANCH, Some("notes.txt"))] {
            let tip = branch_tip(&repo, branch).unwrap();
            let mut edits = vec![FileEdit {
                path: pipeline.to_string(),
                content: None,
            }];
            edits.extend(extra.map(|p| FileEdit {
                path: p.to_string(),
                content: Some(b"new".to_vec()),
            }));
            commit_edits(&repo, branch, &tip, Some(&tip), &edits, "remove x", &Actor::system()).unwrap();
        }

        brought_current(&data, "work").unwrap();
        assert_eq!(read_on(&data, "work", pipeline), None);
        assert_eq!(read_on(&data, "work", "notes.txt").as_deref(), Some("new"));
    }

    #[test]
    fn a_branch_that_is_not_there_is_said_plainly() {
        let data = data_with_branch("missing-branch", "work");
        for err in [
            deploy_change(&data, "gone", &Actor::system()).unwrap_err(),
            bring_current(&data, "gone", &Actor::system(), None).unwrap_err(),
        ] {
            assert!(err.to_string().contains("no branch gone"), "{err}");
        }
    }

    // -- reading a commit -------------------------------------------------

    /// A bundle on `main`, with a pipeline, a symlink and a missing file to ask about.
    fn commit_with_a_bundle(name: &str) -> (PathBuf, String) {
        let data = temp_dir(&format!("tree-{name}"));
        save(
            &data,
            MAIN_BRANCH,
            &[
                ("groups/standalone/system.json", r#"{"version":1}"#),
                ("groups/standalone/sources.json", "[]"),
                ("groups/standalone/pipelines/orders.json", r#"{"id":"orders"}"#),
            ],
            "a bundle",
        );
        let commit = commit_a_symlink(
            &repo_path(&data),
            MAIN_BRANCH,
            "groups/standalone/evil.csv",
            "/etc/passwd",
        );
        (data, commit)
    }

    #[test]
    fn a_tree_listing_names_what_is_in_one_directory() {
        let (data, commit) = commit_with_a_bundle("listing");
        let entries = list_tree(&repo_path(&data), &commit, "groups/standalone").unwrap();

        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(
            names.contains(&"system.json") && names.contains(&"pipelines"),
            "{names:?}"
        );
        assert!(entries.iter().any(|e| e.name == "pipelines" && e.is_dir()));
        assert!(
            !names.contains(&"orders.json"),
            "not recursive: a bundle names what it reads"
        );
    }

    /// Git never follows a symlink resolving a path, but reading one hands back its target text as though it were the
    /// file, so a reader has to be able to see what it is.
    #[cfg(unix)]
    #[test]
    fn a_committed_symlink_is_visible_as_one() {
        let (data, commit) = commit_with_a_bundle("symlink");
        let entries = list_tree(&repo_path(&data), &commit, "groups/standalone").unwrap();
        let evil = entries.iter().find(|e| e.name == "evil.csv").expect("it was committed");
        assert!(evil.is_symlink());

        let read = read_blobs(&repo_path(&data), &commit, &["groups/standalone/evil.csv".to_string()]).unwrap();
        assert_eq!(
            read[0].as_deref(),
            Some(&b"/etc/passwd"[..]),
            "the blob is the target text, not the file it names"
        );
    }

    #[test]
    fn a_directory_that_is_not_in_the_commit_lists_as_nothing() {
        let (data, commit) = commit_with_a_bundle("absent-dir");
        assert_eq!(list_tree(&repo_path(&data), &commit, "shared").unwrap(), vec![]);
    }

    #[test]
    fn blobs_are_read_in_the_order_asked_with_gaps_where_the_commit_has_none() {
        let (data, commit) = commit_with_a_bundle("batch");
        let asked = [
            "groups/standalone/system.json".to_string(),
            "groups/standalone/nothing-here.json".to_string(),
            "groups/standalone/sources.json".to_string(),
        ];
        let read = read_blobs(&repo_path(&data), &commit, &asked).unwrap();

        assert_eq!(read.len(), 3);
        assert_eq!(read[0].as_deref(), Some(&br#"{"version":1}"#[..]));
        assert_eq!(read[1], None, "a path the commit does not hold");
        assert_eq!(read[2].as_deref(), Some(&b"[]"[..]));
    }

    #[test]
    fn asking_for_nothing_reads_nothing() {
        let (data, commit) = commit_with_a_bundle("empty-batch");
        assert_eq!(read_blobs(&repo_path(&data), &commit, &[]).unwrap(), vec![]);
    }

    // -- attribution -------------------------------------------------------

    /// The author is whoever asked; the committer is the leader, which wrote every object here. That is git's own
    /// distinction, and it means `git log` names somebody to ask about a change without claiming they ran a
    /// command.
    #[test]
    fn a_commit_carries_its_author_and_the_leader_as_committer() {
        let repo = repo_with_one_commit("authored");
        let main = main_head(&repo).unwrap();
        let dana = Actor::account("u_abc123", "Dana Okafor");
        let commit = at(commit_edits(&repo, "work", &main, None, &[wrote("a.json", "1")], "edit", &dana).unwrap());

        let (author, committer) = signatures_of(&repo, &commit);
        assert_eq!(author.0, "Dana Okafor");
        assert_eq!(author.1, "u_abc123@smeltr.invalid");
        assert_eq!(committer.0, "smeltr-leader");
    }

    pub(super) fn committer_seconds(repo: &Path, commit: &str) -> i64 {
        let repo = open(repo).unwrap();
        let commit = repo.find_commit(commit.parse::<gix::ObjectId>().unwrap()).unwrap();
        commit.committer().unwrap().time().unwrap().seconds
    }

    /// The address is built from the immutable id, so renaming somebody changes what later commits say and
    /// nothing about who wrote the earlier ones.
    #[test]
    fn renaming_somebody_does_not_touch_what_they_already_wrote() {
        let repo = repo_with_one_commit("renamed");
        let main = main_head(&repo).unwrap();
        let before = at(commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("a.json", "1")],
            "first",
            &Actor::account("u_abc123", "Dana Okafor"),
        )
        .unwrap());
        let after = at(commit_edits(
            &repo,
            "work",
            &before,
            Some(&before),
            &[wrote("a.json", "2")],
            "second",
            &Actor::account("u_abc123", "Dana Okafor-Smith"),
        )
        .unwrap());

        assert_eq!(signatures_of(&repo, &before).0.0, "Dana Okafor");
        assert_eq!(signatures_of(&repo, &after).0.0, "Dana Okafor-Smith");
        assert_eq!(
            signatures_of(&repo, &before).0.1,
            signatures_of(&repo, &after).0.1,
            "one person, one address"
        );
    }

    /// What the leader does on its own behalf says so, rather than borrowing whoever happened to be signed in.
    #[test]
    fn what_no_person_asked_for_is_authored_by_the_leader() {
        let repo = repo_with_one_commit("system");
        let main = main_head(&repo).unwrap();
        let commit = at(commit_edits(
            &repo,
            "work",
            &main,
            None,
            &[wrote("a.json", "1")],
            "reconcile",
            &Actor::system(),
        )
        .unwrap());
        assert_eq!(signatures_of(&repo, &commit).0.0, "smeltr-leader");
    }

    /// A newline in a display name would end the author line and start whatever came after it. Validation refuses
    /// one long before here; this is the second line, where getting it wrong writes a commit object that lies.
    #[test]
    fn an_identity_cannot_carry_what_would_end_the_author_line() {
        assert_eq!(sanitize_identity("Dana\n<someone@else>"), "Dana someone@else");
        assert_eq!(sanitize_identity("a\rb"), "a b");
        assert_eq!(sanitize_identity("  Dana  "), "Dana");
    }

    /// A name that sanitizes away entirely still has to be a name: git refuses an empty one.
    #[test]
    fn an_identity_that_sanitizes_to_nothing_becomes_a_placeholder() {
        assert_eq!(sanitize_identity("<<>>"), "unknown");
        assert_eq!(sanitize_identity("   "), "unknown");
    }

    /// `(name, email)` of a commit's author and committer.
    fn signatures_of(repo: &Path, commit: &str) -> ((String, String), (String, String)) {
        let repo = open(repo).unwrap();
        let id: gix::ObjectId = commit.parse().unwrap();
        let object = repo.find_object(id).unwrap();
        let commit = object.into_commit();
        let commit = commit.decode().unwrap();
        let pair = |s: gix::actor::SignatureRef<'_>| (s.name.to_string(), s.email.to_string());
        (pair(commit.author().unwrap()), pair(commit.committer().unwrap()))
    }
}
