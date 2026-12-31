//! Reading branches and history, against the bare repository: a branch is a ref, and nothing here needs a checkout.
//! Every one of these takes a branch name through `check_branch_name` first, because the name reaches git as an
//! argument.

use std::collections::BTreeSet;

use super::*;

/// A branch as the GUI lists it. `ahead` and `behind` are counted against `main`, which is what makes a branch work
/// in flight rather than a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchSummary {
    pub name: String,
    pub head: String,
    /// Committer date of the tip, in unix seconds: the last save.
    pub last_save: i64,
    /// Commits the branch has that `main` does not.
    pub ahead: u32,
    /// Commits `main` has that the branch does not.
    pub behind: u32,
}

/// One file's difference between two revisions.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
pub struct FileChange {
    pub path: String,
    /// `A`, `M` or `D`. Rename detection is off, so a move is an add and a delete -- which is what a bundle's
    /// one-file-per-pipeline layout means anyway.
    status: String,
    added: u32,
    removed: u32,
}

/// What two revisions differ in: each file, and the hunks of all of them or of one.
#[derive(Debug, Default, serde::Serialize, schemars::JsonSchema)]
pub struct Diff {
    pub files: Vec<FileChange>,
    /// Unified diff, for the whole change or for one path alone.
    pub diff: String,
}

/// [`Diff`] between two sets of files, each by its forward-slash path, for the whole of them or for `path` alone.
/// A file only one side has is added or deleted.
pub fn diff_of_files(
    before: &std::collections::BTreeMap<String, Vec<u8>>,
    after: &std::collections::BTreeMap<String, Vec<u8>>,
    path: Option<&str>,
) -> Result<Diff, GitError> {
    let mut out = Diff::default();
    let paths: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    for at in paths.into_iter().filter(|at| path.is_none_or(|p| p == at.as_str())) {
        let (old, new) = (before.get(at), after.get(at));
        let status = match (old, new) {
            (None, _) => "A",
            (_, None) => "D",
            (Some(old), Some(new)) if old == new => continue,
            _ => "M",
        };
        let (old, new) = (old.map_or(&[][..], Vec::as_slice), new.map_or(&[][..], Vec::as_slice));
        out.files.push(file_change(at.clone(), status, old, new));
        out.diff.push_str(&file_patch(at, old, new)?);
    }
    Ok(out)
}

/// One commit, as a history entry.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CommitSummary {
    pub commit: String,
    /// A deployed change's title, which is what the merge carried onto `main`.
    pub subject: String,
    pub body: String,
    /// Committer date, unix seconds.
    pub time: i64,
    pub files: Vec<String>,
    /// Who wrote it, as they were called then. `smeltr-leader` for a commit no person asked for, and for every
    /// commit written before smeltr recorded an author.
    pub author: String,
    /// The account behind that name, taken back out of the synthetic address. `None` for a commit whose author is
    /// not one, which is what makes "mine" answerable without matching on display names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author_id: Option<String>,
    /// Who deployed it, where the commit says. `None` for anything but a deploy, where there is only one person.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployer_id: Option<String>,
}

/// Every branch, `main` included. Callers filter: `main` is not editable, but it is listed where a diff needs it.
pub fn list_branches(repo_path: &Path) -> Result<Vec<BranchSummary>, GitError> {
    let repo = open(repo_path)?;
    let failed = |e: String| GitError::failed(format!("listing branches: {e}"));
    let mut branches = Vec::new();
    for (name, head) in branch_tips(repo_path)? {
        let tip = gix::ObjectId::from_hex(head.as_bytes()).map_err(|e| failed(e.to_string()))?;
        let last_save = (repo.find_commit(tip).map_err(|e| failed(e.to_string()))?.time())
            .map_err(|e| failed(e.to_string()))?
            .seconds;
        let (ahead, behind) = ahead_behind_in(&repo, &name)?;
        branches.push(BranchSummary {
            name,
            head,
            last_save,
            ahead,
            behind,
        });
    }
    Ok(branches)
}

/// How far `branch` has moved from `main`, and `main` from it. `(0, 0)` for `main` itself.
pub fn ahead_behind(repo_path: &Path, branch: &str) -> Result<(u32, u32), GitError> {
    check_branch_name(branch)?;
    ahead_behind_in(&*open(repo_path)?, branch)
}

pub(super) fn ahead_behind_in(repo: &gix::Repository, branch: &str) -> Result<(u32, u32), GitError> {
    let tip = resolve(repo, branch)?;
    let head = resolve(repo, MAIN_BRANCH)?;
    // Each side is what the other cannot reach, which is `rev-list --left-right` counted one direction at a time.
    let reachable_only_from = |from: gix::ObjectId, hidden: gix::ObjectId| -> Result<u32, GitError> {
        let walk = repo
            .rev_walk([from])
            .with_hidden([hidden])
            .all()
            .map_err(|e| GitError::failed(format!("counting {branch:?} against {MAIN_BRANCH}: {e}")))?;
        let mut count = 0;
        for info in walk {
            info.map_err(|e| GitError::failed(format!("counting {branch:?} against {MAIN_BRANCH}: {e}")))?;
            count += 1;
        }
        Ok(count)
    };
    Ok((reachable_only_from(tip, head)?, reachable_only_from(head, tip)?))
}

/// What `branch` changes, against the `main` it branched from rather than against `main`'s tip: a commit that landed
/// on `main` afterward is not this branch's doing.
pub fn changed_files(repo_path: &Path, branch: &str) -> Result<Vec<FileChange>, GitError> {
    branch_changes(repo_path, branch).map(|(_, files)| files)
}

/// [`branch_base`] and [`changed_files`] of `branch`, finding where it left `main` once for both.
pub fn branch_changes(repo_path: &Path, branch: &str) -> Result<(String, Vec<FileChange>), GitError> {
    check_branch_name(branch)?;
    diff_files(repo_path, branch)
}

/// [`changed_files`] of `tip`, a commit a branch was at: what a caller judges and then acts on with that same tip,
/// since the branch can move between the two.
pub fn changed_files_at(repo_path: &Path, tip: &str) -> Result<Vec<FileChange>, GitError> {
    check_commit_id(tip)?;
    diff_files(repo_path, tip).map(|(_, files)| files)
}

/// The commit `branch` left `main` at, or `main`'s tip where the two share no commit. Its changes are measured against
/// it ([`changed_files`]).
pub fn branch_base(repo_path: &Path, branch: &str) -> Result<String, GitError> {
    check_branch_name(branch)?;
    let (base, _) = since_main(&*open(repo_path)?, branch)?;
    Ok(base.to_string())
}

/// Whether `commit` is in `tip`'s history, `tip` included. `tip` is a branch, or a commit id a branch stood at.
pub fn reachable_from(repo_path: &Path, commit: &str, tip: &str) -> Result<bool, GitError> {
    check_commit_id(commit)?;
    check_branch_name(tip)?;
    is_ancestor(repo_path, commit, tip)
}

/// Where `branch` left `main`, and where it is now. A branch is read against the commit it started from rather
/// than against `main`'s tip: what somebody else deployed afterward is not this change's doing.
///
/// A branch can share no commit with `main`, because a sync can replace `main` with a remote's that has a history of
/// its own. Such a branch is read against `main`'s tip.
fn since_main(repo: &gix::Repository, branch: &str) -> Result<(gix::ObjectId, gix::ObjectId), GitError> {
    let tip = resolve(repo, branch)?;
    let head = resolve(repo, MAIN_BRANCH)?;
    let base = repo
        .merge_base(tip, head)
        .map_err(|e| GitError::failed(format!("couldn't find where {branch:?} left {MAIN_BRANCH}: {e}")))?
        .map_or(head, gix::Id::detach);
    Ok((base, tip))
}

/// The file changes between two commits' trees, directories dropped.
fn tree_changes(
    repo: &gix::Repository,
    old: gix::ObjectId,
    new: gix::ObjectId,
) -> Result<Vec<gix::object::tree::diff::ChangeDetached>, GitError> {
    let failed = |e: String| GitError::failed(format!("diffing {old} against {new}: {e}"));
    let old = repo
        .find_commit(old)
        .map_err(|e| failed(e.to_string()))?
        .tree()
        .map_err(|e| failed(e.to_string()))?;
    let new = repo
        .find_commit(new)
        .map_err(|e| failed(e.to_string()))?
        .tree()
        .map_err(|e| failed(e.to_string()))?;
    let mut changes = repo
        .diff_tree_to_tree(&old, &new, gix::diff::Options::default())
        .map_err(|e| failed(e.to_string()))?;
    changes.retain(|change| change.entry_mode().is_blob_or_symlink());
    Ok(changes)
}

/// What a path was and became: its mode and blob, or `None` on a side it is not on.
pub(super) type Side = Option<(gix::objs::tree::EntryMode, gix::ObjectId)>;

pub(super) fn sides(change: &gix::object::tree::diff::ChangeDetached) -> (Side, Side) {
    use gix::object::tree::diff::ChangeDetached as Change;
    match change {
        Change::Addition { entry_mode, id, .. } => (None, Some((*entry_mode, *id))),
        Change::Deletion { entry_mode, id, .. } => (Some((*entry_mode, *id)), None),
        Change::Modification {
            previous_entry_mode,
            previous_id,
            entry_mode,
            id,
            ..
        } => (Some((*previous_entry_mode, *previous_id)), Some((*entry_mode, *id))),
        Change::Rewrite {
            source_entry_mode,
            source_id,
            entry_mode,
            id,
            ..
        } => (Some((*source_entry_mode, *source_id)), Some((*entry_mode, *id))),
    }
}

/// The bytes on one side. An absent side is empty, which is what a diff against nothing is.
pub(super) fn side_bytes(repo: &gix::Repository, side: &Side) -> Result<Vec<u8>, GitError> {
    let Some((_, id)) = side else {
        return Ok(Vec::new());
    };
    Ok(repo
        .find_object(*id)
        .map_err(|e| GitError::failed(format!("reading {id}: {e}")))?
        .detach()
        .data)
}

/// Git's own test: a NUL anywhere in the first 8000 bytes.
fn is_binary(bytes: &[u8]) -> bool {
    bytes.iter().take(8000).any(|b| *b == 0)
}

/// The line diff of two blobs, with the slider heuristic git applies after Myers so hunks land where a reader
/// expects them.
fn line_diff<'a>(
    before: &'a [u8],
    after: &'a [u8],
) -> (gix::diff::blob::Diff, gix::diff::blob::InternedInput<&'a [u8]>) {
    let input = gix::diff::blob::InternedInput::new(before, after);
    let diff = gix::diff::blob::diff_with_slider_heuristics(gix::diff::blob::Algorithm::Myers, &input);
    (diff, input)
}

/// Where `branch` left `main`, and what it has changed since.
fn diff_files(repo_path: &Path, branch: &str) -> Result<(String, Vec<FileChange>), GitError> {
    let repo = open(repo_path)?;
    let (base, tip) = since_main(&repo, branch)?;
    Ok((base.to_string(), files_between(&repo, base, tip)?))
}

/// What two commits differ in, as one entry per file.
fn files_between(repo: &gix::Repository, old: gix::ObjectId, new: gix::ObjectId) -> Result<Vec<FileChange>, GitError> {
    let mut changes = Vec::new();
    for change in tree_changes(repo, old, new)? {
        let (before, after) = sides(&change);
        let status = match &change {
            gix::object::tree::diff::ChangeDetached::Addition { .. } => "A",
            gix::object::tree::diff::ChangeDetached::Deletion { .. } => "D",
            _ => "M",
        };
        changes.push(file_change(
            change.location().to_string(),
            status,
            &side_bytes(repo, &before)?,
            &side_bytes(repo, &after)?,
        ));
    }
    Ok(changes)
}

/// The unified diff of `branch` against where it left `main`, whole or for one path.
pub fn diff_unified(repo_path: &Path, branch: &str, path: Option<&str>) -> Result<String, GitError> {
    check_branch_name(branch)?;
    let repo = open(repo_path)?;
    let (base, tip) = since_main(&repo, branch)?;
    unified_between(&repo, base, tip, path)
}

fn unified_between(
    repo: &gix::Repository,
    old: gix::ObjectId,
    new: gix::ObjectId,
    path: Option<&str>,
) -> Result<String, GitError> {
    let mut out = String::new();
    for change in tree_changes(repo, old, new)? {
        let at = change.location().to_string();
        if path.is_some_and(|wanted| wanted != at) {
            continue;
        }
        out.push_str(&patch(repo, &change, &at)?);
    }
    Ok(out)
}

/// What landed between two commits, whichever branch they are on. A writer whose save was refused is looking at
/// somebody else's commit on the branch they share, which is neither a branch against `main` nor a deploy.
pub fn changed_between(repo_path: &Path, from: &str, to: &str) -> Result<Vec<FileChange>, GitError> {
    let repo = open(repo_path)?;
    let (old, new) = (commit_at(&repo, from)?, commit_at(&repo, to)?);
    files_between(&repo, old, new)
}

/// [`changed_between`] with the line diff of every file, or of `path` alone. Both are of the same two commits, so a
/// caller who checks `files` has checked all that `diff` shows, even when `from` or `to` is a branch that moves
/// meanwhile.
pub fn diff_between(repo_path: &Path, from: &str, to: &str, path: Option<&str>) -> Result<Diff, GitError> {
    let repo = open(repo_path)?;
    let (old, new) = (commit_at(&repo, from)?, commit_at(&repo, to)?);
    let files = files_between(&repo, old, new)?;
    let diff = unified_between(&repo, old, new, path)?;
    Ok(Diff { files, diff })
}

/// [`file_patch`] of one change between two trees.
fn patch(
    repo: &gix::Repository,
    change: &gix::object::tree::diff::ChangeDetached,
    at: &str,
) -> Result<String, GitError> {
    let (before, after) = sides(change);
    file_patch(at, &side_bytes(repo, &before)?, &side_bytes(repo, &after)?)
}

/// What one file's change between `before` and `after` adds and removes, as a branch's file list shows it. `status`
/// is `A`, `M` or `D`.
fn file_change(path: String, status: &str, before: &[u8], after: &[u8]) -> FileChange {
    // A binary file has no lines to count, which is the `-` git writes for both.
    let (added, removed) = if is_binary(before) || is_binary(after) {
        (0, 0)
    } else {
        let (diff, _) = line_diff(before, after);
        (diff.count_additions(), diff.count_removals())
    };
    FileChange {
        path,
        status: status.to_string(),
        added,
        removed,
    }
}

/// The hunks of the file at `at` going from `before` to `after`, under the line naming the file they are in.
///
/// What the file's presence, mode and blob ids did is not repeated here: the response carries a `files` list beside
/// this text, and the path, the status and the counts are already on it. The naming line stays, because it is what
/// separates one file's hunks from the next's.
fn file_patch(at: &str, before: &[u8], after: &[u8]) -> Result<String, GitError> {
    let mut out = format!("diff --git a/{at} b/{at}\n");
    if is_binary(before) || is_binary(after) {
        out.push_str(&format!("Binary files a/{at} and b/{at} differ\n"));
        return Ok(out);
    }

    let (diff, input) = line_diff(before, after);
    let body = gix::diff::blob::UnifiedDiff::new(
        &diff,
        &input,
        Hunks::default(),
        gix::diff::blob::unified_diff::ContextSize::default(),
    )
    .consume()
    .map_err(|e| GitError::failed(format!("diffing {at}: {e}")))?;
    out.push_str(&body);
    Ok(out)
}

/// What a line whose file ends without one is marked with.
const NO_NEWLINE: &str = "\\ No newline at end of file\n";

/// Hunks as git writes them: a length of one is left off the header, and a last line without a newline is marked
/// rather than quietly given one -- which every bundle file has, since the JSON writer ends without one.
#[derive(Default)]
struct Hunks(String);

impl Hunks {
    /// One side of a hunk header. Git writes a bare line number for a single line, and counts an empty side from
    /// the line before it.
    fn range(start: u32, len: u32) -> String {
        match len {
            0 => format!("{},0", start.saturating_sub(1)),
            1 => format!("{start}"),
            _ => format!("{start},{len}"),
        }
    }
}

impl gix::diff::blob::unified_diff::ConsumeHunk for Hunks {
    type Out = String;

    fn consume_hunk(
        &mut self,
        header: gix::diff::blob::unified_diff::HunkHeader,
        lines: &[(gix::diff::blob::unified_diff::DiffLineKind, &[u8])],
    ) -> std::io::Result<()> {
        use gix::diff::blob::unified_diff::DiffLineKind;

        self.0.push_str(&format!(
            "@@ -{} +{} @@\n",
            Self::range(header.before_hunk_start, header.before_hunk_len),
            Self::range(header.after_hunk_start, header.after_hunk_len)
        ));
        for (kind, content) in lines {
            self.0.push(match kind {
                DiffLineKind::Context => ' ',
                DiffLineKind::Add => '+',
                DiffLineKind::Remove => '-',
            });
            self.0.push_str(&String::from_utf8_lossy(content));
            if !content.ends_with(b"\n") {
                self.0.push('\n');
                self.0.push_str(NO_NEWLINE);
            }
        }
        Ok(())
    }

    fn finish(self) -> String {
        self.0
    }
}

/// The newest `limit` commits reachable from `rev`, each with the files it touched.
///
/// One tree diff per commit read, and each answers for itself.
pub fn log(repo_path: &Path, rev: &str, limit: usize) -> Result<Vec<CommitSummary>, GitError> {
    log_where(repo_path, rev, None, limit, |_| true)
}

/// Why a page of `main`'s history cannot be read on from the cursor given.
pub(crate) fn no_such_page() -> GitError {
    GitError::not_found("`before` does not name a page of main's history")
}

/// [`log`] of the commits whose files `keep` takes: the newest `limit` of those, read back as far as it takes to
/// find them. With `after`, only those the walk from `rev` reaches after that commit, and a refusal when it never
/// reaches it.
pub fn log_where(
    repo_path: &Path,
    rev: &str,
    after: Option<&str>,
    limit: usize,
    mut keep: impl FnMut(&[String]) -> bool,
) -> Result<Vec<CommitSummary>, GitError> {
    let repo = open(repo_path)?;
    let start = resolve(&repo, rev)?;
    let failed = |e: String| GitError::failed(format!("reading the history of {rev}: {e}"));
    // A commit fetched from a remote was written there, by whoever could push to it, so what it says about an account
    // is a claim nobody here checked ([`account_of`]).
    // `None` when nothing was fetched. Walked only as far as the fetched history, so it costs what the leader wrote
    // since, not the whole history.
    let ours: Option<std::collections::HashSet<gix::ObjectId>> = match repo.find_reference(FETCHED_MAIN_REF) {
        Ok(tip) => {
            let tip = tip.into_fully_peeled_id().map_err(|e| failed(e.to_string()))?.detach();
            let walk = repo
                .rev_walk([start])
                .with_hidden([tip])
                .all()
                .map_err(|e| failed(e.to_string()))?;
            Some(
                walk.map(|info| info.map(|info| info.id))
                    .collect::<Result<_, _>>()
                    .map_err(|e| failed(e.to_string()))?,
            )
        }
        Err(_) => None,
    };

    let mut walk = repo.rev_walk([start]).all().map_err(|e| failed(e.to_string()))?;
    if let Some(after) = after {
        let after = gix::ObjectId::from_hex(after.as_bytes()).map_err(|_| no_such_page())?;
        loop {
            let passed = walk.next().ok_or_else(no_such_page)?;
            if passed.map_err(|e| failed(e.to_string()))?.id == after {
                break;
            }
        }
    }
    let mut commits = Vec::new();
    for info in walk {
        if commits.len() >= limit {
            break;
        }
        let info = info.map_err(|e| failed(e.to_string()))?;
        let files = commit_files(&repo, info.id)?;
        if !keep(&files) {
            continue;
        }
        let commit = repo.find_commit(info.id).map_err(|e| failed(e.to_string()))?;
        let message = commit.message_raw().map_err(|e| failed(e.to_string()))?.to_string();
        let mut lines = message.lines();
        let subject = lines.next().unwrap_or_default().to_string();
        let body = lines.collect::<Vec<&str>>().join("\n").trim().to_string();
        let author = commit.author().map_err(|e| failed(e.to_string()))?;
        let ours = ours.as_ref().is_none_or(|ours| ours.contains(&info.id));
        let deployer = deployer_of(&body).map(|a| if ours { a } else { Actor { id: String::new(), ..a } });
        commits.push(CommitSummary {
            commit: info.id.to_string(),
            subject,
            // The trailer is how the deployer is carried, not something to read twice.
            body: strip_trailer(&body, DEPLOYED_BY),
            time: commit.time().map_err(|e| failed(e.to_string()))?.seconds,
            files,
            author: author.name.to_string(),
            author_id: account_of(&author.email.to_string()).filter(|_| ours),
            deployer: deployer.as_ref().map(|a| a.display_name.clone()),
            deployer_id: deployer.filter(|a| !a.id.is_empty()).map(|a| a.id),
        });
    }
    Ok(commits)
}

/// The actor a leader-written signature names. The inverse of [`signature_for`] as far as one exists: a display
/// name went through [`sanitize_identity`] on the way in and is read back as it was written.
///
/// A signature this leader did not write has no account id, and the name is then whatever the commit says.
pub(super) fn actor_of(name: String, email: String) -> Actor {
    Actor::account(&account_of(&email).unwrap_or_default(), &name)
}

/// The account an author address names, if it names one.
///
/// The address is this leader's own construction, so reading it back is reading what was written. What that rests
/// on is the repository: `http.receivepack` is false, so nothing can push one in, and every commit under
/// `refs/heads/` was written here -- but for one a remote's `main` brought, which [`log`] reads no account from. An author line is a claim, and this is the claim being trustworthy because of
/// where it is kept rather than because of what it says -- somebody with the data directory can write any commit
/// they like, and can equally write the account store it would be checked against.
fn account_of(email: &str) -> Option<String> {
    let id = email.strip_suffix("@smeltr.invalid")?;
    let reserved = [Actor::SYSTEM_ID, Actor::HOST_ID, Actor::ANONYMOUS_ID, "smeltr-leader"];
    (!id.is_empty() && !reserved.contains(&id)).then(|| id.to_string())
}

/// The deployer a commit names, where it names one.
fn deployer_of(body: &str) -> Option<Actor> {
    let line = body.lines().rev().find_map(|l| l.strip_prefix(DEPLOYED_BY))?;
    let (name, rest) = line.rsplit_once(" <")?;
    Some(actor_of(name.trim().to_string(), rest.strip_suffix('>')?.to_string()))
}

/// A message without its `trailer` lines.
fn strip_trailer(body: &str, trailer: &str) -> String {
    body.lines()
        .filter(|l| !l.starts_with(trailer))
        .collect::<Vec<&str>>()
        .join("\n")
        .trim()
        .to_string()
}

/// The paths one commit touched, against its first parent. A root commit touches everything it holds.
fn commit_files(repo: &gix::Repository, commit: gix::ObjectId) -> Result<Vec<String>, GitError> {
    let failed = |e: String| GitError::failed(format!("reading what {commit} touched: {e}"));
    let commit = repo.find_commit(commit).map_err(|e| failed(e.to_string()))?;
    let new = commit.tree().map_err(|e| failed(e.to_string()))?;
    let old = match commit.parent_ids().next() {
        Some(parent) => Some(
            repo.find_commit(parent.detach())
                .map_err(|e| failed(e.to_string()))?
                .tree()
                .map_err(|e| failed(e.to_string()))?,
        ),
        None => None,
    };
    let changes = repo
        .diff_tree_to_tree(old.as_ref(), &new, gix::diff::Options::default())
        .map_err(|e| failed(e.to_string()))?;
    Ok(blob_paths(&changes))
}

/// The file paths a tree diff touched. A tree diff reports the directories along the way too; every reader here
/// names files, so the trees are dropped.
fn blob_paths(changes: &[gix::object::tree::diff::ChangeDetached]) -> Vec<String> {
    changes
        .iter()
        .filter(|change| change.entry_mode().is_blob_or_symlink())
        .map(|change| change.location().to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::tests::{data_with_branch, save, temp_dir};
    use super::*;

    #[test]
    fn every_branch_is_listed_with_its_distance_from_main() {
        let data = data_with_branch("list-branches", "work");
        let branches = list_branches(&repo_path(&data)).unwrap();

        let names: Vec<&str> = branches.iter().map(|b| b.name.as_str()).collect();
        assert!(names.contains(&MAIN_BRANCH) && names.contains(&"work"), "{names:?}");

        let work = branches.iter().find(|b| b.name == "work").unwrap();
        assert_eq!((work.ahead, work.behind), (1, 0), "one save, and `main` has not moved");
        assert!(work.last_save > 0, "the tip's committer date is the last save");
    }

    /// What makes a change stale: `main` moved after the branch left it.
    #[test]
    fn a_branch_main_has_moved_past_is_behind() {
        let data = data_with_branch("behind", "work");
        save(&data, MAIN_BRANCH, &[("destinations.json", "[]")], "somebody deployed");

        let (ahead, behind) = ahead_behind(&repo_path(&data), "work").unwrap();
        assert_eq!((ahead, behind), (1, 1));
    }

    #[test]
    fn changed_files_names_what_the_branch_changed_and_by_how_much() {
        let data = data_with_branch("changed-files", "work");
        let changed = changed_files(&repo_path(&data), "work").unwrap();

        assert_eq!(changed.len(), 1, "{changed:?}");
        assert_eq!(changed[0].path, "sources.json");
        assert_eq!(changed[0].status, "A", "`main` starts empty, so this is an add");
        assert_eq!((changed[0].added, changed[0].removed), (1, 0));
    }

    /// The counts `--numstat` gives for the same change, so a file's `+n -n` is git's arithmetic.
    #[test]
    fn changed_files_counts_what_git_numstat_counts() {
        let data = temp_dir("numstat-parity");
        save(
            &data,
            MAIN_BRANCH,
            &[("sources.json", "[\n  1,\n  2,\n  3\n]"), ("routes.json", "[]")],
            "main",
        );
        save(
            &data,
            "work",
            &[
                ("sources.json", "[\n  1,\n  9,\n  3,\n  4\n]"),
                ("destinations.json", "[\n  5\n]"),
            ],
            "work",
        );
        let repo = repo_path(&data);

        let out = std::process::Command::new("git")
            .args(["diff", "--no-renames", "--numstat", &format!("{MAIN_BRANCH}...work")])
            .current_dir(&repo)
            .output()
            .expect("git to run");
        let expected: Vec<(u32, u32, String)> = String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(|line| {
                let mut f = line.splitn(3, '\t');
                (
                    f.next().unwrap().parse().unwrap(),
                    f.next().unwrap().parse().unwrap(),
                    f.next().unwrap().to_string(),
                )
            })
            .collect();
        assert!(!expected.is_empty(), "git found nothing to count");

        let ours: Vec<(u32, u32, String)> = changed_files(&repo, "work")
            .unwrap()
            .into_iter()
            .map(|c| (c.added, c.removed, c.path))
            .collect();
        assert_eq!(ours, expected);
    }

    /// A branch is diffed against where it left `main`, not against `main`'s tip: what somebody else deployed
    /// afterward is not this change's doing.
    #[test]
    fn a_branch_is_diffed_against_where_it_left_main() {
        let data = data_with_branch("merge-base-diff", "work");
        save(&data, MAIN_BRANCH, &[("destinations.json", "[]")], "somebody deployed");

        let changed = changed_files(&repo_path(&data), "work").unwrap();
        let paths: Vec<&str> = changed.iter().map(|c| c.path.as_str()).collect();
        assert_eq!(paths, vec!["sources.json"], "not destinations.json, which main gained");
    }

    /// `branch_changes` gives a branch's base and its changes together, as `branch_base` and `changed_files` each do.
    #[test]
    fn a_branch_s_changes_come_with_its_base() {
        let data = data_with_branch("branch-changes", "work");
        save(&data, MAIN_BRANCH, &[("destinations.json", "[]")], "somebody deployed");
        let repo = repo_path(&data);

        let (base, changed) = branch_changes(&repo, "work").unwrap();
        assert_eq!(base, branch_base(&repo, "work").unwrap());
        assert_eq!(changed, changed_files(&repo, "work").unwrap());
        assert_eq!(
            changed.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(),
            ["sources.json"]
        );
    }

    /// A branch's base stays where it left `main` while `main` moves on, and is in the history of both.
    #[test]
    fn a_branch_s_base_is_where_it_left_main() {
        let data = temp_dir("branch-base");
        let repo = repo_path(&data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        let left_at = main_head(&repo).unwrap();
        let tip = save(&data, "work", &[("sources.json", "[{\"id\":\"one\"}]")], "edit sources");
        let deployed = save(&data, MAIN_BRANCH, &[("destinations.json", "[]")], "somebody deployed");

        assert_eq!(branch_base(&repo, "work").unwrap(), left_at);
        assert_eq!(
            branch_base(&repo, MAIN_BRANCH).unwrap(),
            deployed,
            "main's base is its own tip"
        );
        assert!(reachable_from(&repo, &left_at, "work").unwrap());
        assert!(reachable_from(&repo, &tip, "work").unwrap());
        assert!(
            reachable_from(&repo, &left_at, &tip).unwrap(),
            "a commit the branch stood at is a tip too"
        );
        assert!(
            !reachable_from(&repo, &deployed, "work").unwrap(),
            "main's later commit is not the branch's"
        );
        assert!(reachable_from(&repo, &deployed, MAIN_BRANCH).unwrap());
    }

    /// What `git diff` writes for the same change, so the text a viewer parses is git's own and not merely
    /// something shaped like it. Every bundle file ends without a newline, so this pins the marker for one too.
    fn git_diff(repo: &Path, range: &str, path: Option<&str>) -> String {
        let mut args = vec!["diff", "--no-renames", "--no-color", range];
        if let Some(path) = path {
            args.push("--");
            args.push(path);
        }
        let out = std::process::Command::new("git")
            .args(&args)
            .current_dir(repo)
            .output()
            .expect("git to run");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        without_headers(&String::from_utf8_lossy(&out.stdout))
    }

    /// git's patch text with the header lines we do not write removed -- the blob ids, the mode lines and the
    /// `---`/`+++` pair, all of which the `files` list beside the diff already answers.
    ///
    /// Only each file's header block is filtered. A removed line whose own text begins `--` renders as `---`, and
    /// inside a hunk it is content, not a header.
    fn without_headers(patch: &str) -> String {
        const HEADERS: [&str; 7] = [
            "index ",
            "--- ",
            "+++ ",
            "new file mode ",
            "deleted file mode ",
            "old mode ",
            "new mode ",
        ];
        let mut out = String::new();
        let mut in_header = false;
        for line in patch.lines() {
            if line.starts_with("diff --git ") {
                in_header = true;
            } else if line.starts_with("@@ ") {
                in_header = false;
            }
            if in_header && HEADERS.iter().any(|h| line.starts_with(h)) {
                continue;
            }
            out.push_str(line);
            out.push('\n');
        }
        out
    }

    #[test]
    fn a_unified_diff_is_what_git_writes_for_the_same_change() {
        let data = temp_dir("diff-parity");
        // An add, a modification whose last line moves, and a delete -- with no trailing newline anywhere, as the
        // bundle writer leaves them.
        save(
            &data,
            MAIN_BRANCH,
            &[("sources.json", "[\n  1,\n  2,\n  3\n]"), ("destinations.json", "[]")],
            "main",
        );
        save(
            &data,
            "work",
            &[
                ("sources.json", "[\n  1,\n  9,\n  3,\n  4\n]"),
                ("destinations.json", ""),
                ("routes.json", "[\n  7\n]"),
            ],
            "work",
        );
        // The delete is its own save: `save` writes files, it does not remove them.
        let repo = repo_path(&data);
        let tip = branch_tip(&repo, "work").unwrap();
        commit_edits(
            &repo,
            "work",
            &tip,
            Some(&tip),
            &[FileEdit {
                path: "destinations.json".into(),
                content: None,
            }],
            "drop destinations",
            &Actor::system(),
        )
        .unwrap();

        let range = format!("{MAIN_BRANCH}...work");
        assert_eq!(
            diff_unified(&repo, "work", None).unwrap(),
            git_diff(&repo, &range, None),
            "the whole diff"
        );
        for path in ["sources.json", "destinations.json", "routes.json"] {
            assert_eq!(
                diff_unified(&repo, "work", Some(path)).unwrap(),
                git_diff(&repo, &range, Some(path)),
                "{path}"
            );
        }
    }

    /// Two trees held as files diff as the same two trees committed do, file list and text, whole and by path.
    #[test]
    fn files_diff_as_the_commits_holding_them_do() {
        let data = temp_dir("diff-of-files");
        let before = [
            ("sources.json", "[\n  1,\n  2,\n  3\n]"),
            ("destinations.json", "[]"),
            ("same.json", "1"),
        ];
        let after = [
            ("sources.json", "[\n  1,\n  9,\n  3,\n  4\n]"),
            ("routes.json", "[\n  7\n]"),
            ("same.json", "1"),
        ];
        save(&data, MAIN_BRANCH, &before, "main");
        save(&data, "work", &after, "work");
        let repo = repo_path(&data);
        let tip = branch_tip(&repo, "work").unwrap();
        commit_edits(
            &repo,
            "work",
            &tip,
            Some(&tip),
            &[FileEdit {
                path: "destinations.json".into(),
                content: None,
            }],
            "drop destinations",
            &Actor::system(),
        )
        .unwrap();
        let held = |files: &[(&str, &str)]| -> std::collections::BTreeMap<String, Vec<u8>> {
            files
                .iter()
                .map(|(p, c)| (p.to_string(), c.as_bytes().to_vec()))
                .collect()
        };

        let whole = diff_of_files(&held(&before), &held(&after), None).unwrap();
        assert_eq!(whole.diff, diff_unified(&repo, "work", None).unwrap());
        assert_eq!(whole.files, changed_files(&repo, "work").unwrap());
        for path in ["sources.json", "destinations.json", "routes.json", "same.json"] {
            let one = diff_of_files(&held(&before), &held(&after), Some(path)).unwrap();
            assert_eq!(one.diff, diff_unified(&repo, "work", Some(path)).unwrap(), "{path}");
        }
    }

    #[test]
    fn a_unified_diff_can_be_taken_for_one_path() {
        let data = data_with_branch("unified", "work");
        let repo = repo_path(&data);

        let whole = diff_unified(&repo, "work", None).unwrap();
        assert!(whole.contains("sources.json"), "{whole}");
        assert!(whole.contains("+[{\"id\":\"one\"}]"), "{whole}");

        assert_eq!(
            diff_unified(&repo, "work", Some("destinations.json")).unwrap(),
            "",
            "a path the branch did not touch has no diff"
        );
    }

    #[test]
    fn log_reads_a_commit_s_subject_body_and_files() {
        let data = temp_dir("log");
        save(
            &data,
            "work",
            &[("sources.json", "[]")],
            "edit sources\n\nwhy it changed",
        );

        let entries = log(&repo_path(&data), "work", 10).unwrap();
        assert_eq!(entries[0].subject, "edit sources");
        assert_eq!(entries[0].body, "why it changed");
        assert_eq!(entries[0].files, vec!["sources.json".to_string()]);
        assert_eq!(entries.len(), 2, "`main`'s own first commit is reachable too");
        assert!(entries[0].time >= entries[1].time, "newest first");
    }

    #[test]
    fn log_stops_at_the_limit() {
        let data = data_with_branch("log-limit", "work");
        assert_eq!(log(&repo_path(&data), "work", 1).unwrap().len(), 1);
    }

    /// What a writer whose save was refused reads: not the branch against `main`, but the one commit that landed
    /// under them.
    #[test]
    fn two_commits_diff_to_what_landed_between_them() {
        let data = data_with_branch("diff-between", "work");
        let repo = repo_path(&data);
        let read_at = branch_tip(&repo, "work").expect("the branch has a tip");
        save(
            &data,
            "work",
            &[("sources.json", "[{\"id\":\"two\"}]")],
            "somebody else",
        );
        let moved = branch_tip(&repo, "work").expect("it moved");
        assert_ne!(read_at, moved);

        let Diff { files, diff } = diff_between(&repo, &read_at, &moved, None).unwrap();
        assert_eq!(files, changed_between(&repo, &read_at, &moved).unwrap());
        assert_eq!(files.len(), 1, "{files:?}");
        assert_eq!(files[0].path, "sources.json");
        assert_eq!(files[0].status, "M");

        assert!(diff.contains("-[{\"id\":\"one\"}]"), "{diff}");
        assert!(diff.contains("+[{\"id\":\"two\"}]"), "{diff}");

        let tree = open(&repo)
            .unwrap()
            .rev_parse_single(format!("{moved}^{{tree}}").as_str())
            .unwrap()
            .to_string();
        assert_eq!(
            changed_between(&repo, &read_at, &tree).unwrap_err().kind,
            ErrorKind::NotFound
        );

        // The branch against `main` is a different question, and answers both commits at once.
        let whole = diff_unified(&repo, "work", None).unwrap();
        assert!(whole.contains("+[{\"id\":\"two\"}]"), "{whole}");
        assert!(
            !whole.contains("-[{\"id\":\"one\"}]"),
            "main never had the first save: {whole}"
        );
    }

    /// A branch name reaches git as an argument, so every reader holds it to the same shape a path component is.
    #[test]
    fn a_branch_name_that_is_not_safe_is_refused_by_every_reader() {
        let data = data_with_branch("unsafe-readers", "work");
        let repo = repo_path(&data);
        for branch in ["--upload-pack=touch", "../escape", "with space"] {
            assert!(ahead_behind(&repo, branch).is_err(), "{branch:?}");
            assert!(changed_files(&repo, branch).is_err(), "{branch:?}");
            assert!(diff_unified(&repo, branch, None).is_err(), "{branch:?}");
        }
    }

    /// `main` can acquire a commit some other way (design doc, Config plane: a push, a shell on the leader), so its
    /// message is arbitrary
    /// bytes. Reading a subject as its own field would take the separator inside one for a field boundary and lose
    /// the rest of the line.
    #[test]
    fn a_commit_subject_holding_the_field_separator_is_read_whole() {
        let data = temp_dir("separator-in-subject");
        save(
            &data,
            "work",
            &[("sources.json", "[]")],
            "before\u{1f}after\n\nand a body",
        );

        let entries = log(&repo_path(&data), "work", 1).unwrap();
        assert_eq!(entries[0].subject, "before\u{1f}after");
        assert_eq!(entries[0].body, "and a body");
    }
}
