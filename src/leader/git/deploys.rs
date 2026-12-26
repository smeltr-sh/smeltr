//! Deploying: moving the commit the fleet runs.
//!
//! What workers fetch is [`DEPLOYED_REF`], not `main`: `main` is what was written, and the pointer is what runs. They
//! differ only while a rollback holds the fleet behind `main`'s head. Every move of the pointer adds a marker to
//! [`DEPLOY_LOG_REF`], the same kind of marker chain a change keeps, so who moved it and when is the leader's own
//! record and never a claim a pushed commit could make.

use std::collections::BTreeSet;

use super::*;

/// One thing wrong with deploying a tree, in one worker group. Both sentences are for the person who decides whether to
/// deploy it.
#[derive(Debug, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
pub struct DeployProblem {
    pub group: String,
    pub why: String,
    /// What the group's workers do once the tree is deployed.
    pub effect: String,
}

/// Returns what is wrong with deploying `tree`, or `Err` when its groups cannot be read. It covers every group, not only
/// the one being edited, since a deploy carries whatever else moved on `main`.
pub fn problems_at(repo_path: &Path, tree: &str) -> Result<Vec<DeployProblem>, GitError> {
    let (mut problems, mut loaded) = (Vec::new(), Vec::new());
    for group in super::super::tree::groups_at(repo_path, tree)? {
        match super::super::tree::resolve_group_at(repo_path, tree, &group) {
            Ok(mut system) => {
                system.compile_runnable();
                let topology = system.topology;
                let sources = (topology.sources.iter()).map(|s| (format!("source {}", s.name), &s.refused));
                let destinations =
                    (topology.destinations.iter()).map(|d| (format!("destination {}", d.name), &d.refused));
                let (stopped, errors): (Vec<_>, Vec<_>) = (sources.chain(destinations))
                    .filter(|(_, refused)| !refused.is_empty())
                    .unzip();
                if !stopped.is_empty() {
                    let errors: BTreeSet<&str> = errors.into_iter().flatten().map(String::as_str).collect();
                    problems.push(DeployProblem {
                        why: format!("{}.", errors.into_iter().collect::<Vec<_>>().join("; ")),
                        effect: format!(
                            "Worker group {group} will run the new configuration. Until you deploy a fix, these will not run: {}.",
                            stopped.join(", ")
                        ),
                        group: group.clone(),
                    });
                }
                loaded.push((group, topology));
            }
            Err(e) => problems.push(DeployProblem {
                why: format!("{e}."),
                effect: format!("Worker group {group} will keep its old configuration."),
                group,
            }),
        }
    }
    let clashes = crate::config_file::check_shared_group_starts(&loaded);
    problems.extend(clashes.into_iter().map(|(group, e)| DeployProblem {
        why: e.to_string(),
        effect: format!(
            "Worker group {group} will run the new configuration. Each deploy of a group that shares the consumer group \
             will move the shared partitions to that group's start."
        ),
        group,
    }));
    Ok(problems)
}

/// A commit id cut to the length a person reads it at.
pub fn short(commit: &str) -> &str {
    &commit[..commit.len().min(8)]
}

/// The paths a merge could not settle. A merge reports what it resolved as well, so only what git itself would
/// leave for a person counts, and a path is named once however many stages it appears at.
pub(super) fn conflicted_paths(merged: &gix::merge::tree::Outcome<'_>) -> Vec<String> {
    let unresolved = gix::merge::tree::TreatAsUnresolved::git();
    let mut paths: Vec<String> = Vec::new();
    for conflict in merged.conflicts.iter().filter(|c| c.is_unresolved(unresolved)) {
        for change in [&conflict.ours, &conflict.theirs] {
            let path = change.location().to_string();
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
    }
    paths
}

/// Deploy a change: `main` takes the branch as one commit, the fleet is pointed at it, and the branch goes.
///
/// Returns the commit the fleet will pick up on its next fetch.
pub fn deploy_change(data_dir: &Path, branch: &str, author: &Actor) -> Result<String, GitError> {
    deploy_change_from(data_dir, branch, None, author)
}

/// [`deploy_change`], of `branch` while it is at `tip` and refused once it has moved: what a caller judged before
/// deploying is what deploys, though a save takes no lock and can land in between.
pub fn deploy_change_at(data_dir: &Path, branch: &str, tip: &str, author: &Actor) -> Result<String, GitError> {
    deploy_change_from(data_dir, branch, Some(tip), author)
}

fn deploy_change_from(data_dir: &Path, branch: &str, tip: Option<&str>, author: &Actor) -> Result<String, GitError> {
    let squash = squash_change_from(data_dir, branch, tip, author)?;
    deploy_squash(data_dir, &squash, author)?;
    Ok(squash.commit)
}

/// A change squashed onto `main`'s head, every check of an approval passed, and nothing moved yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Squash {
    branch: String,
    title: String,
    /// The squash commit, whose one parent is `head`.
    pub(crate) commit: String,
    /// `main`'s head it was squashed onto.
    pub(crate) head: String,
    /// The branch's tip that was squashed. A save since is not part of the squash, and keeps the branch.
    pub(crate) tip: String,
}

/// [`squash_change_from`] of `branch` while it is at `tip`, refused once it has moved: what a caller judged is what is
/// squashed.
pub(crate) fn squash_change_at(data_dir: &Path, branch: &str, tip: &str, author: &Actor) -> Result<Squash, GitError> {
    squash_change_from(data_dir, branch, Some(tip), author)
}

/// Squash `branch` onto `main` as Approve would deploy it, refusing what Approve refuses, and move nothing: the commit
/// is written but no ref names it until [`deploy_squash`]. With `expected` -- a whole commit id -- it squashes that
/// tip, refused when `branch` has moved from it. Every check reads that one tip, so a save made meanwhile cannot slip
/// past them.
pub(crate) fn squash_change_from(
    data_dir: &Path,
    branch: &str,
    expected: Option<&str>,
    author: &Actor,
) -> Result<Squash, GitError> {
    check_branch_name(branch)?;
    if branch == MAIN_BRANCH {
        return Err(GitError::failed(format!(
            "{MAIN_BRANCH} is what a deploy moves, not what it deploys"
        )));
    }
    let repo = repo_path(data_dir);
    let Some(tip) = branch_tip(&repo, branch) else {
        return Err(GitError::not_found(format!("there is no branch {branch:?}")));
    };
    if expected.is_some_and(|expected| expected != tip) {
        return Err(GitError::conflict(format!(
            "{branch:?} moved while this was being deployed -- look at it again"
        )));
    }

    let Some(change) = read_change(&repo, branch)? else {
        return Err(GitError::conflict(format!("{branch:?} was never opened for review")));
    };
    if change.state != ChangeState::Open {
        return Err(GitError::conflict(format!("{branch:?} is not open for review")));
    }

    let (ahead, behind) = ahead_behind_in(&*open(&repo)?, &tip)?;
    if ahead == 0 {
        return Err(GitError::conflict(format!("{branch:?} changes nothing")));
    }
    if behind > 0 {
        // Merging is deploying, so a review against a `main` that has moved would put untested config in front of
        // live data (W4).
        return Err(GitError::conflict(format!(
            "{MAIN_BRANCH} has moved on by {behind} commit{} since this change was opened -- bring it current first",
            if behind == 1 { "" } else { "s" }
        )));
    }

    let head = main_head(&repo).ok_or_else(|| GitError::failed(format!("{MAIN_BRANCH} has no commit")))?;
    // The branch is not behind `main`, so what a squash merge would produce is the tree the branch already holds.
    let tree = tree_of(&repo, &tip)?;
    if tree == tree_of(&repo, &head)? {
        return Err(GitError::conflict(format!(
            "{branch:?} makes no difference to {MAIN_BRANCH} -- there is nothing to deploy"
        )));
    }

    // The squash is the only commit that survives: the branch and everything authored on it goes below. So it
    // carries both people -- the author in git's own author field, where `git log` and every tool that reads one
    // will find them, and the deployer in a trailer. An author who deploys their own change is both, and the
    // history says so rather than leaving a reader to infer it.
    let deployed_by = format!("{}{}", DEPLOYED_BY, signature_line(author));
    let mut messages = vec![change.title.as_str()];
    if !change.description.is_empty() {
        messages.push(&change.description);
    }
    messages.push(&deployed_by);
    let commit = commit_tree(&repo, &tree, &[&head], &messages, &change.author, Ordered::AfterParents)?;
    Ok(Squash {
        branch: branch.to_string(),
        title: change.title,
        commit,
        head,
        tip,
    })
}

/// Move `main` and the fleet to `squash` and delete its branch: the rest of an approval.
pub(crate) fn deploy_squash(data_dir: &Path, squash: &Squash, author: &Actor) -> Result<(), GitError> {
    let (repo, branch) = (repo_path(data_dir), squash.branch.as_str());
    // A rollback holds the fleet through an approval: only a release ends it.
    let git = open(&repo)?;
    let (new, old_head) = (resolve(&git, &squash.commit)?, resolve(&git, &squash.head)?);
    let running = deployed_in(&git);
    let moved = |_| {
        GitError::conflict(format!(
            "{MAIN_BRANCH} moved while this was being deployed -- bring {branch:?} current and try again"
        ))
    };
    match running.filter(|_| rolled_back(&git)) {
        Some(held) => move_main_under(&git, new, Some(old_head), held).map_err(moved)?,
        None => deploy_in(
            &git,
            new,
            running,
            Main::MovesFrom(old_head),
            &squash.title,
            false,
            author,
        )
        .map_err(moved)?,
    }

    // Approval merges and deletes the branch: what it held is on `main` now, under one commit (W5). The deploy has
    // already happened by here -- workers take it on their next heartbeat -- so a branch that will not go is
    // reported by it staying on the list rather than by an error that reads as "it did not deploy".
    if let Err(e) = delete_branch(data_dir, branch, Some(&squash.tip)) {
        tracing::debug!(name: "branch_not_deleted", target: "git", %branch, error = %e.message, "a merged branch was not deleted");
    }
    Ok(())
}

/// A commit id as it may be given to us: hexadecimal, abbreviated or whole. Anything else is refused rather than
/// handed to git, where a rev can name far more than a commit.
pub fn check_commit_id(commit: &str) -> Result<(), GitError> {
    if (7..=40).contains(&commit.len()) && commit.chars().all(|c| c.is_ascii_hexdigit()) {
        return Ok(());
    }
    Err(GitError::invalid(format!(
        "{commit:?} is not a commit id: 7 to 40 hexadecimal characters"
    )))
}

/// Point the fleet at a commit already in `main`'s history. Behind `main`'s head this is a rollback, and the fleet
/// stays there -- held -- until `main`'s head is deployed again ([`hold`]); `main`'s head itself is the release.
///
/// Nothing is committed: the pointer moves, and the deploy log records who moved it, so `main`'s history stays the
/// history of what was written (W7).
///
/// Nothing is checked about what `commit` holds: a way back has to stay open when the way back is broken too.
/// [`deploying_problems`] is the check a caller asks first.
pub fn deploy_commit(data_dir: &Path, commit: &str, author: &Actor) -> Result<String, GitError> {
    let repo = repo_path(data_dir);
    check_deployable(&repo, commit)?;

    let git = open(&repo)?;
    let target = resolve(&git, commit)?;
    let short = short(commit);
    let running = deployed_in(&git);
    if running == Some(target) {
        return Err(GitError::conflict(format!("{short} is already what is deployed")));
    }
    let release = Some(target.to_string()) == main_head(&repo);
    let subject = if release {
        format!("Deploy {short}, {MAIN_BRANCH}'s head")
    } else {
        format!("{ROLLED_BACK_SUBJECT}{short}: {}", commit_subject(&repo, commit)?)
    };
    deploy_in(&git, target, running, Main::Stays, &subject, !release, author)
        .map_err(|_| GitError::conflict(format!("the fleet moved while {short} was being deployed -- try again")))?;
    Ok(target.to_string())
}

/// What deploying `commit` with [`deploy_commit`] would put in question. A commit [`deploy_commit`] would refuse anyway is refused
/// here the same way.
pub fn deploying_problems(data_dir: &Path, commit: &str) -> Result<Vec<DeployProblem>, GitError> {
    let repo = repo_path(data_dir);
    check_deployable(&repo, commit)?;
    problems_at(&repo, commit)
}

fn check_deployable(repo: &Path, commit: &str) -> Result<(), GitError> {
    check_commit_id(commit)?;
    if !is_ancestor(repo, commit, MAIN_BRANCH)? {
        return Err(GitError::conflict(format!(
            "{commit} is not in {MAIN_BRANCH}'s history -- only something that has been deployed can be deployed again"
        )));
    }
    Ok(())
}

/// The commit the fleet runs. Served to workers (`upload_pack`), alone of the leader's own refs.
pub(crate) const DEPLOYED_REF: &str = "refs/smeltr/deployed";

/// One marker per move of [`DEPLOYED_REF`], newest last. Hidden from workers: it is the leader's bookkeeping.
const DEPLOY_LOG_REF: &str = "refs/smeltr/deploys";

/// The trailer naming the commit a deploy-log marker moved the fleet to.
const DEPLOYED_TRAILER: &str = "Smeltr-Deployed:";

/// The trailer on a deploy-log marker that holds the fleet where it put it: a rollback. Only a release ends it.
const HOLD_TRAILER: &str = "Smeltr-Hold: yes";

/// The subject a rollback's marker had before [`HOLD_TRAILER`], which marks the same thing in a log written then.
const ROLLED_BACK_SUBJECT: &str = "Roll back to ";

fn deployed_in(repo: &gix::Repository) -> Option<gix::ObjectId> {
    Some(
        repo.find_reference(DEPLOYED_REF)
            .ok()?
            .into_fully_peeled_id()
            .ok()?
            .detach(),
    )
}

/// The commit the fleet runs. `None` before anything has been deployed.
pub fn deployed(repo_path: &Path) -> Option<String> {
    deployed_in(&*open(repo_path).ok()?).map(|id| id.to_string())
}

/// What a deployment can read in the `group` and `shared` folders of a commit: each entry's name and object id, with
/// `samples/` and `tests/` left out. `None` for a folder the commit does not hold.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct ContentId {
    pub(crate) group: Option<Vec<(String, gix::ObjectId)>>,
    pub(crate) shared: Option<Vec<(String, gix::ObjectId)>>,
}

impl ContentId {
    /// A name for what a group runs that the leader can store. It is the same for two commits exactly when their
    /// `ContentId`s are equal.
    pub(crate) fn key(&self) -> String {
        let mut hasher = twox_hash::XxHash64::with_seed(0);
        for (folder, entries) in [("group", &self.group), ("shared", &self.shared)] {
            std::hash::Hasher::write(&mut hasher, folder.as_bytes());
            // Separated, so no two different lists run together into the same bytes.
            for (name, id) in entries.iter().flatten() {
                std::hash::Hasher::write(&mut hasher, &[0xff]);
                std::hash::Hasher::write(&mut hasher, name.as_bytes());
                std::hash::Hasher::write(&mut hasher, id.as_bytes());
            }
            std::hash::Hasher::write(&mut hasher, &[0xfe, u8::from(entries.is_some())]);
        }
        format!("{:016x}", std::hash::Hasher::finish(&hasher))
    }

    /// What `shared/` alone holds.
    pub fn shared_alone(&self) -> ContentId {
        ContentId {
            group: None,
            shared: self.shared.clone(),
        }
    }
}

/// The entries of the `group` and `shared` subtrees at `commit`, or `None` for one the commit does not hold.
///
/// `samples/` and `tests/` are left out. Only the leader reads them, so a commit that moves nothing else is not a
/// redeploy (design doc, Control plane).
///
/// Absent and unreadable are different answers. A commit that failed to resolve reads as absent, and absent
/// compared equal to a running deployment that had no `shared/` -- so a commit that added one during a passing
/// failure was represented without ever being deployed. A path the commit does not hold answers `None`, and a
/// failure to read the commit at all is the only other case.
pub fn content_id(repo_dir: &Path, commit: &str, group_id: &str) -> Result<ContentId, String> {
    let repo = open(repo_dir).map_err(|e| e.message)?;
    let root = repo
        .rev_parse_single(format!("{commit}^{{tree}}").as_str())
        .map_err(|e| format!("{commit:?} names nothing here: {e}"))?;
    let tree = repo
        .find_tree(root.detach())
        .map_err(|e| format!("reading {commit}: {e}"))?;
    let entries = |path: &str| -> Result<Option<Vec<(String, gix::ObjectId)>>, String> {
        let unreadable = |e: &dyn std::fmt::Display| format!("reading {path:?} of {commit}: {e}");
        let Some(entry) = tree.clone().lookup_entry_by_path(path).map_err(|e| unreadable(&e))? else {
            return Ok(None);
        };
        let object = entry.object().map_err(|e| unreadable(&e))?;
        if object.kind != gix::object::Kind::Tree {
            // Not a folder, so nothing in it to leave out.
            return Ok(Some(vec![(String::new(), entry.object_id())]));
        }
        let folder = object.into_tree();
        let mut kept = Vec::new();
        for child in folder.iter() {
            let child = child.map_err(|e| unreadable(&e))?;
            let name = child.inner.filename.to_string();
            if name != crate::config_file::SAMPLES_DIR && name != crate::config_file::TESTS_DIR {
                kept.push((name, child.inner.oid.to_owned()));
            }
        }
        Ok(Some(kept))
    };
    Ok(ContentId {
        group: match crate::config_file::group_subtree(group_id) {
            Ok(sub) => entries(&sub)?,
            // Not a name any group can have, so not one any commit holds.
            Err(_) => None,
        },
        shared: entries(crate::config_file::SHARED_DIR)?,
    })
}

/// What a deploy does to `main` besides moving the fleet onto it.
pub(super) enum Main {
    /// A rollback or a release: the fleet moves within `main`'s history.
    Stays,
    /// The first commit there is.
    Created,
    /// An approval: `main` moves from this commit to the one deployed.
    MovesFrom(gix::ObjectId),
}

/// Move the fleet to `new` while it still runs `running`, writing the marker that says who did it, and move `main`
/// as `main` says. One transaction: the fleet, its log and `main` move together or not at all, each by
/// compare-and-swap.
pub(super) fn deploy_in(
    repo: &gix::Repository,
    new: gix::ObjectId,
    running: Option<gix::ObjectId>,
    main: Main,
    subject: &str,
    hold: bool,
    author: &Actor,
) -> Result<(), GitError> {
    let log = repo
        .find_reference(DEPLOY_LOG_REF)
        .ok()
        .and_then(|r| r.into_fully_peeled_id().ok())
        .map(|id| id.detach());
    let empty = repo
        .write_object(gix::objs::Tree::empty())
        .map_err(|e| GitError::failed(format!("writing the empty tree: {e}")))?
        .detach();
    let mut message = format!("{subject}\n\n{DEPLOYED_TRAILER} {new}");
    if hold {
        message = format!("{message}\n{HOLD_TRAILER}");
    }
    // The commit deployed is the marker's last parent, so a ref reaches it and packing keeps it.
    let marker = commit_tree_in(
        repo,
        empty,
        &log.into_iter().chain([new]).collect::<Vec<_>>(),
        &[&message],
        author,
        Ordered::Clock,
    )?;

    let mut edits = vec![
        swap_edit(DEPLOYED_REF, new, running)?,
        swap_edit(DEPLOY_LOG_REF, marker, log)?,
    ];
    let main_ref = format!("refs/heads/{MAIN_BRANCH}");
    match main {
        Main::Stays => {}
        Main::Created => edits.push(swap_edit(&main_ref, new, None)?),
        Main::MovesFrom(old) => edits.push(swap_edit(&main_ref, new, Some(old))?),
    }
    edit_refs(repo, edits).map_err(|e| GitError::failed(format!("the fleet did not move: {e}")))?;
    let from = running.map(|id| id.to_string());
    tracing::info!(
        name: "moved", target: "deploy",
        commit = %new,
        from = from.as_deref(),
        %subject,
        hold,
        author = %author.display_name,
        author_id = %author.id,
        "the fleet was deployed to a commit"
    );
    Ok(())
}

/// `name` moved from `old` to `new`, as one edit of a transaction: refused unless it still names `old`, or does not
/// exist when `old` is `None`.
fn swap_edit(
    name: &str,
    new: gix::ObjectId,
    old: Option<gix::ObjectId>,
) -> Result<gix::refs::transaction::RefEdit, GitError> {
    use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit};
    Ok(RefEdit {
        change: Change::Update {
            log: LogChange {
                message: "smeltr".into(),
                ..Default::default()
            },
            expected: match old {
                Some(old) => PreviousValue::MustExistAndMatch(gix::refs::Target::Object(old)),
                None => PreviousValue::MustNotExist,
            },
            new: gix::refs::Target::Object(new),
        },
        name: full_name(name)?,
        deref: false,
    })
}

/// Move `main` to `commit`, the remote's `main` as just fetched. Any commit is followed, not only one that descends
/// from `main`: the remote owns `main`, and a force-push there is followed too, so that a fix can always be approved
/// on top of it. The fleet moves with `main` unless a rollback holds it; then it stays where it was. The fleet moves to
/// `commit` whatever is wrong there. Workers of a group that does not load keep what they run, and the leader warns.
///
/// Every lookup file `commit` names must already be in the store; the caller fetches them first.
pub(crate) fn follow(repo_path: &Path, commit: &str) -> Result<(), GitError> {
    let short = short(commit);
    let git = open(repo_path)?;
    let new = resolve(&git, commit)?;
    let head = main_head(repo_path).map(|head| resolve(&git, &head)).transpose()?;
    let running = deployed_in(&git);
    let moved = |_| {
        GitError::conflict(format!(
            "{MAIN_BRANCH} moved while {short} was being followed -- the next sync tries again"
        ))
    };
    match running.filter(|held| Some(*held) != head && rolled_back(&git)) {
        Some(held) => move_main_under(&git, new, head, held).map_err(moved),
        None => {
            let main = match head {
                Some(head) => Main::MovesFrom(head),
                None => Main::Created,
            };
            let subject = format!("Follow the remote's {MAIN_BRANCH} to {short}");
            deploy_in(&git, new, running, main, &subject, false, &Actor::system()).map_err(moved)
        }
    }
}

/// Move `main` from `head` to `new` and leave the fleet on `held`. The pointer is part of the swap, unmoved, so a
/// Release landing meanwhile fails this rather than leaving the fleet held behind a `main` it was released onto.
fn move_main_under(
    git: &gix::Repository,
    new: gix::ObjectId,
    head: Option<gix::ObjectId>,
    held: gix::ObjectId,
) -> Result<(), GitError> {
    edit_refs(
        git,
        vec![
            swap_edit(&format!("refs/heads/{MAIN_BRANCH}"), new, head)?,
            swap_edit(DEPLOYED_REF, held, Some(held))?,
        ],
    )
    .map_err(|e| GitError::failed(e.to_string()))
}

/// Whether the last move of the fleet was a rollback, which holds it until a release.
fn rolled_back(git: &gix::Repository) -> bool {
    let Some(marker) = git
        .find_reference(DEPLOY_LOG_REF)
        .ok()
        .and_then(|r| r.into_fully_peeled_id().ok())
        .and_then(|id| id.object().ok())
    else {
        return false;
    };
    let message = String::from_utf8_lossy(&marker.data);
    let message = message.split_once("\n\n").map_or("", |(_, message)| message);
    message.starts_with(ROLLED_BACK_SUBJECT) || message.lines().any(|line| line == HOLD_TRAILER)
}

/// The fleet held behind `main`'s head by a rollback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    /// What the fleet runs.
    pub(crate) commit: String,
    /// `main`'s head, which it does not.
    pub head: String,
    /// Commits on `main` the fleet does not run.
    pub behind: u32,
    /// Who moved the fleet there, and when, unix seconds.
    pub by: Actor,
    pub since: i64,
    /// A rollback put it there, so only a release ends it. Otherwise the next `main` followed moves it.
    pub rolled_back: bool,
}

/// The hold the fleet is under, or `None` when it runs `main`'s head.
pub fn hold(repo_path: &Path) -> Result<Option<Hold>, GitError> {
    let repo = open(repo_path)?;
    let failed = |e: String| GitError::failed(format!("reading the deploy log: {e}"));
    let log_tip = || -> Option<gix::ObjectId> {
        Some(
            repo.find_reference(DEPLOY_LOG_REF)
                .ok()?
                .into_fully_peeled_id()
                .ok()?
                .detach(),
        )
    };
    let main = || -> Option<gix::ObjectId> {
        Some(
            repo.find_reference(&format!("refs/heads/{MAIN_BRANCH}"))
                .ok()?
                .into_fully_peeled_id()
                .ok()?
                .detach(),
        )
    };
    // Three refs read one after another. A deploy moves them in one transaction, so a read that spans one is read
    // again rather than answered with a mix of before and after.
    loop {
        let (Some(marker), Some(running), Some(head)) = (log_tip(), deployed_in(&repo), main()) else {
            return Ok(None);
        };
        let unmoved = || log_tip() == Some(marker) && deployed_in(&repo) == Some(running) && main() == Some(head);
        if running == head {
            if unmoved() {
                return Ok(None);
            }
            continue;
        }
        let behind = repo
            .rev_walk([head])
            .with_hidden([running])
            .all()
            .map_err(|e| failed(e.to_string()))?
            .count() as u32;
        let marker_commit = repo.find_commit(marker).map_err(|e| failed(e.to_string()))?;
        let author = marker_commit.author().map_err(|e| failed(e.to_string()))?;
        let hold = Hold {
            commit: running.to_string(),
            head: head.to_string(),
            behind,
            by: actor_of(author.name.to_string(), author.email.to_string()),
            since: marker_commit.time().map_err(|e| failed(e.to_string()))?.seconds,
            rolled_back: rolled_back(&repo),
        };
        if unmoved() {
            return Ok(Some(hold));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{committer_seconds, data_with_branch, put, save, temp_dir, west};
    use super::*;

    /// A commit can reach a branch some way smeltr did not write it (design doc, Config plane), so a deploy's caller
    /// asks what will not run of what it deploys, and the deploy goes ahead once its caller has asked.
    #[test]
    fn a_branch_with_an_error_names_what_will_not_run_and_still_deploys() {
        let data = temp_dir("deploy-broken");
        let repo = repo_path(&data);
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");

        // The branch routes to a pipeline it does not carry.
        create_branch(&data, "work").unwrap();
        let tip = put(
            &data,
            "work",
            &[(
                "groups/west/routes.json".into(),
                r#"[{"id":"r1","source":"m","pipeline":"gone"}]"#.into(),
            )],
            "route to a pipeline that is not there",
        );
        open_change(&repo, "work", "Route to gone", "", &Actor::system()).unwrap();

        let broken = problems_at(&repo, &tip).unwrap();
        assert_eq!(broken.iter().map(|p| p.group.as_str()).collect::<Vec<_>>(), ["west"]);
        assert!(
            broken[0].effect.ends_with("these will not run: source m."),
            "{broken:?}"
        );
        let deployed_now = deploy_change(&data, "work", &Actor::system()).expect("asked, it deploys");
        assert_eq!(deployed(&repo).as_deref(), Some(deployed_now.as_str()));
        std::fs::remove_dir_all(&data).ok();
    }

    /// A pipeline's error is a problem to confirm, and the group's workers run the rest.
    #[test]
    fn a_group_with_a_pipeline_that_does_not_compile_runs_what_is_deployed() {
        let data = temp_dir("deploy-uncompiled");
        let files = [
            ("groups/west/system.json".to_string(), r#"{"version":1}"#.to_string()),
            (
                "groups/west/pipelines/p.json".to_string(),
                r#"{"id":"p","name":"p","steps":[{"id":"s","type":"code","body":"x = nope;"}]}"#.to_string(),
            ),
        ];
        let tip = put(
            &data,
            MAIN_BRANCH,
            &files,
            "a pipeline with an error that no source feeds",
        );
        assert_eq!(problems_at(&repo_path(&data), &tip).unwrap(), [], "nothing stops");
        let fed = [
            (
                "groups/west/sources.json".to_string(),
                r#"[{"id":"m","type":"metrics","bucketSeconds":60}]"#.to_string(),
            ),
            (
                "groups/west/routes.json".to_string(),
                r#"[{"id":"r","source":"m","pipeline":"p"}]"#.to_string(),
            ),
        ];
        let tip = put(&data, MAIN_BRANCH, &fed, "a source feeds it");
        let found = problems_at(&repo_path(&data), &tip).unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].group, "west");
        assert!(found[0].why.contains("nope"), "{found:?}");
        assert!(found[0].effect.ends_with("these will not run: source m."), "{found:?}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Two groups that read one consumer group from different starts each load alone, and only the later is
    /// named.
    #[test]
    fn a_group_reading_a_shared_consumer_group_from_another_start_is_a_start_clash() {
        let data = temp_dir("deploy-starts");
        let repo = repo_path(&data);
        let reader = |group: &str, start: &str| {
            [
                (format!("groups/{group}/system.json"), r#"{"version":1}"#.to_string()),
                (
                    format!("groups/{group}/sources.json"),
                    format!(
                        r#"[{{"id":"k","type":"kafka","brokers":"127.0.0.1:9","topics":["t"],"groupId":"g","start":{{"type":"{start}"}}}}]"#
                    ),
                ),
            ]
        };
        let files = [reader("east", "earliest"), reader("west", "latest")].concat();
        let tip = put(&data, MAIN_BRANCH, &files, "two readers");
        let found = problems_at(&repo, &tip).unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].group, "west");
        assert!(found[0].why.contains("different starts"), "{found:?}");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A rollback holds the fleet through an approval, which moves only `main`; a release ends it.
    #[test]
    fn a_rollback_holds_through_an_approval_until_a_release() {
        let data = temp_dir("hold-through-approve");
        let repo = repo_path(&data);
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");
        let first = main_head(&repo).unwrap();
        put(&data, MAIN_BRANCH, &west("shipping"), "west runs shipping");
        deploy_commit(&data, &main_head(&repo).unwrap(), &Actor::system()).unwrap();
        deploy_commit(&data, &first, &Actor::system()).unwrap();

        create_branch(&data, "work").unwrap();
        put(&data, "work", &west("billing"), "west runs billing");
        open_change(&repo, "work", "Billing", "", &Actor::system()).unwrap();
        let approved = deploy_change(&data, "work", &Actor::system()).unwrap();
        assert_eq!(main_head(&repo).as_deref(), Some(approved.as_str()));
        assert_eq!(deployed(&repo).as_deref(), Some(first.as_str()), "still held");

        deploy_commit(&data, &approved, &Actor::system()).unwrap();
        assert_eq!(hold(&repo).unwrap(), None, "released");
        std::fs::remove_dir_all(&data).ok();
    }

    /// A saved sample deploys whether or not a test names it, and a branch holding only one deploys it.
    #[test]
    fn a_saved_sample_deploys_without_a_test() {
        let data = temp_dir("samples-deploy");
        let repo = repo_path(&data);
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");
        save(
            &data,
            MAIN_BRANCH,
            &[("groups/west/samples/old.json", "old")],
            "a sample from before",
        );

        create_branch(&data, "work").unwrap();
        save(
            &data,
            "work",
            &[
                ("groups/west/samples/tried.json", "tried"),
                ("groups/west/samples/old.json", "old, edited"),
                ("shared/samples/pasted.json", "pasted"),
            ],
            "samples, and no test",
        );
        open_change(&repo, "work", "Samples", "", &Actor::system()).unwrap();
        let deployed = deploy_change(&data, "work", &Actor::system()).unwrap();
        let paths = [
            "groups/west/samples/tried.json",
            "groups/west/samples/old.json",
            "shared/samples/pasted.json",
        ]
        .map(String::from);
        let landed: Vec<Option<String>> = read_blobs(&repo, &deployed, &paths)
            .unwrap()
            .into_iter()
            .map(|b| b.map(|b| String::from_utf8(b).unwrap()))
            .collect();
        assert_eq!(
            landed,
            [Some("tried".into()), Some("old, edited".into()), Some("pasted".into())]
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A log written before the hold trailer marks a rollback by its subject alone, and it holds the same.
    #[test]
    fn a_rollback_logged_before_the_hold_trailer_still_holds() {
        let data = temp_dir("hold-legacy");
        let repo = repo_path(&data);
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");
        let first = main_head(&repo).unwrap();
        put(&data, MAIN_BRANCH, &west("shipping"), "west runs shipping");
        let git = open(&repo).unwrap();
        let target = resolve(&git, &first).unwrap();
        let subject = format!("{ROLLED_BACK_SUBJECT}{}: a bundle for west", short(&first));
        deploy_in(
            &git,
            target,
            deployed_in(&git),
            Main::Stays,
            &subject,
            false,
            &Actor::system(),
        )
        .unwrap();
        assert!(rolled_back(&git));

        deploy_commit(&data, &main_head(&repo).unwrap(), &Actor::system()).unwrap();
        assert!(!rolled_back(&git), "a release is not a hold");
        std::fs::remove_dir_all(&data).ok();
    }

    /// The way back stays open when the way back does not load: the caller is told which groups, and deploys it
    /// anyway if they say so.
    #[test]
    fn a_commit_that_does_not_load_is_named_and_still_deployable() {
        let data = temp_dir("rollback-broken");
        let repo = repo_path(&data);
        save(
            &data,
            MAIN_BRANCH,
            &[("groups/east/system.json", "not json")],
            "a broken east",
        );
        let broken = main_head(&repo).unwrap();
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");
        deploy_commit(&data, &main_head(&repo).unwrap(), &Actor::system()).unwrap();

        let named = deploying_problems(&data, &broken).unwrap();
        assert_eq!(named.len(), 1, "{named:?}");
        assert_eq!(named[0].group, "east");
        assert!(named[0].effect.contains("will keep its old configuration"), "{named:?}");
        assert!(
            deploying_problems(&data, "nonsense").is_err(),
            "refused as deploy_commit refuses it"
        );
        assert_eq!(deploy_commit(&data, &broken, &Actor::system()).unwrap(), broken);
        assert_eq!(deployed(&repo).as_deref(), Some(broken.as_str()));
        std::fs::remove_dir_all(&data).ok();
    }

    /// Deploying is merging: `main` moves, and the fleet with it.
    #[test]
    fn deploying_puts_the_change_on_main_as_one_commit_and_deletes_the_branch() {
        let data = data_with_branch("deploy", "al-vendor");
        let repo = repo_path(&data);
        save(&data, "al-vendor", &[("destinations.json", "[]")], "edit destinations");
        open_change(
            &repo,
            "al-vendor",
            "Keep the vendor discount field",
            "why it changed",
            &Actor::system(),
        )
        .unwrap();

        let deployed = deploy_change(&data, "al-vendor", &Actor::system()).unwrap();

        assert_eq!(main_head(&repo).as_deref(), Some(deployed.as_str()));
        let history = log(&repo, MAIN_BRANCH, 10).unwrap();
        assert_eq!(
            history[0].subject, "Keep the vendor discount field",
            "the title is the commit"
        );
        assert_eq!(history[0].body, "why it changed");
        assert_eq!(
            history.len(),
            2,
            "two saves land as one commit on top of main's first: squash-on-merge keeps main readable"
        );
        let mut files = history[0].files.clone();
        files.sort();
        assert_eq!(files, vec!["destinations.json".to_string(), "sources.json".to_string()]);

        assert!(!branch_exists(&repo, "al-vendor").unwrap(), "the branch goes with it");
        assert_eq!(read_change(&repo, "al-vendor").unwrap(), None);
    }

    #[test]
    fn retitling_then_deploying_carries_the_new_title_and_description_to_main() {
        let data = data_with_branch("retitle-deploy", "al-vendor");
        let repo = repo_path(&data);
        save(&data, "al-vendor", &[("destinations.json", "[]")], "edit destinations");
        open_change(
            &repo,
            "al-vendor",
            "Keep the vendor discount field",
            "why it changed",
            &Actor::system(),
        )
        .unwrap();
        retitle_change(
            &repo,
            "al-vendor",
            Some("Retain the vendor discount field".into()),
            Some("renamed for clarity".into()),
            &Actor::system(),
        )
        .unwrap();

        let deployed = deploy_change(&data, "al-vendor", &Actor::system()).unwrap();

        let history = log(&repo, MAIN_BRANCH, 10).unwrap();
        assert_eq!(history[0].commit, deployed);
        assert_eq!(history[0].subject, "Retain the vendor discount field");
        assert_eq!(history[0].body, "renamed for clarity");
    }

    #[test]
    fn only_an_open_change_deploys() {
        let data = data_with_branch("deploy-unopened", "work");
        assert!(
            deploy_change(&data, "work", &Actor::system()).is_err(),
            "nothing was opened for review"
        );

        let repo = repo_path(&data);
        open_change(&repo, "work", "Something", "", &Actor::system()).unwrap();
        close_change(&repo, "work", "not yet", &Actor::system()).unwrap();
        assert!(
            deploy_change(&data, "work", &Actor::system()).is_err(),
            "and a closed one does not deploy"
        );
    }

    /// Rolling back moves what the fleet runs and writes nothing to `main`. The fleet stays held there until
    /// `main`'s head is deployed again, and who held it is the leader's own record.
    #[test]
    fn rolling_back_holds_the_fleet_until_main_s_head_is_deployed_again() {
        let data = data_with_branch("rollback", "one");
        let repo = repo_path(&data);
        open_change(&repo, "one", "First change", "", &Actor::system()).unwrap();
        let first = deploy_change(&data, "one", &Actor::system()).unwrap();
        assert_eq!(deployed(&repo).as_deref(), Some(first.as_str()), "approving deploys");
        assert_eq!(hold(&repo).unwrap(), None);

        create_branch(&data, "two").unwrap();
        save(&data, "two", &[("sources.json", "[{\"id\":\"two\"}]")], "edit sources");
        open_change(&repo, "two", "Second change", "", &Actor::system()).unwrap();
        let second = deploy_change(&data, "two", &Actor::system()).unwrap();

        let dana = Actor::account("u-dana", "Dana");
        let said = crate::logs::said(|| assert_eq!(deploy_commit(&data, &first, &dana).unwrap(), first));
        let (.., fields) = said.iter().find(|(_, _, kind, _)| kind == "moved").expect("logged");
        for (field, value) in [("author", "Dana"), ("author_id", "u-dana")] {
            assert!(
                fields.contains(&(field.to_string(), value.to_string())),
                "the deploy names who made it: {fields:?}"
            );
        }
        assert_eq!(
            deployed(&repo).as_deref(),
            Some(first.as_str()),
            "the fleet runs the earlier commit"
        );
        assert_eq!(
            main_head(&repo).as_deref(),
            Some(second.as_str()),
            "and main is not written"
        );
        let held = hold(&repo).unwrap().expect("held");
        assert_eq!(
            (held.commit.as_str(), held.head.as_str(), held.behind),
            (first.as_str(), second.as_str(), 1)
        );
        assert_eq!(held.by, dana);

        assert_eq!(
            deploy_commit(&data, &second, &Actor::system()).unwrap(),
            second,
            "release"
        );
        assert_eq!(deployed(&repo).as_deref(), Some(second.as_str()));
        assert_eq!(hold(&repo).unwrap(), None);
    }

    #[test]
    fn only_a_commit_main_has_run_can_be_deployed_again() {
        let data = data_with_branch("rollback-unknown", "work");
        let repo = repo_path(&data);
        let off_main = branch_tip(&repo, "work").unwrap();

        let err = deploy_commit(&data, &off_main, &Actor::system()).expect_err("it is not on main");
        assert!(err.to_string().contains("history"), "{err}");
        assert!(
            deploy_commit(&data, "nonsense", &Actor::system()).is_err(),
            "and a rev that is not an id"
        );
        assert!(check_commit_id("../etc").is_err());
        assert!(check_commit_id(&main_head(&repo).unwrap()).is_ok());
    }

    #[test]
    fn redeploying_what_is_already_deployed_says_so() {
        let data = data_with_branch("rollback-noop", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Only change", "", &Actor::system()).unwrap();
        let deployed = deploy_change(&data, "work", &Actor::system()).unwrap();

        let err = deploy_commit(&data, &deployed, &Actor::system()).expect_err("nothing would move");
        assert!(err.to_string().contains("already what is deployed"), "{err}");
    }

    /// Commits made within one second, or after the clock went back, are still each newer than the one before, which
    /// is what orders one Kafka `start` after another.
    #[test]
    fn a_deployed_commit_is_always_newer_than_the_one_before() {
        let data = temp_dir("ordered");
        let repo = repo_path(&data);
        put(&data, MAIN_BRANCH, &west("orders"), "a bundle for west");
        let mut before = main_head(&repo).unwrap();
        for (n, pipeline) in ["shipping", "billing", "returns"].into_iter().enumerate() {
            let branch = format!("work-{n}");
            create_branch(&data, &branch).unwrap();
            put(&data, &branch, &west(pipeline), "west runs another");
            open_change(&repo, &branch, "Another", "", &Actor::system()).unwrap();
            let deployed = deploy_change(&data, &branch, &Actor::system()).unwrap();
            assert!(committer_seconds(&repo, &deployed) > committer_seconds(&repo, &before));
            before = deployed;
        }
        let ahead = open(&repo).unwrap();
        let future = after_parents(&ahead, &[before.parse().unwrap()]).unwrap() + 3600;
        assert!(
            signature_time(future).starts_with(&format!("{future} ")),
            "a parent ahead of the clock still leads"
        );
        std::fs::remove_dir_all(&data).ok();
    }
}
