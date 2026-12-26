//! Packs: packing what a push or a fetch sends, and packing the repository itself.

use std::collections::BTreeSet;

use super::*;
use crate::sync::{RwLock, RwLockWriteGuard};

/// What the host made of a push.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Pushed {
    Done,
    /// The host's branch was not where the lease said: someone else pushed to it.
    Refused,
}

/// A pack of what `tips` reach and no commit of `haves` does: what a holder of `haves` lacks to take `tips` -- a git
/// host the leader pushes to, or a worker fetching from it. A have this repository does not hold, or that is not a
/// commit, tells nothing here and is passed over.
pub(crate) fn pack_reaching(repo_path: &Path, tips: &[&str], haves: &[&str]) -> Result<Vec<u8>, GitError> {
    let failed = |e: &dyn std::fmt::Display| GitError::failed(format!("packing {}: {e}", tips.join(", ")));
    let repo = open(repo_path)?;
    let tips = tips
        .iter()
        .map(|tip| resolve(&repo, tip))
        .collect::<Result<Vec<_>, _>>()?;
    let hidden: Vec<gix::ObjectId> = haves
        .iter()
        .filter_map(|have| gix::ObjectId::from_hex(have.as_bytes()).ok())
        .filter(|id| repo.find_object(*id).is_ok_and(|o| o.kind == gix::object::Kind::Commit))
        .collect();
    let commits: Vec<gix::ObjectId> = repo
        .rev_walk(tips)
        .with_hidden(hidden)
        .all()
        .map_err(|e| failed(&e))?
        .map(|info| info.map(|info| info.id).map_err(|e| failed(&e)))
        .collect::<Result<_, _>>()?;
    pack_of(
        repo_path,
        repo.object_hash(),
        commits,
        gix_pack::data::output::count::objects::ObjectExpansion::TreeAdditionsComparedToAncestor,
    )
    .map_err(|e| failed(&e))
}

/// One pack of `commits` and the objects `expansion` reaches from them, written in memory: a configuration
/// repository holds its files and the pointers to lookup files, never their bytes.
pub(crate) fn pack_of(
    repo_path: &Path,
    hash: gix::hash::Kind,
    commits: Vec<gix::ObjectId>,
    expansion: gix_pack::data::output::count::objects::ObjectExpansion,
) -> Result<Vec<u8>, String> {
    use gix_pack::data::output;
    let odb = every_pack(repo_path, hash)?;
    let (counts, _) = output::count::objects(
        odb.clone(),
        Box::new(commits.into_iter().map(Ok)),
        &gix::progress::Discard,
        &std::sync::atomic::AtomicBool::new(false),
        output::count::objects::Options {
            input_object_expansion: expansion,
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    let entries = u32::try_from(counts.len()).map_err(|e| e.to_string())?;
    let chunks = output::entry::iter_from_counts(counts, odb, Box::new(gix::progress::Discard), Default::default())
        .map_err(|e| e.to_string())?;
    // In order: the threads finish chunks in any order, and a delta names its base by its place in the pack.
    let mut bytes = output::bytes::FromEntriesIter::new(
        gix::parallel::InOrderIter::from(chunks),
        Vec::new(),
        entries,
        gix_pack::data::Version::V2,
        hash,
    );
    for written in bytes.by_ref() {
        written.map_err(|e| e.to_string())?;
    }
    Ok(bytes.into_write())
}

/// The objects of the repository at `repo_path`, with every pack's index loaded.
fn every_pack(repo_path: &Path, hash: gix::hash::Kind) -> Result<gix::odb::Handle, String> {
    let mut odb = gix::odb::at(repo_path.join("objects"), hash).map_err(|e| e.to_string())?;
    // A merge reads from the packs it replaces, which must stay readable until it is done.
    odb.prevent_pack_unload();
    odb.ignore_replacements = true;
    // gix loads an index when a lookup needs it. When two threads share a store, one can report an object as missing
    // while the other loads the last index. Counting the objects loads every index first.
    odb.packed_object_count().map_err(|e| e.to_string())?;
    Ok(odb)
}

/// The loose objects past which a repository is packed: git's own `gc.auto` default.
const LOOSE_LIMIT: usize = 6700;

/// The packs past which a repository's packs are merged: git's own `gc.autoPackLimit` default. A fetch adds one.
pub(crate) const PACK_LIMIT: usize = 50;

/// How many loose objects and how many packs the repository at `repo_path` holds.
pub(crate) fn object_files(repo_path: &Path) -> (usize, usize) {
    let loose = loose_objects(repo_path).map_or(0, |loose| loose.len());
    (
        loose,
        packs_in(&repo_path.join("objects/pack")).map_or(0, |packs| packs.len()),
    )
}

/// How long what no ref reaches is kept: git's own `gc.pruneExpire`. A save writes its objects before its ref moves,
/// and a fetch its pack, so what is younger than this may be about to be reached.
const PRUNE_AFTER: Duration = Duration::from_secs(14 * 24 * 3600);

/// Pack the objects gix writes loose, and merge packs, once [`LOOSE_LIMIT`] or [`PACK_LIMIT`] is passed.
///
/// Everything a ref reaches is written as one pack. What no ref reaches and was written within [`PRUNE_AFTER`] is
/// written as a second, dated by the newest of it, so it still expires; the rest goes. A marker holds the commit it
/// names as a parent, so what a marker names is kept with it. The new packs are written before anything is removed,
/// and a pack whose index is not there yet -- a fetch still writing it -- or that git was told to keep is left alone.
pub(crate) fn pack(repo_path: &Path) -> Result<(), GitError> {
    let (loose, packs) = object_files(repo_path);
    if loose <= LOOSE_LIMIT && packs <= PACK_LIMIT {
        return Ok(());
    }
    repack(repo_path)
}

/// [`pack`], whatever the limits.
fn repack(repo_path: &Path) -> Result<(), GitError> {
    use gix_pack::data::output::count::objects::ObjectExpansion;
    let _pass = tracing::trace_span!(target: "git", "a background pass", task = "pack the git store").entered();
    let failed = |e: &dyn std::fmt::Display| GitError::failed(format!("packing {}: {e}", repo_path.display()));
    // Not through `open`: this pass takes `OBJECTS` alone, which a handle of its own, holding it shared, would block.
    let repo = gix::open(repo_path).map_err(|e| failed(&e))?;
    let hash = repo.object_hash();

    // What is here before anything is written: each pack, when it was written and what it holds, and each loose
    // object.
    let dir = repo_path.join("objects/pack");
    let mut before = Vec::new();
    for pack in packs_in(&dir).map_err(|e| failed(&e))? {
        if pack.with_extension("keep").exists() {
            continue;
        }
        let Ok(index) = gix_pack::index::File::at(pack.with_extension("idx"), hash) else {
            continue;
        };
        let written = modified(&pack).map_err(|e| failed(&e))?;
        before.push((pack, written, index.iter().map(|e| e.oid).collect::<Vec<_>>()));
    }
    let loose = loose_objects(repo_path).map_err(|e| failed(&e))?;

    // Everything a ref reaches: the commits, and any annotated tag on the way to one.
    let refs = ref_targets(&repo).map_err(|e| failed(&e))?;
    let (mut commits, mut tags) = (Vec::new(), Vec::new());
    for (name, mut id) in refs.iter().cloned() {
        loop {
            let object = repo.find_object(id).map_err(|e| failed(&e))?;
            match object.kind {
                gix::object::Kind::Commit => break commits.push(id),
                gix::object::Kind::Tag => {
                    tags.push(id);
                    id = object.into_tag().target_id().map_err(|e| failed(&e))?.detach();
                }
                kind => {
                    return Err(failed(&format!("{name} names a {kind}, which nothing here writes")));
                }
            }
        }
    }
    let history: Vec<gix::ObjectId> = repo
        .rev_walk(commits)
        .all()
        .map_err(|e| failed(&e))?
        .map(|info| info.map(|info| info.id).map_err(|e| failed(&e)))
        .collect::<Result<_, _>>()?;
    let mut kept = vec![
        store_pack(
            &dir,
            hash,
            &pack_of(repo_path, hash, history, ObjectExpansion::TreeContents).map_err(|e| failed(&e))?,
        )
        .map_err(|e| failed(&e))?,
    ];
    if !tags.is_empty() {
        kept.push(
            store_pack(
                &dir,
                hash,
                &pack_of(repo_path, hash, tags, ObjectExpansion::AsIs).map_err(|e| failed(&e))?,
            )
            .map_err(|e| failed(&e))?,
        );
    }
    let mut reached = std::collections::HashSet::new();
    for pack in &kept {
        let index = gix_pack::index::File::at(pack.with_extension("idx"), hash).map_err(|e| failed(&e))?;
        reached.extend(index.iter().map(|e| e.oid));
    }

    // What nothing reaches and is young enough to keep.
    let now = std::time::SystemTime::now();
    let young = |written: std::time::SystemTime| now.duration_since(written).map_or(true, |age| age < PRUNE_AFTER);
    let (mut unreached, mut newest) = (BTreeSet::new(), None);
    let sources = before
        .iter()
        .flat_map(|(_, written, ids)| ids.iter().map(move |id| (*id, *written)));
    for (id, written) in sources.chain(loose.iter().map(|(_, id, written)| (*id, *written))) {
        if !reached.contains(&id) && young(written) {
            unreached.insert(id);
            newest = newest.max(Some(written));
        }
    }
    // And whatever those reach, however old, as git's cruft pack keeps it: a young commit keeps its history and its
    // unchanged files.
    let mut walk: Vec<gix::ObjectId> = unreached.iter().copied().collect();
    while let Some(id) = walk.pop() {
        for link in links(&repo, id).map_err(|e| failed(&e))? {
            if !reached.contains(&link) && unreached.insert(link) {
                walk.push(link);
            }
        }
    }
    if let Some(newest) = newest {
        let pack =
            pack_of(repo_path, hash, unreached.into_iter().collect(), ObjectExpansion::AsIs).map_err(|e| failed(&e))?;
        let pack = store_pack(&dir, hash, &pack).map_err(|e| failed(&e))?;
        for file in [pack.clone(), pack.with_extension("idx")] {
            set_modified(&file, newest).map_err(|e| failed(&e))?;
        }
        kept.push(pack);
    }

    // A save reuses an object already here, so a ref moved since `refs` was read may name what is about to go. With
    // `OBJECTS` held alone no save is part-way, and unchanged refs mean no save finished since `refs` was read.
    // Otherwise this repack removes nothing.
    let Some(_removing) = objects_alone() else {
        tracing::info!(
            name: "repack_kept_old_packs", target: "git",
            "a repository handle stayed open past the wait, so the old packs are kept until the next repack"
        );
        return Ok(());
    };
    if ref_targets(&repo).map_err(|e| failed(&e))? != refs {
        tracing::info!(
            name: "repack_kept_old_packs", target: "git",
            "a ref moved during the repack, so the old packs are kept until the next repack"
        );
        return Ok(());
    }
    for (pack, _, _) in before.iter().filter(|(pack, _, _)| !kept.contains(pack)) {
        remove_pack(pack);
    }
    for (path, _, _) in &loose {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}

/// Held shared by every open handle on any repository, and alone by [`repack`] while it removes objects. One lock for
/// every repository of this process: a handle on any of them delays a repack of any.
pub(super) static OBJECTS: RwLock<()> = RwLock::new(());

/// How long [`objects_alone`] waits before it looks again.
const OBJECTS_FREE_POLL: Duration = Duration::from_millis(10);

/// How long [`objects_alone`] waits for a moment nothing holds [`OBJECTS`]. A handle open longer, such as a fetch's,
/// stops only that repack's removals.
const OBJECTS_WAIT_AT_MOST: Duration = Duration::from_secs(5);

/// Takes [`OBJECTS`] alone, polling for a moment nothing holds it rather than queuing: a queued request for it alone
/// would stop new handles from opening, and a function that opens the repository while it holds a handle would then
/// wait on itself. `upload_pack`'s listing cache relies on this too: `ls_refs` takes its lock and then opens a
/// handle, and `edit_refs` takes it while holding one, and the two cannot deadlock only while no request for
/// [`OBJECTS`] alone queues. `None` when no such moment came within [`OBJECTS_WAIT_AT_MOST`].
fn objects_alone() -> Option<RwLockWriteGuard<'static, ()>> {
    let deadline = std::time::Instant::now() + OBJECTS_WAIT_AT_MOST;
    loop {
        if let Some(alone) = OBJECTS.try_write() {
            return Some(alone);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(OBJECTS_FREE_POLL);
    }
}

/// Every ref that names an object, with that object, by the ref's name.
fn ref_targets(repo: &gix::Repository) -> Result<Vec<(String, gix::ObjectId)>, String> {
    let mut targets = Vec::new();
    for reference in repo
        .references()
        .map_err(|e| e.to_string())?
        .all()
        .map_err(|e| e.to_string())?
    {
        let reference = reference.map_err(|e| e.to_string())?;
        if let Some(id) = reference.target().try_id() {
            targets.push((reference.name().as_bstr().to_string(), id.to_owned()));
        }
    }
    Ok(targets)
}

/// The objects `id` names: a commit's tree and parents, a tree's entries, a tag's target. An object no longer here
/// names nothing.
fn links(repo: &gix::Repository, id: gix::ObjectId) -> Result<Vec<gix::ObjectId>, String> {
    let Ok(object) = repo.find_object(id) else {
        return Ok(Vec::new());
    };
    Ok(match object.kind {
        gix::object::Kind::Commit => {
            let commit = object.into_commit();
            let mut links = vec![commit.tree_id().map_err(|e| e.to_string())?.detach()];
            links.extend(commit.parent_ids().map(|p| p.detach()));
            links
        }
        // A submodule's commit lives in another repository.
        gix::object::Kind::Tree => object
            .into_tree()
            .iter()
            .filter_map(Result::ok)
            .filter(|entry| !entry.mode().is_commit())
            .map(|entry| entry.oid().to_owned())
            .collect(),
        gix::object::Kind::Tag => vec![object.into_tag().target_id().map_err(|e| e.to_string())?.detach()],
        gix::object::Kind::Blob => Vec::new(),
    })
}

/// When `path` was last written.
fn modified(path: &Path) -> Result<std::time::SystemTime, String> {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .map_err(|e| format!("reading {}: {e}", path.display()))
}

/// Date `path` as written at `at`. gix writes packs read-only: their owner may date a read-only handle, and Windows
/// needs a writable one.
fn set_modified(path: &Path, at: std::time::SystemTime) -> Result<(), String> {
    std::fs::File::options()
        .read(true)
        .write(cfg!(windows))
        .open(path)
        .and_then(|file| file.set_modified(at))
        .map_err(|e| format!("dating {}: {e}", path.display()))
}

/// Each loose object: its file, its id and when it was written.
fn loose_objects(repo_path: &Path) -> Result<Vec<(PathBuf, gix::ObjectId, std::time::SystemTime)>, String> {
    let mut out = Vec::new();
    for fan_out in std::fs::read_dir(repo_path.join("objects"))
        .map_err(|e| e.to_string())?
        .flatten()
    {
        let prefix = fan_out.file_name().to_string_lossy().into_owned();
        if prefix.len() != 2 || !fan_out.path().is_dir() {
            continue;
        }
        for object in std::fs::read_dir(fan_out.path()).map_err(|e| e.to_string())?.flatten() {
            let rest = object.file_name().to_string_lossy().into_owned();
            // A file gix is still writing has a temporary name, and is not an object yet.
            let Ok(id) = gix::ObjectId::from_hex(format!("{prefix}{rest}").as_bytes()) else {
                continue;
            };
            out.push((object.path(), id, modified(&object.path())?));
        }
    }
    Ok(out)
}

/// Write `pack` into `dir` with its index, and answer where the pack is.
pub(crate) fn store_pack(dir: &Path, hash: gix::hash::Kind, pack: &[u8]) -> Result<PathBuf, String> {
    let written = gix_pack::Bundle::write_to_directory(
        &mut &pack[..],
        Some(dir),
        &mut gix::progress::Discard,
        &std::sync::atomic::AtomicBool::new(false),
        None::<gix::objs::find::Never>,
        hash,
        Default::default(),
    )
    .map_err(|e| e.to_string())?;
    if let Some(keep) = &written.keep_path {
        std::fs::remove_file(keep).map_err(|e| e.to_string())?;
    }
    written.data_path.ok_or_else(|| "no pack was written".to_string())
}

/// Remove a pack. The index first: a pack without one is not looked in, and an index without its pack would be. A
/// pack still mapped cannot go on Windows, and goes with the next pass.
pub(crate) fn remove_pack(pack: &Path) {
    let _ = std::fs::remove_file(pack.with_extension("idx")).and_then(|()| std::fs::remove_file(pack));
    for extension in ["rev", "bitmap", "mtimes"] {
        let _ = std::fs::remove_file(pack.with_extension(extension));
    }
}

/// The `.pack` files in `dir`.
pub(crate) fn packs_in(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("reading {}: {e}", dir.display()))?;
    Ok(entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "pack"))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::super::changes::tests::mark_comment;
    use super::super::tests::temp_dir;
    use super::*;

    /// Past the limit, what gix wrote loose is packed. What no ref reaches goes once it is older than git's grace,
    /// and a commit only a marker names is reached through it.
    #[test]
    fn packing_keeps_what_a_ref_or_a_marker_reaches_and_what_is_recent() {
        let data = temp_dir("pack");
        let repo = repo_path(&data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        pack(&repo).unwrap();
        assert!(object_files(&repo).0 > 0, "under the limit, nothing is packed");

        // A comment's branch head, on a branch since gone, is named by its marker alone.
        let main = main_head(&repo).unwrap();
        let edit = FileEdit {
            path: "groups/a/system.json".to_string(),
            content: Some(b"{}".to_vec()),
        };
        let actor = Actor::system();
        let Committed::At(at) = commit_edits(&repo, "gone", &main, None, &[edit], "save", &actor).unwrap() else {
            panic!("the commit landed")
        };
        delete_ref(&open(&repo).unwrap(), "refs/heads/gone", None).unwrap();
        mark_comment(&repo, "kept", &at);

        let odb = open(&repo).unwrap();
        let old: Vec<_> = (0..=LOOSE_LIMIT)
            .map(|n| odb.write_blob(format!("old {n}")).unwrap().detach())
            .collect();
        age_loose_objects(&repo);
        let recent = odb.write_blob("recent").unwrap().detach();
        drop(odb);
        pack(&repo).unwrap();

        assert_eq!(object_files(&repo).0, 0, "past the limit, everything is packed");
        let odb = open(&repo).unwrap();
        assert!(
            old.iter().all(|id| odb.find_object(*id).is_err()),
            "what nothing reaches went"
        );
        assert!(odb.find_object(recent).is_ok(), "what is recent stays");
        assert!(
            odb.find_commit(gix::ObjectId::from_hex(at.as_bytes()).unwrap()).is_ok(),
            "a marker's commit stays"
        );
        assert!(main_head(&repo).is_some(), "and so does what a ref reaches");
        std::fs::remove_dir_all(&data).ok();
    }

    /// Dates every loose object back one and a half times [`PRUNE_AFTER`].
    fn age_loose_objects(repo: &Path) {
        let weeks_ago = std::time::SystemTime::now() - 3 * PRUNE_AFTER / 2;
        for dir in std::fs::read_dir(repo.join("objects")).unwrap().flatten() {
            if dir.file_name().len() == 2 {
                for object in std::fs::read_dir(dir.path()).unwrap().flatten() {
                    // gix writes objects read-only. Their owner may set the time on a read-only handle, and Windows
                    // needs a writable one.
                    std::fs::File::options()
                        .read(true)
                        .write(cfg!(windows))
                        .open(object.path())
                        .unwrap()
                        .set_modified(weeks_ago)
                        .unwrap();
                }
            }
        }
    }

    /// How long a test waits for a repack to write its pack.
    const PASS_WAIT: Duration = Duration::from_secs(30);

    /// How long a test watches a repack that must not remove anything yet.
    const PASS_HELD: Duration = Duration::from_millis(200);

    /// A repack removes nothing while a handle is open, and what nothing reaches once none is open.
    #[test]
    fn a_pass_removes_nothing_while_a_handle_is_open() {
        let data = temp_dir("pack-held");
        let repo = repo_path(&data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        let old = open(&repo).unwrap().write_blob("unreached").unwrap().detach();
        age_loose_objects(&repo);

        let handle = open(&repo).unwrap();
        let pack_dir = repo.join("objects/pack");
        let packs = packs_in(&pack_dir).unwrap().len();
        let pass = {
            let repo = repo.clone();
            std::thread::spawn(move || repack(&repo))
        };
        crate::wait::wait_until("the pass to write its pack", PASS_WAIT, || {
            packs_in(&pack_dir).unwrap().len() > packs
        });
        std::thread::sleep(PASS_HELD);
        assert!(handle.find_object(old).is_ok(), "nothing goes while a handle is open");
        drop(handle);
        pass.join().unwrap().unwrap();

        assert!(
            open(&repo).unwrap().find_object(old).is_err(),
            "once none is, what nothing reaches goes"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// Every index is loaded before threads share the store, because a thread can report an object as missing while
    /// another loads the last index.
    #[test]
    fn a_pack_is_built_with_every_index_loaded() {
        use gix_pack::data::output::count::objects::ObjectExpansion;
        let data = temp_dir("every-pack");
        let dir = repo_path(&data);
        init_bare_repo(&dir).unwrap();
        let repo = open(&dir).unwrap();
        for n in 0..3 {
            let blob = repo.write_blob(n.to_string()).unwrap().detach();
            let pack = pack_of(&dir, repo.object_hash(), vec![blob], ObjectExpansion::AsIs).unwrap();
            store_pack(&dir.join("objects/pack"), repo.object_hash(), &pack).unwrap();
        }
        let odb = every_pack(&dir, repo.object_hash()).unwrap();
        assert_eq!(odb.store_ref().metrics().open_reachable_indices, 3);
        std::fs::remove_dir_all(&data).ok();
    }

    /// A repack that finds a handle open for the whole of its wait removes nothing; what it left is there for the next
    /// repack. The test waits out the whole of [`OBJECTS_WAIT_AT_MOST`]: that wait is the case under test.
    #[test]
    fn a_repack_removes_nothing_when_a_handle_stays_open() {
        let data = temp_dir("pack-blocked");
        let repo = repo_path(&data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        let old = open(&repo).unwrap().write_blob("unreached").unwrap().detach();
        age_loose_objects(&repo);

        let handle = open(&repo).unwrap();
        let repo_for_pass = repo.clone();
        let said = std::thread::spawn(move || crate::logs::said(|| repack(&repo_for_pass).unwrap()))
            .join()
            .unwrap();
        assert!(handle.find_object(old).is_ok(), "nothing went");
        assert!(
            said.iter().any(|(_, _, name, _)| name == "repack_kept_old_packs"),
            "and it says so"
        );
        drop(handle);

        repack(&repo).unwrap();
        assert!(
            open(&repo).unwrap().find_object(old).is_err(),
            "the next repack removes it"
        );
        std::fs::remove_dir_all(&data).ok();
    }

    /// A save names an object it finds already here, long unreached, without writing it again. A repack that read the
    /// refs before that save moved its ref keeps the object.
    #[test]
    fn a_pass_keeps_an_old_object_a_save_names_while_it_runs() {
        let data = temp_dir("pack-race");
        let repo = repo_path(&data);
        init_bare_repo(&repo).unwrap();
        ensure_main_commit(&repo).unwrap();
        let content = b"what a deleted branch held".to_vec();
        let old = open(&repo).unwrap().write_blob(&content).unwrap().detach();
        age_loose_objects(&repo);

        // A save under way: its handle is open from before the pass reads the refs until after its ref moves.
        let save = open(&repo).unwrap();
        let pack_dir = repo.join("objects/pack");
        let packs = packs_in(&pack_dir).unwrap().len();
        let pass = {
            let repo = repo.clone();
            std::thread::spawn(move || crate::logs::said(|| repack(&repo).unwrap()))
        };
        crate::wait::wait_until("the pass to write its pack", PASS_WAIT, || {
            packs_in(&pack_dir).unwrap().len() > packs
        });
        let main = main_head(&repo).unwrap();
        let edit = FileEdit {
            path: "groups/a/system.json".to_string(),
            content: Some(content),
        };
        let saved = commit_edits(&repo, "revert", &main, None, &[edit], "save", &Actor::system()).unwrap();
        assert!(matches!(saved, Committed::At(_)), "the save was made");
        drop(save);
        let said = pass.join().unwrap();

        assert!(
            open(&repo).unwrap().find_object(old).is_ok(),
            "the object the save names stays"
        );
        assert!(
            said.iter().any(|(_, _, name, _)| name == "repack_kept_old_packs"),
            "and the repack says so"
        );
        check_repo(&repo).unwrap();
        std::fs::remove_dir_all(&data).ok();
    }

    /// Packing by moves: saves of small and large files, branches deleted and named again only by a marker, objects
    /// nothing reaches written now or long ago, an annotated tag, a fetch's pack and one still being written. After
    /// each pass the repository is whole, nothing is loose, what nothing reaches stays exactly while it is young, and
    /// a pack without its index is left alone.
    #[test]
    fn pack_fuzz() {
        use crate::fuzz::{Coverage, Rng, run};
        let mut coverage = Coverage::new([
            "save",
            "save-large",
            "delete-branch",
            "marker",
            "unreached-young",
            "unreached-old",
            "delete-young-on-old",
            "tag",
            "fetched-pack",
            "pack-being-written",
            "repack",
            "repack-twice",
        ]);
        run(0..16, |seed| {
            let mut rng = Rng::seeded(seed);
            let data = temp_dir(&format!("pack-fuzz-{seed}"));
            let repo = repo_path(&data);
            init_bare_repo(&repo).unwrap();
            ensure_main_commit(&repo).unwrap();
            let actor = Actor::system();
            let weeks_ago = std::time::SystemTime::now() - 3 * PRUNE_AFTER / 2;
            // Objects nothing reaches, and whether each is still young.
            let mut unreached: Vec<(gix::ObjectId, bool)> = Vec::new();
            let mut being_written = Vec::new();
            let mut packed_once = false;
            // Branches saved to since everything was aged: their tips are young, their history old.
            let mut young_on_old = std::collections::HashSet::new();
            for step in 0..24 {
                let branch = *rng.pick(&["al/a", "al/b", "bo/c"]);
                match rng.below(9) {
                    0 | 1 => {
                        let large = rng.chance(4);
                        coverage.reach(if large { "save-large" } else { "save" });
                        let bytes: Vec<u8> = match large {
                            true => (0..64 << 10).map(|_| rng.next_u64() as u8).collect(),
                            false => format!("{{\"n\":{}}}", rng.next_u64()).into_bytes(),
                        };
                        let tip = branch_tip(&repo, branch);
                        let parent = tip.clone().unwrap_or_else(|| main_head(&repo).unwrap());
                        let edit = FileEdit {
                            path: format!("groups/g{}/pipelines/p{}.json", rng.below(3), rng.below(3)),
                            content: Some(bytes),
                        };
                        commit_edits(&repo, branch, &parent, tip.as_deref(), &[edit], "save", &actor).unwrap();
                        young_on_old.insert(branch);
                    }
                    2 => {
                        if let Some(at) = branch_tip(&repo, branch) {
                            coverage.reach(match young_on_old.remove(branch) {
                                true => "delete-young-on-old",
                                false => "delete-branch",
                            });
                            delete_ref(&open(&repo).unwrap(), &format!("refs/heads/{branch}"), None).unwrap();
                            if rng.chance(2) {
                                coverage.reach("marker");
                                mark_comment(&repo, &format!("kept-{step}"), &at);
                            }
                        }
                    }
                    3 => {
                        coverage.reach("unreached-young");
                        let id = open(&repo)
                            .unwrap()
                            .write_blob(format!("orphan {seed} {step}"))
                            .unwrap()
                            .detach();
                        unreached.push((id, true));
                    }
                    4 => {
                        // Everything here was written long ago.
                        coverage.reach("unreached-old");
                        for file in object_files_in(&repo) {
                            set_modified(&file, weeks_ago).unwrap();
                        }
                        for (_, young) in &mut unreached {
                            *young = false;
                        }
                        young_on_old.clear();
                    }
                    5 => {
                        if let Some(head) = main_head(&repo) {
                            coverage.reach("tag");
                            let handle = open(&repo).unwrap();
                            let tagger = gix::actor::Signature {
                                name: "t".into(),
                                email: "t@example.com".into(),
                                time: gix::date::Time::now_utc(),
                            };
                            handle
                                .tag(
                                    format!("t{step}"),
                                    gix::ObjectId::from_hex(head.as_bytes()).unwrap(),
                                    gix::object::Kind::Commit,
                                    Some(tagger.to_ref(&mut gix::date::parse::TimeBuf::default())),
                                    "a tag",
                                    gix::refs::transaction::PreviousValue::Any,
                                )
                                .unwrap();
                        }
                    }
                    6 => {
                        if let Some(tip) = branch_tip(&repo, branch) {
                            coverage.reach("fetched-pack");
                            let pack = pack_reaching(&repo, &[&tip], &[]).unwrap();
                            store_pack(&repo.join("objects/pack"), gix::hash::Kind::Sha1, &pack).unwrap();
                        }
                    }
                    7 => {
                        coverage.reach("pack-being-written");
                        let path = repo.join(format!("objects/pack/pack-{:040x}.pack", rng.next_u64()));
                        std::fs::write(&path, b"PACK, not yet indexed").unwrap();
                        being_written.push(path);
                    }
                    _ => {
                        coverage.reach(if packed_once { "repack-twice" } else { "repack" });
                        packed_once = true;
                        repack(&repo).map_err(|e| e.message)?;
                        let (loose, _) = object_files(&repo);
                        if loose != 0 {
                            return Err(format!("{loose} objects are still loose"));
                        }
                        let fsck = std::process::Command::new("git")
                            .arg("--git-dir")
                            .arg(&repo)
                            .args(["fsck", "--strict", "--no-dangling"])
                            .output()
                            .unwrap();
                        if !fsck.status.success() {
                            return Err(format!("not whole: {}", String::from_utf8_lossy(&fsck.stderr)));
                        }
                        let handle = open(&repo).unwrap();
                        for pack in packs_in(&repo.join("objects/pack")).unwrap() {
                            let Ok(index) =
                                gix_pack::index::File::at(pack.with_extension("idx"), gix::hash::Kind::Sha1)
                            else {
                                continue;
                            };
                            for entry in index.iter() {
                                for link in links(&handle, entry.oid).unwrap() {
                                    if handle.find_object(link).is_err() {
                                        return Err(format!("{} names {link}, which is gone", entry.oid));
                                    }
                                }
                            }
                        }
                        for (id, young) in &unreached {
                            if handle.find_object(*id).is_ok() != *young {
                                return Err(format!("{id}, young: {young}, was kept: {}", !young));
                            }
                        }
                        unreached.retain(|(_, young)| *young);
                        if let Some(gone) = being_written.iter().find(|p| !p.exists()) {
                            return Err(format!("{} was removed while being written", gone.display()));
                        }
                    }
                }
            }
            std::fs::remove_dir_all(&data).ok();
            Ok(())
        });
        coverage.assert_complete();
    }

    /// Every file of the object store: loose objects and packs.
    fn object_files_in(repo: &Path) -> Vec<PathBuf> {
        let mut files: Vec<PathBuf> = loose_objects(repo)
            .unwrap()
            .into_iter()
            .map(|(path, _, _)| path)
            .collect();
        for pack in packs_in(&repo.join("objects/pack")).unwrap() {
            files.extend([pack.with_extension("idx"), pack].into_iter().filter(|p| p.exists()));
        }
        files
    }
}
