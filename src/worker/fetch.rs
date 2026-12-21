//! Fetching a group's deployed bundle with git.

use crate::heartbeat;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

// In-process, through `gix`, the way the leader's own reads and writes already are (`leader/git.rs`): nothing here
// spawns git. The leader answers in-process too (`leader::upload_pack`), in git's protocol v2.

/// How long a fetch against the leader may take before it counts as stalled. A fetch that changes nothing is
/// answered from the leader's ref listing alone, so this bounds a stalled exchange rather than ordinary
/// work. There is no process to kill here, so the budget is spent as curl's own stall detection: a transfer stuck
/// at zero bytes/second for this long is aborted from inside the request rather than by a wall clock this code
/// would otherwise have to enforce itself.
const GIT_BUDGET: Duration = Duration::from_secs(120);

/// A first clone copies the leader's whole repository, so it is given longer than the fetches that follow it.
const GIT_CLONE_BUDGET: Duration = Duration::from_secs(600);

/// Transport options for one request to the leader's git server: the worker's bearer token as a header, and the roots
/// the leader is verified by (`git_roots`, [`write_git_roots`](super::enroll::write_git_roots)), the same two things
/// `-c http.extraHeader` and `-c http.sslCAInfo` carried for the git binary. Nothing else reaches the leader without
/// one; the `Authorization` header is git's own convention for `http.extraHeader`, and the leader's smart-HTTP route on
/// `leader/mod.rs` reads it the same way of a real client.
fn git_http_options(
    token: &str,
    git_roots: &Path,
    budget: Duration,
) -> gix::protocol::transport::client::blocking_io::http::Options {
    gix::protocol::transport::client::blocking_io::http::Options {
        extra_headers: [
            format!("Authorization: Bearer {token}"),
            format!("{}: {}", crate::leader::BUILD_HEADER, crate::version::commit()),
        ]
        .into_iter()
        .chain(crate::version::RELEASE.map(|release| format!("{}: {release}", crate::leader::RELEASE_HEADER)))
        .collect(),
        ssl_ca_info: Some(git_roots.to_path_buf()),
        connect_timeout: Some(budget),
        low_speed_limit_bytes_per_second: 1,
        // 0 is curl's own "disabled" -- never what a caller here means by a budget, so a sub-second one still
        // aborts within one second rather than never.
        low_speed_time_seconds: budget.as_secs().max(1),
        ..Default::default()
    }
}

/// Force `name` to point at `commit`, creating it if it does not exist. This worker is the only writer of its own
/// `refs/smeltr/*`, so there is nothing to compare against first -- only a write.
fn set_ref(repo: &gix::Repository, name: &str, commit: &str) -> Result<(), String> {
    use gix::refs::transaction::{Change, LogChange, PreviousValue, RefEdit};
    let id = repo
        .rev_parse_single(commit)
        .map_err(|e| format!("{commit:?} does not name an object: {e}"))?;
    repo.edit_reference(RefEdit {
        change: Change::Update {
            log: LogChange::default(),
            expected: PreviousValue::Any,
            new: gix::refs::Target::Object(id.detach()),
        },
        name: name
            .try_into()
            .map_err(|e| format!("{name:?} is not a ref name: {e}"))?,
        deref: false,
    })
    .map_err(|e| format!("{name} did not move: {e}"))?;
    Ok(())
}

/// Fetch what the fleet runs (`leader::git::DEPLOYED_REF`) into `repo_dir`, cloning first if needed, and answer the
/// commit it names. Asking is one request: an unchanged pointer is answered from the ref advertisement alone, with no
/// pack transferred.
///
/// The clone is the leader's whole repository. The cluster is the security boundary, so an enrolled worker is trusted
/// with all of it (design doc, Security).
pub fn fetch_deployed(repo_dir: &Path, leader_url: &str, token: &str, git_roots: &Path) -> Result<String, String> {
    let budget = if is_bare_clone(repo_dir) {
        GIT_BUDGET
    } else {
        GIT_CLONE_BUDGET
    };
    fetch_deployed_with_budget(repo_dir, leader_url, token, git_roots, budget)
}

/// What a failed fetch of what the fleet runs says. curl's refusal of the leader's certificate says what the
/// worker trusts; anything else is gix's own account.
pub(crate) fn fetch_failed(e: &gix::Error, leader_url: &str) -> String {
    match e.downcast_any_ref::<curl::Error>() {
        Some(curl) if curl.is_peer_failed_verification() => format!(
            "fetching what the fleet runs failed: {}",
            heartbeat::untrusted_certificate(leader_url, curl)
        ),
        _ => format!("fetching what the fleet runs from {leader_url}: {e}"),
    }
}

/// [`fetch_deployed`], with the stall budget exposed rather than chosen from [`GIT_BUDGET`]/[`GIT_CLONE_BUDGET`] --
/// what a test shortens to keep a stalled-fetch test fast.
fn fetch_deployed_with_budget(
    repo_dir: &Path,
    leader_url: &str,
    token: &str,
    git_roots: &Path,
    budget: Duration,
) -> Result<String, String> {
    use crate::leader::git::DEPLOYED_REF;

    if !is_bare_clone(repo_dir) {
        // Anything here is a cache this worker cannot use: a working tree left by a version that checked commits
        // out, or a clone that never finished. Neither is repairable and both are only a cache, so the answer to
        // either is the fresh repository fetched into below.
        if repo_dir.exists() {
            std::fs::remove_dir_all(repo_dir).map_err(|e| format!("clearing {}: {e}", repo_dir.display()))?;
        }
        gix::init_bare(repo_dir).map_err(|e| format!("creating {}: {e}", repo_dir.display()))?;
    }
    let repo = gix::open(repo_dir).map_err(|e| format!("opening {}: {e}", repo_dir.display()))?;

    // The url is built fresh on every call rather than kept in the repository's own remote config, so where the
    // leader keeps its repository is never something a worker remembers wrongly.
    let url = format!("{}/api/worker/repo", leader_url.trim_end_matches('/'));
    // Straight into `FETCHED_REF`: `refs/smeltr/` is local on a worker, and what it fetched is all it needs to name.
    let refspec = format!("+{DEPLOYED_REF}:{FETCHED_REF}");
    let remote = repo
        .remote_at(url.as_str())
        .map_err(|e| format!("{url}: {e}"))?
        .with_refspecs([refspec.as_str()], gix::remote::Direction::Fetch)
        .map_err(|e| format!("{url}: {e}"))?;

    let mut connection = remote
        .connect(gix::remote::Direction::Fetch)
        .map_err(|e| format!("connecting to {leader_url}: {e}"))?;
    connection.set_transport_options(Box::new(git_http_options(token, git_roots, budget)));
    // The bearer token above is this worker's only credential, so a 401 is not answered by trying harder: without
    // this, gix's default is the same cascade `git credential` runs -- helpers from whatever gitconfig this host
    // has, ending in a terminal prompt -- and nothing here reads a worker's console. Offering nothing
    // refuses every stage of the cascade, not only the prompt at its end.
    connection.set_credentials(|_action| Ok(None));
    connection
        .prepare_fetch(gix::progress::Discard, Default::default())
        .map_err(|e| fetch_failed(&e, leader_url))?
        .receive(gix::progress::Discard, &AtomicBool::new(false))
        .map_err(|e| fetch_failed(&e, leader_url))?;

    let head = repo
        .find_reference(FETCHED_REF)
        .map_err(|e| format!("{leader_url} did not advertise {DEPLOYED_REF}: {e}"))?
        .into_fully_peeled_id()
        .map_err(|e| format!("reading {FETCHED_REF}: {e}"))?
        .to_string();
    Ok(head)
}

/// Where the last fetch landed, held so the objects behind it stay reachable once this worker's next gc runs.
const FETCHED_REF: &str = "refs/smeltr/fetched";

/// The commit the running deployment was built from, held for as long as it runs. It may be older than what was
/// fetched, and once a newer commit is fetched nothing else names it.
const RUNNING_REF: &str = "refs/smeltr/running";

/// A repository this worker made. Bare, so there is no working tree for two tasks to contend over and no checkout
/// for one of them to leave half-written.
pub(crate) fn is_bare_clone(repo_dir: &Path) -> bool {
    repo_dir.join("HEAD").is_file() && repo_dir.join("objects").is_dir() && !repo_dir.join(".git").exists()
}

/// Whether everything `FETCHED_REF` names reads back as what its id says: the commit, and every tree and blob under
/// it. A fetch answers from the objects a clone says it has and sends none of them again, so one that no longer
/// reads would stay that way. A clone that has fetched nothing yet names nothing to read.
pub(crate) fn fetched_reads(repo_dir: &Path) -> Result<(), String> {
    let repo = gix::open(repo_dir).map_err(|e| format!("opening {}: {e}", repo_dir.display()))?;
    let Some(reference) = repo
        .try_find_reference(FETCHED_REF)
        .map_err(|e| format!("{FETCHED_REF} does not read: {e}"))?
    else {
        return Ok(());
    };
    let commit = reference
        .into_fully_peeled_id()
        .map_err(|e| format!("{FETCHED_REF} does not read: {e}"))?
        .detach();
    let read = |id: gix::ObjectId| -> Result<gix::Object<'_>, String> {
        let object = repo.find_object(id).map_err(|e| format!("{id} does not read: {e}"))?;
        // A loose object's bytes are not checked against its id as they are read.
        let hash = gix::objs::compute_hash(id.kind(), object.kind, &object.data)
            .map_err(|e| format!("{id} does not hash: {e}"))?;
        if hash != id {
            return Err(format!("{id} reads back as {hash}"));
        }
        Ok(object)
    };
    let tree = read(commit)?
        .try_into_commit()
        .map_err(|e| format!("{FETCHED_REF} does not name a commit: {e}"))?
        .tree_id()
        .map_err(|e| format!("commit {commit} does not read: {e}"))?
        .detach();
    let mut seen = std::collections::HashSet::new();
    let mut trees = vec![tree];
    while let Some(id) = trees.pop() {
        if !seen.insert(id) {
            continue;
        }
        let tree = read(id)?
            .try_into_tree()
            .map_err(|e| format!("tree {id} is not a tree: {e}"))?;
        for entry in tree.iter() {
            let entry = entry.map_err(|e| format!("tree {id} does not read: {e}"))?;
            let id = entry.oid().to_owned();
            if entry.mode().is_tree() {
                trees.push(id);
            } else if entry.mode().is_blob() && seen.insert(id) {
                read(id)?;
            }
        }
    }
    Ok(())
}

/// Merge the clone's packs once they pass the leader's own limit (`leader::git::PACK_LIMIT`): every fetch adds one,
/// and gix has no gc to merge them. Everything the fetched and the running commit reach, their history with them, is
/// written as one pack, and every other pack goes: those two are all a worker reads.
pub(crate) fn merge_packs(repo_dir: &Path) -> Result<(), String> {
    use gix_pack::data::output;
    if crate::leader::git::object_files(repo_dir).1 <= crate::leader::git::PACK_LIMIT {
        return Ok(());
    }
    let failed =
        |step: &str, e: &dyn std::fmt::Display| format!("merging the packs of {}: {step}: {e}", repo_dir.display());
    let repo = gix::open(repo_dir).map_err(|e| failed("opening the clone", &e))?;
    let mut tips = Vec::new();
    for name in [FETCHED_REF, RUNNING_REF] {
        let reading = format!("reading {name}");
        if let Some(reference) = repo.try_find_reference(name).map_err(|e| failed(&reading, &e))? {
            let tip = reference
                .into_fully_peeled_id()
                .map_err(|e| failed(&reading, &e))?
                .detach();
            tips.push((name, tip));
        }
    }
    if tips.is_empty() {
        return Ok(());
    }
    let named: Vec<String> = tips.iter().map(|(name, tip)| format!("{name} at {tip}")).collect();
    let history = format!("reading commit history from {}", named.join(" and "));
    let commits: Vec<_> = repo
        .rev_walk(tips.into_iter().map(|(_, tip)| tip))
        .all()
        .map_err(|e| failed(&history, &e))?
        .map(|info| info.map(|info| info.id).map_err(|e| failed(&history, &e)))
        .collect::<Result<_, _>>()?;

    let hash = repo.object_hash();
    let pack = crate::leader::git::pack_of(
        repo_dir,
        hash,
        commits,
        output::count::objects::ObjectExpansion::TreeContents,
    )
    .map_err(|e| failed("building a pack from the Git objects in the commit history", &e))?;
    let dir = repo_dir.join("objects/pack");
    let old = crate::leader::git::packs_in(&dir)?;
    let kept = crate::leader::git::store_pack(&dir, hash, &pack).map_err(|e| failed("writing the merged pack", &e))?;
    for old in old.iter().filter(|p| **p != kept) {
        crate::leader::git::remove_pack(old);
    }
    Ok(())
}

/// Hold `commit` against garbage collection for as long as the deployment built from it runs.
pub(crate) fn hold_running(repo_dir: &Path, commit: &str) {
    let held = gix::open(repo_dir)
        .map_err(|e| e.to_string())
        .and_then(|repo| set_ref(&repo, RUNNING_REF, commit));
    if let Err(e) = held {
        tracing::warn!(
            name: "running_ref_failed", target: "deploy",
            subject = %commit,
            error = %e,
            "could not hold the running commit, so a repack could drop what this deployment was built from"
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::worker::tests::{git_ok, head_of, public_roots, repo, silent_leader, temp_dir};

    use std::sync::Arc;

    use std::time::{Duration, Instant};

    use crate::heartbeat::HeartbeatClient;
    use crate::leader::git::content_id;

    use super::*;

    #[test]
    fn a_fetch_that_stalls_is_aborted_at_its_budget() {
        let port = silent_leader();
        let started = Instant::now();
        let dir = temp_dir("fetch-stalls");
        let refused = fetch_deployed_with_budget(
            &dir,
            &format!("http://127.0.0.1:{port}"),
            "token",
            public_roots(),
            Duration::from_secs(1),
        )
        .expect_err("a fetch that is never answered cannot succeed");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the budget did not bound the stall: {refused}"
        );
    }

    /// A fetch carries the worker's token as a header, and a stalled fetch's failure names what happened without
    /// repeating it.
    #[test]
    fn a_fetch_aborted_at_its_budget_never_repeats_the_credential_it_carried() {
        let port = silent_leader();
        let token = "s3cret-worker-token";
        let dir = temp_dir("fetch-stalls-credential");
        let refused = fetch_deployed_with_budget(
            &dir,
            &format!("http://127.0.0.1:{port}"),
            token,
            public_roots(),
            Duration::from_secs(1),
        )
        .expect_err("a fetch that is never answered cannot succeed");
        assert!(
            !refused.contains(token),
            "a stalled fetch repeated its credential: {refused}"
        );
    }

    /// A clone whose fetched commit names a blob that no longer reads is found, and one that reads is not.
    #[test]
    fn a_clone_whose_fetched_tree_does_not_read_is_found() {
        let dir = temp_dir("clone-damaged");
        let repo = gix::init_bare(&dir).unwrap();
        assert!(
            fetched_reads(&dir).is_ok(),
            "a clone that has fetched nothing names nothing to read"
        );
        let blob = repo.write_blob(b"pipelines: []\n").unwrap().detach();
        let mut inner = gix::objs::Tree::empty();
        inner.entries.push(gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "smeltr.yaml".into(),
            oid: blob,
        });
        let inner = repo.write_object(&inner).unwrap().detach();
        let mut root = gix::objs::Tree::empty();
        root.entries.push(gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Tree.into(),
            filename: "shared".into(),
            oid: inner,
        });
        let root = repo.write_object(&root).unwrap().detach();
        let signature = gix::actor::Signature {
            name: "t".into(),
            email: "t@t".into(),
            time: gix::date::Time::new(0, 0),
        };
        let commit = gix::objs::Commit {
            tree: root,
            parents: Default::default(),
            author: signature.clone(),
            committer: signature,
            encoding: None,
            message: "c".into(),
            extra_headers: Vec::new(),
        };
        let commit = repo.write_object(&commit).unwrap().detach();
        set_ref(&repo, FETCHED_REF, &commit.to_string()).unwrap();
        assert!(fetched_reads(&dir).is_ok());

        let hex = blob.to_string();
        let loose = dir.join("objects").join(&hex[..2]).join(&hex[2..]);
        // Another blob's object in its place: it decompresses, and only its hash says it is not this one. Removed
        // and written anew rather than overwritten, because a loose object is written read-only.
        let other = repo.write_blob(b"pipelines: [x]\n").unwrap().detach().to_string();
        let other = std::fs::read(dir.join("objects").join(&other[..2]).join(&other[2..])).unwrap();
        std::fs::remove_file(&loose).unwrap();
        std::fs::write(&loose, other).unwrap();
        let refused = fetched_reads(&dir).expect_err("a blob that reads back as another is found");
        assert!(refused.contains(&hex), "{refused}");
        std::fs::write(&loose, b"not an object").unwrap();
        let refused = fetched_reads(&dir).expect_err("a blob that does not decompress is found");
        assert!(refused.contains(&hex), "{refused}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A real leader, enrolled with and fetched from the way a worker does: `gix` and curl on this side, the
    /// leader's own git server on the other (`leader::upload_pack`), and a lookup file from its store. This is the whole path but
    /// the network hop, which is `127.0.0.1`.
    #[test]
    fn a_worker_s_fetch_lands_the_commit_a_leader_deployed() {
        let data_dir = temp_dir("fetch-e2e");
        std::fs::create_dir_all(&data_dir).unwrap();
        let sealing_dir = temp_dir("fetch-e2e-sealing");
        std::fs::create_dir_all(&sealing_dir).unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let data_dir_for_leader = data_dir.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = crate::leader::store::Store::open(
                    std::path::Path::new(":memory:"),
                    &sealing_dir.join("sealing.key"),
                )
                .unwrap();
                let state = crate::leader::AppState {
                    store: Arc::new(store),
                    registry: Arc::new(crate::leader::registry::Registry::default()),
                    captures: Arc::new(crate::leader::capture::Captures::default()),
                    entitlements: Arc::new(crate::leader::Entitlements::default()),
                    verify_limiter: Arc::new(crate::leader::VerifyLimiter::default()),
                    expiries: Default::default(),
                    throughput: Default::default(),
                    deploy_checks: Default::default(),
                    origin_hosts: Vec::new(),
                    remote: Default::default(),
                    updates: Default::default(),
                    alerts: Default::default(),
                    directives: Default::default(),
                    log_levels: Default::default(),
                    data_dir: data_dir_for_leader,
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tx.send(addr.port()).unwrap();
                axum::serve(listener, crate::leader::api::ungated_router(state))
                    .await
                    .unwrap();
            });
        });
        let port = rx.recv().expect("leader thread reports its bound port");
        let base = format!("http://127.0.0.1:{port}");

        let code: serde_json::Value = ureq::post(format!("{base}/api/enrollment-codes"))
            .send_json(serde_json::json!({}))
            .expect("minting an enrollment code succeeds")
            .body_mut()
            .read_json()
            .expect("valid JSON");
        assert!(code["ok"].as_bool().unwrap_or(false), "{code}");
        let code = code["code"]["value"].as_str().expect("ok implies an enrollment code");

        let enrolled: serde_json::Value = ureq::post(format!("{base}/api/worker/enroll"))
            .send_json(serde_json::json!({ "code": code, "workerId": "w1" }))
            .expect("enroll request succeeds")
            .body_mut()
            .read_json()
            .expect("valid JSON");
        assert!(enrolled["ok"].as_bool().unwrap_or(false), "{enrolled}");
        let token = enrolled["token"].as_str().expect("ok implies a token");

        let repo = crate::leader::git::repo_path(&data_dir);
        crate::leader::git::init_bare_repo(&repo).unwrap();
        crate::leader::git::ensure_main_commit(&repo).unwrap();
        let parent = crate::leader::git::main_head(&repo).expect("main has a commit");
        let edit = crate::leader::git::FileEdit {
            path: "groups/west/system.json".to_string(),
            content: Some(br#"{"version":1}"#.to_vec()),
        };
        let deployed = match crate::leader::git::commit_edits(
            &repo,
            crate::leader::git::MAIN_BRANCH,
            &parent,
            Some(&parent),
            &[edit],
            "deploy",
            &crate::leader::store::Actor::system(),
        )
        .unwrap()
        {
            crate::leader::git::Committed::At(commit) => commit,
            other => panic!(
                "the commit did not land: {}",
                match other {
                    crate::leader::git::Committed::Unchanged => "nothing changed",
                    _ => "main moved",
                }
            ),
        };

        crate::leader::git::deploy_commit(&data_dir, &deployed, &crate::leader::store::Actor::system()).unwrap();

        let clone_dir = temp_dir("fetch-e2e-clone");
        let head = fetch_deployed(&clone_dir, &base, token, public_roots()).expect("the fetch succeeds");
        assert_eq!(
            head, deployed,
            "the worker's fetch lands the commit the leader deployed"
        );

        // A second fetch against an unmoved pointer is the common case: answered from the ref advertisement alone.
        let unchanged = fetch_deployed(&clone_dir, &base, token, public_roots()).expect("the fetch succeeds again");
        assert_eq!(unchanged, deployed);

        // A worker built from another commit, or one that does not say, is handed nothing.
        for named in [Some("0000000"), None] {
            let mut request = ureq::get(format!("{base}/api/worker/repo/info/refs?service=git-upload-pack"))
                .header("Authorization", format!("Bearer {token}"));
            if let Some(commit) = named {
                request = request.header(crate::leader::BUILD_HEADER, commit);
            }
            match request.call() {
                Err(ureq::Error::StatusCode(409)) => {}
                other => panic!("a worker naming {named:?} was not refused: {other:?}"),
            }
        }

        // A lookup file travels beside git, asked for by oid and checked on arrival.
        let mut incoming = crate::lookup::store::Incoming::new(&repo).unwrap();
        std::io::Write::write_all(&mut incoming, b"ip,city\n10.0.0.0/8,lan\n").unwrap();
        let pointer = incoming.finish(None).unwrap();
        let client = HeartbeatClient::new(&base, token, None, true).unwrap();
        let mut arriving = crate::lookup::store::Incoming::new(&clone_dir).unwrap();
        std::io::copy(&mut client.lookup_file(&pointer.oid).unwrap(), &mut arriving).unwrap();
        arriving.finish(Some(&pointer)).expect("the file arrives whole");
        assert!(
            client.lookup_file(&"0".repeat(64)).is_err(),
            "a file the store lacks is not found"
        );
        let stranger = HeartbeatClient::new(&base, "not-a-token", None, true).unwrap();
        assert!(
            stranger.lookup_file(&pointer.oid).is_err(),
            "only an enrolled worker is served"
        );

        // Every fetch adds a pack, and past the limit they are merged into one. A rollback then leaves the worker
        // running a commit the history it fetched does not hold.
        let actor = crate::leader::store::Actor::system();
        let mut running = deployed.clone();
        while crate::leader::git::object_files(&clone_dir).1 <= crate::leader::git::PACK_LIMIT {
            let edit = crate::leader::git::FileEdit {
                path: "groups/west/system.json".to_string(),
                content: Some(format!(r#"{{"version":1,"name":"{running}"}}"#).into_bytes()),
            };
            let main = crate::leader::git::MAIN_BRANCH;
            let crate::leader::git::Committed::At(next) =
                crate::leader::git::commit_edits(&repo, main, &running, Some(&running), &[edit], "deploy", &actor)
                    .unwrap()
            else {
                panic!("the commit landed")
            };
            crate::leader::git::deploy_commit(&data_dir, &next, &actor).unwrap();
            running = fetch_deployed(&clone_dir, &base, token, public_roots()).unwrap();
            hold_running(&clone_dir, &running);
        }
        crate::leader::git::deploy_commit(&data_dir, &deployed, &actor).unwrap();
        assert_eq!(
            fetch_deployed(&clone_dir, &base, token, public_roots()).unwrap(),
            deployed
        );
        merge_packs(&clone_dir).expect("the packs merge");
        assert_eq!(crate::leader::git::object_files(&clone_dir).1, 1, "into one");
        fetched_reads(&clone_dir).expect("what was fetched still reads");
        let clone = gix::open(&clone_dir).unwrap();
        let commit = |id: &str| {
            clone
                .find_commit(gix::ObjectId::from_hex(id.as_bytes()).unwrap())
                .map(|_| ())
        };
        commit(&running).expect("what runs still reads");
        commit(&deployed).expect("and so does the history of what was fetched");
    }

    /// A merge that cannot read the history it keeps says which step failed and which refs it walked from.
    #[test]
    fn a_merge_that_cannot_walk_names_the_refs_it_walked_from() {
        let source = repo("merge-walk-source");
        let parent = head_of(&source);
        std::fs::write(source.join("shared/sources.json"), "[{}]").unwrap();
        git_ok(&["commit", "--quiet", "-am", "second"], &source);
        let head = head_of(&source);
        let bare = temp_dir("merge-walk-clone");
        git_ok(
            &[
                "clone",
                "--bare",
                "--quiet",
                &source.to_string_lossy(),
                &bare.to_string_lossy(),
            ],
            &source,
        );
        git_ok(&["update-ref", FETCHED_REF, &head], &bare);
        std::fs::remove_file(bare.join("objects").join(&parent[..2]).join(&parent[2..])).unwrap();
        let clone = gix::open(&bare).unwrap();
        for n in 0..=crate::leader::git::PACK_LIMIT {
            let blob = clone.write_blob(n.to_string()).unwrap().detach();
            let pack = crate::leader::git::pack_of(
                &bare,
                clone.object_hash(),
                vec![blob],
                gix_pack::data::output::count::objects::ObjectExpansion::AsIs,
            )
            .unwrap();
            crate::leader::git::store_pack(&bare.join("objects/pack"), clone.object_hash(), &pack).unwrap();
        }
        let refused = merge_packs(&bare).expect_err("a history missing a commit does not merge");
        assert!(
            refused.contains(&format!("reading commit history from {FETCHED_REF} at {head}:")),
            "{refused}"
        );
    }

    /// A bare clone is what a worker holds: the object store and no working tree. Reading a bundle out of one is
    /// what lets discovery fetch while a deployment loads, since there are no files for either to move.
    #[test]
    fn a_bundle_loads_out_of_a_commit_with_no_working_tree() {
        let source = repo("bare-source");
        let head = head_of(&source);
        let bare = temp_dir("bare-clone");
        git_ok(
            &[
                "clone",
                "--bare",
                "--quiet",
                &source.to_string_lossy(),
                &bare.to_string_lossy(),
            ],
            &source,
        );

        assert!(is_bare_clone(&bare), "a `git clone --bare` is what this worker keeps");
        assert!(
            !bare.join("system.json").exists(),
            "a bare clone has no files checked out"
        );

        let system =
            crate::leader::tree::load_group_at(&bare, &head, "west").expect("the bundle loads from the commit");
        assert_eq!(system.topology.sources.len(), 0);
        // The same commit still answers for its content, which is what decides whether a redeploy is needed.
        let content = content_id(&bare, &head, "west").unwrap();
        assert!(content.group.is_some(), "the group subtree is in the commit");
        assert!(content.shared.is_some(), "`shared/` is in the commit");
    }

    /// A worker upgraded from a version that checked commits out finds a working tree where it now expects an
    /// object store. The clone is only a cache, so the answer is to take it again rather than repair it.
    #[test]
    fn a_working_tree_left_by_an_older_worker_is_not_mistaken_for_a_bare_clone() {
        let checked_out = repo("stale-worktree");
        assert!(
            !is_bare_clone(&checked_out),
            "a clone with a working tree is not one this worker can read commits out of"
        );

        let empty = temp_dir("never-cloned");
        std::fs::create_dir_all(&empty).unwrap();
        assert!(!is_bare_clone(&empty), "an empty directory is not a clone");
    }
}
