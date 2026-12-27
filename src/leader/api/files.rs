//! An area's files that do not load, read and written as text.
//!
//! A file the lenient read could not parse has no page to edit it on, so it is edited as text. Only a file the read
//! names is reachable here, which keeps these routes from opening any other file in the repository.

use std::path::Path;

use axum::Json;
use axum::extract::Path as AxPath;
use axum::extract::{Extension, Query};

use crate::config_file;
use crate::leader::api::config::{
    Addressed, BAD_NAME, BAD_NAME_OR_COMMIT, BAD_WRITE, BRANCH_MOVED, BranchQuery, ConfigQuery, NO_GROUP,
    NOT_IN_HISTORY, Reading, Save, Writing, added_errors,
};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{AppState, blocking, git};
use crate::startup_config::leader_data_dir;

const NOT_BROKEN: &str = "The area has no unreadable file at this path. Look it up in `GET \
                          /api/areas/{area}/unreadable`. Leave out `shared/`, or `groups/` and the worker group's ID, \
                          from the start of its path.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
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
                refusing!(get_unreadable, 404 => NOT_IN_HISTORY, 422 => BAD_NAME_OR_COMMIT),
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
                     if a worker group's list names it. Leave out `branch` to read main. To repair \
                     the file, use PUT on the same path.",
                    refusing!(get_file, 404 => NOT_BROKEN, 422 => BAD_NAME),
                )
                .put(
                    "Repair a configuration file that cannot be read",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send the whole \
                     corrected file in `text`. Only a file that `GET /api/areas/{area}/unreadable` \
                     lists for the branch can be repaired this way. The file is saved even if it \
                     still cannot be read, so read that list again afterwards.",
                    refusing!(put_file, 404 => NO_GROUP, 404 => NOT_BROKEN, 409 => BRANCH_MOVED),
                )
                .delete(
                    "Delete a configuration file that cannot be read",
                    "Name a work branch in `branch`. Main cannot be edited directly. Only a file \
                     that `GET /api/areas/{area}/unreadable` lists for the branch can be deleted \
                     this way, and only if its `deletable` is true.",
                    refusing! { delete_file,
                        404 => NO_GROUP,
                        404 => NOT_BROKEN,
                        409 => BRANCH_MOVED,
                        422 => "A worker group's `system.json` cannot be deleted. Repair it instead.",
                        422 => BAD_WRITE,
                    },
                ),
        )
}

/// One file that does not load, by its path in the repository.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UnreadableFile {
    path: String,
    why: String,
    /// False for a group's `system.json`: it is what makes the subtree a group, so removing it breaks the group.
    deletable: bool,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Unreadable {
    files: Vec<UnreadableFile>,
    /// The commit this was read at, which a write of a listed file sends back.
    commit: String,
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
async fn get_unreadable(
    AxPath(area): AxPath<String>,
    Query(q): Query<ConfigQuery>,
) -> Result<Envelope<Unreadable>, Refusal> {
    let read = move || {
        let (files, commit) = unreadable_of(q.open_in(&leader_data_dir(), &area)?)?;
        Ok::<_, Refusal>(Unreadable { files, commit })
    };
    blocking(read).await.map(Envelope::ok)
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileBody {
    text: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct File {
    path: String,
    text: String,
    /// The commit `text` was read at, which the write sends back.
    commit: String,
}

/// Whether `within` is a file of `files` that does not load.
pub(super) fn does_not_load(files: &mut dyn config_file::FileSet, within: &str) -> bool {
    unreadable_in_bundle(files).iter().any(|(p, _)| p == within)
}

/// `Err` when removing `within` would remove a group's manifest, which is what makes its directory a group.
pub(super) fn refuse_removing_manifest(writing: &Writing, within: &str, path: &str) -> Result<(), Refusal> {
    if writing.prefix() != config_file::SHARED_DIR && within == "system.json" {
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

async fn get_file(
    AxPath((area, within)): AxPath<(String, String)>,
    Query(q): Query<BranchQuery>,
) -> Result<Envelope<File>, Refusal> {
    let path = within.clone();
    let (text, commit) = blocking(move || read_listed_file(&leader_data_dir(), q.name(), &area, &within)).await?;
    Ok(Envelope::ok(File { path, text, commit }))
}

async fn put_file(
    Extension(actor): Extension<Actor>,
    AxPath((_, within)): AxPath<(String, String)>,
    at: Addressed,
    Json(body): Json<FileBody>,
) -> Result<Envelope<Save>, Refusal> {
    blocking(move || {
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
) -> Result<Envelope<Save>, Refusal> {
    blocking(move || {
        at.open().map_or_else(Save::refused, |writing| {
            write_listed_file(writing, &within, None, &actor)
        })
    })
    .await
}

/// One commit setting `within`, a path in `writing`'s bundle, to `content`, or removing it when that is `None`, if
/// the branch's read lists it as a file that does not load.
fn write_listed_file(
    writing: Writing,
    within: &str,
    content: Option<Vec<u8>>,
    author: &Actor,
) -> Result<Envelope<Save>, Refusal> {
    let path = &format!("{}/{within}", writing.prefix());
    refuse_unlisted(&mut writing.files(), within, path, &writing.branch)?;
    if content.is_none() {
        refuse_removing_manifest(&writing, within, path)?;
    }
    let message = match content {
        Some(_) => format!("edit {path}"),
        None => format!("delete {path}"),
    };
    let edits = vec![git::FileEdit {
        path: within.to_string(),
        content,
    }];
    let added = added_errors(&writing, &writing.in_repo(edits.clone()))?;
    Save::answer(writing.commit(edits, &message, author), &added)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_file::PipelineDto;
    use crate::leader::api::config::tests::{a_repo, a_repo_with_files_that_do_not_load};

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
        let response = write_listed(&data, stale, "west", within, Some(fixed.clone().into_bytes())).unwrap();
        assert!(
            !response.succeeded(),
            "a write against a commit the branch is not at is refused"
        );
        let response = write_listed(&data, Some(commit), "west", within, Some(fixed.into_bytes())).unwrap();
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
        let response = write_listed(&data, None, "west", within, None).unwrap();
        assert!(response.succeeded(), "deleted: {response:?}");
        assert!(!listed(&data, "west").iter().any(|(p, _)| p == path));
        std::fs::remove_dir_all(&data).ok();
    }

    /// Mending `shared/` while the group's own manifest still does not load is not refused for what that brings
    /// into view: only what a write introduces counts against it.
    #[test]
    fn a_listed_file_other_than_a_group_s_manifest_can_be_deleted() {
        let data = a_repo_with_files_that_do_not_load("unreadable-delete");
        let response = write_listed(&data, None, "shared", "system.json", None).unwrap();
        assert!(response.succeeded(), "deleted: {response:?}");
        assert_eq!(
            listed(&data, "shared"),
            Vec::<(String, bool)>::new(),
            "shared/ has no manifest left to fail"
        );

        assert!(
            write_listed(&data, None, "west", "system.json", None).is_err(),
            "a group's manifest is what makes it a group"
        );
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
                assert!(
                    write_listed(&data, None, area, within, content).is_err(),
                    "{within} written"
                );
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

    /// `write_listed_file` as the handlers call it: on `work` at `base`, in `area`.
    fn write_listed(
        data: &Path,
        base: Option<String>,
        area: &str,
        within: &str,
        content: Option<Vec<u8>>,
    ) -> Result<Envelope<Save>, Refusal> {
        Writing::open_in(data, "work", base.as_deref(), area).map_or_else(Save::refused, |writing| {
            write_listed_file(writing, within, content, &Actor::system())
        })
    }
}
