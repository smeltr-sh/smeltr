//! Undoing what a branch changed in one object or file.

use std::path::Path;

use axum::Json;
use axum::extract::Extension;

use crate::config_file;
use crate::leader::api::config::{Addressed, Reading, Save, Touches, Writing};
use crate::leader::api::files::{does_not_load, refuse_removing_manifest};
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{AppState, blocking_answer, git};
use crate::startup_config::leader_data_dir;

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new().route(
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
}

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
    let path = format!("{}/{within}", writing.prefix());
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
    let read = |commit: &str| blob_at(writing.repo(), commit, &path);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::api::config::json_bytes;
    use crate::leader::api::config::tests::{
        a_source, as_json, commit_to, main_with_routes, pipeline_p, save_work, work,
    };

    fn undo_on_work(data: &Path, section: Section, id: &str) -> Envelope<Save> {
        let req = UndoRequest::Object {
            section,
            id: id.to_string(),
        };
        undo_in(data, "work", None, "shared", req, &Actor::system())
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
}
