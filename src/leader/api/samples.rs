//! An area's samples: records under a name (`config_file::sample`).
//!
//! A sample is a file in the bundle like any other, so it is written by one commit on a branch and a rollback restores
//! the samples the previous deploy ran with. It is not part of the configuration a deployment loads, so a write skips
//! `Writing::save`'s whole-bundle validation: no sample can make a bundle invalid, and refusing to save records because
//! an unrelated pipeline is mid-edit would be answering for the wrong thing. A test is saved the same way.

use axum::Json;
use axum::extract::Path as AxPath;
use axum::extract::{Extension, Query};
use axum::http::StatusCode;

use crate::config_file;
use crate::leader::api::config::{
    Addressed, BAD_NAME, BAD_NAME_OR_COMMIT, BAD_WRITE, BRANCH_MOVED, BranchQuery, ConfigQuery, NO_GROUP,
    NOT_IN_HISTORY, Reading, Save, Writing, open_for_read, read_status,
};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{AppState, blocking, git};
use crate::startup_config::leader_data_dir;

pub(crate) const NO_SAMPLE: &str =
    "There is no sample with this ID in the area. Look it up in `GET /api/areas/{area}/samples`.";
pub(crate) const ID_CLASHES: &str = "Another ID differs from this one only in capital letters, spaces, punctuation or \
                                     letters outside A to Z. Use an ID with other letters from A to Z, or other \
                                     digits.";
pub(crate) const SAMPLE_IS_BROKEN: &str = "A file that cannot be read is stored under this ID. Delete it with `DELETE \
                                           /api/areas/{area}/samples/{id}` first, or use another ID.";

const NOT_AN_ID: &str = "The ID has no letter from A to Z and no digit, so no sample can have it. Look up the ID in \
                         `GET /api/areas/{area}/samples`.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/samples",
            Methods::new().get(
                "List an area's samples",
                "Leave out `branch` to read main. `records` is how many records the sample has, \
                 and `source` is the source they stand for. `written` is when the sample was \
                 last saved, in seconds since the Unix epoch. `captured` is when its records \
                 were captured or pasted. If a file cannot be read, the answer is 500. `errors` \
                 then names the file, and the samples from the other files are still listed.",
                refusing!(list_samples, 422 => BAD_NAME),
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
                    refusing! { get_sample,
                        404 => NO_SAMPLE,
                        404 => NOT_IN_HISTORY,
                        422 => BAD_NAME_OR_COMMIT,
                        422 => NOT_AN_ID,
                    },
                )
                .put(
                    "Create or replace a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send \
                     the whole sample, with `columns` and `rows` in the form GET returns \
                     them. A sample has from 1 to 1000 records. The ID in the path wins \
                     over the ID in the body. A test of the sample fails when the number \
                     of records changes.",
                    refusing! { put_sample,
                        404 => NO_GROUP,
                        409 => BRANCH_MOVED,
                        409 => ID_CLASHES,
                        409 => SAMPLE_IS_BROKEN,
                    },
                )
                .delete(
                    "Delete a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. The sample's \
                     tests cannot run without it. Delete them as well, as they will otherwise remain.",
                    refusing! { delete_sample,
                        404 => NO_GROUP,
                        409 => BRANCH_MOVED,
                        422 => BAD_WRITE,
                        422 => NOT_AN_ID,
                    },
                ),
        )
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Samples {
    samples: Vec<config_file::SampleSummary>,
    commit: String,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Sample {
    #[serde(skip_serializing_if = "Option::is_none")]
    sample: Option<config_file::SampleDto>,
    commit: String,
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

async fn list_samples(
    AxPath(area): AxPath<String>,
    Query(q): Query<BranchQuery>,
) -> Result<Envelope<Samples>, Refusal> {
    let branch = q.name().to_string();
    let (samples, unreadable, commit) = blocking(move || {
        let reading = open_for_read(&branch, &area)?;
        let (mut samples, unreadable) = config_file::list_samples(&mut reading.files());
        fill_written(&reading, &mut samples)?;
        Ok::<_, Refusal>((samples, unreadable, reading.commit))
    })
    .await?;
    let status = read_status(&unreadable);
    let errors = (unreadable.into_iter())
        .map(|(path, message)| ApiError::new(format!("{path}: {message}")))
        .collect();
    let body = Samples { samples, commit };
    Ok(Envelope::with(body, status, errors))
}

/// The sample stored under `id`, or `None` if the bundle holds no such file.
pub(crate) fn read_sample(
    files: &mut dyn config_file::FileSet,
    id: &str,
) -> Result<Option<config_file::SampleDto>, Refusal> {
    config_file::sample_path(id).map_err(|e| Refusal::invalid(e.to_string()))?;
    config_file::read_sample(files, id).map_err(|e| Refusal::internal(e.to_string()))
}

/// A sample at the branch's tip, or at the commit `at` names.
async fn get_sample(
    AxPath((area, id)): AxPath<(String, String)>,
    Query(q): Query<ConfigQuery>,
) -> Result<Envelope<Sample>, Refusal> {
    let read = blocking(move || {
        let reading = q.open_in(&leader_data_dir(), &area)?;
        let sample = read_sample(&mut reading.files(), &id)?;
        Ok::<_, Refusal>((sample, reading.commit))
    })
    .await;
    match read? {
        (Some(sample), commit) => Ok(Envelope::ok(Sample {
            sample: Some(sample),
            commit,
        })),
        (None, commit) => {
            let body = Sample { sample: None, commit };
            let errors = vec![ApiError::new("there is no sample by that name on this branch")];
            Ok(Envelope::with(body, StatusCode::NOT_FOUND, errors))
        }
    }
}

/// Create-or-replace by the `{id}` in the path, which is the sample's id whatever the body says.
async fn put_sample(
    Extension(actor): Extension<Actor>,
    AxPath((_, id)): AxPath<(String, String)>,
    at: Addressed,
    Json(mut sample): Json<config_file::SampleDto>,
) -> Result<Envelope<Save>, Refusal> {
    sample.id = id;
    if let Err(message) = config_file::refuse_sample_size(sample.table.rows.len()) {
        return Err(Refusal::invalid(message));
    }
    blocking(move || {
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
) -> Result<Envelope<Save>, Refusal> {
    blocking(move || {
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
) -> Result<Envelope<Save>, Refusal> {
    match config_file::sample_path(id) {
        Ok(path) => write_one_file(writing, path, id, content, message, author, refuse_sample_collision),
        Err(e) => Err(Refusal::invalid(e.to_string())),
    }
}

/// One commit setting `tests/<slug>.json` to `content`, or removing it when that is `None`.
pub(crate) fn write_test_file(
    writing: Writing,
    id: &str,
    content: Option<Vec<u8>>,
    message: &str,
    author: &Actor,
) -> Result<Envelope<Save>, Refusal> {
    match config_file::test_path(id) {
        Ok(path) => write_one_file(writing, path, id, content, message, author, refuse_test_collision),
        Err(e) => Err(Refusal::invalid(e.to_string())),
    }
}

/// One commit over one bundle file the deployment does not read, so no whole-bundle validation runs -- see the
/// module's comment.
fn write_one_file(
    writing: Writing,
    path: String,
    id: &str,
    content: Option<Vec<u8>>,
    message: &str,
    author: &Actor,
    refuse: RefuseCollision,
) -> Result<Envelope<Save>, Refusal> {
    refuse(&mut writing.files(), &path, id, &content).map_err(Refusal::conflict)?;
    Save::answer(
        writing.commit(vec![git::FileEdit { path, content }], message, author),
        &[],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::api::config::tests::a_repo;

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
}
