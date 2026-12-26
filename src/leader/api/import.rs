//! Importing a pipeline's export into an area: the zip is unpacked into a directory of its own and read with the
//! loader that reads every bundle, compared with what the area holds (`config_file::Objects`), and written as one
//! save once every taken id and every credential has an answer.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use axum::extract::multipart::MultipartRejection;
use axum::extract::{Extension, FromRequest, Multipart, Request, State};
use axum::http::StatusCode;

use crate::config_file::{
    self, Credential, FileConfig, FileSet, Keep, Listed, LookupSourceDto, Objects, Part, PartId, SecretRefDto,
    describe, read_sample, read_test,
};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::tree::TreeFiles;
use crate::leader::{AppState, blocking, blocking_answer};

use crate::leader::api::config::{Addressed, Touches, Writing, group_of, merged_file};
use crate::leader::api::lookups::{Naming, store_lookup_file};
use crate::leader::api::moves::Go;

pub(crate) fn routes() -> Routes<AppState> {
    // An export includes its lookup files, so an import may be as large as one.
    let largest = crate::lookup::store::MAX_FILE_BYTES as usize;
    Routes::new()
        .route(
            "/api/areas/{area}/preview/imports",
            Methods::new()
                .post(
                    "Compare an exported pipeline with an area",
                    "Name a work branch in `branch`. Nothing is saved. Send the zip as \
                     `file`. `listed` has each object in the zip. Its `standing` is `new`, \
                     `same` for an identical object in the area, or `taken` for a \
                     different object with the same ID. `credentials` lists each secret \
                     and certificate to match with one of this leader's. Decide on each \
                     `taken` object and each credential, then send \
                     `POST /api/areas/{area}/imports`.",
                    preview_import,
                )
                .up_to(largest),
        )
        .route(
            "/api/areas/{area}/imports",
            Methods::new()
                .post(
                    "Import an exported pipeline into an area on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Preview the \
                     zip first. Send it as `file`, and your decisions as JSON in `answers`. Send \
                     `{}` if there is nothing to decide. In `taken`, send an entry for each object \
                     that the preview gives the standing `taken`. Give its `part`, its `id` and \
                     `keep`: `imported` to replace the area's object, `here` to keep it, or \
                     `renamed` to import the object under the new ID in `as`. An object listed with \
                     `inShared` can only be kept or renamed. `secrets` and `certificates` map each \
                     name in the zip to a name on this leader. `leftOut` lists objects not to \
                     import, each with a `part` and an `id`. A request that misses a decision is \
                     refused with 409.",
                    import,
                )
                .up_to(largest),
        )
}

/// The most entries an export may hold: far more than one pipeline's objects, and few enough to unpack at once.
const MAX_ENTRIES: usize = 10_000;

/// What an import answers: each object it holds and how it stands, the credentials it names, and the commit the area
/// was read at, which the answers are sent against.
#[derive(Default, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Import {
    listed: Vec<Listed>,
    /// What the sources and destinations that are not the same as one here name.
    credentials: Vec<Credential>,
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<String>,
    /// The commit the import was saved in. Absent until it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

/// The importer's answers: a side or a new id for each taken id, and the secret or certificate here for each one
/// the import names.
#[derive(Default, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Answers {
    #[serde(default)]
    taken: Vec<TakenAnswer>,
    #[serde(default)]
    secrets: BTreeMap<String, String>,
    #[serde(default)]
    certificates: BTreeMap<String, String>,
    /// The objects the importer chose not to import. The save is refused if what is left names one of them and that one is
    /// not already held where it is imported.
    #[serde(default)]
    left_out: Vec<PartId>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TakenAnswer {
    part: Part,
    id: String,
    #[serde(flatten)]
    keep: Keep,
}

/// An upload of an export in `file`, and of the importer's [`Answers`] in `answers`.
pub struct Answered(Multipart);

impl<S: Send + Sync> FromRequest<S> for Answered {
    type Rejection = MultipartRejection;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        Multipart::from_request(request, state).await.map(Answered)
    }
}

impl Shaped for Answered {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        Multipart::shape(types, shapes);
        if let Some(parts) = &mut shapes.upload {
            parts.pointer_mut("/properties").expect("an upload has parts")["answers"] = types.request_part::<Answers>();
            parts.insert("required".into(), serde_json::json!(["file", "answers"]));
        }
    }
}

/// Import the export in the `file` field into the area and branch the request names, by the importer's `answers`
/// field: it saves, or answers 409 with what still needs an answer.
async fn import(
    state: State<crate::leader::AppState>,
    actor: Extension<Actor>,
    at: Addressed,
    Answered(multipart): Answered,
) -> Envelope<Import> {
    received(state, actor, at, multipart, Go::Write).await
}

/// What the export in the `file` field holds, compared with the area and branch the request names. Writes nothing: a
/// path under `preview` changes nothing (`policy::changes_nothing`), so the gate holds it to that.
async fn preview_import(
    state: State<crate::leader::AppState>,
    actor: Extension<Actor>,
    at: Addressed,
    multipart: Multipart,
) -> Envelope<Import> {
    received(state, actor, at, multipart, Go::List).await
}

async fn received(
    State(state): State<crate::leader::AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    mut multipart: Multipart,
    go: Go,
) -> Envelope<Import> {
    // Opened first: the zip is unpacked beside the repository, which a first save creates.
    let writing = match blocking(move || at.open()).await {
        Ok(writing) => writing,
        Err(e) => return Envelope::refused(e),
    };
    let unpacking = match Unpacking::new(writing.repo()) {
        Ok(unpacking) => unpacking,
        Err(e) => return Envelope::refused(Refusal::internal(format!("couldn't receive the export: {e}"))),
    };
    let mut answers: Option<Answers> = None;
    let mut received = false;
    loop {
        let mut field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return Envelope::refused(Refusal::bad_request(format!("malformed upload: {e}"))),
        };
        match field.name() {
            Some("file") => {
                let mut zip = match std::fs::File::create(unpacking.zip()) {
                    Ok(zip) => zip,
                    Err(e) => return Envelope::refused(Refusal::internal(format!("couldn't receive the export: {e}"))),
                };
                // Streamed to disk as it arrives: an export holds its lookup files, which can be large.
                loop {
                    match field.chunk().await {
                        Ok(Some(chunk)) => {
                            if let Err(e) = tokio::task::block_in_place(|| zip.write_all(&chunk)) {
                                let message = format!("couldn't receive the export: {e}");
                                return Envelope::refused(Refusal::internal(message));
                            }
                        }
                        Ok(None) => break,
                        Err(e) => return Envelope::refused(Refusal::bad_request(format!("couldn't read upload: {e}"))),
                    }
                }
                received = true;
            }
            Some("answers") => match field.bytes().await.map(|b| serde_json::from_slice(&b)) {
                Ok(Ok(parsed)) => answers = Some(parsed),
                Ok(Err(e)) => return Envelope::refused(Refusal::bad_request(format!("malformed answers: {e}"))),
                Err(e) => return Envelope::refused(Refusal::bad_request(format!("couldn't read upload: {e}"))),
            },
            _ => {}
        }
    }
    if !received {
        return Envelope::refused(Refusal::bad_request("no `file` field in this upload"));
    }
    match (go, &answers) {
        (Go::Write, None) => {
            let message = "no `answers` field in this upload: preview/imports lists what an export holds";
            return Envelope::refused(Refusal::bad_request(message));
        }
        (Go::List, Some(_)) => {
            return Envelope::refused(Refusal::bad_request("a preview takes no `answers`: imports saves them"));
        }
        _ => {}
    }
    let store = state.store.clone();
    let imported = blocking_answer(move || {
        let secrets = match store.list_secrets() {
            Ok(records) => records,
            Err(e) => return Envelope::refused(Refusal::internal(e.to_string())),
        };
        imported(writing, &unpacking, answers, &secrets, &actor)
    })
    .await;
    crate::leader::prune_lookups(&state).await;
    imported
}

/// The export unpacked under `unpacking`, compared with what `writing`'s area holds, and saved when `answers` cover
/// everything that needs one. Blocking.
fn imported(
    mut writing: Writing,
    unpacking: &Unpacking,
    answers: Option<Answers>,
    secrets_here: &[crate::leader::store::SecretRecord],
    author: &Actor,
) -> Envelope<Import> {
    let objects = match unpacking.unpack().and_then(|()| unpacking.objects()) {
        Ok(objects) => objects,
        Err(e) => return Envelope::refused(e),
    };
    let (here, in_shared) = match here(&writing, &objects) {
        Ok(found) => found,
        Err(e) => return Envelope::refused(e),
    };
    let listed = || {
        let mut listed = objects.list(&here);
        for l in &mut listed {
            l.in_shared = in_shared.contains(&(l.part, l.id.clone()));
        }
        listed
    };
    let listing = Import {
        listed: listed(),
        credentials: objects.unlike(&here).credentials(),
        at: Some(writing.parent.clone()),
        commit: None,
    };
    let Some(answers) = answers else {
        return Envelope::ok(listing);
    };
    let still_needed = |errors: Vec<String>| {
        let errors = errors.into_iter().map(crate::leader::envelope::ApiError::new).collect();
        Envelope::with(
            Import {
                listed: listed(),
                credentials: objects.unlike(&here).credentials(),
                at: Some(writing.parent.clone()),
                commit: None,
            },
            StatusCode::CONFLICT,
            errors,
        )
    };

    let replaces_shared: Vec<String> = (answers.taken.iter())
        .filter(|a| a.keep == Keep::Imported && in_shared.contains(&(a.part, a.id.clone())))
        .map(|a| {
            format!(
                "{} {:?} is in shared, so only an import into shared can replace it",
                describe(a.part),
                a.id
            )
        })
        .collect();
    if !replaces_shared.is_empty() {
        return still_needed(replaces_shared);
    }
    let left_out = (answers.left_out.into_iter()).map(|o| (o.part, o.id)).collect();
    let keeps = (answers.taken.into_iter()).map(|a| ((a.part, a.id), a.keep)).collect();
    let mut written = match objects.without(&left_out).resolve(&here, &keeps) {
        Ok(written) => written,
        Err(errors) => return still_needed(errors),
    };
    let mut unmatched = Vec::new();
    for credential in written.credentials() {
        let (name, to) = (
            &credential.name,
            match credential.certificate {
                false => answers.secrets.get(&credential.name),
                true => answers.certificates.get(&credential.name),
            },
        );
        let Some(record) = to.and_then(|to| {
            secrets_here
                .iter()
                .find(|r| &r.name == to && r.certificate == credential.certificate)
        }) else {
            let kind = if credential.certificate {
                "certificate"
            } else {
                "secret"
            };
            unmatched.push(format!("{kind} {name:?} needs a match here"));
            continue;
        };
        if credential.certificate {
            written.match_certificate(name, &record.name);
        } else {
            written.match_secret(name, &matched(record));
        }
    }
    if !unmatched.is_empty() {
        return still_needed(unmatched);
    }

    let mut staged = Vec::new();
    for table in &mut written.file.lookup_tables {
        match stored(&writing, unpacking, table) {
            Ok(Some(edit)) => staged.push(Ok(edit)),
            Ok(None) => {}
            Err(e) => return Envelope::refused(e),
        }
    }
    for sample in &written.samples {
        staged.push(file_edit(
            config_file::sample_path(&sample.id),
            config_file::sample_bytes(sample),
        ));
    }
    for test in &written.tests {
        staged.push(file_edit(
            config_file::test_path(&test.id),
            config_file::test_bytes(test),
        ));
    }
    match staged.into_iter().collect() {
        Ok(staged) => writing.stage(staged),
        Err(e) => return Envelope::refused(e),
    }
    let message = match objects.root() {
        Some(root) => format!("import pipeline {root}"),
        None => "import an export".to_string(),
    };
    let saved = writing.save(Touches::Every, &message, author, |file| upsert(file, written.file));
    let commit = saved.body.commit().map(str::to_string);
    let imported = Import { commit, ..listing };
    Envelope::with(imported, saved.status, saved.errors)
}

/// The reference a match to `record` writes: its latest version when the leader holds it, its name otherwise.
fn matched(record: &crate::leader::store::SecretRecord) -> SecretRefDto {
    match record.versions.last() {
        Some(latest) => SecretRefDto::LeaderStored(config_file::LeaderSecretDto {
            secret: record.name.clone(),
            version: latest.version,
        }),
        None => SecretRefDto::WorkerLocal(record.name.clone()),
    }
}

fn file_edit(
    path: Result<String, config_file::BundleError>,
    bytes: Vec<u8>,
) -> Result<crate::leader::git::FileEdit, Refusal> {
    let path = path.map_err(|e| Refusal::invalid(e.to_string()))?;
    Ok(crate::leader::git::FileEdit {
        path,
        content: Some(bytes),
    })
}

/// Each of `written`'s objects put into `file`, replacing one of its kind and id.
pub(crate) fn upsert(file: &mut FileConfig, written: FileConfig) {
    fn put<T>(into: &mut Vec<T>, items: Vec<T>, id: impl Fn(&T) -> &str) {
        for item in items {
            match into.iter().position(|o| id(o) == id(&item)) {
                Some(i) => into[i] = item,
                None => into.push(item),
            }
        }
    }
    put(&mut file.pipelines, written.pipelines, |o| &o.id);
    put(&mut file.lookup_tables, written.lookup_tables, |o| &o.id);
    put(&mut file.grok_patterns, written.grok_patterns, |o| &o.id);
    put(&mut file.schemas, written.schemas, |o| &o.id);
    put(&mut file.routes, written.routes, |o| &o.id);
    put(&mut file.sources, written.sources, |o| &o.id);
    put(&mut file.destinations, written.destinations, |o| &o.id);
}

/// Puts `table`'s file from the export into the store and points `table` at it, answering the pointer to commit.
/// An inline table, or one whose file is not uploaded yet, has none.
fn stored(
    writing: &Writing,
    unpacking: &Unpacking,
    table: &mut config_file::LookupTableDto,
) -> Result<Option<crate::leader::git::FileEdit>, Refusal> {
    let (path, delimiter) = match &mut table.source {
        LookupSourceDto::Csv {
            path: Some(path),
            delimiter,
        } => {
            let delimiter = config_file::to_byte(delimiter, "delimiter").map_err(Refusal::invalid)?;
            (path, delimiter)
        }
        LookupSourceDto::Mmdb { path: Some(path) } => (path, b','),
        _ => return Ok(None),
    };
    let failed = |e: &dyn std::fmt::Display| Refusal::internal(format!("couldn't store lookup file {path:?}: {e}"));
    let mut from = std::fs::File::open(unpacking.dir().join(&**path)).map_err(|e| failed(&e))?;
    let mut incoming = crate::lookup::store::Incoming::new(writing.repo()).map_err(|e| failed(&e))?;
    std::io::copy(&mut from, &mut incoming).map_err(|e| failed(&e))?;
    // Named as it was uploaded: the store puts the content hash in front of it again.
    let name = path.rsplit('/').next().unwrap_or(path);
    let name = strip_content_prefix(name);
    let stored = store_lookup_file(
        writing.repo(),
        writing.prefix(),
        name,
        incoming,
        delimiter,
        Naming::ByContent,
    )?;
    *path = stored.path;
    Ok(Some(stored.edit))
}

/// `name` without the content hash prefix the store names an upload with, when it has one.
fn strip_content_prefix(name: &str) -> &str {
    match name.split_once('-') {
        Some((hash, rest)) if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) => rest,
        _ => name,
    }
}

/// What `writing`'s area holds of the kinds `imported` holds: what the group runs, `shared/` merged with its own, and
/// the samples and tests of the ids the import holds. With it, what of that `shared/` holds, when the area is a group:
/// an import into the group can keep those or rename beside them, but not replace them.
pub(crate) fn here(writing: &Writing, imported: &Objects) -> Result<(Objects, BTreeSet<(Part, String)>), Refusal> {
    let samples: Vec<&str> = imported.samples.iter().map(|s| s.id.as_str()).collect();
    let tests: Vec<&str> = imported.tests.iter().map(|t| t.id.as_str()).collect();
    let own = scope_objects(writing, writing.prefix(), writing.read().file, &samples, &tests)?;
    let Some(group) = group_of(writing.prefix()) else {
        return Ok((own, BTreeSet::new()));
    };
    let mut files = TreeFiles::new(writing.repo(), &writing.parent, config_file::SHARED_DIR);
    let shared_file = config_file::read_raw_from(&mut files).file;
    let shared = scope_objects(writing, config_file::SHARED_DIR, shared_file, &samples, &tests)?;
    let in_shared = shared.ids();
    let mut here = Objects {
        file: merged_file(&shared.file, &own.file, group),
        samples: shared.samples,
        tests: shared.tests,
        contents: shared.contents,
    };
    here.samples.extend(own.samples);
    here.tests.extend(own.tests);
    here.contents.extend(own.contents);
    Ok((here, in_shared))
}

/// The scope at `prefix`, holding `file`, with those of its samples and tests whose ids are `samples` and `tests`,
/// and each of its lookup files' content hash.
pub(crate) fn scope_objects(
    writing: &Writing,
    prefix: &str,
    file: FileConfig,
    samples: &[&str],
    tests: &[&str],
) -> Result<Objects, Refusal> {
    let (repo, commit) = (writing.repo(), writing.parent.as_str());
    let failed = |e: &dyn std::fmt::Display| Refusal::internal(e.to_string());
    let mut files = TreeFiles::new(repo, commit, prefix.to_string());
    let mut objects = Objects {
        file,
        samples: Vec::new(),
        tests: Vec::new(),
        contents: BTreeMap::new(),
    };
    for id in samples {
        objects
            .samples
            .extend(read_sample(&mut files, id).map_err(|e| failed(&e))?);
    }
    for id in tests {
        objects.tests.extend(read_test(&mut files, id).map_err(|e| failed(&e))?);
    }
    let at = config_file::BundleAt::Commit {
        repo: repo.to_path_buf(),
        commit: commit.to_string(),
        prefix: prefix.to_string(),
    };
    for path in objects.file.lookup_tables.iter().filter_map(|t| t.source.file()) {
        // A file this commit does not hold as a pointer is compared by its name, as the table's JSON has it.
        let Ok(file) = at.lookup(path) else { continue };
        if let Ok(Some(pointer)) = file.pointer() {
            objects.contents.insert(path.to_string(), pointer.oid);
        }
    }
    Ok(objects)
}

/// The directory an upload is unpacked into, beside the repository, removed when this is dropped.
struct Unpacking {
    root: PathBuf,
}

impl Unpacking {
    fn new(repo: &Path) -> std::io::Result<Unpacking> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let parent = repo.parent().unwrap_or(repo);
        let root = parent.join(format!(".import-{}-{n}", std::process::id()));
        std::fs::create_dir_all(root.join("bundle"))?;
        Ok(Unpacking { root })
    }

    fn zip(&self) -> PathBuf {
        self.root.join("export.zip")
    }

    fn dir(&self) -> PathBuf {
        self.root.join("bundle")
    }

    /// Unpacks the zip into `dir`. An entry whose name would land outside it, a link, too many entries or more bytes
    /// than the lookup store takes in all are refused.
    fn unpack(&self) -> Result<(), Refusal> {
        let refused = |e: &dyn std::fmt::Display| Refusal::invalid(format!("this file is not an export: {e}"));
        let file = std::fs::File::open(self.zip()).map_err(|e| Refusal::internal(e.to_string()))?;
        let mut zip = zip::ZipArchive::new(file).map_err(|e| refused(&e))?;
        if zip.len() > MAX_ENTRIES {
            return Err(refused(&format!("it holds more than {MAX_ENTRIES} files")));
        }
        let mut left = crate::lookup::store::MAX_FILE_BYTES;
        for i in 0..zip.len() {
            let mut entry = zip.by_index(i).map_err(|e| refused(&e))?;
            if entry.is_dir() {
                continue;
            }
            if entry.is_symlink() {
                return Err(refused(&format!(
                    "{} is a link",
                    String::from_utf8_lossy(entry.name_raw())
                )));
            }
            let Some(name) = entry.enclosed_name() else {
                let name = String::from_utf8_lossy(entry.name_raw()).into_owned();
                return Err(refused(&format!("{name} names a place outside the export")));
            };
            let to = self.dir().join(name);
            if let Some(dir) = to.parent() {
                std::fs::create_dir_all(dir).map_err(|e| Refusal::internal(e.to_string()))?;
            }
            let mut out = std::fs::File::create(&to).map_err(|e| Refusal::internal(e.to_string()))?;
            // Bounded by what is left, plus one byte to tell a file that fits from one that does not.
            let copied = std::io::copy(&mut (&mut entry).take(left + 1), &mut out).map_err(|e| refused(&e))?;
            if copied > left {
                return Err(refused(&format!(
                    "it unpacks to more than {} bytes",
                    crate::lookup::store::MAX_FILE_BYTES
                )));
            }
            left -= copied;
        }
        Ok(())
    }

    /// What the unpacked export holds, read with the loader that reads every bundle, and the samples and tests beside
    /// it.
    fn objects(&self) -> Result<Objects, Refusal> {
        let refused = |e: &dyn std::fmt::Display| Refusal::invalid(format!("this export can't be read: {e}"));
        // Loaded strictly, so a version or a field this build does not read is refused with the loader's reason; the
        // objects are then read as every other read of a bundle reads them.
        config_file::load_bundle_dir(&self.dir()).map_err(|e| refused(&e))?;
        let dir = self.dir();
        let mut files = config_file::DirFileSet { root: &dir };
        let mut objects = Objects {
            file: config_file::read_raw_from(&mut files).file,
            samples: Vec::new(),
            tests: Vec::new(),
            contents: BTreeMap::new(),
        };
        for path in objects.file.lookup_tables.iter().filter_map(|t| t.source.file()) {
            let hash =
                crate::lookup::store::hash_of(&dir.join(&**path)).map_err(|e| refused(&format!("{path}: {e}")))?;
            objects.contents.insert(path.to_string(), hash);
        }
        for path in files
            .json_paths_under(config_file::SAMPLES_DIR)
            .map_err(|e| refused(&e))?
        {
            let bytes = files.read(&path).map_err(|e| refused(&e))?.unwrap_or_default();
            objects
                .samples
                .push(serde_json::from_slice(&bytes).map_err(|e| refused(&format!("{path}: {e}")))?);
        }
        for path in files
            .json_paths_under(config_file::TESTS_DIR)
            .map_err(|e| refused(&e))?
        {
            let bytes = files.read(&path).map_err(|e| refused(&e))?.unwrap_or_default();
            objects
                .tests
                .push(serde_json::from_slice(&bytes).map_err(|e| refused(&format!("{path}: {e}")))?);
        }
        Ok(objects)
    }
}

impl Drop for Unpacking {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[cfg(test)]
mod tests {
    use crate::leader::git;
    use serde_json::json;

    use super::*;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-import-api-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    const SITES: &[u8] = b"ip,site\n10.0.0.1,lab\n";

    /// A leader whose group `west` holds `common` as the export does, and a `sites` table of its own.
    fn leader(label: &str) -> PathBuf {
        let data = temp_dir(label);
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let west: FileConfig = serde_json::from_value(json!({"version": 1,
            "pipelines": [{"id": "common", "name": "common", "steps": []}],
            "lookupTables": [{"id": "sites", "type": "inline", "headers": ["ip"], "rows": [["x"]]}]}))
        .unwrap();
        let edits: Vec<git::FileEdit> = (config_file::bundle_files(&west).unwrap().into_iter())
            .map(|(path, content)| git::FileEdit {
                path: format!("groups/west/{path}"),
                content: Some(content),
            })
            .collect();
        let parent = git::main_head(&repo).unwrap();
        git::commit_edits(&repo, "work", &parent, None, &edits, "seed", &Actor::system()).unwrap();
        data
    }

    /// An export of `audit`, which calls `common` and reads `sites`, as a zip holding `extra` too.
    fn export_zip(extra: &[(&str, &[u8])]) -> Vec<u8> {
        let file: FileConfig = serde_json::from_value(json!({"version": 1,
            "pipelines": [
                {"id": "audit", "name": "audit", "steps": [
                    {"type": "call", "id": "c", "pipeline": "common"},
                    {"type": "lookup", "id": "site", "input": "_raw", "table": "sites", "matchKind": "exact",
                     "keyColumn": "ip", "outputs": ["site"]}]},
                {"id": "common", "name": "common", "steps": []}],
            "lookupTables": [{"id": "sites", "type": "csv", "path": "lookups/848eac143ba4496d-sites.csv",
                              "delimiter": ",", "headers": ["ip", "site"]}]}))
        .unwrap();
        let sample: config_file::SampleDto =
            serde_json::from_value(json!({"id": "s1", "name": "one", "columns": [], "rows": []})).unwrap();
        let mut files = config_file::bundle_files(&file).unwrap();
        files.push(("lookups/848eac143ba4496d-sites.csv".into(), SITES.to_vec()));
        files.push((
            config_file::sample_path("s1").unwrap(),
            config_file::sample_bytes(&sample),
        ));
        files.extend(extra.iter().map(|(p, b)| (p.to_string(), b.to_vec())));
        zip_of(files)
    }

    fn zip_of(files: Vec<(String, Vec<u8>)>) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (path, bytes) in files {
            zip.start_file(path, zip::write::SimpleFileOptions::default()).unwrap();
            zip.write_all(&bytes).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    fn import_into(data: &Path, zip: &[u8], answers: Option<Answers>) -> Envelope<Import> {
        import_to(data, "west", zip, answers)
    }

    fn import_to(data: &Path, area: &str, zip: &[u8], answers: Option<Answers>) -> Envelope<Import> {
        let writing = Writing::open_in(data, "work", None, area).unwrap();
        let unpacking = Unpacking::new(writing.repo()).unwrap();
        std::fs::write(unpacking.zip(), zip).unwrap();
        imported(writing, &unpacking, answers, &[], &Actor::system())
    }

    fn standings(answer: &Envelope<Import>) -> Vec<(Part, String, config_file::Standing)> {
        (answer.body.listed.iter())
            .map(|l| (l.part, l.id.clone(), l.standing))
            .collect()
    }

    #[test]
    fn without_answers_an_import_lists_what_it_holds_and_writes_nothing() {
        let data = leader("listing");
        let head = git::branch_tip(&git::repo_path(&data), "work").unwrap();
        let answer = import_into(&data, &export_zip(&[]), None);
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        use config_file::Standing::*;
        assert_eq!(
            standings(&answer),
            [
                (Part::Pipeline, "audit".into(), New),
                (Part::Pipeline, "common".into(), Same),
                (Part::LookupTable, "sites".into(), Taken),
                (Part::Sample, "s1".into(), New),
            ]
        );
        assert!(answer.body.commit.is_none());
        assert_eq!(git::branch_tip(&git::repo_path(&data), "work").unwrap(), head);
    }

    #[test]
    fn answered_it_saves_once_with_the_lookup_bytes_in_the_store() {
        let data = leader("saved");
        let answers: Answers = serde_json::from_value(json!({
            "taken": [{"part": "lookupTable", "id": "sites", "keep": "renamed", "as": "sites-2"}]}))
        .unwrap();
        let answer = import_into(&data, &export_zip(&[]), Some(answers));
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        assert!(answer.body.commit.is_some());
        let reading = crate::leader::api::config::Reading::open_in(&data, "work", "west").unwrap();
        let file = reading.raw().file;
        let ids = |v: Vec<&String>| v.into_iter().cloned().collect::<Vec<_>>();
        // Pipelines are read back in their files' order.
        assert_eq!(ids(file.pipelines.iter().map(|p| &p.id).collect()), ["audit", "common"]);
        assert_eq!(
            ids(file.lookup_tables.iter().map(|t| &t.id).collect()),
            ["sites", "sites-2"]
        );
        let path = file.lookup_tables[1].source.file().unwrap();
        assert!(path.ends_with("-sites.csv"), "{path}");
        let bytes = reading.at().lookup(path).unwrap();
        assert_eq!(&*bytes.map().unwrap(), SITES);
        assert!(read_sample(&mut reading.files(), "s1").unwrap().is_some());
        // The renamed table is the one the imported pipeline reads.
        assert!(
            serde_json::to_string(&file.pipelines[0].steps)
                .unwrap()
                .contains("\"table\":\"sites-2\"")
        );
    }

    /// Through the import API, a grok pattern renamed to a name no pattern can have is saved, and the import answers
    /// with the bundle check's message.
    #[test]
    fn a_pattern_renamed_to_a_name_no_pattern_can_have_lands_and_says_so() {
        let data = leader("pattern-name");
        let repo = git::repo_path(&data);
        let edit = git::FileEdit {
            path: "groups/west/grok-patterns.json".into(),
            content: Some(br#"[{"id": "IP4", "pattern": "[0-9.]+"}]"#.to_vec()),
        };
        let parent = git::branch_tip(&repo, "work").unwrap();
        git::commit_edits(&repo, "work", &parent, None, &[edit], "seed", &Actor::system()).unwrap();
        let head = git::branch_tip(&repo, "work").unwrap();
        let file: FileConfig = serde_json::from_value(json!({"version": 1,
            "pipelines": [{"id": "fw", "name": "fw", "steps": [
                {"id": "line", "type": "parser", "input": "_raw",
                 "kind": {"type": "grok", "patterns": ["%{IP4:src}"]}}]}],
            "grokPatterns": [{"id": "IP4", "pattern": "[0-9]+([.][0-9]+){3}"}]}))
        .unwrap();
        let zip = zip_of(config_file::bundle_files(&file).unwrap());
        let answers: Answers = serde_json::from_value(json!({
            "taken": [{"part": "grokPattern", "id": "IP4", "keep": "renamed", "as": "IP\"4"}]}))
        .unwrap();
        let answer = import_into(&data, &zip, Some(answers));
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        let messages: Vec<&str> = answer.errors.iter().map(|e| e.message.as_str()).collect();
        assert!(
            messages.iter().any(|m| m.contains("`IP\"4` is not a pattern name")),
            "{messages:?}"
        );
        assert!(answer.body.commit.is_some());
        assert_ne!(git::branch_tip(&repo, "work").unwrap(), head);
    }

    #[test]
    fn a_taken_id_without_an_answer_is_asked_again() {
        let data = leader("unanswered");
        let answer = import_into(&data, &export_zip(&[]), Some(Answers::default()));
        assert_eq!(answer.status, StatusCode::CONFLICT);
        assert!(answer.body.commit.is_none() && !answer.body.listed.is_empty());
        assert_eq!(
            answer.errors[0].message,
            r#"lookup table "sites" needs an answer: its id is taken here"#
        );
    }

    #[test]
    fn a_lookup_file_stored_under_another_name_is_the_same_by_its_content() {
        let data = leader("content");
        let answers: Answers = serde_json::from_value(json!({
            "taken": [{"part": "lookupTable", "id": "sites", "keep": "imported"}]}))
        .unwrap();
        let answer = import_into(&data, &export_zip(&[]), Some(answers));
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        let reading = crate::leader::api::config::Reading::open_in(&data, "work", "west").unwrap();
        let raw = reading.raw();
        let path = raw.file.lookup_tables[0].source.file().unwrap();
        assert_ne!(&**path, "lookups/848eac143ba4496d-sites.csv");
        let again = import_into(&data, &export_zip(&[]), None);
        assert!(standings(&again).contains(&(Part::LookupTable, "sites".into(), config_file::Standing::Same)));
    }

    #[test]
    fn an_import_into_a_group_cannot_replace_what_shared_holds() {
        let data = leader("shared");
        let repo = git::repo_path(&data);
        let shared: FileConfig = serde_json::from_value(json!({"version": 1,
            "pipelines": [{"id": "audit", "name": "shared audit", "steps": []}]}))
        .unwrap();
        let edits: Vec<git::FileEdit> = (config_file::bundle_files(&shared).unwrap().into_iter())
            .map(|(path, content)| git::FileEdit {
                path: format!("{}/{path}", config_file::SHARED_DIR),
                content: Some(content),
            })
            .collect();
        let parent = git::branch_tip(&repo, "work").unwrap();
        git::commit_edits(
            &repo,
            "work",
            &parent,
            Some(&parent),
            &edits,
            "shared",
            &Actor::system(),
        )
        .unwrap();
        let listing = import_into(&data, &export_zip(&[]), None);
        let audit = (listing.body.listed.iter()).find(|l| l.id == "audit").unwrap();
        assert!(audit.in_shared && audit.standing == config_file::Standing::Taken);
        let answers: Answers = serde_json::from_value(json!({"taken": [
            {"part": "pipeline", "id": "audit", "keep": "imported"},
            {"part": "lookupTable", "id": "sites", "keep": "here"}]}))
        .unwrap();
        let answer = import_into(&data, &export_zip(&[]), Some(answers));
        assert_eq!(answer.status, StatusCode::CONFLICT);
        assert_eq!(
            answer.errors[0].message,
            r#"pipeline "audit" is in shared, so only an import into shared can replace it"#
        );
    }

    #[test]
    fn what_the_importer_leaves_out_is_not_written() {
        let data = leader("left-out");
        // The group's own `sites` lacks the column `audit` reads, so the imported one is kept beside it.
        let answers: Answers = serde_json::from_value(json!({
            "taken": [{"part": "lookupTable", "id": "sites", "keep": "renamed", "as": "sites-2"}],
            "leftOut": [{"part": "sample", "id": "s1"}]}))
        .unwrap();
        let answer = import_into(&data, &export_zip(&[]), Some(answers));
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        let reading = crate::leader::api::config::Reading::open_in(&data, "work", "west").unwrap();
        let file = reading.raw().file;
        assert_eq!(
            file.pipelines.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
            ["audit", "common"]
        );
        assert!(read_sample(&mut reading.files(), "s1").unwrap().is_none());
    }

    #[test]
    fn leaving_out_what_the_rest_names_lands_and_says_so() {
        let data = leader("broken");
        let answers: Answers =
            serde_json::from_value(json!({"leftOut": [{"part": "pipeline", "id": "common"}]})).unwrap();
        let answer = import_to(&data, "shared", &export_zip(&[]), Some(answers));
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.errors);
        assert!(answer.body.commit.is_some());
        assert!(
            answer.errors.iter().any(|e| e.message.contains("common")),
            "{:?}",
            answer.errors
        );
    }

    #[test]
    fn an_entry_named_outside_the_export_is_refused() {
        let data = leader("slip");
        let answer = import_into(&data, &export_zip(&[("../escaped.json", b"{}")]), None);
        assert_eq!(answer.status, StatusCode::UNPROCESSABLE_ENTITY, "{:?}", answer.errors);
        assert!(answer.errors[0].message.contains("names a place outside the export"));
        assert!(!data.join("escaped.json").exists());
    }

    /// A table whose file is outside the export's `lookups/` is refused before any file is read, though no pipeline
    /// uses it: neither the listing nor the save reads what the path names, and nothing reaches the branch.
    #[test]
    fn a_table_naming_a_file_outside_lookups_is_refused() {
        let data = leader("table-path");
        let head = git::branch_tip(&git::repo_path(&data), "work").unwrap();
        // Where `../../../` leads from the unpacked export.
        std::fs::write(data.join("secret.csv"), "k,v\na,1\n").unwrap();
        for path in ["/etc/hostname", "../../../secret.csv", "lookups/../../../secret.csv"] {
            let file: FileConfig = serde_json::from_value(json!({"version": 1})).unwrap();
            let mut files = config_file::bundle_files(&file).unwrap();
            let table = json!([{"id": "unused", "type": "csv", "path": path, "delimiter": ","}]);
            files.retain(|(name, _)| name != "lookup-tables.json");
            files.push(("lookup-tables.json".into(), table.to_string().into_bytes()));
            let zip = zip_of(files);
            for answers in [None, Some(Answers::default())] {
                let answer = import_into(&data, &zip, answers);
                assert_eq!(
                    answer.status,
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "{path}: {:?}",
                    answer.errors
                );
                assert!(
                    answer.errors[0].message.contains("is not in `lookups/`"),
                    "{path}: {:?}",
                    answer.errors
                );
            }
        }
        assert_eq!(git::branch_tip(&git::repo_path(&data), "work").unwrap(), head);
    }
}
