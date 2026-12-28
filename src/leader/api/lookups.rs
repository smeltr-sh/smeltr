//! An area's lookup tables, and the files they read.

use std::path::Path;

use axum::Json;
use axum::extract::Path as AxPath;
use axum::extract::{Extension, Multipart, Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};

use crate::config_file::{self, LookupSourceDto, LookupTableDto};
use crate::leader::api::config::{
    Addressed, BAD_NAME_OR_COMMIT, BAD_WRITE, BRANCH_MOVED, ConfigQuery, NO_GROUP, NOT_IN_HISTORY, Reading, Save,
    Touches, Writing,
};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types, refusing};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{AppState, blocking, git, streamed};
use crate::lookup::mmdb::{MmdbTable, Survey};
use crate::plan::config::LookupFile;
use crate::startup_config::leader_data_dir;

const NO_LOOKUP_FILE: &str = "The area has no file at this `path`. Look up the path in `config.lookupTables` in `GET \
                              /api/areas/{area}`.";
const NOT_IN_LOOKUPS: &str = "`path` is not the path of a lookup file. It must start with `lookups/`.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/lookups/upload",
            Methods::new()
                .post(
                    "Upload a lookup file to a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send the file \
                 as `file`. It can be up to 2 GiB. A file whose name ends in `.mmdb` is a \
                 MaxMind database. Any other file is read as CSV. Set `delimiter` if the CSV \
                 does not use commas. Uploading does not create a table. To use the file, set a \
                 table's `path` to the `path` in the answer, and send the tables to `PUT \
                 /api/areas/{area}/lookups`.",
                    refusing! { upload_lookup,
                        404 => NO_GROUP,
                        409 => BRANCH_MOVED,
                        422 => BAD_WRITE,
                        422 => "The leader cannot read the file as CSV. Read `errors`, and check `delimiter`.",
                    },
                )
                .up_to(crate::lookup::store::MAX_FILE_BYTES as usize),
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
                refusing!(put_lookup_tables, 404 => NO_GROUP, 409 => BRANCH_MOVED),
            ),
        )
        .route(
            "/api/areas/{area}/lookups/file",
            Methods::new().get(
                "Read a CSV lookup file's text",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/sites.csv`.",
                refusing! { get_lookup_file,
                    404 => NO_LOOKUP_FILE,
                    404 => NOT_IN_HISTORY,
                    422 => BAD_NAME_OR_COMMIT,
                    422 => NOT_IN_LOOKUPS,
                    422 => "The file is not UTF-8 text. Read a MaxMind database with `GET \
                        /api/areas/{area}/lookups/mmdb`.",
                },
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
                refusing! { get_lookup_columns,
                    404 => NO_LOOKUP_FILE,
                    404 => NOT_IN_HISTORY,
                    422 => BAD_NAME_OR_COMMIT,
                    422 => NOT_IN_LOOKUPS,
                    422 => "The leader cannot read the file as `type` says. Read `errors`, and check `type` and \
                        `delimiter`.",
                },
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
                refusing! { get_lookup_mmdb,
                    404 => NO_LOOKUP_FILE,
                    404 => NOT_IN_HISTORY,
                    422 => BAD_NAME_OR_COMMIT,
                    422 => NOT_IN_LOOKUPS,
                    422 => "The file is not a MaxMind database. Read a CSV file with `GET \
                        /api/areas/{area}/lookups/file`.",
                    422 => "`ip` is not an IP address.",
                },
            ),
        )
}

// -- lookup file upload ------------------------------------------------
//
// A CSV or MMDB file lands in a directory on this host, where a lookup step can name it.

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Upload {
    /// The path a lookup table should name, relative to the bundle it is declared in.
    path: String,
    /// The commit the file landed in, so the editor saving a table that names it works from the same base.
    commit: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct UploadQuery {
    /// A CSV's delimiter, one ASCII character. Absent means a comma.
    delimiter: Option<String>,
}

async fn upload_lookup(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    at: Addressed,
    Query(upload): Query<UploadQuery>,
    mut multipart: Multipart,
) -> Result<Envelope<Upload>, Refusal> {
    let delimiter =
        config_file::to_byte(upload.delimiter.as_deref().unwrap_or(","), "delimiter").map_err(Refusal::invalid)?;
    // Opened before anything is stored: the store sits inside the repository, which a first save creates.
    let writing = blocking(move || at.open()).await?;
    let mut upload: Option<(String, crate::lookup::store::Incoming)> = None;
    loop {
        let mut field = match multipart.next_field().await {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(e) => return Err(Refusal::bad_request(format!("malformed upload: {e}"))),
        };
        let (Some("file"), Some(filename)) = (field.name(), field.file_name().map(str::to_string)) else {
            continue;
        };
        // Streamed into the store as it arrives: a lookup file can be gigabytes, and this process holds a chunk.
        let mut incoming = match crate::lookup::store::Incoming::new(writing.repo()) {
            Ok(incoming) => incoming,
            Err(e) => return Err(Refusal::internal(format!("couldn't store the upload: {e}"))),
        };
        loop {
            match field.chunk().await {
                Ok(Some(chunk)) => {
                    if let Err(e) = tokio::task::block_in_place(|| std::io::Write::write_all(&mut incoming, &chunk)) {
                        return Err(Refusal::internal(format!("couldn't store the upload: {e}")));
                    }
                }
                Ok(None) => break,
                Err(e) => return Err(Refusal::bad_request(format!("couldn't read upload: {e}"))),
            }
        }
        upload = Some((filename, incoming));
    }
    let Some((filename, incoming)) = upload else {
        return Err(Refusal::bad_request("no `file` field in this upload"));
    };

    // A lookup file is configuration the pipeline's behavior depends on, so its pointer belongs in the tree with the
    // config that names it: a rollback restores the table the previous deploy ran with, and the change is in the
    // review. Which makes it a save like any other -- one commit, refused if the branch has moved.
    let saved = blocking(move || save_lookup_file(&writing, &filename, incoming, delimiter, &actor)).await;
    crate::leader::prune_lookups(&state).await;
    saved
}

/// Name an upload in the store and commit its pointer into the lookup directory `writing` names. A CSV is read with
/// `delimiter`. Blocking.
fn save_lookup_file(
    writing: &Writing,
    filename: &str,
    incoming: crate::lookup::store::Incoming,
    delimiter: u8,
    author: &Actor,
) -> Result<Envelope<Upload>, Refusal> {
    let stored = store_lookup_file(
        writing.repo(),
        writing.prefix(),
        filename,
        incoming,
        delimiter,
        Naming::ByContent,
    )?;
    match writing.commit(
        vec![stored.edit],
        &format!("upload lookup file {}", stored.path),
        author,
    ) {
        Ok(commit) => Ok(Envelope::ok(Upload {
            path: stored.path.to_string(),
            commit,
        })),
        Err(e) => {
            let refusal = Refusal::from(e);
            let message = format!("could not commit the upload: {}", refusal.message());
            Err(Refusal::new(refusal.status, message))
        }
    }
}

// -- lookup tables, and reading their files ----------------------------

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
) -> Result<Envelope<Save>, Refusal> {
    let saved = blocking(move || {
        at.open()
            .map_or_else(Save::refused, |writing| save_lookup_tables(writing, tables, &actor))
    })
    .await;
    // A table's contents are stored as an upload is, so retention runs after it as after an upload.
    crate::leader::prune_lookups(&state).await;
    saved
}

fn save_lookup_tables(
    mut writing: Writing,
    edits: Vec<LookupTableEdit>,
    author: &Actor,
) -> Result<Envelope<Save>, Refusal> {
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
                return Err(Refusal::new(e.status, message));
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
    let file = lookup_file(&reading, path, Refusal::not_found)?;
    Ok((file, reading.commit))
}

/// The lookup file at `path` in what `reading` reads. `missing` makes the refusal when its commit does not have it.
pub(crate) fn lookup_file(
    reading: &Reading,
    path: &config_file::LookupPath,
    missing: fn(String) -> Refusal,
) -> Result<LookupFile, Refusal> {
    let at = format!("{}/{path}", reading.prefix);
    if git::open_tree(&reading.repo, &reading.commit)?.size(&at)?.is_none() {
        let why = format!("lookup file `{path}` is not in commit {}", reading.commit);
        return Err(missing(why));
    }
    (reading.at().lookup(path)).map_err(|e| Refusal::internal(e.to_string()))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct MmdbQuery {
    #[serde(flatten)]
    file: LookupFileQuery,
    ip: Option<String>,
}

/// What an MMDB file says about itself.
#[derive(serde::Serialize, schemars::JsonSchema)]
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
async fn get_lookup_mmdb(
    AxPath(area): AxPath<String>,
    Query(q): Query<MmdbQuery>,
) -> Result<Envelope<MmdbInfo>, Refusal> {
    blocking(move || mmdb_info_in(&leader_data_dir(), &area, &q).map(Envelope::ok)).await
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
#[derive(serde::Serialize, schemars::JsonSchema)]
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
) -> Result<Envelope<LookupColumns>, Refusal> {
    blocking(move || columns_in(&leader_data_dir(), &area, &q).map(Envelope::ok)).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::api::config::tests::{a_repo, a_repo_holding, commit_to};
    use crate::leader::api::config::{BranchQuery, Reading};
    use axum::http::StatusCode;

    fn upload(data: &std::path::Path, bytes: &[u8], delimiter: u8) -> Result<super::Envelope<super::Upload>, Refusal> {
        let writing = Writing::open_in(data, "work", None, "shared").unwrap();
        let mut incoming = crate::lookup::store::Incoming::new(writing.repo()).unwrap();
        std::io::Write::write_all(&mut incoming, bytes).unwrap();
        super::save_lookup_file(
            &writing,
            "t.csv",
            incoming,
            delimiter,
            &crate::leader::store::Actor::system(),
        )
    }

    /// The bytes go to the store and a pointer to the branch, named by content: a counter restarts at zero with the
    /// process, so a second run's first upload would overwrite a committed file some other table still names. The
    /// same bytes are the same file, the one collision worth having.
    #[test]
    fn an_upload_is_stored_by_content_and_committed_as_a_pointer() {
        let data = std::env::temp_dir().join(format!("smeltr-upload-pointer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data);
        let first = upload(&data, b"ip,host\n10.0.0.1,web\n", b',').unwrap();
        assert!(first.errors.is_empty(), "{:?}", first.errors);
        let path = first.path.clone();
        assert_eq!(upload(&data, b"ip,host\n10.0.0.1,web\n", b',').unwrap().path, path);
        assert_ne!(upload(&data, b"ip,host\n10.0.0.2,db\n", b',').unwrap().path, path);

        let repo = crate::leader::git::repo_path(&data);
        let commit = first.body.commit;
        let file = crate::plan::config::LookupFile {
            text: path.clone(),
            at: crate::plan::config::LookupAt::InCommit {
                repo,
                commit,
                path: format!("shared/{path}"),
            },
        };
        assert!(file.pointer().unwrap().is_some(), "the commit holds a pointer");
        assert_eq!(&file.map().unwrap()[..], b"ip,host\n10.0.0.1,web\n");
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

    fn save_hosts(data: &Path, contents: &str) -> Result<Envelope<Save>, Refusal> {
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
        let refused = Writing::open_in(&data, "work", None, "../escaped")
            .map_or_else(Save::refused, |writing| {
                save_lookup_tables(writing, vec![serde_json::from_value(edit).unwrap()], &Actor::system())
            })
            .unwrap_err();
        assert!(
            refused.errors[0].message.contains("../escaped"),
            "{}",
            refused.errors[0].message
        );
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
        let saved = save_hosts(&data, "ip;host\n10.0.0.1;web\n").unwrap();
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
        assert!(save_hosts(&data, "ip;host\n10.0.0.1;web\n").unwrap().succeeded());
        let saved = save_hosts(&data, "ip;host\n10.0.0.1;db\n").unwrap();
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
        let files = [
            ("pipelines/p.json", pipeline.to_vec()),
            (
                "sources.json",
                br#"[{"id": "s", "type": "metrics", "bucketSeconds": 10}]"#.to_vec(),
            ),
            (
                "routes.json",
                br#"[{"id": "r", "source": "s", "pipeline": "p"}]"#.to_vec(),
            ),
        ];
        commit_to(&data, "work", &files);
        let first = save_hosts(&data, "ip;host\n10.0.0.1;web\n").unwrap();
        assert!(first.succeeded(), "{first:?}");

        let saved = save_hosts(&data, "ip;owner\n10.0.0.1;web\n").unwrap();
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
        )
        .unwrap();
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
        )
        .unwrap();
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
        let refused = save_hosts(&data, "").unwrap_err();
        assert!(refused.errors[0].message.contains("\"hosts\""), "{refused:?}");
        assert!(!git::branch_exists(&git::repo_path(&data), "work").unwrap());
        std::fs::remove_dir_all(&data).ok();
    }
}
