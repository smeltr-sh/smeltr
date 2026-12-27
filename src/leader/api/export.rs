//! A pipeline's export: a bundle in a zip, holding the pipeline and what it reads (`config_file::export`), each lookup
//! file as its bytes rather than the pointer a commit holds, and the samples and tests it includes. Importing
//! reads it back through the same loader as any bundle.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;

use axum::body::Body;
use axum::extract::{Path as AxPath, Query};
use axum::http::header;
use axum::response::{IntoResponse, Response};

use crate::config_file::{
    self, Credential, FileConfig, FileSet, Objects, Part, PartId, TestSummary, list_tests, sample_path, slugify,
    test_path,
};
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types, refusing};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::{AppState, blocking, streamed};
use crate::startup_config::leader_data_dir;

use crate::leader::api::config::{BAD_NAME_OR_COMMIT, ConfigQuery, NO_PIPELINE, NOT_IN_HISTORY, Reading, merged_file};
use crate::leader::api::lookups::lookup_file;

const NO_TABLE_FILE: &str = "The pipeline uses a lookup table whose file is not on the branch or in the commit. \
                             `errors` names the file. Upload the file to a work branch with `POST \
                             /api/areas/{area}/lookups/upload`, in the area that has the table. Then set the table's \
                             `path` to the `path` in the answer, and send all of the area's tables with `PUT \
                             /api/areas/{area}/lookups`. Then export the pipeline from that branch.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/pipelines/{id}/export",
            Methods::new().get(
                "Download a pipeline and everything it uses, as a zip",
                "Leave out `branch` to read main. Set `at` to read a specific commit. The zip \
                 includes the pipelines it calls, its lookup tables and their files, its grok \
                 patterns and schemas, and its tests with their samples. Set `routes=true` to \
                 include the routes that run it, with their sources and destinations. To leave \
                 objects out, set `leftOut` to a JSON list such as \
                 `[{\"part\":\"test\",\"id\":\"parse-test\"}]`, URL-encoded. Before you import \
                 the zip, preview it with `POST /api/areas/{area}/preview/imports`.",
                refusing! { export_pipeline,
                    404 => NO_PIPELINE,
                    404 => NOT_IN_HISTORY,
                    409 => NO_TABLE_FILE,
                    422 => BAD_NAME_OR_COMMIT,
                },
            ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}/export/contents",
            Methods::new().get(
                "List what a pipeline's export would include",
                "Set `branch`, `at` and `routes` as for the export. `leftOut` changes \
                 nothing here, so the answer lists every object that you can leave out. \
                 `bytes` is the size of a lookup table's file. `credentials` names each \
                 secret and certificate that the exported sources and destinations use. \
                 Their values are never exported.",
                refusing! { export_contents,
                    404 => NO_PIPELINE,
                    404 => NOT_IN_HISTORY,
                    409 => NO_TABLE_FILE,
                    422 => BAD_NAME_OR_COMMIT,
                },
            ),
        )
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct ExportQuery {
    #[serde(flatten)]
    config: ConfigQuery,
    /// Include the routes that run the pipeline, with their sources and destinations.
    #[serde(default)]
    routes: bool,
    /// The objects to leave out, as JSON: a list of `{part, id}`, as an import's answers name them.
    #[serde(default, rename = "leftOut")]
    left_out: Option<String>,
}

impl ExportQuery {
    fn left_out(&self) -> Result<BTreeSet<(Part, String)>, Refusal> {
        let Some(text) = &self.left_out else {
            return Ok(BTreeSet::new());
        };
        let named: Vec<PartId> =
            serde_json::from_str(text).map_err(|e| Refusal::bad_request(format!("malformed leftOut: {e}")))?;
        Ok(named.into_iter().map(|o| (o.part, o.id)).collect())
    }
}

/// Pipeline `id`'s export from `area`, as a zip to download. The zip is written as it is sent, so a large lookup file
/// is never held in memory.
async fn export_pipeline(
    AxPath((area, id)): AxPath<(String, String)>,
    Query(q): Query<ExportQuery>,
) -> Result<Zip, Refusal> {
    let files = blocking(move || {
        let left_out = q.left_out()?;
        exported(&leader_data_dir(), &area, &id, &q, &left_out)
            .map(|(export, files)| (export.file.pipeline_name(&id).to_string(), files))
    });
    let (name, files) = files.await?;
    Ok(Zip {
        name: format!("{}.zip", slugify(&name)),
        body: streamed(move |out| zipped(&files, out)),
    })
}

/// A zip to download.
pub struct Zip {
    name: String,
    body: Body,
}

const CONTENT_TYPE: &str = "application/zip";

impl IntoResponse for Zip {
    fn into_response(self) -> Response {
        let headers = [
            (header::CONTENT_TYPE, CONTENT_TYPE.to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}\"", self.name),
            ),
        ];
        (headers, self.body).into_response()
    }
}

impl Shaped for Zip {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.content_type = Some(CONTENT_TYPE);
    }
}

/// What pipeline `id`'s export from `area` holds, by kind and id, for a person to see before downloading it.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Contents {
    pipelines: Vec<Named>,
    lookup_tables: Vec<TableContents>,
    grok_patterns: Vec<String>,
    schemas: Vec<String>,
    tests: Vec<TestContents>,
    routes: Vec<Named>,
    sources: Vec<String>,
    destinations: Vec<String>,
    /// Each secret and certificate an exported source or destination names, and which of them name it.
    credentials: Vec<Credential>,
}

/// A pipeline or route: its id, and its name, which a reader sees in place of an id nobody chose.
#[derive(Debug, PartialEq, serde::Serialize, schemars::JsonSchema)]
struct Named {
    id: String,
    name: String,
}

/// A test and the sample it runs over. The export holds a sample while it holds a test that reads it.
#[derive(serde::Serialize, schemars::JsonSchema)]
struct TestContents {
    id: String,
    sample: String,
}

/// A lookup table, and the file it reads with that file's size. An inline table has no file.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct TableContents {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<usize>,
}

async fn export_contents(
    AxPath((area, id)): AxPath<(String, String)>,
    Query(q): Query<ExportQuery>,
) -> Result<Envelope<Contents>, Refusal> {
    blocking(move || contents_in(&leader_data_dir(), &area, &id, &q).map(Envelope::ok)).await
}

fn contents_in(data_dir: &Path, area: &str, id: &str, q: &ExportQuery) -> Result<Contents, Refusal> {
    // Everything, so a person can choose what to leave out of the download.
    let (export, files) = exported(data_dir, area, id, q, &BTreeSet::new())?;
    let ids = |items: Vec<&String>| items.into_iter().cloned().collect();
    let file = &export.file;
    Ok(Contents {
        pipelines: named(file.pipelines.iter().map(|p| &p.id), &file.pipeline_names()),
        lookup_tables: (file.lookup_tables.iter())
            .map(|t| {
                let path = t.source.file().map(|p| p.to_string());
                TableContents {
                    id: t.id.clone(),
                    bytes: path.as_ref().and_then(|p| files.get(p)).map(|held| held.len()),
                    file: path,
                }
            })
            .collect(),
        grok_patterns: ids(file.grok_patterns.iter().map(|g| &g.id).collect()),
        schemas: ids(file.schemas.iter().map(|s| &s.id).collect()),
        tests: (export.tests.iter())
            .map(|t| TestContents {
                id: t.id.clone(),
                sample: t.sample.clone(),
            })
            .collect(),
        routes: named(file.routes.iter().map(|r| &r.id), &file.route_names()),
        sources: ids(file.sources.iter().map(|s| &s.id).collect()),
        destinations: ids(file.destinations.iter().map(|d| &d.id).collect()),
        credentials: Objects {
            file: export.file,
            samples: Vec::new(),
            tests: Vec::new(),
            contents: BTreeMap::new(),
        }
        .credentials(),
    })
}

/// Each of `ids`, in its order, with its name in `names`.
fn named<'a>(ids: impl Iterator<Item = &'a String>, names: &BTreeMap<String, String>) -> Vec<Named> {
    ids.map(|id| Named {
        id: id.clone(),
        name: names.get(id).cloned().unwrap_or_else(|| id.clone()),
    })
    .collect()
}

/// A file of the export: its bytes, or a stored lookup file mapped where the store keeps it, so that even a large
/// one is not copied into memory.
enum Held {
    Bytes(Vec<u8>),
    Mapped(memmap2::Mmap),
}

impl std::ops::Deref for Held {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Held::Bytes(bytes) => bytes,
            Held::Mapped(map) => map,
        }
    }
}

/// What pipeline `id`'s export from `area` holds, and every file of it by its path in the bundle.
fn exported(
    data_dir: &Path,
    area: &str,
    id: &str,
    q: &ExportQuery,
    left_out: &BTreeSet<(Part, String)>,
) -> Result<(config_file::Export, BTreeMap<String, Held>), Refusal> {
    let own = q.config.open_in(data_dir, area)?;
    // `shared/` is read at the same commit, so the two halves of what the group runs are of one moment.
    let shared = match own.group_id() {
        Some(_) => Some(own.sibling(config_file::SHARED_DIR)?),
        None => None,
    };
    // Each scope with its file, `shared/` first, as the group runs them.
    let scopes: Vec<(&Reading, FileConfig)> = shared.iter().chain([&own]).map(|r| (r, r.raw().file)).collect();
    let merged = match own.group_id() {
        Some(group) if scopes.len() == 2 => merged_file(&scopes[0].1, &scopes[1].1, group),
        _ => scopes[scopes.len() - 1].1.clone(),
    };
    let tests: Vec<TestSummary> = (scopes.iter())
        .flat_map(|(scope, _)| list_tests(&mut scope.files()).0)
        .collect();
    let export = config_file::export(&merged, &tests, id, q.routes, left_out)
        .ok_or_else(|| Refusal::not_found(format!("no pipeline {id:?}")))?;

    let mut files: BTreeMap<String, Held> = config_file::bundle_files(&export.file)
        .map_err(|e| Refusal::internal(e.to_string()))?
        .into_iter()
        .map(|(path, bytes)| (path, Held::Bytes(bytes)))
        .collect();
    for table in &export.file.lookup_tables {
        let Some(path) = table.source.file() else {
            continue;
        };
        let from = declared_in(&scopes, |file| file.lookup_tables.iter().any(|t| t.id == table.id));
        files.insert(path.to_string(), lookup_bytes(from, path)?);
    }
    let samples = export.samples.iter().map(|s| sample_path(s));
    for path in samples.chain(export.tests.iter().map(|t| test_path(&t.id))) {
        let path = path.map_err(|e| Refusal::internal(e.to_string()))?;
        files.insert(path.clone(), Held::Bytes(read_from(&scopes, &path)?));
    }
    Ok((export, files))
}

/// The scope that declares what `declares` finds. An id is declared once in what a group runs, so the order does not
/// matter.
fn declared_in<'a>(scopes: &[(&'a Reading, FileConfig)], declares: impl Fn(&FileConfig) -> bool) -> &'a Reading {
    let found = scopes.iter().find(|(_, file)| declares(file));
    found.unwrap_or(&scopes[scopes.len() - 1]).0
}

/// The lookup file at `path` in `scope`, mapped where the store holds it.
fn lookup_bytes(scope: &Reading, path: &config_file::LookupPath) -> Result<Held, Refusal> {
    let file = lookup_file(scope, path, Refusal::conflict)?;
    Ok(Held::Mapped(file.map().map_err(|e| Refusal::internal(e.to_string()))?))
}

/// The file at `path` in the first scope, the group's own first, that holds one.
fn read_from(scopes: &[(&Reading, FileConfig)], path: &str) -> Result<Vec<u8>, Refusal> {
    for (scope, _) in scopes.iter().rev() {
        if let Some(bytes) = scope.files().read(path).map_err(|e| Refusal::internal(e.to_string()))? {
            return Ok(bytes);
        }
    }
    Err(Refusal::internal(format!("{path} is gone")))
}

/// `files` as a zip, each at its path, written to `out` as it is made.
fn zipped(files: &BTreeMap<String, Held>, out: impl Write) -> std::io::Result<()> {
    let mut zip = zip::ZipWriter::new_stream(out);
    let options = zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    for (path, bytes) in files {
        zip.start_file(path.as_str(), options)?;
        zip.write_all(bytes)?;
    }
    zip.finish()?.into_inner().flush()
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::leader::git;
    use crate::leader::store::Actor;
    use axum::http::StatusCode;
    use serde_json::json;

    use super::*;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-export-api-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// `bytes` put in `repo`'s lookup store, as the pointer a commit holds for them.
    fn stored(repo: &Path, bytes: &[u8]) -> Vec<u8> {
        let mut incoming = crate::lookup::store::Incoming::new(repo).unwrap();
        std::io::Write::write_all(&mut incoming, bytes).unwrap();
        incoming.finish(None).unwrap().text().into_bytes()
    }

    const SITES: &[u8] = b"ip,site\n10.0.0.1,lab\n";

    /// `main` holding a `shared/` table that a pipeline of group `west` reads, with a test and its sample beside it.
    fn seeded(label: &str) -> std::path::PathBuf {
        let data = temp_dir(label);
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let shared: FileConfig = serde_json::from_value(json!({"version": 1,
            "lookupTables": [{"id": "sites", "type": "csv", "path": "lookups/sites.csv", "delimiter": ",",
                              "headers": ["ip", "site"]}]}))
        .unwrap();
        let west: FileConfig = serde_json::from_value(json!({"version": 1,
            "pipelines": [
                {"id": "audit", "name": "audit", "steps": [
                    {"id": "ip", "type": "eval", "assignments": [{"target": "ip", "expr": "\"10.0.0.1\""}]},
                    {"type": "lookup", "id": "site", "input": "ip", "table": "sites", "matchKind": "exact",
                     "keyColumn": "ip", "outputs": ["site"]}]},
                {"id": "other", "name": "other", "steps": []}]}))
        .unwrap();
        let mut edits: Vec<git::FileEdit> = Vec::new();
        for (prefix, file) in [("shared", &shared), ("groups/west", &west)] {
            edits.extend(
                config_file::bundle_files(file)
                    .unwrap()
                    .into_iter()
                    .map(|(path, content)| git::FileEdit {
                        path: format!("{prefix}/{path}"),
                        content: Some(content),
                    }),
            );
        }
        let sample: config_file::SampleDto = serde_json::from_value(
            json!({"id": "s1", "name": "one", "columns": [{"name": "...", "type": "variant"}],
                "rows": [{"values": [{"_raw": "x"}]}]}),
        )
        .unwrap();
        let test: config_file::TestDto = serde_json::from_value(json!({"id": "t1", "name": "t", "pipeline": "audit",
            "sample": "s1", "rowsIn": 1, "table": {"columns": [], "rows": [{"values": []}]}, "shown": [{"row": 0}]}))
        .unwrap();
        edits.extend([
            git::FileEdit {
                path: "shared/lookups/sites.csv".into(),
                content: Some(stored(&repo, SITES)),
            },
            git::FileEdit {
                path: format!("groups/west/{}", sample_path("s1").unwrap()),
                content: Some(config_file::sample_bytes(&sample)),
            },
            git::FileEdit {
                path: format!("groups/west/{}", test_path("t1").unwrap()),
                content: Some(config_file::test_bytes(&test)),
            },
        ]);
        let parent = git::main_head(&repo).unwrap();
        git::commit_edits(&repo, "seed", &parent, None, &edits, "seed", &Actor::system()).unwrap();
        git::open_change(&repo, "seed", "seed", "", &Actor::system()).unwrap();
        git::deploy_change(&data, "seed", &Actor::system()).expect("the seed deploys");
        data
    }

    fn query() -> ExportQuery {
        serde_json::from_value(json!({})).unwrap()
    }

    fn unzipped(bytes: Vec<u8>) -> BTreeMap<String, Vec<u8>> {
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        (0..zip.len())
            .map(|i| {
                let mut file = zip.by_index(i).unwrap();
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes).unwrap();
                (file.name().unwrap().to_string(), bytes)
            })
            .collect()
    }

    #[test]
    fn an_export_is_a_bundle_holding_the_lookup_bytes_and_the_tests_samples() {
        let data = seeded("whole");
        let (_, files) = exported(&data, "west", "audit", &query(), &BTreeSet::new()).unwrap();
        let mut zip = Vec::new();
        zipped(&files, &mut zip).unwrap();
        let files = unzipped(zip);
        assert_eq!(
            files["lookups/sites.csv"], SITES,
            "the bytes, not the pointer a commit holds"
        );
        assert!(files.contains_key("pipelines/audit.json") && !files.contains_key("pipelines/other.json"));
        assert!(files.contains_key("samples/s1.json") && files.contains_key("tests/t1.json"));

        // Written out, it loads as a bundle of its own, the lookup file read from beside it.
        let dir = data.join("unzipped");
        for (path, bytes) in &files {
            std::fs::create_dir_all(dir.join(path).parent().unwrap()).unwrap();
            std::fs::write(dir.join(path), bytes).unwrap();
        }
        let loaded = config_file::load_bundle_dir(&dir).expect("the export loads");
        drop(loaded);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn what_is_left_out_is_not_in_the_download_and_a_sample_goes_with_its_tests() {
        let data = seeded("left-out");
        let uri = r#"/?leftOut=[{"part":"test","id":"t1"}]"#.replace('"', "%22");
        let Query(q) = Query::<ExportQuery>::try_from_uri(&uri.parse().unwrap()).unwrap();
        let (_, files) = exported(&data, "west", "audit", &q, &q.left_out().unwrap()).unwrap();
        assert!(files.contains_key("pipelines/audit.json") && files.contains_key("lookups/sites.csv"));
        assert!(
            !files
                .keys()
                .any(|p| p.starts_with("samples/") || p.starts_with("tests/")),
            "{:?}",
            files.keys()
        );
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn a_pipeline_the_area_lacks_is_not_found() {
        let data = seeded("missing");
        let refused = exported(&data, "west", "nope", &query(), &BTreeSet::new())
            .err()
            .unwrap();
        assert!(refused.message().contains("no pipeline"), "{}", refused.message());
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn a_pipeline_whose_lookup_file_is_missing_is_a_conflict() {
        let data = seeded("no-lookup-file");
        let repo = git::repo_path(&data);
        let main = git::main_head(&repo).unwrap();
        let gone = git::FileEdit {
            path: "shared/lookups/sites.csv".into(),
            content: None,
        };
        git::commit_edits(&repo, "main", &main, Some(&main), &[gone], "gone", &Actor::system()).unwrap();
        let refused = contents_in(&data, "west", "audit", &query()).err().unwrap();
        assert_eq!(refused.status, StatusCode::CONFLICT);
        assert!(
            refused.message().contains("`lookups/sites.csv` is not in commit"),
            "{refused}"
        );
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn the_contents_name_what_the_export_holds() {
        let data = seeded("contents");
        let contents = contents_in(&data, "west", "audit", &query()).unwrap();
        assert_eq!(
            contents.pipelines,
            [Named {
                id: "audit".into(),
                name: "audit".into()
            }]
        );
        let table = &contents.lookup_tables[0];
        assert_eq!(
            (table.id.as_str(), table.file.as_deref(), table.bytes),
            ("sites", Some("lookups/sites.csv"), Some(SITES.len()))
        );
        let tests: Vec<_> = contents
            .tests
            .iter()
            .map(|t| (t.id.as_str(), t.sample.as_str()))
            .collect();
        assert_eq!(tests, [("t1", "s1")]);
        assert!(contents.routes.is_empty() && contents.credentials.is_empty());
        let _ = std::fs::remove_dir_all(&data);
    }
}
