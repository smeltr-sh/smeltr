//! A lookup file uploaded into an area.

use axum::extract::Multipart;

use crate::config_file;
use crate::leader::api;
use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::{AppState, blocking, blocking_answer};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new().route(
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
                upload_lookup,
            )
            .up_to(crate::lookup::store::MAX_FILE_BYTES as usize),
    )
}

// -- lookup file upload ------------------------------------------------
//
// A CSV or MMDB file lands in a directory on this host, where a lookup step can name it.

#[derive(Default, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Upload {
    /// The path a lookup table should name, relative to the bundle it is declared in.
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    /// The commit the file landed in, so the editor saving a table that names it works from the same base.
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct UploadQuery {
    /// A CSV's delimiter, one ASCII character. Absent means a comma.
    delimiter: Option<String>,
}

pub(crate) async fn upload_lookup(
    axum::extract::State(state): axum::extract::State<crate::leader::AppState>,
    axum::extract::Extension(actor): axum::extract::Extension<crate::leader::store::Actor>,
    at: api::config::Addressed,
    axum::extract::Query(upload): axum::extract::Query<UploadQuery>,
    mut multipart: Multipart,
) -> Envelope<Upload> {
    let delimiter = match config_file::to_byte(upload.delimiter.as_deref().unwrap_or(","), "delimiter") {
        Ok(delimiter) => delimiter,
        Err(e) => return Envelope::refused(Refusal::invalid(e)),
    };
    // Opened before anything is stored: the store sits inside the repository, which a first save creates.
    let writing = match blocking(move || at.open()).await {
        Ok(writing) => writing,
        Err(e) => return Envelope::refused(e),
    };
    let mut upload: Option<(String, crate::lookup::store::Incoming)> = None;
    loop {
        let mut field = match multipart.next_field().await {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(e) => return Envelope::refused(Refusal::bad_request(format!("malformed upload: {e}"))),
        };
        let (Some("file"), Some(filename)) = (field.name(), field.file_name().map(str::to_string)) else {
            continue;
        };
        // Streamed into the store as it arrives: a lookup file can be gigabytes, and this process holds a chunk.
        let mut incoming = match crate::lookup::store::Incoming::new(writing.repo()) {
            Ok(incoming) => incoming,
            Err(e) => return Envelope::refused(Refusal::internal(format!("couldn't store the upload: {e}"))),
        };
        loop {
            match field.chunk().await {
                Ok(Some(chunk)) => {
                    if let Err(e) = tokio::task::block_in_place(|| std::io::Write::write_all(&mut incoming, &chunk)) {
                        return Envelope::refused(Refusal::internal(format!("couldn't store the upload: {e}")));
                    }
                }
                Ok(None) => break,
                Err(e) => return Envelope::refused(Refusal::bad_request(format!("couldn't read upload: {e}"))),
            }
        }
        upload = Some((filename, incoming));
    }
    let Some((filename, incoming)) = upload else {
        return Envelope::refused(Refusal::bad_request("no `file` field in this upload"));
    };

    // A lookup file is configuration the pipeline's behavior depends on, so its pointer belongs in the tree with the
    // config that names it: a rollback restores the table the previous deploy ran with, and the change is in the
    // review. Which makes it a save like any other -- one commit, refused if the branch has moved.
    let saved = blocking_answer(move || save_lookup_file(&writing, &filename, incoming, delimiter, &actor)).await;
    crate::leader::prune_lookups(&state).await;
    saved
}

/// Name an upload in the store and commit its pointer into the lookup directory `writing` names. A CSV is read with
/// `delimiter`. Blocking.
fn save_lookup_file(
    writing: &api::config::Writing,
    filename: &str,
    incoming: crate::lookup::store::Incoming,
    delimiter: u8,
    author: &crate::leader::store::Actor,
) -> Envelope<Upload> {
    let stored = match api::config::store_lookup_file(
        writing.repo(),
        writing.prefix(),
        filename,
        incoming,
        delimiter,
        api::config::Naming::ByContent,
    ) {
        Ok(stored) => stored,
        Err(e) => return Envelope::refused(e),
    };
    match writing.commit(
        vec![stored.edit],
        &format!("upload lookup file {}", stored.path),
        author,
    ) {
        Ok(commit) => Envelope::ok(Upload {
            path: Some(stored.path.to_string()),
            commit: Some(commit),
        }),
        Err(e) => {
            let refusal = Refusal::from(e);
            let message = format!("could not commit the upload: {}", refusal.message());
            Envelope::refused(Refusal::new(refusal.status, message))
        }
    }
}

#[cfg(test)]
mod tests {
    fn upload(data: &std::path::Path, bytes: &[u8], delimiter: u8) -> super::Envelope<super::Upload> {
        let writing = super::api::config::Writing::open_in(data, "work", None, "shared").unwrap();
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
        let first = upload(&data, b"ip,host\n10.0.0.1,web\n", b',');
        assert!(first.errors.is_empty(), "{:?}", first.errors);
        let path = first.path.clone().unwrap();
        assert_eq!(
            upload(&data, b"ip,host\n10.0.0.1,web\n", b',').path.as_ref(),
            Some(&path)
        );
        assert_ne!(
            upload(&data, b"ip,host\n10.0.0.2,db\n", b',').path.as_ref(),
            Some(&path)
        );

        let repo = crate::leader::git::repo_path(&data);
        let commit = first.body.commit.unwrap();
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
}
