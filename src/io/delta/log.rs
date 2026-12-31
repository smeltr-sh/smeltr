//! The `_delta_log`: its actions, and the table's state read from its last checkpoint and the commits after it, or the
//! compacted commits that contain them.
//!
//! The state held is what a commit and a checkpoint need besides the file list: the protocol, the metadata, each
//! application's last transaction, the domains, and the last checkpoint's files. No file action is held. Whatever
//! needs the file actions of the commits since the last checkpoint reads them from the log (`each_since`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};
use tokio_util::bytes::Bytes;

use super::checkpoint;
use crate::io::files::{CommitError, Upload, wait};
use crate::io::objects::Objects;
use crate::io::table::uuid_text;
use crate::memory_bank::{MemoryAccount, MemoryGrant};
use crate::sync::Mutex;

/// The most a JSON object read whole from the log may hold.
const MAX_JSON_BYTES: u64 = 64 * 1024 * 1024;

/// How many commits in a row go into one compacted commit.
const COMPACTED_COMMITS: i64 = 10;

/// A table's `_delta_log` in its store. Every call is bounded by `stall_after`, so a store that goes quiet is an error.
#[derive(Clone, Debug)]
pub(crate) struct Log {
    objects: Objects,
    /// The log's key, `<table>/_delta_log`.
    dir: String,
    /// The destination as its author named it, for the log's lines. The table's key until [`Log::named`].
    subject: String,
    /// The versions whose commits make this worker's maintenance shorten the log ([`Log::commit`]). A version stays
    /// here until the log is shortened. Every committer that this process has on the table shares them, because only
    /// the newest one's copy runs maintenance.
    pub(crate) to_shorten: Arc<Mutex<Vec<i64>>>,
}

/// One entry of the log as a listing gives it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Entry {
    /// Its name under `_delta_log/`.
    pub name: String,
    pub(crate) size: u64,
    /// Milliseconds since the epoch.
    pub(crate) modified: i64,
}

impl Log {
    /// The log of the table whose root is the key `table` in the bucket of `objects`; `table` is empty for the bucket's
    /// root.
    pub(crate) fn new(objects: Objects, table: &str) -> Log {
        let table = table.trim_matches('/');
        Log {
            objects,
            subject: table.to_string(),
            dir: if table.is_empty() {
                "_delta_log".to_string()
            } else {
                format!("{table}/_delta_log")
            },
            to_shorten: Arc::default(),
        }
    }

    /// From now on, its reads and writes take their memory from `memory`.
    pub(crate) fn charge_to(&mut self, memory: &Arc<MemoryAccount>) {
        self.objects.memory = memory.clone();
    }

    /// Name the destination as its author did in the log's lines.
    pub(crate) fn named(mut self, subject: &str) -> Log {
        self.subject = subject.to_string();
        self
    }

    /// The destination as its author named it.
    pub(crate) fn subject(&self) -> &str {
        &self.subject
    }

    /// How long a call may take.
    pub(crate) fn stall_after(&self) -> Duration {
        self.objects.stall_after
    }

    pub(crate) fn objects(&self) -> &Objects {
        &self.objects
    }

    /// A grant of nothing yet on the destination's account, for what reading or writing the log holds.
    pub(crate) fn grant(&self) -> MemoryGrant {
        self.objects.memory.grant()
    }

    pub(crate) fn path(&self, name: &str) -> Result<Path, String> {
        Path::parse(format!("{}/{name}", self.dir)).map_err(|e| format!("_delta_log/{name} is no path: {e}"))
    }

    /// The object `name`, whole, and the grant that counts it; None when there is none. Err when it is larger than a
    /// JSON object of the log may be, or the destination has no memory for it now.
    pub(crate) fn get(&self, name: &str) -> Result<Option<(Bytes, MemoryGrant)>, String> {
        let path = self.path(name)?;
        let store = self.objects.store.clone();
        let mut held = self.grant();
        let got = wait(&self.objects.runtime, self.objects.stall_after, async {
            let got = match store.get(&path).await {
                Ok(got) => got,
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                Err(e) => return Err(e),
            };
            if got.meta.size > MAX_JSON_BYTES {
                return Ok(Some(Err(format!(
                    "_delta_log/{name} holds {} bytes, more than the {MAX_JSON_BYTES} read whole",
                    got.meta.size
                ))));
            }
            // `size as usize` is exact: it is at most MAX_JSON_BYTES.
            if let Err(why) = held.resize(got.meta.size as usize) {
                return Ok(Some(Err(format!("reading _delta_log/{name}: {why}"))));
            }
            got.bytes().await.map(|b| Some(Ok(b)))
        })
        .map_err(|e| format!("reading _delta_log/{name}: {e}"))?;
        got.map(|bytes| bytes.map(|bytes| (bytes, held))).transpose()
    }

    /// Calls `each` on every line of `name`, read as it streams in, so a commit of any size is read in the memory of
    /// its longest line. Ok(false) when there is no such object.
    pub(crate) fn lines(&self, name: &str, mut each: impl FnMut(&str) -> Result<(), String>) -> Result<bool, String> {
        let path = self.path(name)?;
        let store = self.objects.store.clone();
        let reading = |e: String| format!("reading _delta_log/{name}: {e}");
        let got = wait(&self.objects.runtime, self.objects.stall_after, async move {
            match store.get(&path).await {
                Ok(got) => Ok(Some(got)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .map_err(reading)?;
        let Some(got) = got else {
            return Ok(false);
        };
        let mut stream = got.into_stream();
        let mut line: Vec<u8> = Vec::new();
        let mut held = self.grant();
        let mut take = |line: &mut Vec<u8>| -> Result<(), String> {
            let text = std::str::from_utf8(line).map_err(|e| format!("_delta_log/{name} is no UTF-8: {e}"))?;
            if !text.trim().is_empty() {
                each(text)?;
            }
            line.clear();
            Ok(())
        };
        let too_long = |line: &[u8]| match line.len() as u64 > MAX_JSON_BYTES {
            true => Err(format!(
                "_delta_log/{name} has a line longer than {MAX_JSON_BYTES} bytes"
            )),
            false => Ok(()),
        };
        loop {
            let chunk = wait(&self.objects.runtime, self.objects.stall_after, async {
                stream.next().await.transpose()
            })
            .map_err(reading)?;
            let Some(chunk) = chunk else { break };
            let mut rest = &chunk[..];
            while let Some(end) = rest.iter().position(|&b| b == b'\n') {
                line.extend_from_slice(&rest[..end]);
                too_long(&line)?;
                take(&mut line)?;
                rest = &rest[end + 1..];
            }
            line.extend_from_slice(rest);
            too_long(&line)?;
            // Counted after the chunk is read, not before: its size is known only once it has arrived, so a chunk is
            // held a moment before it is counted.
            held.resize(line.capacity() + chunk.len()).map_err(reading)?;
        }
        take(&mut line)?;
        Ok(true)
    }

    /// Writes `name` only where there is none. Ok(false) when there is one; Err when the answer is lost and it may or
    /// may not have been written.
    pub(crate) fn create(&self, name: &str, bytes: Vec<u8>) -> Result<bool, String> {
        let path = self.path(name)?;
        let put = self
            .objects
            .store
            .put_opts(&path, PutPayload::from(bytes), PutMode::Create.into());
        match wait(&self.objects.runtime, self.objects.stall_after, async {
            match put.await {
                Ok(_) => Ok(true),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
                Err(e) => Err(e),
            }
        }) {
            Ok(written) => Ok(written),
            Err(e) => Err(format!("writing _delta_log/{name}: {e}")),
        }
    }

    /// Commits `body` as the version after `snapshot`'s. Returns as [`Log::create`] does. A commit that takes
    /// a multiple of ten, or of the checkpoint interval, makes its worker shorten the log at its next maintenance. Only
    /// one commit can take each version, so only one worker does this for it.
    pub(crate) fn commit(&self, snapshot: &Snapshot, body: String) -> Result<bool, String> {
        let version = snapshot.version + 1;
        let committed = self.create(&commit_name(version), body.into_bytes())?;
        let shortens = [COMPACTED_COMMITS, checkpoint::interval(&snapshot.metadata)];
        if committed && shortens.iter().any(|every| version % every == 0) {
            self.to_shorten.lock().push(version);
        }
        Ok(committed)
    }

    /// Writes `name`, replacing what is there.
    pub(crate) fn put(&self, name: &str, bytes: Vec<u8>) -> Result<(), String> {
        let path = self.path(name)?;
        wait(
            &self.objects.runtime,
            self.objects.stall_after,
            self.objects.store.put(&path, PutPayload::from(bytes)),
        )
        .map(|_| ())
        .map_err(|e| format!("writing _delta_log/{name}: {e}"))
    }

    /// Starts writing `name`, replacing what is there once the upload finishes.
    pub(crate) fn upload(&self, name: &str) -> Result<Upload, String> {
        let path = self.path(name)?;
        // One part uploads while the next is made.
        self.objects.upload(path.as_ref(), 1, &self.subject)
    }

    pub(crate) fn delete(&self, name: &str) -> Result<(), String> {
        (self.objects.delete(&self.path(name)?)).map_err(|e| format!("deleting _delta_log/{name}: {e}"))
    }

    /// The log's entries whose names sort after `after`, in name order, until `more` says to stop.
    pub(crate) fn list(&self, after: Option<&str>, mut more: impl FnMut(Entry) -> bool) -> Result<(), String> {
        let prefix = Path::parse(&self.dir).map_err(|e| format!("{} is no path: {e}", self.dir))?;
        let after = after.map(|after| self.path(after)).transpose()?;
        let listed = self.objects.list(&prefix, after.as_ref(), |meta| {
            let Some(name) = meta.location.as_ref().strip_prefix(&format!("{}/", self.dir)) else {
                return true;
            };
            more(Entry {
                name: name.to_string(),
                size: meta.size,
                modified: meta.last_modified.timestamp_millis(),
            })
        });
        listed.map_err(|e| format!("listing _delta_log: {e}"))
    }
}

/// The name of commit `version`.
pub(crate) fn commit_name(version: i64) -> String {
    format!("{version:020}.json")
}

/// The name of the compacted commit that contains commits `first` through `last`.
pub(crate) fn compacted_name(first: i64, last: i64) -> String {
    format!("{first:020}.{last:020}.compacted.json")
}

/// What a name under `_delta_log/` is.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Name {
    Commit(i64),
    /// A compacted commit, which contains the commits from its first to its last version.
    Compacted(i64, i64),
    /// A checkpoint in one file: `n.checkpoint.parquet`, or V2's `n.checkpoint.<uuid>.json|parquet`.
    Checkpoint(i64),
    /// One part of a checkpoint in several, which a table with V2 checkpoints never has.
    Part(i64),
    /// Anything else this writer reads nothing from: checksums, `_last_checkpoint`.
    Other,
}

impl Name {
    pub(crate) fn of(name: &str) -> Name {
        let version = |digits: &str| match digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) {
            true => digits.parse::<i64>().ok(),
            false => None,
        };
        let Some((digits, rest)) = name.split_once('.') else {
            return Name::Other;
        };
        let Some(first) = version(digits).filter(|_| !name.contains('/')) else {
            return Name::Other;
        };
        let parts: Vec<&str> = rest.split('.').collect();
        match parts.as_slice() {
            ["json"] => Name::Commit(first),
            [last, "compacted", "json"] => match version(last).filter(|&last| last > first) {
                Some(last) => Name::Compacted(first, last),
                None => Name::Other,
            },
            ["checkpoint", "parquet"] | ["checkpoint", _, "json" | "parquet"] => Name::Checkpoint(first),
            ["checkpoint", _, _, "parquet"] => Name::Part(first),
            _ => Name::Other,
        }
    }

    /// Its version, a compacted commit's first.
    fn version(&self) -> Option<i64> {
        match self {
            Name::Commit(v) | Name::Compacted(v, _) | Name::Checkpoint(v) | Name::Part(v) => Some(*v),
            Name::Other => None,
        }
    }

    fn is_checkpoint(&self) -> bool {
        matches!(self, Name::Checkpoint(_) | Name::Part(_))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Protocol {
    pub(crate) min_reader_version: i32,
    pub(crate) min_writer_version: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reader_features: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) writer_features: Option<Vec<String>>,
}

impl Protocol {
    /// Whether the table's readers must support `feature`.
    pub(crate) fn reads(&self, feature: &str) -> bool {
        self.reader_features.iter().flatten().any(|f| f == feature)
    }

    /// Whether the table's writers must support `feature`.
    pub(crate) fn writes(&self, feature: &str) -> bool {
        self.writer_features.iter().flatten().any(|f| f == feature)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    pub(crate) id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    pub(crate) format: Format,
    pub(crate) schema_string: String,
    #[serde(default)]
    pub(crate) partition_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_time: Option<i64>,
    #[serde(default)]
    pub(crate) configuration: BTreeMap<String, String>,
    /// Fields this writer does not know, carried as they are. A Parquet checkpoint is read without them.
    #[serde(flatten)]
    pub(crate) rest: Map<String, Value>,
}

impl Metadata {
    /// The table property `key`.
    pub(crate) fn property(&self, key: &str) -> Option<&str> {
        self.configuration.get(key).map(String::as_str)
    }

    /// The true-or-false table property `key`; None when it is unset or neither.
    pub(crate) fn flag(&self, key: &str) -> Option<bool> {
        let value = self.property(key)?.trim();
        (value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false"))
            .then(|| value.eq_ignore_ascii_case("true"))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Format {
    pub(crate) provider: String,
    #[serde(default)]
    pub(crate) options: BTreeMap<String, String>,
}

/// An application's last transaction: what this writer counts its commits with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Txn {
    pub(crate) app_id: String,
    pub(crate) version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_updated: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DomainMetadata {
    pub(crate) domain: String,
    pub(crate) configuration: String,
    pub(crate) removed: bool,
}

/// A checkpoint's file of file actions, named under `_delta_log/_sidecars/`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sidecar {
    pub(crate) path: String,
    pub(crate) size_in_bytes: i64,
    pub(crate) modification_time: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tags: Option<BTreeMap<String, String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CheckpointMetadata {
    pub(crate) version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tags: Option<BTreeMap<String, String>>,
}

/// An `add` or a `remove`, as the log has it.
#[derive(Clone, Debug)]
pub struct FileAction {
    pub(crate) add: bool,
    /// What makes it the same file as another: its path and its deletion vector's id.
    pub(crate) key: String,
    /// When a remove's file was removed, in milliseconds since the epoch.
    pub(crate) deleted: Option<i64>,
    /// Whether its commit changed the table's rows, and not only which files hold them.
    pub(crate) data_change: bool,
    /// Its file's size in bytes. None for a remove without `extendedFileMetadata`.
    pub(crate) size: Option<i64>,
    pub(crate) json: Box<RawValue>,
}

impl FileAction {
    fn parse(add: bool, json: Box<RawValue>) -> Result<FileAction, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            path: String,
            #[serde(default)]
            deletion_vector: Option<DeletionVector>,
            #[serde(default)]
            deletion_timestamp: Option<i64>,
            #[serde(default)]
            data_change: Option<bool>,
            size: Option<i64>,
            extended_file_metadata: Option<bool>,
        }
        let fields: Fields = serde_json::from_str(json.get()).map_err(|e| format!("a file action in the log: {e}"))?;
        Ok(FileAction {
            add,
            key: file_key(&fields.path, fields.deletion_vector.as_ref()),
            deleted: fields.deletion_timestamp,
            data_change: fields.data_change.unwrap_or(true),
            // The size of a remove without this flag may be a default, and not the file's.
            size: fields
                .size
                .filter(|_| add || fields.extended_file_metadata == Some(true)),
            json,
        })
    }

    /// The file it adds.
    pub(crate) fn live(&self) -> Result<Live, String> {
        serde_json::from_str(self.json.get()).map_err(|e| format!("an add action in the log: {e}"))
    }

    /// The path of the file it adds or removes.
    pub(crate) fn path(&self) -> &str {
        self.key.split('\0').next().unwrap_or_default()
    }
}

/// A live data file as its add action has it, or a change data file as its cdc action has it.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Live {
    pub(crate) path: String,
    #[serde(default)]
    pub(crate) partition_values: BTreeMap<String, Option<String>>,
    pub(crate) size: u64,
    #[serde(default)]
    pub(crate) deletion_vector: Option<DeletionVector>,
    #[serde(default)]
    pub(crate) base_row_id: Option<i64>,
    #[serde(default)]
    pub(crate) default_row_commit_version: Option<i64>,
}

/// A file action's deletion vector, as far as its id.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeletionVector {
    pub(crate) storage_type: String,
    pub(crate) path_or_inline_dv: String,
    #[serde(default)]
    pub(crate) offset: Option<i32>,
    /// The vector's bytes, before any Z85 encoding.
    #[serde(default)]
    pub(crate) size_in_bytes: i32,
}

/// What a file action names: two actions of one key are of one file, and the later wins.
pub(crate) fn file_key(path: &str, dv: Option<&DeletionVector>) -> String {
    match dv {
        None => path.to_string(),
        Some(dv) => match dv.offset {
            Some(offset) => format!("{path}\0{}{}@{offset}", dv.storage_type, dv.path_or_inline_dv),
            None => format!("{path}\0{}{}", dv.storage_type, dv.path_or_inline_dv),
        },
    }
}

/// One line of the log.
#[derive(Clone, Debug)]
pub enum Action {
    Protocol(Protocol),
    Metadata(Box<Metadata>),
    Txn(Txn),
    Domain(DomainMetadata),
    Sidecar(Sidecar),
    CheckpointMetadata(CheckpointMetadata),
    File(FileAction),
    CommitInfo(CommitInfo),
    /// A change data file: the rows its commit changed.
    Changes(Live),
    /// An action this writer does not read.
    Other,
}

/// What this writer reads of a `commitInfo`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitInfo {
    pub(super) in_commit_timestamp: Option<i64>,
    pub(super) operation: Option<String>,
}

impl Action {
    pub(crate) fn parse(line: &str) -> Result<Action, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Line {
            protocol: Option<Protocol>,
            meta_data: Option<Box<Metadata>>,
            txn: Option<Txn>,
            domain_metadata: Option<DomainMetadata>,
            sidecar: Option<Sidecar>,
            checkpoint_metadata: Option<CheckpointMetadata>,
            add: Option<Box<RawValue>>,
            remove: Option<Box<RawValue>>,
            commit_info: Option<CommitInfo>,
            cdc: Option<Live>,
        }
        let line: Line = serde_json::from_str(line).map_err(|e| format!("a line of the log: {e}"))?;
        Ok(if let Some(p) = line.protocol {
            Action::Protocol(p)
        } else if let Some(m) = line.meta_data {
            Action::Metadata(m)
        } else if let Some(t) = line.txn {
            Action::Txn(t)
        } else if let Some(d) = line.domain_metadata {
            Action::Domain(d)
        } else if let Some(s) = line.sidecar {
            Action::Sidecar(s)
        } else if let Some(c) = line.checkpoint_metadata {
            Action::CheckpointMetadata(c)
        } else if let Some(add) = line.add {
            Action::File(FileAction::parse(true, add)?)
        } else if let Some(remove) = line.remove {
            Action::File(FileAction::parse(false, remove)?)
        } else if let Some(c) = line.commit_info {
            Action::CommitInfo(c)
        } else if let Some(cdc) = line.cdc {
            Action::Changes(cdc)
        } else {
            Action::Other
        })
    }
}

/// `value` as one line of the log: `{"<key>": value}`.
pub(crate) fn line(key: &str, value: &impl Serialize) -> String {
    let mut object = Map::new();
    object.insert(
        key.to_string(),
        serde_json::to_value(value).expect("an action serializes"),
    );
    Value::Object(object).to_string()
}

/// The table's last checkpoint.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Checkpoint {
    pub(crate) version: i64,
    /// Its files under `_delta_log/`: the one, or a multi-part checkpoint's parts in order.
    pub(crate) files: Vec<Entry>,
    /// A V2 checkpoint's sidecars, which hold its file actions.
    pub(crate) sidecars: Vec<Sidecar>,
}

/// The first and the last version of each compacted commit that is read instead of the commits it contains.
#[derive(Clone, Debug, Default)]
pub(crate) struct Compacted(pub(crate) Vec<(i64, i64)>);

impl Compacted {
    /// The name of the file to read commit `version` from, and the last version it contains: the widest compacted
    /// commit that starts there, or the commit itself.
    fn file_at(&self, version: i64) -> (String, i64) {
        let compacted = self.0.iter().filter(|(first, _)| *first == version);
        match compacted.map(|(_, last)| *last).max() {
            Some(last) => (compacted_name(version, last), last),
            None => (commit_name(version), version),
        }
    }

    /// Reads commit `version` into `state`, with the commits after it that the same file contains. Returns the last
    /// version read; None when there is no such commit.
    fn read(&mut self, log: &Log, version: i64, state: &mut State) -> Result<Option<i64>, String> {
        let (name, last) = self.file_at(version);
        let read = log.lines(&name, |line| {
            state.apply(Action::parse(line)?);
            Ok(())
        });
        if last > version && !matches!(read, Ok(true)) {
            // Nothing depends on a compacted commit: each commit it contains is in the log too.
            self.0.retain(|(first, _)| *first != version);
            return self.read(log, version, state);
        }
        if !read? {
            return Ok(None);
        }
        if state.sidecars {
            return Err(format!("_delta_log/{name} holds checkpoint actions"));
        }
        if last > version {
            // The protocol keeps no commitInfo in a compacted commit, so one found there may be an earlier commit's.
            state.in_commit_timestamp = None;
        }
        Ok(Some(last))
    }
}

/// The error for the log file `name`, which was there before and is now gone.
fn deleted(name: &str) -> String {
    format!(
        "_delta_log/{name} was deleted while Smeltr still needed it. Smeltr will try again. If this continues to fail, \
         restore the file in storage, because rows may be missing without it."
    )
}

/// Gives `each` every file action since `snapshot`'s checkpoint, in commit order, read from the log.
pub(crate) fn each_since(
    log: &Log,
    snapshot: &Snapshot,
    each: impl FnMut(&FileAction) -> Result<(), String>,
) -> Result<(), String> {
    each_from(log, snapshot, snapshot.first_since(), each)
}

/// Gives `each` every file action of the commits from version `next` through `snapshot`'s, in commit order, read from
/// the log.
pub(crate) fn each_from(
    log: &Log,
    snapshot: &Snapshot,
    mut next: i64,
    mut each: impl FnMut(&FileAction) -> Result<(), String>,
) -> Result<(), String> {
    while next <= snapshot.version {
        let (name, last) = snapshot.compacted.file_at(next);
        let found = log.lines(&name, |line| match Action::parse(line)? {
            Action::File(f) => each(&f),
            _ => Ok(()),
        })?;
        if !found {
            return Err(deleted(&name));
        }
        next = last + 1;
    }
    Ok(())
}

/// Writes a compacted commit for each [`COMPACTED_COMMITS`] commits in a row that `snapshot` reads one by one, so
/// the table is read from fewer files until its next checkpoint.
pub(crate) fn compact_commits(log: &Log, snapshot: &mut Snapshot) -> Result<(), String> {
    let (mut next, mut in_a_row) = (snapshot.first_since(), 0);
    while next <= snapshot.version {
        let (_, last) = snapshot.compacted.file_at(next);
        in_a_row = if last == next { in_a_row + 1 } else { 0 };
        if in_a_row == COMPACTED_COMMITS {
            let first = last + 1 - COMPACTED_COMMITS;
            // Any writer's compacted commit of these commits has the same contents, so one that is already there
            // is left.
            let (compacted, _held) = reconciled(log, first, last)?;
            log.create(&compacted_name(first, last), compacted)?;
            snapshot.compacted.0.push((first, last));
            in_a_row = 0;
        }
        next = last + 1;
    }
    Ok(())
}

/// The lines of commits `first` through `last` that still count after the last of them, as the Delta protocol
/// reconciles actions (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
pub(crate) fn reconciled(log: &Log, first: i64, last: i64) -> Result<(Vec<u8>, MemoryGrant), String> {
    // The latest line for each thing that a later action can replace, by its kind and name.
    let (mut lines, mut held) = (BTreeMap::new(), log.grant());
    for version in first..=last {
        let name = commit_name(version);
        let found = log.lines(&name, |line| {
            let replaces = match Action::parse(line)? {
                Action::Protocol(_) => ("protocol", String::new()),
                Action::Metadata(_) => ("metaData", String::new()),
                Action::Txn(t) => ("txn", t.app_id),
                Action::Domain(d) => ("domainMetadata", d.domain),
                Action::File(f) => ("file", f.key),
                Action::Sidecar(_)
                | Action::CheckpointMetadata(_)
                | Action::CommitInfo(_)
                | Action::Changes(_)
                | Action::Other => return Ok(()),
            };
            // Twice the line: the map holds it, and then the bytes returned.
            held.take_more(replaces.1.len() + 2 * line.len())?;
            lines.insert(replaces, format!("{line}\n"));
            Ok(())
        })?;
        if !found {
            return Err(deleted(&name));
        }
    }
    Ok((lines.into_values().collect::<String>().into_bytes(), held))
}

/// The table at one version, but for its file list.
#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    pub(crate) version: i64,
    pub(crate) protocol: Protocol,
    pub(crate) metadata: Metadata,
    /// By application.
    pub(crate) txns: BTreeMap<String, Txn>,
    /// By domain, removed ones left out.
    pub(crate) domains: BTreeMap<String, DomainMetadata>,
    pub(crate) checkpoint: Option<Checkpoint>,
    pub(crate) compacted: Compacted,
    /// The application this writer's commits carry.
    pub(crate) app_id: String,
    /// The `inCommitTimestamp` of the commit at `version`; None when it has none, or when the snapshot was read
    /// from a checkpoint at `version` of a table that keeps none.
    pub(crate) in_commit_timestamp: Option<i64>,
}

impl Snapshot {
    /// The configuration of the domain `name`; None when the table has no such domain. Err when it does not read as
    /// a `T`.
    pub(crate) fn domain<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<Option<T>, String> {
        let Some(domain) = self.domains.get(name) else {
            return Ok(None);
        };
        serde_json::from_str(&domain.configuration)
            .map(Some)
            .map_err(|e| format!("the table's domain {name} does not read: {e}"))
    }

    /// The table as the log has it now, its commits read from the last checkpoint on, for the application `app_id`; None
    /// when it has no commit.
    pub(crate) fn load(log: &Log, app_id: &str) -> Result<Option<Snapshot>, String> {
        Snapshot::load_at(log, app_id, i64::MAX)
    }

    /// The table as [`Snapshot::load`] gives it, but no later than version `through`.
    pub(crate) fn load_at(log: &Log, app_id: &str, through: i64) -> Result<Option<Snapshot>, String> {
        let hint = last_checkpoint(log).filter(|&version| version <= through);
        let mut found = latest(log, hint, through)?;
        if hint.is_some() && found.as_ref().is_none_or(|f| f.checkpoint.is_none()) {
            // `_last_checkpoint` names one cleanup has since deleted: the log is read from its start.
            found = latest(log, None, through)?;
        }
        let Some(found) = found else {
            return Ok(None);
        };
        let (mut state, mut compacted) = (State::default(), Compacted(found.compacted));
        let mut snapshot = match &found.checkpoint {
            None => {
                if found.first != Some(0) {
                    return Err(format!(
                        "the log has no checkpoint and no commit 0: its commits start at {}",
                        found.first.unwrap_or_default()
                    ));
                }
                let last =
                    (compacted.read(log, 0, &mut state)?).ok_or("the log lists commit 0, which reads as missing")?;
                state.into_snapshot(last, None, compacted, app_id)?
            }
            Some((version, files)) => {
                let checkpoint = read_checkpoint(log, *version, files.clone(), &mut state)?;
                if found.first.is_some_and(|first| first != checkpoint.version + 1) {
                    return Err(format!(
                        "the log has no commit {} after its checkpoint at {}",
                        checkpoint.version + 1,
                        checkpoint.version
                    ));
                }
                state.into_snapshot(checkpoint.version, Some(checkpoint), compacted, app_id)?
            }
        };
        while snapshot.version < found.latest {
            if !snapshot.read_next(log)? {
                return Err(format!(
                    "the log lists commit {}, which reads as missing",
                    snapshot.version + 1
                ));
            }
        }
        if snapshot.in_commit_timestamps() && snapshot.in_commit_timestamp.is_none() {
            // A checkpoint and a compacted commit have no commitInfo, so the timestamp is read from the newest commit
            // itself. The next commit's timestamp must be later than it.
            snapshot.in_commit_timestamp = in_commit_timestamp(log, snapshot.version)?;
        }
        Ok(Some(snapshot))
    }

    /// Reads the commits after this version until there are none. Errors with `CommitError::Unfit` if the log has
    /// neither this version nor a later one because the table was deleted.
    pub(crate) fn advance(&mut self, log: &Log) -> Result<(), CommitError> {
        while self.read_next(log).map_err(CommitError::Transient)? {}
        let (mut found, mut checkpointed) = (false, false);
        // The offset is exclusive, and it sorts before every name of this version.
        log.list(Some(&format!("{:020}", self.version)), |entry| {
            let name = Name::of(&entry.name);
            found |= name.version().is_some();
            checkpointed |= name.is_checkpoint() && name.version() > Some(self.version);
            // `_last_checkpoint` and `_sidecars/` sort after every version.
            !entry.name.starts_with('_')
        })
        .map_err(CommitError::Transient)?;
        // Cleanup keeps this version or a later one, so a log with neither is not the one this version was read from.
        if !found {
            return Err(CommitError::Unfit("the table is gone".to_string()));
        }
        // Cleanup deletes the next commit once a later checkpoint has it. No reader would read a commit written again
        // at that version.
        if checkpointed {
            let now = Snapshot::load(log, &self.app_id).map_err(CommitError::Transient)?;
            *self = now.ok_or_else(|| CommitError::Unfit("the table is gone".to_string()))?;
        }
        Ok(())
    }

    /// Reads the commit after this version; false when there is none yet.
    fn read_next(&mut self, log: &Log) -> Result<bool, String> {
        let mut state = self.take_state();
        let read = self.compacted.read(log, self.version + 1, &mut state);
        if let Ok(Some(last)) = read {
            self.set_state(last, state);
        } else {
            (self.txns, self.domains) = (state.txns, state.domains);
        }
        Ok(read?.is_some())
    }

    /// Takes this writer's own commit of `actions` as the table's next version.
    pub(crate) fn committed(&mut self, actions: Vec<Action>) {
        let mut state = self.take_state();
        actions.into_iter().for_each(|action| state.apply(action));
        self.set_state(self.version + 1, state);
    }

    /// The state to apply the next version's actions to. It takes this table's transactions and domains, and the table
    /// does not have them again until [`Snapshot::set_state`].
    pub(super) fn take_state(&mut self) -> State {
        State {
            txns: std::mem::take(&mut self.txns),
            domains: std::mem::take(&mut self.domains),
            ..State::default()
        }
    }

    /// Makes this the table at `version`, whose actions were applied to `state`.
    pub(super) fn set_state(&mut self, version: i64, state: State) {
        self.version = version;
        (self.txns, self.domains) = (state.txns, state.domains);
        if let Some(protocol) = state.protocol {
            self.protocol = protocol;
        }
        if let Some(metadata) = state.metadata {
            self.metadata = metadata;
        }
        self.in_commit_timestamp = state.in_commit_timestamp;
    }

    /// The first version after its checkpoint.
    fn first_since(&self) -> i64 {
        self.checkpoint.as_ref().map_or(0, |c| c.version + 1)
    }

    /// Whether each commit carries an `inCommitTimestamp`.
    pub(crate) fn in_commit_timestamps(&self) -> bool {
        self.metadata.flag("delta.enableInCommitTimestamps") == Some(true)
    }

    /// The `commitInfo` of the commit after this version, attempted at `now`. Where the table keeps in-commit
    /// timestamps it carries one, later than this commit's; it is the commit's first action.
    pub(crate) fn commit_info(&self, now: i64, operation: &str) -> Value {
        let mut info = json!({"timestamp": now, "operation": operation, "engineInfo": "smeltr"});
        if self.in_commit_timestamps() {
            let after = self.in_commit_timestamp.map_or(i64::MIN, |t| t.saturating_add(1));
            info["inCommitTimestamp"] = json!(now.max(after));
        }
        info
    }

    /// This writer's last transaction the table holds.
    pub(crate) fn our_version(&self) -> Option<i64> {
        self.txns.get(&self.app_id).map(|t| t.version)
    }
}

/// Calls `each` with every sidecar a checkpoint in the log names.
pub(crate) fn each_sidecar(log: &Log, mut each: impl FnMut(Sidecar) -> Result<(), String>) -> Result<(), String> {
    let mut checkpoints = Vec::new();
    log.list(None, |entry| {
        // `_last_checkpoint` and `_sidecars/` sort after every version.
        let more = !entry.name.starts_with('_');
        if Name::of(&entry.name).is_checkpoint() {
            checkpoints.push(entry);
        }
        more
    })?;
    for entry in checkpoints {
        let checkpoint = read_checkpoint(log, 0, vec![entry], &mut State::default())?;
        checkpoint.sidecars.into_iter().try_for_each(&mut each)?;
    }
    Ok(())
}

/// What the actions of a checkpoint or a commit add up to.
#[derive(Default)]
pub(super) struct State {
    protocol: Option<Protocol>,
    metadata: Option<Metadata>,
    txns: BTreeMap<String, Txn>,
    domains: BTreeMap<String, DomainMetadata>,
    sidecar_list: Vec<Sidecar>,
    /// A sidecar or checkpointMetadata action was read.
    sidecars: bool,
    in_commit_timestamp: Option<i64>,
}

impl State {
    fn into_snapshot(
        self,
        version: i64,
        checkpoint: Option<Checkpoint>,
        compacted: Compacted,
        app_id: &str,
    ) -> Result<Snapshot, String> {
        let (Some(protocol), Some(metadata)) = (self.protocol, self.metadata) else {
            return Err(format!("the table at version {version} has no protocol or no metaData"));
        };
        Ok(Snapshot {
            version,
            protocol,
            metadata,
            txns: self.txns,
            domains: self.domains,
            checkpoint,
            compacted,
            app_id: app_id.to_string(),
            in_commit_timestamp: self.in_commit_timestamp,
        })
    }

    pub(super) fn apply(&mut self, action: Action) {
        match action {
            Action::Protocol(p) => self.protocol = Some(p),
            Action::Metadata(m) => self.metadata = Some(*m),
            Action::Txn(t) => {
                self.txns.insert(t.app_id.clone(), t);
            }
            Action::Domain(d) if d.removed => {
                self.domains.remove(&d.domain);
            }
            Action::Domain(d) => {
                self.domains.insert(d.domain.clone(), d);
            }
            Action::Sidecar(s) => {
                self.sidecars = true;
                self.sidecar_list.push(s);
            }
            Action::CheckpointMetadata(_) => self.sidecars = true,
            Action::CommitInfo(c) => self.in_commit_timestamp = c.in_commit_timestamp,
            Action::File(_) | Action::Changes(_) | Action::Other => {}
        }
    }
}

/// The `inCommitTimestamp` of commit `version`; None when it has none.
pub(crate) fn in_commit_timestamp(log: &Log, version: i64) -> Result<Option<i64>, String> {
    let mut timestamp = None;
    log.lines(&commit_name(version), |line| {
        if let Action::CommitInfo(c) = Action::parse(line)? {
            timestamp = c.in_commit_timestamp;
        }
        Ok(())
    })?;
    Ok(timestamp)
}

/// Whether the log holds a version after `version`.
pub(crate) fn passed(log: &Log, version: i64) -> Result<bool, String> {
    let mut passed = false;
    // `n` sorts before every name of version n.
    log.list(Some(&format!("{:020}", version + 1)), |entry| {
        passed = Name::of(&entry.name).version().is_some();
        // `_last_checkpoint` and `_sidecars/` sort after every version.
        !passed && !entry.name.starts_with('_')
    })?;
    Ok(passed)
}

/// The commits of version `from` or later the log still holds, in order, each with its version.
pub(crate) fn commits(log: &Log, from: i64) -> Result<Vec<(i64, Entry)>, String> {
    let mut commits = Vec::new();
    // `n` sorts before every name of version n.
    log.list(Some(&format!("{from:020}")), |entry| {
        let more = !entry.name.starts_with('_');
        if let Name::Commit(version) = Name::of(&entry.name) {
            commits.push((version, entry));
        }
        more
    })?;
    Ok(commits)
}

/// The version `_last_checkpoint` names, if it can be read. It is a hint: the listing is the truth.
pub(crate) fn last_checkpoint(log: &Log) -> Option<i64> {
    #[derive(Deserialize)]
    struct Last {
        version: i64,
    }
    let (bytes, _held) = match log.get("_last_checkpoint") {
        Ok(got) => got?,
        Err(e) => {
            tracing::debug!(name: "checkpoint_hint_unreadable", target: "destinations", destination = log.subject(), error = %e, "the log's checkpoint hint could not be read, so the log is listed from its start");
            return None;
        }
    };
    serde_json::from_slice::<Last>(&bytes).ok().map(|l| l.version)
}

/// What a listing of the log found.
struct Found {
    /// The newest checkpoint: its version and files.
    checkpoint: Option<(i64, Vec<Entry>)>,
    /// The first commit after it, or at all when there is none.
    first: Option<i64>,
    latest: i64,
    /// The first and the last version of each compacted commit of commits after the checkpoint.
    compacted: Vec<(i64, i64)>,
}

/// The newest checkpoint and the commits after it, listing from version `from` through `through`. None when nothing is
/// listed. Err when the commits after the checkpoint have a gap.
fn latest(log: &Log, from: Option<i64>, through: i64) -> Result<Option<Found>, String> {
    let mut checkpoints = Vec::new();
    let (mut commits, mut compacted): (Vec<i64>, Vec<(i64, i64)>) = Default::default();
    // The offset is exclusive, and `n` sorts before every name of version n.
    let after = from.map(|v| format!("{v:020}"));
    log.list(after.as_deref(), |entry| {
        match Name::of(&entry.name) {
            name if name.version().is_some_and(|v| v > through) => return false,
            Name::Commit(v) => commits.push(v),
            Name::Compacted(first, last) => compacted.push((first, last)),
            name @ (Name::Checkpoint(_) | Name::Part(_)) => checkpoints.push((name, entry)),
            // `_last_checkpoint` and `_sidecars/` sort after every version.
            Name::Other if entry.name.starts_with('_') => return false,
            Name::Other => {}
        }
        true
    })?;
    let checkpoint = newest(checkpoints);
    let at = checkpoint.as_ref().map(|(v, _)| *v);
    commits.retain(|&v| at.is_none_or(|c| v > c));
    let Some(latest) = commits.last().copied().or(at) else {
        return Ok(None);
    };
    compacted.retain(|&(first, last)| at.is_none_or(|c| first > c) && last <= latest);
    for pair in commits.windows(2) {
        if pair[1] != pair[0] + 1 {
            return Err(format!("the log has no commit {}, and has {}", pair[0] + 1, pair[1]));
        }
    }
    Ok(Some(Found {
        checkpoint,
        first: commits.first().copied(),
        latest,
        compacted,
    }))
}

/// The newest of the checkpoints `found` a reader can take: one in a file, or one in parts with every part listed.
/// Of two at one version, the one in a file.
fn newest(found: Vec<(Name, Entry)>) -> Option<(i64, Vec<Entry>)> {
    // Each version's parts, by the count of parts their names give.
    let mut parts: BTreeMap<(i64, u32), Vec<(u32, Entry)>> = BTreeMap::new();
    let mut best: Option<(i64, Vec<Entry>)> = None;
    for (name, entry) in found {
        match name {
            Name::Checkpoint(v) if best.as_ref().is_none_or(|(b, _)| *b < v) => {
                best = Some((v, vec![entry]));
            }
            Name::Part(v) => {
                if let Some((part, of)) = part_of(&entry.name) {
                    parts.entry((v, of)).or_default().push((part, entry));
                }
            }
            _ => {}
        }
    }
    for ((v, of), mut listed) in parts {
        if listed.len() == of as usize && best.as_ref().is_none_or(|(b, _)| *b < v) {
            listed.sort_by_key(|(part, _)| *part);
            best = Some((v, listed.into_iter().map(|(_, e)| e).collect()));
        }
    }
    best
}

/// Which part of how many the multi-part checkpoint file `name` is: `n.checkpoint.<part>.<of>.parquet`.
fn part_of(name: &str) -> Option<(u32, u32)> {
    let mut fields = name.split('.').skip(2);
    let part = fields.next()?.parse().ok()?;
    let of = fields.next()?.parse().ok()?;
    Some((part, of))
}

/// Reads the checkpoint at `version` in `files` into `state`, and gives it.
fn read_checkpoint(log: &Log, version: i64, files: Vec<Entry>, state: &mut State) -> Result<Checkpoint, String> {
    for file in &files {
        if file.name.ends_with(".json") {
            log.lines(&file.name, |line| {
                state.apply(Action::parse(line)?);
                Ok(())
            })?;
        } else {
            for action in checkpoint::top_level(log, &file.name, file.size)? {
                state.apply(action);
            }
        }
    }
    Ok(Checkpoint {
        version,
        files,
        sidecars: std::mem::take(&mut state.sidecar_list),
    })
}

/// A random UUID, version 4, as text.
pub(crate) fn uuid() -> String {
    let mut b = crate::crypto::random_bytes(16);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    uuid_text(&b)
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use serde_json::json;

    use super::*;

    const APP: &str = "smeltr-app";

    fn new_log() -> Log {
        log_on(crate::memory_bank::ample())
    }

    fn log_on(memory: Arc<crate::memory_bank::MemoryAccount>) -> Log {
        let runtime = crate::io::objects::runtime().unwrap();
        Log::new(
            Objects {
                store: Arc::new(InMemory::new()),
                runtime,
                stall_after: Duration::from_secs(5),
                memory,
            },
            "t",
        )
    }

    #[test]
    fn a_line_longer_than_a_json_object_is_refused() {
        let log = new_log();
        let long = vec![b'x'; MAX_JSON_BYTES as usize + 1];
        for (name, body) in [
            ("open.json", long.clone()),
            ("ended.json", [long, b"\n".to_vec()].concat()),
        ] {
            log.put(name, body).unwrap();

            let refused = log.lines(name, |_| panic!("a line too long was parsed")).unwrap_err();

            assert!(refused.contains("a line longer than"), "{name}: {refused}");
        }
    }

    fn write(log: &Log, name: &str, lines: &[String]) {
        log.put(name, lines.join("\n").into_bytes()).unwrap();
    }

    fn commit(log: &Log, version: i64, lines: &[String]) {
        write(log, &commit_name(version), lines);
    }

    fn protocol(reader: i32) -> String {
        json!({"protocol": {"minReaderVersion": reader, "minWriterVersion": 7,
            "readerFeatures": ["v2Checkpoint"], "writerFeatures": ["v2Checkpoint"]}})
        .to_string()
    }

    fn metadata(id: &str) -> String {
        json!({"metaData": {"id": id, "format": {"provider": "parquet", "options": {}},
            "schemaString": "{\"type\":\"struct\",\"fields\":[]}", "partitionColumns": [], "configuration": {}}})
        .to_string()
    }

    fn txn(app: &str, version: i64) -> String {
        json!({"txn": {"appId": app, "version": version}}).to_string()
    }

    fn add(path: &str) -> String {
        json!({"add": {"path": path, "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true}})
            .to_string()
    }

    fn remove(path: &str) -> String {
        json!({"remove": {"path": path, "deletionTimestamp": 9, "dataChange": true}}).to_string()
    }

    fn domain(name: &str, removed: bool) -> String {
        json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": removed}}).to_string()
    }

    fn table(log: &Log) {
        commit(log, 0, &[protocol(3), metadata("first")]);
    }

    fn load(log: &Log) -> Snapshot {
        Snapshot::load(log, APP).unwrap().unwrap()
    }

    /// The key of each file action since `snapshot`'s checkpoint, in commit order.
    fn keys_since(log: &Log, snapshot: &Snapshot) -> Vec<String> {
        let mut keys = Vec::new();
        each_since(log, snapshot, |action| {
            keys.push(action.key.clone());
            Ok(())
        })
        .unwrap();
        keys
    }

    fn v2_checkpoint(log: &Log, version: i64) -> String {
        let name = format!("{version:020}.checkpoint.{}.json", uuid());
        write(
            log,
            &name,
            &[
                json!({"checkpointMetadata": {"version": version}}).to_string(),
                protocol(3),
                metadata("checkpointed"),
                txn(APP, 7),
                json!({"sidecar": {"path": "a.parquet", "sizeInBytes": 10, "modificationTime": 1}}).to_string(),
                add("in-checkpoint"),
            ],
        );
        name
    }

    #[test]
    fn names_of_the_log_are_told_apart() {
        let v = "00000000000000000012";
        assert_eq!(Name::of(&format!("{v}.json")), Name::Commit(12));
        assert_eq!(Name::of(&format!("{v}.checkpoint.parquet")), Name::Checkpoint(12));
        let uuid = "3a0d65cd-4056-49b8-937b-95f9e3ee90e5";
        assert_eq!(Name::of(&format!("{v}.checkpoint.{uuid}.json")), Name::Checkpoint(12));
        assert_eq!(
            Name::of(&format!("{v}.checkpoint.{uuid}.parquet")),
            Name::Checkpoint(12)
        );
        assert_eq!(
            Name::of(&format!("{v}.checkpoint.0000000001.0000000003.parquet")),
            Name::Part(12)
        );
        assert_eq!(Name::of(&format!("{v}.crc")), Name::Other);
        assert_eq!(
            Name::of(&format!("{v}.00000000000000000015.compacted.json")),
            Name::Compacted(12, 15)
        );
        assert_eq!(Name::of("_last_checkpoint"), Name::Other);
        assert_eq!(Name::of("12.json"), Name::Other);
        assert_eq!(Name::of("000000000000000000012.json"), Name::Other);
        assert_eq!(Name::of(&format!("_sidecars/{v}.json")), Name::Other);
        assert_eq!(Name::Commit(12).version(), Some(12));
        assert_eq!(Name::Other.version(), None);
    }

    #[test]
    fn a_version_with_a_sign_is_no_name_of_the_log() {
        assert_eq!(Name::of("+0000000000000000001.json"), Name::Other);
        assert_eq!(Name::of("-0000000000000000001.json"), Name::Other);
    }

    #[test]
    fn each_action_parses_to_its_kind() {
        assert!(matches!(Action::parse(&protocol(3)).unwrap(), Action::Protocol(p) if p.min_reader_version == 3));
        assert!(matches!(Action::parse(&metadata("m")).unwrap(), Action::Metadata(m) if m.id == "m"));
        assert!(matches!(Action::parse(&txn("a", 4)).unwrap(), Action::Txn(t) if t.app_id == "a" && t.version == 4));
        assert!(matches!(Action::parse(&domain("d", true)).unwrap(), Action::Domain(d) if d.removed));
        let sidecar = json!({"sidecar": {"path": "s.parquet", "sizeInBytes": 3, "modificationTime": 4}});
        assert!(matches!(Action::parse(&sidecar.to_string()).unwrap(), Action::Sidecar(s) if s.size_in_bytes == 3));
        let cm = json!({"checkpointMetadata": {"version": 5}});
        assert!(matches!(Action::parse(&cm.to_string()).unwrap(), Action::CheckpointMetadata(c) if c.version == 5));
        let Action::File(a) = Action::parse(&add("p")).unwrap() else {
            panic!()
        };
        assert!(a.add && a.key == "p" && a.deleted.is_none());
        let Action::File(r) = Action::parse(&remove("p")).unwrap() else {
            panic!()
        };
        assert!(!r.add && r.key == "p" && r.deleted == Some(9));
    }

    #[test]
    fn an_in_commit_timestamp_is_the_later_of_now_and_one_after_the_last() {
        let mut snapshot = Snapshot {
            version: 0,
            protocol: serde_json::from_value(json!({"minReaderVersion": 1, "minWriterVersion": 7})).unwrap(),
            metadata: serde_json::from_str::<Value>(&metadata("m"))
                .map(|v| serde_json::from_value(v["metaData"].clone()).unwrap())
                .unwrap(),
            txns: BTreeMap::new(),
            domains: BTreeMap::new(),
            checkpoint: None,
            compacted: Compacted::default(),
            app_id: APP.to_string(),
            in_commit_timestamp: Some(100),
        };
        assert_eq!(snapshot.commit_info(50, "WRITE").get("inCommitTimestamp"), None);
        (snapshot.metadata.configuration).insert("delta.enableInCommitTimestamps".into(), "true".into());
        assert_eq!(snapshot.commit_info(50, "WRITE")["inCommitTimestamp"], 101);
        assert_eq!(snapshot.commit_info(500, "WRITE")["inCommitTimestamp"], 500);
        snapshot.in_commit_timestamp = None;
        assert_eq!(snapshot.commit_info(50, "WRITE")["inCommitTimestamp"], 50);
    }

    #[test]
    fn unknown_actions_are_other() {
        let info = json!({"commitInfo": {"timestamp": 1, "operation": "WRITE"}});
        assert!(
            matches!(Action::parse(&info.to_string()).unwrap(), Action::CommitInfo(c) if c.in_commit_timestamp.is_none())
        );
        let info = json!({"commitInfo": {"timestamp": 1, "inCommitTimestamp": 7}});
        assert!(
            matches!(Action::parse(&info.to_string()).unwrap(), Action::CommitInfo(c) if c.in_commit_timestamp == Some(7))
        );
        let cdc = json!({"cdc": {"path": "c", "size": 1, "dataChange": false}});
        assert!(matches!(Action::parse(&cdc.to_string()).unwrap(), Action::Changes(_)));
        assert!(Action::parse("not json").is_err());
    }

    #[test]
    fn unknown_metadata_fields_are_carried_and_written_back() {
        let mut value: Value = serde_json::from_str(&metadata("m")).unwrap();
        value["metaData"]["futureField"] = json!({"x": [1, 2]});
        let Action::Metadata(m) = Action::parse(&value.to_string()).unwrap() else {
            panic!()
        };
        assert_eq!(m.rest.get("futureField"), Some(&json!({"x": [1, 2]})));
        let back: Value = serde_json::from_str(&line("metaData", &m)).unwrap();
        assert_eq!(back["metaData"]["futureField"], json!({"x": [1, 2]}));
        assert_eq!(back["metaData"]["id"], "m");
    }

    #[test]
    fn a_file_key_names_the_deletion_vector_and_its_offset() {
        let dv = |offset| DeletionVector {
            storage_type: "u".to_string(),
            path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
            offset,
            size_in_bytes: 0,
        };
        assert_eq!(file_key("p", None), "p");
        assert_eq!(file_key("p", Some(&dv(None))), "p\0uab^-aqEH.-t@S}K{vb[*k^");
        assert_eq!(file_key("p", Some(&dv(Some(4)))), "p\0uab^-aqEH.-t@S}K{vb[*k^@4");
        let line = json!({"add": {"path": "p", "deletionVector":
            {"storageType": "u", "pathOrInlineDv": "x", "offset": 1, "sizeInBytes": 2, "cardinality": 3}}});
        let Action::File(a) = Action::parse(&line.to_string()).unwrap() else {
            panic!()
        };
        assert_eq!(a.key, "p\0ux@1");
    }

    #[test]
    fn lines_skips_blank_lines_and_takes_a_last_line_without_newline() {
        let log = new_log();
        log.put("x.json", b"a\n\n  \nb\r\n\nc".to_vec()).unwrap();
        let mut seen = Vec::new();
        assert!(
            log.lines("x.json", |l| {
                seen.push(l.trim_end().to_string());
                Ok(())
            })
            .unwrap()
        );
        assert_eq!(seen, ["a", "b", "c"]);
        assert!(!log.lines("missing.json", |_| Ok(())).unwrap());
    }

    #[test]
    fn create_writes_only_where_there_is_nothing() {
        let log = new_log();
        assert!(log.create(&commit_name(0), b"one".to_vec()).unwrap());
        assert!(!log.create(&commit_name(0), b"two".to_vec()).unwrap());
        assert_eq!(&log.get(&commit_name(0)).unwrap().unwrap().0[..], b"one");
    }

    #[test]
    fn a_table_with_no_log_loads_as_none() {
        assert!(Snapshot::load(&new_log(), APP).unwrap().is_none());
    }

    #[test]
    fn commits_without_a_checkpoint_are_read_from_zero_and_later_ones_replace_protocol_and_metadata() {
        let log = new_log();
        table(&log);
        commit(&log, 1, &[add("a")]);
        commit(&log, 2, &[protocol(4), metadata("second")]);
        let s = load(&log);
        assert_eq!(s.version, 2);
        assert_eq!(s.protocol.min_reader_version, 4);
        assert_eq!(s.metadata.id, "second");
        assert!(s.checkpoint.is_none());
        assert_eq!(keys_since(&log, &s), ["a"]);
    }

    #[test]
    fn the_latest_transaction_of_each_application_is_kept() {
        let log = new_log();
        commit(&log, 0, &[protocol(3), metadata("m"), txn("a", 1), txn("b", 1)]);
        commit(&log, 1, &[txn("a", 2)]);
        let s = load(&log);
        assert_eq!(s.txns["a"].version, 2);
        assert_eq!(s.txns["b"].version, 1);
    }

    #[test]
    fn a_commit_deleted_while_it_is_needed_is_named_with_what_to_do() {
        let log = thirteen_commits();
        let snapshot = load(&log);
        log.delete(&commit_name(5)).unwrap();

        let unread = each_since(&log, &snapshot, |_| Ok(())).unwrap_err();
        let not_compacted = reconciled(&log, 1, 10).unwrap_err();

        assert!(
            unread.contains(&commit_name(5)) && unread.contains("restore the file"),
            "{unread}"
        );
        assert_eq!(not_compacted, unread);
    }

    #[test]
    fn compacted_commits_hold_what_the_protocols_example_holds() {
        let log = new_log();
        let info = json!({"commitInfo": {"timestamp": 1}}).to_string();
        write(&log, &commit_name(4), &[info.clone(), add("f2"), remove("f1")]);
        write(
            &log,
            &commit_name(5),
            &[info.clone(), add("f3"), add("f4"), txn("app", 4389), domain("d", false)],
        );
        write(
            &log,
            &commit_name(6),
            &[info, remove("f3"), txn("app", 4390), domain("d", true)],
        );

        let compacted = String::from_utf8(reconciled(&log, 4, 6).unwrap().0).unwrap();

        let mut lines: Vec<&str> = compacted.lines().collect();
        lines.sort_unstable();
        // The removed domain stays, as it takes the domain out of an earlier checkpoint's.
        let mut expected = [
            add("f2"),
            add("f4"),
            remove("f1"),
            remove("f3"),
            txn("app", 4390),
            domain("d", true),
        ];
        expected.sort_unstable();
        assert_eq!(lines, expected);
    }

    /// The log of a table with commits 0 through 12 that keeps in-commit timestamps, each commit's its version. Commit
    /// v > 0 adds `f<v>` and removes `f<v - 1>`.
    fn thirteen_commits() -> Log {
        let log = new_log();
        let info = |v: i64| json!({"commitInfo": {"inCommitTimestamp": v}}).to_string();
        let mut meta: Value = serde_json::from_str(&metadata("m")).unwrap();
        meta["metaData"]["configuration"] = json!({"delta.enableInCommitTimestamps": "true"});
        commit(&log, 0, &[info(0), protocol(1), meta.to_string()]);
        for v in 1..=12 {
            let removed = remove(&format!("f{}", v - 1));
            commit(&log, v, &[info(v), add(&format!("f{v}")), removed, txn(APP, v)]);
        }
        log
    }

    /// The version `snapshot` is at, this writer's transaction in it, the last commit's in-commit timestamp, and the
    /// last action on each file since the checkpoint: whether it is an add.
    fn read(log: &Log, snapshot: &Snapshot) -> (i64, Option<i64>, Option<i64>, BTreeMap<String, bool>) {
        let mut files = BTreeMap::new();
        each_since(log, snapshot, |action| {
            files.insert(action.key.clone(), action.add);
            Ok(())
        })
        .unwrap();
        (
            snapshot.version,
            snapshot.our_version(),
            snapshot.in_commit_timestamp,
            files,
        )
    }

    /// Writes the compacted commit of `first` through `last`, then makes each commit in it but the last unreadable, so
    /// a table that reads was read from the compacted commit.
    fn compact_only(log: &Log, first: i64, last: i64) {
        let lines = reconciled(log, first, last).unwrap().0;
        log.put(&compacted_name(first, last), lines).unwrap();
        for version in first..last {
            log.put(&commit_name(version), b"not json".to_vec()).unwrap();
        }
    }

    #[test]
    fn a_table_reads_the_same_from_compacted_commits() {
        for spans in [
            vec![(0, 9)],
            vec![(1, 4), (5, 12)],
            vec![(0, 12)],
            vec![(2, 3), (8, 11)],
        ] {
            let log = thirteen_commits();
            let singly = read(&log, &load(&log));
            for &(first, last) in &spans {
                compact_only(&log, first, last);
            }

            let mut snapshot = load(&log);
            assert_eq!(read(&log, &snapshot), singly, "{spans:?}");
            let version = snapshot.version;
            snapshot.advance(&log).unwrap();
            assert_eq!(snapshot.version, version);
        }
    }

    #[test]
    fn the_widest_compacted_commit_is_read() {
        let log = thirteen_commits();
        let singly = read(&log, &load(&log));
        compact_only(&log, 3, 11);
        log.put(&compacted_name(3, 5), b"not json".to_vec()).unwrap();

        assert_eq!(read(&log, &load(&log)), singly);
    }

    #[test]
    fn a_table_is_read_from_its_commits_when_a_compacted_commit_does_not_read_or_does_not_fit() {
        let log = thirteen_commits();
        let singly = read(&log, &load(&log));
        let through_8 = Snapshot::load_at(&log, APP, 8).unwrap().unwrap();
        let through_8 = read(&log, &through_8);
        for (first, last) in [(0, 4), (5, 9), (10, 40), (12, 12), (11, 7)] {
            log.put(&compacted_name(first, last), b"not json".to_vec()).unwrap();
        }
        let half = format!("{}\n{}\nnot json", txn(APP, 9), remove("f9"));
        log.put(&compacted_name(5, 9), half.into_bytes()).unwrap();

        assert_eq!(read(&log, &load(&log)), singly);
        assert_eq!(
            read(&log, &Snapshot::load_at(&log, APP, 8).unwrap().unwrap()),
            through_8
        );
    }

    #[test]
    fn a_removed_domain_is_left_out() {
        let log = new_log();
        commit(
            &log,
            0,
            &[protocol(3), metadata("m"), domain("a", false), domain("b", false)],
        );
        commit(&log, 1, &[domain("a", true)]);
        let s = load(&log);
        assert_eq!(s.domains.keys().collect::<Vec<_>>(), ["b"]);
    }

    #[test]
    fn a_gap_in_the_commits_is_an_error() {
        let log = new_log();
        table(&log);
        commit(&log, 1, &[add("a")]);
        commit(&log, 3, &[add("b")]);
        assert!(Snapshot::load(&log, APP).is_err());
    }

    #[test]
    fn commits_that_start_after_zero_without_a_checkpoint_are_an_error() {
        let log = new_log();
        commit(&log, 2, &[protocol(3), metadata("m")]);
        assert!(Snapshot::load(&log, APP).is_err());
    }

    #[test]
    fn a_checkpoint_in_parts_is_taken_only_with_every_part_listed() {
        let log = new_log();
        table(&log);
        commit(&log, 1, &[add("a")]);
        commit(&log, 2, &[add("b")]);
        v2_checkpoint(&log, 2);
        commit(&log, 3, &[add("c")]);
        let part = |i: u32| format!("{:020}.checkpoint.{i:010}.0000000002.parquet", 3);
        log.put(&part(1), Vec::new()).unwrap();
        assert_eq!(load(&log).checkpoint.unwrap().version, 2);

        let mut found = Vec::new();
        log.list(None, |e| {
            found.push((Name::of(&e.name), e));
            true
        })
        .unwrap();
        found.push((
            Name::of(&part(2)),
            Entry {
                name: part(2),
                size: 0,
                modified: 0,
            },
        ));
        let (version, files) = newest(found).unwrap();
        assert_eq!(version, 3);
        assert_eq!(
            files.iter().map(|f| f.name.clone()).collect::<Vec<_>>(),
            [part(1), part(2)]
        );
    }

    fn checkpointed_table(log: &Log) -> String {
        // Commits up to the checkpoint are not read: these would fail to parse.
        for v in 0..=2 {
            commit(log, v, &["not json".to_string()]);
        }
        let name = v2_checkpoint(log, 2);
        commit(log, 3, &[add("x"), txn("other", 1)]);
        commit(log, 4, &[metadata("after")]);
        name
    }

    fn assert_checkpointed(log: &Log, name: &str) {
        let s = load(log);
        assert_eq!(s.version, 4);
        let c = s.checkpoint.as_ref().unwrap();
        assert_eq!((c.version, c.files[0].name.as_str()), (2, name));
        assert_eq!(c.sidecars.len(), 1);
        assert_eq!(c.sidecars[0].path, "a.parquet");
        assert_eq!(s.metadata.id, "after");
        assert_eq!(s.protocol.min_reader_version, 3);
        assert_eq!(s.our_version(), Some(7));
        assert_eq!(s.txns["other"].version, 1);
        // The checkpoint's own add is not among the commits since it.
        assert_eq!(keys_since(log, &s), ["x"]);
    }

    #[test]
    fn a_v2_checkpoint_and_the_commits_after_it_are_read_without_last_checkpoint() {
        let log = new_log();
        let name = checkpointed_table(&log);
        assert_checkpointed(&log, &name);
    }

    #[test]
    fn a_v2_checkpoint_and_the_commits_after_it_are_read_from_last_checkpoint() {
        let log = new_log();
        let name = checkpointed_table(&log);
        log.put(
            "_last_checkpoint",
            json!({"version": 2, "size": 6}).to_string().into_bytes(),
        )
        .unwrap();
        assert_checkpointed(&log, &name);
    }

    #[test]
    fn a_last_checkpoint_naming_a_deleted_checkpoint_falls_back_to_the_listing() {
        let log = new_log();
        let name = checkpointed_table(&log);
        log.put(
            "_last_checkpoint",
            json!({"version": 3, "size": 6}).to_string().into_bytes(),
        )
        .unwrap();
        assert_checkpointed(&log, &name);
    }

    #[test]
    fn a_checkpoint_with_no_commit_after_it_is_the_table() {
        let log = new_log();
        v2_checkpoint(&log, 5);
        let s = load(&log);
        assert_eq!(s.version, 5);
        assert_eq!(keys_since(&log, &s), [""; 0]);
    }

    #[test]
    fn a_missing_commit_after_the_checkpoint_is_an_error() {
        let log = new_log();
        v2_checkpoint(&log, 2);
        commit(&log, 4, &[add("x")]);
        assert!(Snapshot::load(&log, APP).is_err());
    }

    #[test]
    fn the_file_actions_since_the_checkpoint_are_read_in_commit_order() {
        let log = new_log();
        commit(&log, 0, &[protocol(3), metadata("m"), add("mine0"), txn(APP, 1)]);
        commit(&log, 1, &[add("a"), remove("b")]);
        commit(&log, 2, &[txn(APP, 2), add("mine2")]);
        commit(&log, 3, &[remove("a"), txn("other", 1)]);
        let s = load(&log);
        assert_eq!(keys_since(&log, &s), ["mine0", "a", "b", "mine2", "a"]);
        assert_eq!(s.our_version(), Some(2));
    }

    #[test]
    fn advance_reads_new_commits_until_the_first_missing() {
        let log = new_log();
        table(&log);
        let mut s = load(&log);
        s.advance(&log).unwrap();
        assert_eq!(s.version, 0);
        commit(&log, 1, &[add("a")]);
        commit(&log, 2, &[metadata("later"), domain("d", false)]);
        commit(&log, 4, &[add("b")]);
        s.advance(&log).unwrap();
        assert_eq!(s.version, 2);
        assert_eq!(s.metadata.id, "later");
        assert!(s.domains.contains_key("d"));
        assert_eq!(keys_since(&log, &s), ["a"]);
    }

    #[test]
    fn a_commit_holding_checkpoint_actions_is_an_error() {
        let log = new_log();
        table(&log);
        let mut s = load(&log);
        commit(&log, 1, &[json!({"checkpointMetadata": {"version": 1}}).to_string()]);
        assert!(s.advance(&log).is_err());
    }

    #[test]
    fn committed_advances_the_version_and_records_the_transaction() {
        let log = new_log();
        table(&log);
        let mut s = load(&log);
        let actions = [txn(APP, 3), add("mine"), metadata("new"), domain("d", false)]
            .iter()
            .map(|l| Action::parse(l).unwrap())
            .collect();
        s.committed(actions);
        assert_eq!(s.version, 1);
        assert_eq!(s.our_version(), Some(3));
        assert_eq!(s.metadata.id, "new");
        assert!(s.domains.contains_key("d"));
    }
}
