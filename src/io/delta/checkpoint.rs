//! Checkpoints: the table's state at one version, in a Parquet file, with the file actions of a V2 checkpoint in
//! sidecars.
//!
//! The worker whose commit takes a multiple of `delta.checkpointInterval` then checkpoints the newest version, from the
//! newest checkpoint in the log before it:
//!
//! ```mermaid
//! flowchart LR
//!   P[protocol, metaData,<br/>txns, domains] --> W
//!   L[the last checkpoint's file actions,<br/>a row group at a time] -->|less those acted on since,<br/>and expired removes| W
//!   S[file actions of the commits since] -->|less those acted on later| W
//!   L -->|V2: a full sidecar<br/>with no change is kept| K
//!   W[n.checkpoint.parquet,<br/>uploaded a part at a time] --> T[_last_checkpoint] --> X[expired log entries deleted]
//!   W -->|V2: names| K[sidecars]
//! ```
//!
//! A checkpoint reads every file action of the table, and holds a row group of them at a time. A classic checkpoint
//! writes them all again, and a V2 checkpoint only those in the sidecars it does not keep, and those of later commits.
//! The last checkpoint may be of any kind a reader takes: classic, in parts, or V2 with sidecars.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::core::time::now_millis;
use crate::format::bytes_text::BytesForm;
use crate::io::compact::{self, By, Input};
use crate::io::files::{OpenFile, ParquetEncoder};
use crate::io::objects::Location;
use crate::io::parquet::{FileWriter, RowGroups};
use crate::io::settings::Compression;
use crate::io::table;
use crate::memory_bank::MemoryGrant;
use crate::ops::webops::percent_decode;
use arrow_array::builder::BooleanBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, StructArray, new_null_array};
use arrow_json::ReaderBuilder;
use arrow_json::writer::{EncoderOptions, make_encoder};
use arrow_schema::{ArrowError, DataType as Arrow, Field, FieldRef, Fields, Schema as ArrowSchema};
use md5::{Digest, Md5};
use object_store::path::Path;
use parquet::arrow::{ArrowSchemaConverter, parquet_to_arrow_schema};
use parquet::file::properties::{DEFAULT_PAGE_SIZE, WriterPropertiesBuilder};
use roaring::RoaringTreemap;
use serde_json::{Value, json};
use tokio_util::bytes::Bytes;

use super::log::{
    Action, Checkpoint, DeletionVector, Entry, FileAction, Live, Log, Metadata, Name, Sidecar, Snapshot, each_sidecar,
    each_since, file_key, last_checkpoint, uuid,
};
use super::schema;
use super::table::{Fit, options, partition_values};

/// Where a V2 checkpoint's sidecars are, under `_delta_log/`.
const SIDECARS: &str = "_sidecars";

/// The columns of a V1 checkpoint, one action to a row.
const COLUMNS: [&str; 6] = ["txn", "add", "remove", "metaData", "protocol", "domainMetadata"];

/// The columns of a sidecar.
const FILES: [&str; 2] = ["add", "remove"];

/// The columns of a V2 checkpoint whose file actions are in sidecars.
const TOP_LEVEL: [&str; 6] = [
    "protocol",
    "metaData",
    "txn",
    "domainMetadata",
    "sidecar",
    "checkpointMetadata",
];

/// A row group of a checkpoint is written, and uploaded, once it is this large. A sidecar ends when its row
/// group does.
const ROW_GROUP_BYTES: usize = 8 * 1024 * 1024;

/// The level a checkpoint is compressed at, whatever the destination's: a zstd codec holds megabytes at a high one, and
/// a checkpoint has a codec for each of its columns.
const CHECKPOINT_LEVEL: i32 = 1;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// How many commits apart the table's checkpoints are: 100 when the table does not say.
pub(crate) fn interval(metadata: &Metadata) -> i64 {
    (metadata.property("delta.checkpointInterval"))
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(100)
}

/// Whether a worker that landed the versions `landed` has to checkpoint `snapshot`: one of them is a multiple of the
/// table's interval, and is past its newest checkpoint. Only one worker can land each version, so only one writes the
/// checkpoint that it makes due.
pub(crate) fn due(snapshot: &Snapshot, landed: &[i64]) -> bool {
    let interval = interval(&snapshot.metadata);
    let since = snapshot.checkpoint.as_ref().map_or(0, |c| c.version);
    landed.iter().any(|version| version % interval == 0 && *version > since)
}

/// Writes the checkpoint of `snapshot`'s version, and returns it. It is a V2 checkpoint with sidecars where the table
/// has the feature `v2Checkpoint` and sets `delta.checkpointPolicy` to `v2`. Its codec is `compression`'s when the
/// table names none.
pub(crate) fn write(log: &Log, snapshot: &Snapshot, compression: Compression) -> Result<Checkpoint, String> {
    write_split(log, snapshot, compression, ROW_GROUP_BYTES)
}

/// `write`, with a row group, and so a sidecar, of `group_bytes`.
pub(super) fn write_split(
    log: &Log,
    snapshot: &Snapshot,
    compression: Compression,
    group_bytes: usize,
) -> Result<Checkpoint, String> {
    let options = || options(&snapshot.metadata, compression, Some(CHECKPOINT_LEVEL));
    let now = now_millis();
    let metadata = &snapshot.metadata;
    // A retention not read keeps every remove.
    let expired_before = match retention_ms(metadata, "delta.deletedFileRetentionDuration") {
        Ok(retention) => now.saturating_sub(retention.unwrap_or(7 * DAY_MS)),
        Err(_) => i64::MIN,
    };
    let (mut touched, mut held, mut at) = (HashMap::new(), log.grant(), 0);
    each_since(log, snapshot, |f| {
        if touched.insert(f.key.clone(), at).is_none() {
            held.take_more(f.key.len() + size_of::<(String, usize)>())?;
        }
        at += 1;
        Ok(())
    })?;
    let keep = Keep {
        touched,
        expired_before,
    };
    let v2 = snapshot.protocol.reads("v2Checkpoint") && metadata.property("delta.checkpointPolicy") == Some("v2");
    let columns = if v2 { &TOP_LEVEL } else { &COLUMNS };
    let name = format!("{:020}.checkpoint.parquet", snapshot.version);
    let mut out = Out::new(log, &name, table_schema(snapshot, columns)?, options(), group_bytes)?;
    let schema = table_schema(snapshot, &FILES)?;
    let mut sidecars = v2.then(|| Sidecars {
        log,
        schema,
        options: options(),
        group_bytes,
        open: None,
        done: Vec::new(),
        rows: 0,
    });

    let mut rows = Rows::default();
    if v2 {
        rows.push("checkpointMetadata", json!({"version": snapshot.version}));
    }
    rows.push("protocol", to_value(&snapshot.protocol));
    rows.push("metaData", to_value(metadata));
    // A retention not read keeps every transaction.
    let txn_kept_after = retention_ms(metadata, "delta.setTransactionRetentionDuration")
        .unwrap_or(None)
        .map(|r| now.saturating_sub(r));
    for txn in snapshot.txns.values() {
        // A transaction with no time of its own is kept, as one may still be waiting to see it.
        if txn_kept_after.is_none_or(|after| txn.last_updated.is_none_or(|t| t >= after)) {
            rows.push("txn", to_value(txn));
        }
    }
    for domain in snapshot.domains.values() {
        rows.push("domainMetadata", to_value(domain));
    }
    out.write(&rows.take(columns)?)?;

    let mut holders = Vec::new();
    for (name, size, sidecar) in file_holders(snapshot) {
        let kept = match (&mut sidecars, sidecar) {
            (Some(sidecars), Some(sidecar)) => sidecars.keep(sidecar, &name, &keep)?,
            _ => false,
        };
        if !kept {
            holders.push((name, size));
        }
    }
    let mut write = |batch: &RecordBatch| match &mut sidecars {
        Some(sidecars) => sidecars.write(batch),
        None => out.write(batch).map(drop),
    };
    for (name, size) in holders {
        read_files(log, snapshot, &name, size, |batch| write(&filtered(batch, &keep)?))?;
    }
    write_since(log, snapshot, &keep, write)?;
    let (sidecars, in_sidecars) = sidecars.map(Sidecars::finish).transpose()?.unwrap_or_default();
    for sidecar in &sidecars {
        rows.push("sidecar", to_value(sidecar));
    }
    out.write(&rows.take(columns)?)?;
    let file = out.file.finish()?;
    let (size, actions) = (file.size_bytes, file.record_count as i64);

    // Another writer's later checkpoint keeps its place in `_last_checkpoint`.
    if last_checkpoint(log).is_none_or(|v| v <= snapshot.version) {
        let bytes = size as i64 + sidecars.iter().map(|s| s.size_in_bytes).sum::<i64>();
        let (version, actions) = (snapshot.version, actions + in_sidecars);
        // The fields as the protocol's JSON canonicalization writes them.
        let canonical = format!(r#""size"={actions},"sizeInBytes"={bytes},"version"={version}"#);
        let checksum = BytesForm::Hex.text(&Md5::digest(canonical));
        let last = json!({"version": version, "size": actions, "sizeInBytes": bytes, "checksum": checksum});
        log.put("_last_checkpoint", last.to_string().into_bytes())?;
    }
    let checkpoint = Checkpoint {
        version: snapshot.version,
        files: vec![Entry {
            name,
            size,
            modified: now,
        }],
        sidecars,
    };
    Ok(checkpoint)
}

/// Calls `each` with every file the newest checkpoint of `snapshot` adds, and its add action as JSON.
pub(crate) fn for_each_live(
    log: &Log,
    snapshot: &Snapshot,
    mut each: impl FnMut(Live, Value) -> Result<(), String>,
) -> Result<(), String> {
    for_each_file_batch(log, snapshot, |batch| {
        let adds = batch.column_by_name("add").expect("a column of the checkpoint");
        for add in to_json(adds)?.into_iter().filter(|add| !add.is_null()) {
            let live =
                serde_json::from_value(add.clone()).map_err(|e| format!("an add action of a checkpoint: {e}"))?;
            each(live, add)?;
        }
        Ok(())
    })
}

/// Calls `each` with every `RecordBatch` of the file actions, the columns `FILES`, of the newest checkpoint of
/// `snapshot`: from each of its parts, Parquet or JSON, and, for a V2 checkpoint, from its sidecars, which list the
/// actions its parts point to. An `add` that has its statistics only typed has them as JSON too. Returns an
/// error if a part or sidecar cannot be read, or if `each` fails.
pub(crate) fn for_each_file_batch(
    log: &Log,
    snapshot: &Snapshot,
    mut each: impl FnMut(RecordBatch) -> Result<(), String>,
) -> Result<(), String> {
    for (name, size, _) in file_holders(snapshot) {
        read_files(log, snapshot, &name, size, &mut each)?;
    }
    Ok(())
}

/// The names and sizes of the files that have the file actions of the newest checkpoint of `snapshot`: its parts and
/// its sidecars.
fn file_holders(snapshot: &Snapshot) -> impl Iterator<Item = (String, u64, Option<&Sidecar>)> {
    snapshot.checkpoint.iter().flat_map(|checkpoint| {
        let parts = checkpoint.files.iter().map(|f| (f.name.clone(), f.size, None));
        // A file's length is never negative, so the cast to u64 is exact.
        let sidecars = (checkpoint.sidecars.iter()).map(|s| (sidecar_name(&s.path), s.size_in_bytes as u64, Some(s)));
        parts.chain(sidecars)
    })
}

/// Calls `each` with the file actions of `name`, a file of the newest checkpoint of `snapshot`, as
/// `for_each_file_batch` does.
fn read_files(
    log: &Log,
    snapshot: &Snapshot,
    name: &str,
    size: u64,
    mut each: impl FnMut(RecordBatch) -> Result<(), String>,
) -> Result<(), String> {
    if name.ends_with(".json") {
        let mut rows = Rows::default();
        log.lines(name, |text| {
            if let Action::File(f) = Action::parse(text)? {
                rows.push_file(&f);
                if rows.len() == table::ROWS_PER_BATCH {
                    each(rows.take(&FILES)?)?;
                }
            }
            Ok(())
        })?;
        return each(rows.take(&FILES)?);
    }
    table::for_each_batch(log.objects(), &log.path(name)?, size, is_files, |batch| {
        let files = conformed(&batch, schema_of(&FILES))?;
        each(with_json_stats(files, &batch, snapshot)?)
    })
}

/// Whether `column`, of a checkpoint, has file actions.
fn is_files(column: &Field) -> bool {
    FILES.contains(&column.name().as_str())
}

/// Deletes the orphan files under the table at `root`, and returns how many it deleted. A file is deleted when:
/// - no add or remove of `snapshot` names it, in its checkpoint or in a commit since;
/// - it was last written longer ago than the table's `delta.deletedFileRetentionDuration`. That is 7 days when the
///   table sets none, as Delta's default is (https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum).
///
/// A file stays when any part of its path under the root starts with `_` or `.`: Delta keeps its log and its change
/// data under such names (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#change-data-files).
pub(crate) fn sweep(log: &Log, root: &Location, fit: &Fit) -> Result<usize, String> {
    let snapshot = fit.snapshot();
    let retention = retention_ms(&snapshot.metadata, "delta.deletedFileRetentionDuration")?.unwrap_or(7 * DAY_MS);
    let (mut reachable, mut held) = (HashSet::new(), log.grant());
    let mut reach = |names: Names| -> Result<(), String> {
        let dv = names
            .deletion_vector
            .map(|dv| dv_file(root, &dv))
            .transpose()?
            .flatten();
        for key in [Some(object(root, &names.path)?), dv].into_iter().flatten() {
            let len = key.as_ref().len();
            if reachable.insert(key) {
                held.take_more(len)?;
            }
        }
        Ok(())
    };
    for_each_file_batch(log, snapshot, |batch| {
        for column in ["add", "remove"].iter().filter_map(|c| batch.column_by_name(c)) {
            actions(column.as_struct())
                .into_iter()
                .flatten()
                .try_for_each(&mut reach)?;
        }
        Ok(())
    })?;
    each_since(log, snapshot, |action| {
        let names: Names =
            serde_json::from_str(action.json.get()).map_err(|e| format!("a file action in the log: {e}"))?;
        reach(names)
    })?;
    let place = Path::parse(root.key("")).map_err(|e| e.to_string())?;
    let depth = place.parts().count();
    let kept = |key: &Path| {
        reachable.contains(key)
            || key
                .parts()
                .skip(depth)
                .any(|part| part.as_ref().starts_with(['_', '.']))
    };
    // `retention` is not negative (`retention_ms`).
    let before = SystemTime::now() - Duration::from_millis(retention as u64);
    table::sweep(log.objects(), &[place], kept, before)
}

/// The key of the object a URL-encoded log path names: a URI, else a path under the table's root.
pub(crate) fn object(root: &Location, path: &str) -> Result<Path, String> {
    let decoded = percent_decode(path.as_bytes(), false, false).and_then(|bytes| String::from_utf8(bytes).ok());
    let decoded = decoded.ok_or_else(|| format!("the log path {path:?} is not URL-encoded UTF-8"))?;
    if decoded.contains("://") {
        return root.key_of(&decoded);
    }
    Path::parse(root.key(&decoded)).map_err(|e| format!("the log path {path:?} is no key: {e}"))
}

/// The key of the file that holds a deletion vector; None for one inline in the log. A vector of storage type `u` is
/// in `<prefix>/deletion_vector_<uuid>.bin` under the table's root, its `pathOrInlineDv` holds the prefix and then the
/// uuid in Z85 (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-descriptor-schema).
pub(super) fn dv_file(root: &Location, dv: &DeletionVector) -> Result<Option<Path>, String> {
    let text = &dv.path_or_inline_dv;
    match dv.storage_type.as_str() {
        "i" => Ok(None),
        "p" => object(root, text).map(Some),
        "u" => {
            let unread = || format!("the deletion vector {text:?} names no file");
            let at = text.len().checked_sub(20).ok_or_else(unread)?;
            let (prefix, uuid) = text.split_at_checked(at).ok_or_else(unread)?;
            let uuid = table::uuid_text(&z85(uuid).ok_or_else(unread)?);
            let relative = format!("{prefix}/deletion_vector_{uuid}.bin");
            Path::parse(root.key(relative.trim_start_matches('/')))
                .map(Some)
                .map_err(|_| unread())
        }
        other => Err(format!(
            "the deletion vector's storage type {other:?} is not one Delta defines"
        )),
    }
}

/// The data file `live` of the table at `root`, to read without the rows its deletion vector deletes, whose positions
/// `held` holds.
pub(crate) fn input(log: &Log, root: &Location, live: &Live, held: &mut MemoryGrant) -> Result<Input, String> {
    let deleted = match &live.deletion_vector {
        Some(dv) => deleted_rows(log, root, dv)?,
        None => RoaringTreemap::new(),
    };
    held.take_more(deleted.serialized_size())?;
    Ok(Input {
        path: object(root, &live.path)?,
        size: live.size,
        deleted,
        inherited: Vec::new(),
    })
}

/// Returns the positions of the rows `dv` deletes from its file, read from the log or from the file that holds it
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-format).
fn deleted_rows(log: &Log, root: &Location, dv: &DeletionVector) -> Result<RoaringTreemap, String> {
    let unread = |why: &str| format!("the deletion vector {:?} {why}", dv.path_or_inline_dv);
    let size = u32::try_from(dv.size_in_bytes).map_err(|_| unread("has an invalid size"))?;
    let mut held = log.grant();
    let serialized = match dv_file(root, dv)? {
        None => {
            let mut bytes = z85(&dv.path_or_inline_dv).ok_or_else(|| unread("is not Z85"))?;
            bytes.truncate(size as usize);
            Bytes::from(bytes)
        }
        Some(path) => {
            let start = u64::try_from(dv.offset.unwrap_or(0)).map_err(|_| unread("has a negative offset"))?;
            compact::stored_vector(log.objects(), &path, start, size, &mut held)?
                .ok_or_else(|| unread("is not the size its file says"))?
        }
    };
    let not_read = || unread("is not a deletion vector Smeltr reads");
    if serialized.len() != size as usize {
        return Err(not_read());
    }
    compact::deleted_positions(&serialized).ok_or_else(not_read)
}

/// The digits of Z85, in order of value from 0.
const DIGITS: &[u8; 85] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Returns `bytes` Z85-encoded (https://rfc.zeromq.org/spec/32/). Z85 takes 4 bytes at a time, so zeros fill
/// out the last group.
pub(crate) fn to_z85(mut bytes: Vec<u8>) -> String {
    bytes.resize(bytes.len().next_multiple_of(4), 0);
    let (words, _) = bytes.as_chunks::<4>();
    let digit = |word: u32, place: u32| char::from(DIGITS[(word / 85u32.pow(place) % 85) as usize]);
    let digits = |word: &[u8; 4]| [4, 3, 2, 1, 0].map(|place| digit(u32::from_be_bytes(*word), place));
    words.iter().flat_map(digits).collect()
}

/// Returns the bytes `text` holds, Z85-encoded (https://rfc.zeromq.org/spec/32/); `None` when `text` is not Z85.
pub(crate) fn z85(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(5) {
        return None;
    }
    let mut bytes = Vec::new();
    for chunk in text.as_bytes().chunks(5) {
        let mut word: u64 = 0;
        for c in chunk {
            word = word * 85 + DIGITS.iter().position(|d| d == c)? as u64;
        }
        bytes.extend(u32::try_from(word).ok()?.to_be_bytes());
    }
    Some(bytes)
}

/// Which earlier file actions a checkpoint keeps.
struct Keep {
    /// Keys acted on since the last checkpoint by a writer not this one, each with the place of its last action.
    touched: HashMap<String, usize>,
    /// A remove of a file deleted before this, in milliseconds since the epoch, has expired.
    expired_before: i64,
}

impl Keep {
    /// Whether a file action of `key`, a remove of a file deleted at `deleted`, stays. `at` is its place among the
    /// actions since the last checkpoint, or None when it is in the checkpoint, before all of them.
    fn keeps(&self, key: &str, deleted: Option<i64>, at: Option<usize>) -> bool {
        let last = self.touched.get(key).is_none_or(|&last| Some(last) == at);
        last && deleted.is_none_or(|d| d >= self.expired_before)
    }
}

/// The checkpoint being written, a row group at a time, each uploaded as it is written.
struct Out {
    schema: Arc<ArrowSchema>,
    file: OpenFile<ParquetEncoder>,
    /// Counts the memory `file` holds.
    held: MemoryGrant,
}

impl Out {
    fn new(
        log: &Log,
        name: &str,
        schema: Arc<ArrowSchema>,
        options: WriterPropertiesBuilder,
        group_bytes: usize,
    ) -> Result<Out, String> {
        let failed = |e| format!("a checkpoint's schema: {e}");
        let columns = (ArrowSchemaConverter::new().convert(&schema).map_err(failed)?).num_columns();
        // A zstd codec uses more memory the larger its pages are, and typed statistics can give a wide table's
        // checkpoint thousands of columns.
        let page_bytes = DEFAULT_PAGE_SIZE.min(ROW_GROUP_BYTES / columns);
        let options = (options.set_data_page_size_limit(page_bytes))
            .set_dictionary_page_size_limit(page_bytes)
            .build();
        let row_groups = RowGroups {
            bytes: group_bytes,
            uncompressed: false,
        };
        let writer = FileWriter::of_table(schema.clone(), &options, &[], None, row_groups);
        Ok(Out {
            schema,
            file: OpenFile::new(writer, log.upload(name)?, name.to_string()),
            held: log.grant(),
        })
    }

    /// Adds `batch`, of a schema `schema_of` gives. Returns whether that ended a row group.
    fn write(&mut self, batch: &RecordBatch) -> Result<bool, String> {
        if batch.num_rows() == 0 {
            return Ok(false);
        }
        let mut typed = conformed(batch, self.schema.clone())?;
        if let Some(adds) = batch.column_by_name("add") {
            let adds = adds.as_struct();
            typed = with_add_field(typed, "partitionValues_parsed", |_, values| {
                typed_partition_values(adds, values.as_struct().fields())
            })?;
            typed = with_add_field(typed, "stats_parsed", |field, _| typed_stats(adds, field))?;
        }
        let ended = self.file.write(typed, 0, usize::MAX)?;
        self.held.resize(self.file.holds_at_take())?;
        Ok(ended)
    }
}

/// The sidecars of the V2 checkpoint being written, one at a time.
struct Sidecars<'a> {
    log: &'a Log,
    schema: Arc<ArrowSchema>,
    options: WriterPropertiesBuilder,
    /// A sidecar is full once it has a row group of this size.
    group_bytes: usize,
    /// The sidecar being written, and its name.
    open: Option<(String, Out)>,
    done: Vec<Sidecar>,
    /// How many actions `done` has.
    rows: i64,
}

impl Sidecars<'_> {
    /// Takes `sidecar`, the last checkpoint's at `name`, into this checkpoint as it is, and gives whether it did. It
    /// must have only actions that `keep` keeps, in the schema this writer writes. A small one is not taken, so that
    /// small ones are merged.
    fn keep(&mut self, sidecar: &Sidecar, name: &str, keep: &Keep) -> Result<bool, String> {
        // A file's length is never negative, so the cast to u64 is exact.
        let size = sidecar.size_in_bytes as u64;
        if size < self.group_bytes as u64 / 4 {
            return Ok(false);
        }
        let written = ArrowSchemaConverter::new().convert(&self.schema);
        let read_back = written.and_then(|parquet| parquet_to_arrow_schema(&parquet, None));
        let read_back = read_back.map_err(|e| format!("the sidecars' schema: {e}"))?;
        let (mut same, mut rows) = (true, 0);
        table::for_each_batch(self.log.objects(), &self.log.path(name)?, size, is_files, |batch| {
            same = same && batch.schema().fields() == read_back.fields();
            if same {
                let kept = filtered(conformed(&batch, schema_of(&FILES))?, keep)?;
                same = kept.num_rows() == batch.num_rows();
                rows += batch.num_rows() as i64;
            }
            Ok(())
        })?;
        if same {
            self.done.push(sidecar.clone());
            self.rows += rows;
        }
        Ok(same)
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), String> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (name, mut out) = match self.open.take() {
            Some(open) => open,
            None => {
                let name = format!("{}.parquet", uuid());
                let (schema, options) = (self.schema.clone(), self.options.clone());
                let out = Out::new(self.log, &sidecar_name(&name), schema, options, self.group_bytes)?;
                (name, out)
            }
        };
        let full = out.write(batch)?;
        self.open = Some((name, out));
        if full { self.end() } else { Ok(()) }
    }

    /// Ends the sidecar being written.
    fn end(&mut self) -> Result<(), String> {
        if let Some((name, out)) = self.open.take() {
            let file = out.file.finish()?;
            self.done.push(Sidecar {
                path: name,
                size_in_bytes: file.size_bytes as i64,
                modification_time: now_millis(),
                tags: None,
            });
            self.rows += file.record_count as i64;
        }
        Ok(())
    }

    /// Gives the sidecars, and how many actions they have.
    fn finish(mut self) -> Result<(Vec<Sidecar>, i64), String> {
        self.end()?;
        Ok((self.done, self.rows))
    }
}

/// The schema of the columns `actions` of a checkpoint of the table `snapshot` shows. Each `add` has its statistics
/// as JSON, as typed fields beside typed partition values, or both, as `delta.checkpoint.writeStatsAsJson` and
/// `delta.checkpoint.writeStatsAsStruct` say
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints).
fn table_schema(snapshot: &Snapshot, actions: &[&str]) -> Result<Arc<ArrowSchema>, String> {
    let json = snapshot.metadata.flag("delta.checkpoint.writeStatsAsJson") != Some(false);
    let typed = match snapshot.metadata.flag("delta.checkpoint.writeStatsAsStruct") {
        Some(true) => schema::typed_fields(snapshot)?,
        _ => Vec::new(),
    };
    let columns = (schema_of(actions).fields().iter())
        .map(|column| match column.data_type() {
            Arrow::Struct(fields) if column.name() == "add" => {
                let kept = fields.iter().filter(|field| json || field.name() != "stats").cloned();
                let fields = kept.chain(typed.iter().cloned().map(Arc::new)).collect();
                column.as_ref().clone().with_data_type(Arrow::Struct(fields))
            }
            _ => column.as_ref().clone(),
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ArrowSchema::new(columns)))
}

/// Returns `batch` with the field `name` of its `add` column replaced by what `values` returns for that field and its
/// current contents. A `batch` without that field is returned as it is.
fn with_add_field(
    batch: RecordBatch,
    name: &str,
    values: impl FnOnce(&FieldRef, &ArrayRef) -> Result<ArrayRef, String>,
) -> Result<RecordBatch, String> {
    let (schema, mut columns, _) = batch.into_parts();
    let add = schema.index_of("add").expect("a column of the checkpoint");
    let (fields, mut parts, nulls) = columns[add].as_struct().clone().into_parts();
    if let Some((at, field)) = fields.find(name) {
        parts[at] = values(field, &parts[at])?;
    }
    columns[add] = Arc::new(StructArray::new(fields, parts, nulls));
    RecordBatch::try_new(schema, columns).map_err(|e| format!("a checkpoint's rows: {e}"))
}

/// The partition values of each of `adds` as `partitions`, null where a value cannot be read as its column's
/// type.
fn typed_partition_values(adds: &StructArray, partitions: &Fields) -> Result<ArrayRef, String> {
    let values = adds
        .column_by_name("partitionValues")
        .expect("a field of an add")
        .as_map();
    let (names, texts) = (values.keys().as_string::<i32>(), values.values().as_string::<i32>());
    let columns = (partitions.iter())
        .map(|partition| {
            let texts: Vec<Option<&str>> = (values.offsets().windows(2))
                .map(|row| {
                    let at = (row[0] as usize..row[1] as usize).find(|&at| names.value(at) == partition.name())?;
                    texts.is_valid(at).then(|| texts.value(at))
                })
                .collect();
            partition_values(&texts, partition.data_type(), true)
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Arc::new(StructArray::new(
        partitions.clone(),
        columns,
        adds.nulls().cloned(),
    )))
}

/// The statistics of each of `adds` as `field`. A statistic that cannot be read as its column's type is null. All of an
/// add's statistics are null when they are not JSON.
fn typed_stats(adds: &StructArray, field: &FieldRef) -> Result<ArrayRef, String> {
    let texts = adds
        .column_by_name("stats")
        .expect("a field of an add")
        .as_string::<i32>();
    let rows: Vec<String> = (texts.iter())
        .map(|text| {
            let stats = text.filter(|text| serde_json::from_str::<Value>(text).is_ok());
            format!("{{\"stats_parsed\":{}}}", stats.unwrap_or("null"))
        })
        .collect();
    let schema = Arc::new(ArrowSchema::new(vec![field.clone()]));
    Ok(from_json(&rows, schema, true)?.column(0).clone())
}

/// Returns `conformed`, the actions of `batch`, with `stats` filled in for each `add` that has only `stats_parsed`.
/// A statistic that is not of its column's type in the table `snapshot` shows is left out.
fn with_json_stats(conformed: RecordBatch, batch: &RecordBatch, snapshot: &Snapshot) -> Result<RecordBatch, String> {
    let typed = batch
        .column_by_name("add")
        .and_then(|adds| adds.as_struct().column_by_name("stats_parsed"));
    let Some(typed) = typed else {
        return Ok(conformed);
    };
    let fields = schema::typed_fields(snapshot)?;
    let to = fields.last().expect("the statistics").data_type();
    let typed = compact::conform(typed, to, &by_name(), &|array: &ArrayRef, to: &Arrow| {
        Ok(arrow_cast::cast(array, to).unwrap_or_else(|_| new_null_array(to, array.len())))
    })?;
    let texts = to_text(&typed, false)?;
    with_add_field(conformed, "stats", |_, stats| {
        let stats = stats.as_string::<i32>().iter().zip(texts);
        let stats: StringArray = stats.map(|(text, typed)| text.map(str::to_string).or(typed)).collect();
        Ok(Arc::new(stats))
    })
}

/// Matches a checkpoint's fields by their names.
fn by_name() -> By {
    By::Name {
        initial: HashMap::new(),
    }
}

/// Returns `batch`, read from a checkpoint or a sidecar, in `schema`. A column `batch` lacks is null. A field `schema`
/// lacks is dropped, as the protocol says to ignore a field not recognized
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#protocol-evolution).
fn conformed(batch: &RecordBatch, schema: Arc<ArrowSchema>) -> Result<RecordBatch, String> {
    let rows: ArrayRef = Arc::new(StructArray::from(batch.clone()));
    let to = Arrow::Struct(schema.fields().clone());
    let conformed = compact::conform(&rows, &to, &by_name(), &compact::cast)?;
    Ok(RecordBatch::from(conformed.as_struct()))
}

/// An action as a row's JSON.
fn to_value(action: &impl serde::Serialize) -> Value {
    serde_json::to_value(action).expect("an action serializes")
}

/// Actions in the log's JSON, gathered into batches of the checkpoint's schema.
#[derive(Default)]
struct Rows {
    /// Each row's JSON: its action, under the name of its column.
    rows: Vec<String>,
}

impl Rows {
    fn len(&self) -> usize {
        self.rows.len()
    }

    /// Adds a row of the action `json` in column `column`.
    fn push(&mut self, column: &str, json: impl std::fmt::Display) {
        self.rows.push(format!("{{\"{column}\":{json}}}"));
    }

    fn push_file(&mut self, action: &FileAction) {
        self.push(if action.add { "add" } else { "remove" }, action.json.get());
    }

    /// Takes the rows as the columns `actions` of a checkpoint.
    fn take(&mut self, actions: &[&str]) -> Result<RecordBatch, String> {
        from_json(&std::mem::take(&mut self.rows), schema_of(actions), false)
    }
}

/// `rows`, each a JSON object, as columns of `schema`. A key `schema` does not name is left out. A value that cannot be
/// read as its column's type is null when `lenient`, and is an Err otherwise.
fn from_json(rows: &[String], schema: Arc<ArrowSchema>, lenient: bool) -> Result<RecordBatch, String> {
    let wrong = |e: ArrowError| format!("Delta log contains a value with an invalid type: {e}");
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let reader = ReaderBuilder::new(schema)
        .with_batch_size(rows.len())
        .with_ignore_type_conflicts(lenient);
    let mut decoder = reader.build_decoder().map_err(wrong)?;
    for row in rows {
        decoder.decode(row.as_bytes()).map_err(wrong)?;
    }
    Ok(decoder.flush().map_err(wrong)?.expect("a batch of the rows decoded"))
}

/// A checkpoint's schema with only the columns `actions`, in their order: every field the protocol gives each action
/// except `stats_parsed` and `partitionValues_parsed`, which are typed copies of `stats` and `partitionValues`.
fn schema_of(actions: &[&str]) -> Arc<ArrowSchema> {
    let string_map = || {
        let entries = Fields::from(vec![
            Field::new("key", Arrow::Utf8, false),
            Field::new("value", Arrow::Utf8, true),
        ]);
        Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
    };
    let strings = || Arrow::List(Arc::new(Field::new("element", Arrow::Utf8, true)));
    let deletion_vector = || {
        Arrow::Struct(Fields::from(vec![
            Field::new("storageType", Arrow::Utf8, true),
            Field::new("pathOrInlineDv", Arrow::Utf8, true),
            Field::new("offset", Arrow::Int32, true),
            Field::new("sizeInBytes", Arrow::Int32, true),
            Field::new("cardinality", Arrow::Int64, true),
        ]))
    };
    let txn = Fields::from(vec![
        Field::new("appId", Arrow::Utf8, true),
        Field::new("version", Arrow::Int64, true),
        Field::new("lastUpdated", Arrow::Int64, true),
    ]);
    let add = Fields::from(vec![
        Field::new("path", Arrow::Utf8, true),
        Field::new("partitionValues", string_map(), true),
        Field::new("size", Arrow::Int64, true),
        Field::new("modificationTime", Arrow::Int64, true),
        Field::new("dataChange", Arrow::Boolean, true),
        Field::new("stats", Arrow::Utf8, true),
        Field::new("tags", string_map(), true),
        Field::new("deletionVector", deletion_vector(), true),
        Field::new("baseRowId", Arrow::Int64, true),
        Field::new("defaultRowCommitVersion", Arrow::Int64, true),
        Field::new("clusteringProvider", Arrow::Utf8, true),
    ]);
    let remove = Fields::from(vec![
        Field::new("path", Arrow::Utf8, true),
        Field::new("deletionTimestamp", Arrow::Int64, true),
        Field::new("dataChange", Arrow::Boolean, true),
        Field::new("extendedFileMetadata", Arrow::Boolean, true),
        Field::new("partitionValues", string_map(), true),
        Field::new("size", Arrow::Int64, true),
        Field::new("deletionVector", deletion_vector(), true),
        Field::new("baseRowId", Arrow::Int64, true),
        Field::new("defaultRowCommitVersion", Arrow::Int64, true),
    ]);
    let metadata = Fields::from(vec![
        Field::new("id", Arrow::Utf8, true),
        Field::new("name", Arrow::Utf8, true),
        Field::new("description", Arrow::Utf8, true),
        Field::new(
            "format",
            Arrow::Struct(Fields::from(vec![
                Field::new("provider", Arrow::Utf8, true),
                Field::new("options", string_map(), true),
            ])),
            true,
        ),
        Field::new("schemaString", Arrow::Utf8, true),
        Field::new("partitionColumns", strings(), true),
        Field::new("configuration", string_map(), true),
        Field::new("createdTime", Arrow::Int64, true),
    ]);
    let protocol = Fields::from(vec![
        Field::new("minReaderVersion", Arrow::Int32, true),
        Field::new("minWriterVersion", Arrow::Int32, true),
        Field::new("readerFeatures", strings(), true),
        Field::new("writerFeatures", strings(), true),
    ]);
    let domain = Fields::from(vec![
        Field::new("domain", Arrow::Utf8, true),
        Field::new("configuration", Arrow::Utf8, true),
        Field::new("removed", Arrow::Boolean, true),
    ]);
    let sidecar = Fields::from(vec![
        Field::new("path", Arrow::Utf8, true),
        Field::new("sizeInBytes", Arrow::Int64, true),
        Field::new("modificationTime", Arrow::Int64, true),
        Field::new("tags", string_map(), true),
    ]);
    let checkpoint_metadata = Fields::from(vec![
        Field::new("version", Arrow::Int64, true),
        Field::new("tags", string_map(), true),
    ]);
    let columns = [
        ("txn", txn),
        ("add", add),
        ("remove", remove),
        ("metaData", metadata),
        ("protocol", protocol),
        ("domainMetadata", domain),
        ("sidecar", sidecar),
        ("checkpointMetadata", checkpoint_metadata),
    ];
    Arc::new(ArrowSchema::new(
        (actions.iter())
            .filter_map(|action| columns.iter().find(|(name, _)| name == action))
            .map(|(name, fields)| Field::new(*name, Arrow::Struct(fields.clone()), true))
            .collect::<Vec<_>>(),
    ))
}

/// Calls `write` with the file actions of the commits since the last checkpoint that `keep` keeps.
fn write_since(
    log: &Log,
    snapshot: &Snapshot,
    keep: &Keep,
    mut write: impl FnMut(&RecordBatch) -> Result<(), String>,
) -> Result<(), String> {
    let (mut rows, mut at) = (Rows::default(), 0);
    each_since(log, snapshot, |f| {
        if keep.keeps(&f.key, f.deleted, Some(at)) {
            rows.push_file(f);
            if rows.len() == table::ROWS_PER_BATCH {
                write(&rows.take(&FILES)?)?;
            }
        }
        at += 1;
        Ok(())
    })?;
    write(&rows.take(&FILES)?)
}

/// `batch`'s rows the checkpoint keeps.
fn filtered(batch: RecordBatch, keep: &Keep) -> Result<RecordBatch, String> {
    let [add, remove] = ["add", "remove"].map(|name| batch.column_by_name(name).expect("a column of the checkpoint"));
    let (add_keys, remove_keys) = (keys(add.as_struct()), keys(remove.as_struct()));
    let deleted = (remove.as_struct().column_by_name("deletionTimestamp"))
        .expect("a field of a remove")
        .as_primitive::<Int64Type>();
    let mut mask = BooleanBuilder::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let kept = if let Some(key) = &add_keys[row] {
            keep.keeps(key, None, None)
        } else if let Some(key) = &remove_keys[row] {
            keep.keeps(key, deleted.is_valid(row).then(|| deleted.value(row)), None)
        } else {
            false
        };
        mask.append_value(kept);
    }
    arrow_select::filter::filter_record_batch(&batch, &mask.finish())
        .map_err(|e| format!("filtering a checkpoint: {e}"))
}

/// Each row's file key, from a checkpoint's column of `add` or `remove` structs; None where the row holds none.
fn keys(column: &StructArray) -> Vec<Option<String>> {
    (actions(column).iter())
        .map(|a| a.as_ref().map(|a| file_key(&a.path, a.deletion_vector.as_ref())))
        .collect()
}

/// What a file action names: its file and its deletion vector.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Names {
    path: String,
    deletion_vector: Option<DeletionVector>,
}

/// Returns what each row names, from a checkpoint's column of `add` or `remove` structs; None when the row holds none.
fn actions(column: &StructArray) -> Vec<Option<Names>> {
    let field = |of: &StructArray, name: &str| of.column_by_name(name).expect("a field of the checkpoint").clone();
    let path = field(column, "path");
    let path = path.as_string::<i32>();
    let vectors = field(column, "deletionVector");
    let vectors = vectors.as_struct();
    let (storage, inline) = (field(vectors, "storageType"), field(vectors, "pathOrInlineDv"));
    let (storage, inline) = (storage.as_string::<i32>(), inline.as_string::<i32>());
    let (offset, size) = (field(vectors, "offset"), field(vectors, "sizeInBytes"));
    let (offset, size) = (offset.as_primitive::<Int32Type>(), size.as_primitive::<Int32Type>());
    (0..column.len())
        .map(|row| {
            (column.is_valid(row) && path.is_valid(row)).then(|| Names {
                path: path.value(row).to_string(),
                deletion_vector: vectors.is_valid(row).then(|| DeletionVector {
                    storage_type: storage.value(row).to_string(),
                    path_or_inline_dv: inline.value(row).to_string(),
                    offset: offset.is_valid(row).then(|| offset.value(row)),
                    size_in_bytes: if size.is_valid(row) { size.value(row) } else { 0 },
                }),
            })
        })
        .collect()
}

/// Each row of `array` as JSON. A null field of a struct is left out, and a null value of a map is kept.
pub(crate) fn to_json(array: &ArrayRef) -> Result<Vec<Value>, String> {
    fn without_nulls(value: &mut Value, ty: &Arrow) {
        if let (Value::Object(object), Arrow::Struct(fields)) = (value, ty) {
            object.retain(|_, value| !value.is_null());
            for field in fields {
                object
                    .get_mut(field.name())
                    .into_iter()
                    .for_each(|v| without_nulls(v, field.data_type()));
            }
        }
    }
    (to_text(array, true)?.into_iter())
        .map(|text| {
            let mut value = serde_json::from_str(text.as_deref().unwrap_or("null")).map_err(|e| e.to_string())?;
            without_nulls(&mut value, array.data_type());
            Ok(value)
        })
        .collect()
}

/// Each row of `array` as JSON text; None for a null row. A null in a struct or a map is left out unless `nulls`.
fn to_text(array: &ArrayRef, nulls: bool) -> Result<Vec<Option<String>>, String> {
    let unread = |e: ArrowError| format!("checkpoint contains an unsupported column type: {e}");
    let field = Arc::new(Field::new("value", array.data_type().clone(), true));
    let options = EncoderOptions::default().with_explicit_nulls(nulls);
    let mut encoder = make_encoder(&field, array, &options).map_err(unread)?;
    let mut text = |row| {
        let mut json = Vec::new();
        encoder.encode(row, &mut json);
        String::from_utf8(json).expect("JSON is UTF-8")
    };
    Ok((0..array.len())
        .map(|row| array.is_valid(row).then(|| text(row)))
        .collect())
}

/// The actions of a Parquet top-level checkpoint, but for its file actions.
pub(crate) fn top_level(log: &Log, name: &str, size: u64) -> Result<Vec<Action>, String> {
    let mut actions = Vec::new();
    let roots = |f: &Field| TOP_LEVEL.contains(&f.name().as_str());
    table::for_each_batch(log.objects(), &log.path(name)?, size, roots, |batch| {
        let batch = conformed(&batch, schema_of(&TOP_LEVEL))?;
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            for action in to_json(column)?.into_iter().filter(|action| !action.is_null()) {
                actions.push(Action::parse(&json!({field.name(): action}).to_string())?);
            }
        }
        Ok(())
    })?;
    Ok(actions)
}

/// The table property `key`, a duration such as `interval 7 days 12 hours`, in milliseconds. None when it is not set;
/// Err when it is set to something not read here, which the caller takes as the longest retention.
fn retention_ms(metadata: &Metadata, key: &str) -> Result<Option<i64>, String> {
    let Some(text) = metadata.property(key) else {
        return Ok(None);
    };
    let unread = || format!("the table's {key} is {text}, not a duration of days, hours, minutes or seconds");
    let lower = text.trim().to_ascii_lowercase();
    let words: Vec<&str> = lower
        .strip_prefix("interval")
        .unwrap_or(&lower)
        .split_whitespace()
        .collect();
    if words.is_empty() || !words.len().is_multiple_of(2) {
        return Err(unread());
    }
    let mut total: i64 = 0;
    for pair in words.chunks(2) {
        let count: i64 = pair[0].parse().map_err(|_| unread())?;
        // Months and years have no fixed length, and Delta refuses them here too.
        let unit_ms = match pair[1].trim_end_matches('s') {
            "millisecond" => 1,
            "second" => 1000,
            "minute" => 60 * 1000,
            "hour" => 60 * 60 * 1000,
            "day" => DAY_MS,
            "week" => 7 * DAY_MS,
            _ => return Err(unread()),
        };
        total = count
            .checked_mul(unit_ms)
            .and_then(|ms| total.checked_add(ms))
            .ok_or_else(unread)?;
    }
    Ok(Some(total))
}

/// Deletes the sidecars that no checkpoint in the log names, but for those that were less than a day old at the last
/// midnight UTC, which may belong to a checkpoint still being written
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#metadata-cleanup).
pub(crate) fn sweep_sidecars(log: &Log, fit: &Fit) -> Result<usize, String> {
    let Snapshot { protocol, metadata, .. } = fit.snapshot();
    if !protocol.reads("v2Checkpoint") || metadata.flag("delta.enableExpiredLogCleanup") == Some(false) {
        return Ok(0);
    }
    let (mut named, mut held) = (HashSet::new(), log.grant());
    each_sidecar(log, |sidecar| {
        let key = log.path(&sidecar_name(&sidecar.path))?;
        let len = key.as_ref().len();
        if named.insert(key) {
            held.take_more(len)?;
        }
        Ok(())
    })?;
    let since_midnight = now_millis().rem_euclid(DAY_MS);
    // `rem_euclid` never gives a negative number, so the cast to u64 is exact.
    let before = SystemTime::now() - Duration::from_millis((since_midnight + DAY_MS) as u64);
    table::sweep(log.objects(), &[log.path(SIDECARS)?], |key| named.contains(key), before)
}

/// Deletes the log entries that are older than the table's log retention and before the newest checkpoint, as the
/// Delta protocol says (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#metadata-cleanup). `newest` is the
/// table's newest checkpoint. `sweep_sidecars` deletes a V2 checkpoint's sidecars. Err when the log cannot be listed,
/// an entry cannot be deleted, or the table's log retention is not a duration it reads.
pub(crate) fn clean(log: &Log, fit: &Fit, now: i64) -> Result<(), String> {
    let (metadata, Some(newest)) = (&fit.snapshot().metadata, &fit.snapshot().checkpoint) else {
        return Ok(());
    };
    if metadata.flag("delta.enableExpiredLogCleanup") == Some(false) {
        return Ok(());
    }
    let cutoff_time = now.saturating_sub(retention_ms(metadata, "delta.logRetentionDuration")?.unwrap_or(30 * DAY_MS));
    // Entries are listed in version order, close to their order in time: the listing stops at the first one kept, and
    // an older one after it is left to a later cleanup.
    let mut old: Vec<Entry> = Vec::new();
    log.list(None, |entry| {
        if covered(&entry.name).is_none() || entry.modified >= cutoff_time {
            // `_last_checkpoint` and `_sidecars/` sort after every version.
            return false;
        }
        old.push(entry);
        true
    })?;
    let cutoff = old.iter().rev().find_map(|e| match Name::of(&e.name) {
        Name::Checkpoint(v) if v <= newest.version => Some(v),
        _ => None,
    });
    let Some(cutoff) = cutoff else {
        return Ok(());
    };
    for entry in &old {
        if covered(&entry.name).is_some_and(|last| last < cutoff) {
            log.delete(&entry.name)?;
        }
    }
    Ok(())
}

/// The name under `_delta_log/` of the sidecar at an action's `path`: the protocol encourages the bare name of its
/// file there, and allows more.
pub(super) fn sidecar_name(path: &str) -> String {
    format!("{SIDECARS}/{}", path.rsplit('/').next().unwrap_or(path))
}

/// The last version an entry of the log holds: a commit's, a checkpoint's or a checksum's own, and a compacted
/// commit's last. None for an entry of no version.
fn covered(name: &str) -> Option<i64> {
    let (first, rest) = name.split_once('.')?;
    if first.len() != 20 || !first.bytes().all(|b| b.is_ascii_digit()) || name.contains('/') {
        return None;
    }
    let first: i64 = first.parse().ok()?;
    match rest.split_once('.') {
        Some((last, "compacted.json")) if last.len() == 20 => last.parse().ok(),
        _ => Some(first),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{BinaryArray, Date32Array, Decimal128Array, Int32Array, Int64Array, TimestampMillisecondArray};
    use arrow_buffer::NullBuffer;
    use futures_util::StreamExt;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::*;
    use crate::io::delta::fake_store::FakeStore;
    use crate::io::delta::log::commit_name;
    use crate::io::objects::{Objects, runtime};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tokio_util::bytes::Bytes;

    const ME: &str = "me";

    /// [`super::write`] for a destination that compresses with snappy.
    fn write(log: &Log, snapshot: &Snapshot) -> Result<Checkpoint, String> {
        super::write(log, snapshot, Compression::Snappy)
    }

    /// [`super::write_split`] for a destination that compresses with snappy.
    fn write_split(log: &Log, snapshot: &Snapshot, group_bytes: usize) -> Result<Checkpoint, String> {
        super::write_split(log, snapshot, Compression::Snappy, group_bytes)
    }

    pub(crate) fn table() -> (Arc<FakeStore>, Log) {
        let store = Arc::new(FakeStore::default());
        let log = on(&store, crate::memory_bank::ample());
        (store, log)
    }

    /// The log of the table in `store`, counting what it holds on `memory`.
    fn on(store: &Arc<FakeStore>, memory: Arc<crate::memory_bank::MemoryAccount>) -> Log {
        let (store, runtime) = (store.clone(), runtime().unwrap());
        Log::new(
            Objects {
                store,
                runtime,
                stall_after: Duration::from_secs(5),
                memory,
            },
            "t",
        )
    }

    pub(crate) fn metadata_json(config: &[(&str, &str)]) -> Value {
        let configuration: BTreeMap<&str, &str> = config.iter().copied().collect();
        json!({
            "id": "table-id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
            "partitionColumns": [],
            "createdTime": 1,
            "configuration": configuration,
        })
    }

    fn metadata(config: &[(&str, &str)]) -> Metadata {
        serde_json::from_value(metadata_json(config)).unwrap()
    }

    pub(crate) fn protocol() -> Value {
        json!({"protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["v2Checkpoint"],
            "writerFeatures": ["v2Checkpoint", "domainMetadata"],
        }})
    }

    pub(crate) fn add(path: &str) -> Value {
        json!({"add": {"path": path, "partitionValues": {}, "size": 10, "modificationTime": 1, "dataChange": true}})
    }

    pub(crate) fn remove(path: &str, deleted: i64) -> Value {
        json!({"remove": {"path": path, "deletionTimestamp": deleted, "dataChange": true}})
    }

    fn txn(app: &str, version: i64) -> Value {
        json!({"txn": {"appId": app, "version": version, "lastUpdated": now_millis()}})
    }

    pub(crate) fn commit(log: &Log, version: i64, lines: &[Value]) {
        let body: Vec<String> = lines.iter().map(Value::to_string).collect();
        assert!(log.create(&commit_name(version), body.join("\n").into_bytes()).unwrap());
    }

    /// Commit 0 of a table with `config`, by this writer, adding `paths`.
    pub(crate) fn create(log: &Log, config: &[(&str, &str)], paths: &[&str]) {
        let mut lines = vec![protocol(), json!({"metaData": metadata_json(config)}), txn(ME, 0)];
        lines.extend(paths.iter().map(|p| add(p)));
        commit(log, 0, &lines);
    }

    /// This writer's commit `version`, adding `paths`.
    fn ours(log: &Log, version: i64, paths: &[&str]) {
        let mut lines = vec![txn(ME, version)];
        lines.extend(paths.iter().map(|p| add(p)));
        commit(log, version, &lines);
    }

    pub(crate) fn load(log: &Log) -> Snapshot {
        Snapshot::load(log, ME).unwrap().unwrap()
    }

    /// `_last_checkpoint` without its checksum, which must be of its other fields.
    fn last_checkpoint_file(log: &Log) -> Value {
        let mut last: Value = serde_json::from_slice(&log.get("_last_checkpoint").unwrap().unwrap().0).unwrap();
        let checksum = last.as_object_mut().unwrap().remove("checksum").unwrap();
        // The protocol's canonicalization of an object of numbers.
        let mut fields: Vec<String> = (last.as_object().unwrap().iter())
            .map(|(name, value)| format!("\"{name}\"={value}"))
            .collect();
        fields.sort();
        assert_eq!(checksum, BytesForm::Hex.text(&Md5::digest(fields.join(","))));
        last
    }

    /// How many file actions the commits since `snapshot`'s checkpoint have.
    fn actions_since(log: &Log, snapshot: &Snapshot) -> usize {
        let mut read = 0;
        each_since(log, snapshot, |_| {
            read += 1;
            Ok(())
        })
        .unwrap();
        read
    }

    /// Each row of a Parquet file as the action it holds, `{"add": ...}` or `{"remove": ...}`.
    fn parquet_rows(bytes: Bytes) -> Vec<Value> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        let mut rows = Vec::new();
        for batch in reader {
            // Each row as an object of the one action it holds.
            let row: ArrayRef = Arc::new(StructArray::from(batch.unwrap()));
            rows.extend(to_json(&row).unwrap());
        }
        rows
    }

    /// Each row of the checkpoint's file and of its sidecars, as the action it has.
    fn file_rows(log: &Log, checkpoint: &Checkpoint) -> Vec<Value> {
        let sidecars = checkpoint.sidecars.iter().map(|s| sidecar_name(&s.path));
        (std::iter::once(checkpoint.files[0].name.clone()).chain(sidecars))
            .flat_map(|name| parquet_rows(log.get(&name).unwrap().unwrap().0))
            .collect()
    }

    /// The checkpoint's file actions as `add <path>` or `remove <path>`, in order.
    fn named(log: &Log, checkpoint: &Checkpoint) -> Vec<String> {
        file_rows(log, checkpoint)
            .iter()
            .filter_map(|row| {
                let (kind, action) = row.as_object().unwrap().iter().next().unwrap();
                (kind == "add" || kind == "remove").then(|| format!("{kind} {}", action["path"].as_str().unwrap()))
            })
            .collect()
    }

    /// A Parquet file of `lines`' actions in the checkpoint's schema, put at `name`.
    fn put_parquet(log: &Log, name: &str, lines: &[Value]) -> Entry {
        let mut rows = Rows::default();
        for line in lines {
            let (kind, action) = line.as_object().unwrap().iter().next().unwrap();
            rows.push(kind, action.clone());
        }
        put_batch(log, name, &rows.take(&COLUMNS).unwrap())
    }

    /// A Parquet file of `batch`, put at `name`.
    fn put_batch(log: &Log, name: &str, batch: &RecordBatch) -> Entry {
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let size = bytes.len() as u64;
        log.put(name, bytes).unwrap();
        Entry {
            name: name.to_string(),
            size,
            modified: 0,
        }
    }

    fn listing(log: &Log) -> Vec<String> {
        let mut names = Vec::new();
        log.list(None, |e| {
            names.push(e.name);
            true
        })
        .unwrap();
        names
    }

    #[test]
    fn z85_writes_what_it_reads_and_fills_the_last_four_bytes() {
        // The first is the encoding's own example, and the second is from an example bound in the Delta protocol.
        let hello = [0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B];
        assert_eq!(to_z85(hello.to_vec()), "HelloWorld");
        let bound = "0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^";
        assert_eq!(to_z85(z85(bound).unwrap()), bound);
        assert_eq!(z85(&to_z85(vec![1, 2, 3, 4, 5])), Some(vec![1, 2, 3, 4, 5, 0, 0, 0]));
    }

    #[test]
    fn a_checkpoint_is_due_from_the_worker_that_landed_a_multiple_of_the_interval_since_the_newest() {
        let (_, log) = table();
        create(&log, &[], &[]);
        let due_from = |landed: &[i64], config: &[(&str, &str)], checkpointed: Option<i64>| {
            let mut snapshot = load(&log);
            snapshot.metadata = metadata(config);
            snapshot.checkpoint = checkpointed.map(|version| Checkpoint {
                version,
                files: Vec::new(),
                sidecars: Vec::new(),
            });
            snapshot.version = 1000;
            due(&snapshot, landed)
        };
        assert!(!due_from(&[], &[], None), "another worker landed it");
        assert!(!due_from(&[90, 110], &[], None));
        assert!(due_from(&[100], &[], None));
        assert!(due_from(&[90, 100, 110], &[], None));
        assert!(!due_from(&[100], &[], Some(100)), "it is written");
        assert!(!due_from(&[100], &[], Some(104)), "a later one is written");
        assert!(due_from(&[100, 200], &[], Some(104)));
        let three = [("delta.checkpointInterval", "3")];
        assert!(!due_from(&[10], &three, None));
        assert!(due_from(&[3], &three, None));
        assert!(due_from(&[1], &[("delta.checkpointInterval", "1")], None));
        let nonsense = [("delta.checkpointInterval", "0")];
        assert!(due_from(&[100], &nonsense, None));
        assert!(!due_from(&[3], &nonsense, None));
    }

    #[test]
    fn a_checkpoint_holds_the_table_state_then_every_file_action_in_one_parquet_file() {
        let (_, log) = table();
        let mut first = vec![
            protocol(),
            json!({"metaData": metadata_json(&[])}),
            txn(ME, 0),
            json!({"domainMetadata": {"domain": "kept", "configuration": "{}", "removed": false}}),
            json!({"domainMetadata": {"domain": "gone", "configuration": "{}", "removed": false}}),
        ];
        first.push(add("a0"));
        commit(&log, 0, &first);
        commit(
            &log,
            1,
            &[
                txn(ME, 1),
                add("a1"),
                json!({"domainMetadata": {"domain": "gone", "configuration": "{}", "removed": true}}),
            ],
        );
        ours(&log, 2, &["a2"]);
        commit(&log, 3, &[txn("other", 5)]);
        let snapshot = load(&log);

        let checkpoint = write(&log, &snapshot).unwrap();

        assert_eq!(checkpoint.version, 3);
        assert_eq!(checkpoint.files[0].name, "00000000000000000003.checkpoint.parquet");
        assert!(checkpoint.sidecars.is_empty());
        let rows = file_rows(&log, &checkpoint);
        let kinds: Vec<&str> = rows
            .iter()
            .map(|l| l.as_object().unwrap().keys().next().unwrap().as_str())
            .collect();
        assert_eq!(
            kinds,
            [
                "protocol",
                "metaData",
                "txn",
                "txn",
                "domainMetadata",
                "add",
                "add",
                "add"
            ]
        );
        assert_eq!(rows[0], protocol());
        assert_eq!(rows[1]["metaData"]["id"], "table-id");
        assert_eq!(rows[5], add("a0"));
        assert_eq!(named(&log, &checkpoint), ["add a0", "add a1", "add a2"]);
        let last = last_checkpoint_file(&log);
        assert_eq!(
            last,
            json!({"version": 3, "size": 8, "sizeInBytes": checkpoint.files[0].size})
        );

        let reloaded = load(&log);
        assert_eq!(reloaded.version, 3);
        assert_eq!(
            reloaded.checkpoint.as_ref().unwrap().files[0].name,
            checkpoint.files[0].name
        );
        assert_eq!(reloaded.protocol, snapshot.protocol);
        assert_eq!(reloaded.metadata, snapshot.metadata);
        assert_eq!(reloaded.txns, snapshot.txns);
        assert_eq!(reloaded.domains, snapshot.domains);
        assert_eq!(actions_since(&log, &reloaded), 0);
    }

    #[test]
    fn a_checkpoint_larger_than_a_part_is_uploaded_in_parts_and_reads_back_whole() {
        let (_, log) = table();
        // Random names, which compression cannot shrink below a part.
        let paths: Vec<String> = (0..20_000)
            .map(|_| (0..14).map(|_| super::super::log::uuid()).collect())
            .collect();
        let refs: Vec<&str> = paths.iter().map(String::as_str).collect();
        create(&log, &[], &refs);

        let checkpoint = write(&log, &load(&log)).unwrap();

        assert!(
            checkpoint.files[0].size > 8 * 1024 * 1024,
            "{}",
            checkpoint.files[0].size
        );
        assert_eq!(named(&log, &checkpoint).len(), paths.len());
    }

    #[test]
    fn a_checkpoint_of_several_row_groups_and_its_sidecars_give_their_stored_size_and_count() {
        for config in [&[][..], &[V2]] {
            let (_, log) = table();
            create(&log, config, &["a0", "b0"]);
            ours(&log, 1, &["a1"]);

            // Each batch fills a row group.
            let checkpoint = write_split(&log, &load(&log), 1).unwrap();

            let stored = |name: &str| log.get(name).unwrap().unwrap().0;
            let file = stored(&checkpoint.files[0].name);
            assert_eq!(checkpoint.files[0].size, file.len() as u64);
            let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            assert!(reader.metadata().num_row_groups() > 1);
            for sidecar in &checkpoint.sidecars {
                assert_eq!(sidecar.size_in_bytes, stored(&sidecar_name(&sidecar.path)).len() as i64);
            }
            let last = last_checkpoint_file(&log);
            assert_eq!(last["size"], file_rows(&log, &checkpoint).len());
            assert_eq!(log.objects().memory.held(), 0);
        }
    }

    #[test]
    fn a_row_group_of_a_checkpoint_is_read_a_batch_at_a_time() {
        let (_, log) = table();
        let paths: Vec<String> = (0..table::ROWS_PER_BATCH * 2 + 1).map(|i| format!("p{i}")).collect();
        let refs: Vec<&str> = paths.iter().map(String::as_str).collect();
        create(&log, &[], &refs);
        let checkpoint = write(&log, &load(&log)).unwrap();
        let file = &checkpoint.files[0];
        let uncounted = |_| Ok::<_, String>(());
        let footer = table::footer(log.objects(), &log.path(&file.name).unwrap(), file.size, uncounted).unwrap();
        assert_eq!(footer.num_row_groups(), 1);

        let mut batches = Vec::new();
        table::for_each_batch(
            log.objects(),
            &log.path(&file.name).unwrap(),
            file.size,
            |f| f.name() == "add",
            |batch| {
                batches.push(batch.num_rows());
                Ok(())
            },
        )
        .unwrap();

        // The protocol, metaData and txn rows are in the group too.
        assert_eq!(batches, [table::ROWS_PER_BATCH, table::ROWS_PER_BATCH, 4]);
    }

    #[test]
    fn a_checkpoint_the_destination_has_no_memory_for_is_not_written() {
        let (store, log) = table();
        create(&log, &[], &["a0", "b0"]);
        let snapshot = load(&log);
        let full = crate::memory_bank::MemoryBank::new(0).open(0);

        let refused = write(&on(&store, full), &snapshot).unwrap_err();

        assert!(refused.contains("this worker"), "{refused}");
        assert!(last_checkpoint(&log).is_none());
    }

    #[test]
    fn a_large_checkpoint_fits_in_the_reserve() {
        const WIDTH: usize = 90;
        const ADDED: usize = 9_000;
        let field = |c| json!({"name": format!("column_{c}"), "type": "string", "nullable": true, "metadata": {}});
        let schema = json!({"type": "struct", "fields": (0..WIDTH).map(field).collect::<Vec<_>>()}).to_string();
        for typed in ["false", "true"] {
            let (store, log) = table();
            let mut rng = crate::fuzz::Rng::seeded(1);
            let mut added = |file: usize| {
                let mut values = || {
                    let of = |c| format!(r#""column_{c}":"host-{:016x}""#, rng.next_u64());
                    (0..WIDTH).map(of).collect::<Vec<_>>().join(",")
                };
                let (least, most) = (values(), values());
                let mut added = add(&format!("part-{file}"));
                added["add"]["stats"] = json!(format!(
                    r#"{{"numRecords":1,"minValues":{{{least}}},"maxValues":{{{most}}}}}"#
                ));
                added
            };
            let mut metadata = metadata_json(&[("delta.checkpoint.writeStatsAsStruct", typed)]);
            metadata["schemaString"] = json!(schema);
            let mut lines = vec![protocol(), json!({"metaData": metadata}), txn(ME, 0)];
            lines.extend((0..ADDED).map(&mut added));
            commit(&log, 0, &lines);
            super::write(&log, &load(&log), Compression::Zstd(3)).unwrap();
            commit(&log, 1, &[added(ADDED)]);
            let memory = crate::memory_bank::MemoryBank::new(crate::worker::memory::CHECKPOINT_RESERVE).open(0);

            let written = super::write(&on(&store, memory), &load(&log), Compression::Zstd(3));

            assert!(written.is_ok(), "typed {typed}: {written:?}");
        }
    }

    #[test]
    fn a_checkpoint_counts_the_memory_of_every_typed_statistics_column() {
        let (store, log) = table();
        let columns: Vec<String> = (0..100).map(|c| format!("c{c}")).collect();
        let field = |name| json!({"name": name, "type": "long", "nullable": true, "metadata": {}});
        let fields: Vec<Value> = columns.iter().map(field).collect();
        let mut metadata = metadata_json(&[
            ("delta.checkpoint.writeStatsAsStruct", "true"),
            ("delta.dataSkippingNumIndexedCols", "-1"),
        ]);
        metadata["schemaString"] = json!(json!({"type": "struct", "fields": fields}).to_string());
        let ones: BTreeMap<&String, i64> = columns.iter().map(|name| (name, 1)).collect();
        let mut added = add("a0");
        let stats = json!({"numRecords": 1, "minValues": ones, "maxValues": ones, "nullCount": ones});
        added["add"]["stats"] = json!(stats.to_string());
        let actions = [protocol(), json!({"metaData": metadata}), txn(ME, 0), added];
        commit(&log, 0, &actions);
        let snapshot = load(&log);
        // Three columns for each column of the table. Each one's dictionary uses 72 KiB.
        let given = |compression, mib: usize| {
            let memory = crate::memory_bank::MemoryBank::new(mib << 20).open(0);
            super::write(&on(&store, memory.clone()), &snapshot, compression).map(|_| assert_eq!(memory.held(), 0))
        };
        // Each column's zstd codec uses more memory than its dictionary, so zstd needs a higher limit.
        for (compression, too_little, enough) in [(Compression::Snappy, 20, 32), (Compression::Zstd(1), 32, 256)] {
            let refused = given(compression, too_little).unwrap_err();
            assert!(refused.contains("this worker"), "{refused}");
            given(compression, enough).unwrap();
        }
    }

    #[test]
    fn a_commit_is_streamed_not_held_whole() {
        let (store, log) = table();
        create(&log, &[], &[]);
        let lines: Vec<Value> = (0..1000).map(|i| add(&format!("p{i}"))).collect();
        commit(&log, 1, &lines);
        let snapshot = load(&log);
        // Room to read the commit, but not to hold its actions as well: twice the commit's size.
        let room = 2 * lines.iter().map(|l| l.to_string().len() + 1).sum::<usize>();
        let log = on(&store, crate::memory_bank::MemoryBank::new(room).open(room));

        assert_eq!(actions_since(&log, &snapshot), 1000);
    }

    #[test]
    fn a_table_is_read_in_less_memory_than_its_commits_since_the_checkpoint_take() {
        let (store, log) = table();
        create(&log, &[], &[]);
        let lines: Vec<Value> = (0..1000).map(|i| add(&format!("a{i}"))).collect();
        commit(&log, 1, &lines);
        // Room to read one of the commits, but not to hold what two of them add.
        let room = 2 * lines.iter().map(|l| l.to_string().len() + 1).sum::<usize>();
        let account = crate::memory_bank::MemoryBank::new(room).open(room);
        let small = on(&store, account.clone());
        let mut snapshot = Snapshot::load(&small, "w").unwrap().unwrap();
        commit(&log, 2, &lines);
        commit(&log, 3, &lines);

        snapshot.advance(&small).unwrap();

        assert_eq!(snapshot.version, 3);
        assert_eq!(account.held(), 0);
        assert_eq!(actions_since(&small, &snapshot), 3000);
    }

    #[test]
    fn the_next_checkpoint_carries_the_last_ones_files_then_the_commits_since() {
        let (_, log) = table();
        create(&log, &[], &["a0"]);
        ours(&log, 1, &["a1"]);
        write(&log, &load(&log)).unwrap();
        ours(&log, 2, &["a2"]);
        ours(&log, 3, &["a3", "b3"]);

        let second = write(&log, &load(&log)).unwrap();

        assert_eq!(named(&log, &second), ["add a0", "add a1", "add a2", "add a3", "add b3"]);
    }

    #[test]
    fn a_file_another_writer_removes_leaves_only_its_remove_and_that_until_it_expires() {
        let (_, log) = table();
        create(
            &log,
            &[("delta.deletedFileRetentionDuration", "interval 1 days")],
            &["a0", "b0"],
        );
        ours(&log, 1, &["a1"]);
        write(&log, &load(&log)).unwrap();
        let now = now_millis();
        commit(&log, 2, &[remove("a0", now), remove("b0", now - 2 * DAY_MS)]);
        ours(&log, 3, &["a3"]);

        let checkpoint = write(&log, &load(&log)).unwrap();

        assert_eq!(named(&log, &checkpoint), ["add a1", "remove a0", "add a3"]);
        assert!(file_rows(&log, &checkpoint).contains(&remove("a0", now)));
    }

    #[test]
    fn orphan_file_removal_deletes_only_old_files_the_checkpoint_does_not_name() {
        let (store, log) = table();
        let root = Location::parse("s3://b/t").unwrap();
        let now = now_millis();
        let dv = |storage: &str, path: &str| json!({"storageType": storage, "pathOrInlineDv": path, "sizeInBytes": 1, "cardinality": 1});
        let mut with_dv = add("p%3D1/v.parquet");
        with_dv["add"]["deletionVector"] = dv("u", "ab^-aqEH.-t@S}K{vb[*k^");
        let mut inline = add("i.parquet");
        inline["add"]["deletionVector"] = dv("i", "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L");
        let mut lines = vec![
            protocol(),
            json!({"metaData": metadata_json(&[("delta.deletedFileRetentionDuration", "interval 1 days")])}),
        ];
        lines.extend([
            add("p%3D1/a%20b.parquet"),
            with_dv,
            inline,
            add("gone.parquet"),
            add("kept.parquet"),
        ]);
        commit(&log, 0, &lines);
        commit(
            &log,
            1,
            &[remove("gone.parquet", now - 2 * DAY_MS), remove("kept.parquet", now)],
        );
        // Stay: a file an add names, a deletion vector's file, a recent remove's file, a file a commit since the
        // checkpoint adds, the log, and the names Delta keeps for itself. Go: an expired remove's file and a file no
        // action names.
        let keys = [
            "t/p=1/a b.parquet",
            "t/ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin",
            "t/kept.parquet",
            "t/later.parquet",
            "t/_change_data/c.parquet",
            "t/.hidden",
            "t/gone.parquet",
            "t/lost.parquet",
        ];
        let runtime = log.objects().runtime.clone();
        for key in keys {
            runtime
                .block_on(store.put(&Path::parse(key).unwrap(), vec![0].into()))
                .unwrap();
        }
        write(&log, &load(&log)).unwrap();
        // A file added after the checkpoint is named only by the commit since.
        commit(&log, 2, &[add("later.parquet")]);
        let snapshot = load(&log);
        assert_eq!(actions_since(&log, &snapshot), 1);
        assert_eq!(
            sweep(&log, &root, &Fit::of(load(&log)).unwrap()),
            Ok(0),
            "every file is younger than the retention"
        );

        let listed = |prefix: &str| -> Vec<String> {
            let listing = runtime.block_on(store.inner.list(Some(&Path::from(prefix))).collect::<Vec<_>>());
            listing.into_iter().map(|m| m.unwrap().location.to_string()).collect()
        };
        for key in listed("t") {
            store.aged.lock().insert(key, 2);
        }
        let log_before = listed("t/_delta_log");
        assert_eq!(sweep(&log, &root, &Fit::of(load(&log)).unwrap()), Ok(2));
        let left = listed("t");
        assert!(
            left.iter()
                .all(|k| !k.ends_with("gone.parquet") && !k.ends_with("lost.parquet")),
            "{left:?}"
        );
        assert!(keys[..6].iter().all(|k| left.contains(&k.to_string())), "{left:?}");
        assert_eq!(listed("t/_delta_log"), log_before);
    }

    #[test]
    fn orphan_file_removal_keeps_a_file_only_a_v2_checkpoints_sidecar_names() {
        let (store, log) = table();
        let root = Location::parse("s3://b/t").unwrap();
        let sidecar = put_parquet(&log, &format!("{SIDECARS}/s.parquet"), &[add("side.parquet")]);
        let lines = [
            json!({"checkpointMetadata": {"version": 0}}),
            protocol(),
            json!({"metaData": metadata_json(&[("delta.deletedFileRetentionDuration", "interval 1 days")])}),
            add("inline.parquet"),
            json!({"sidecar": {"path": "s.parquet", "sizeInBytes": sidecar.size, "modificationTime": 1}}),
        ];
        let body: Vec<String> = lines.iter().map(Value::to_string).collect();
        log.put(
            "00000000000000000000.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json",
            body.join("\n").into_bytes(),
        )
        .unwrap();
        let runtime = log.objects().runtime.clone();
        for key in ["t/side.parquet", "t/inline.parquet", "t/lost.parquet"] {
            runtime
                .block_on(store.put(&Path::parse(key).unwrap(), vec![0].into()))
                .unwrap();
            store.aged.lock().insert(key.to_string(), 2);
        }
        let snapshot = load(&log);
        assert_eq!(snapshot.checkpoint.as_ref().unwrap().sidecars.len(), 1);

        assert_eq!(sweep(&log, &root, &Fit::of(load(&log)).unwrap()), Ok(1));
        let listing = runtime.block_on(store.inner.list(Some(&Path::from("t"))).collect::<Vec<_>>());
        let left: Vec<String> = listing.into_iter().map(|m| m.unwrap().location.to_string()).collect();
        assert!(left.contains(&"t/side.parquet".to_string()), "{left:?}");
        assert!(left.contains(&"t/inline.parquet".to_string()), "{left:?}");
        assert!(!left.contains(&"t/lost.parquet".to_string()), "{left:?}");
    }

    #[test]
    fn a_log_path_or_deletion_vector_names_its_object_and_one_that_cannot_ends_the_sweep() {
        let root = Location::parse("s3://b/t").unwrap();
        let dv = |storage: &str, text: &str| DeletionVector {
            storage_type: storage.into(),
            path_or_inline_dv: text.into(),
            offset: None,
            size_in_bytes: 0,
        };
        let key = |p: Result<Option<Path>, String>| p.map(|p| p.map(|p| p.to_string()));
        assert_eq!(
            object(&root, "s3a://b/t/a%20b.parquet").map(|p| p.to_string()),
            Ok("t/a b.parquet".into())
        );
        assert!(object(&root, "s3://other/t/x.parquet").is_err());
        assert!(object(&root, "bad%ZZ").is_err());
        let uuid = "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
        assert_eq!(
            key(dv_file(&root, &dv("u", "^-aqEH.-t@S}K{vb[*k^"))),
            Ok(Some(format!("t/{uuid}")))
        );
        assert_eq!(
            key(dv_file(&root, &dv("p", &format!("s3://b/t/{uuid}")))),
            Ok(Some(format!("t/{uuid}")))
        );
        assert_eq!(
            key(dv_file(
                &root,
                &dv("i", "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L")
            )),
            Ok(None)
        );
        assert!(dv_file(&root, &dv("u", "short")).is_err());
        assert!(dv_file(&root, &dv("u", "ab~~~~~~~~~~~~~~~~~~~~")).is_err());
        assert!(dv_file(&root, &dv("x", "")).is_err());
    }

    #[test]
    fn a_checkpoints_actions_of_a_field_not_known_are_read_without_it() {
        let (_, log) = table();
        let parts: Vec<(&str, ArrayRef)> = vec![
            ("appId", Arc::new(StringArray::from(vec![ME]))),
            ("version", Arc::new(Int64Array::from(vec![1]))),
            ("unknown", Arc::new(TimestampMillisecondArray::from(vec![1]))),
        ];
        let txns = StructArray::try_from(parts).unwrap();
        let batch = RecordBatch::try_from_iter([("txn", Arc::new(txns) as ArrayRef)]).unwrap();
        let file = put_batch(&log, "theirs.parquet", &batch);

        let actions = top_level(&log, &file.name, file.size).unwrap();

        assert!(
            matches!(&actions[..], [Action::Txn(t)] if t.app_id == ME && t.version == 1),
            "{actions:?}"
        );
    }

    #[test]
    fn a_file_added_and_removed_since_the_last_checkpoint_leaves_only_its_remove() {
        let (_, log) = table();
        create(&log, &[], &["a0", "x"]);
        let now = now_millis();
        commit(&log, 1, &[remove("x", now)]);
        commit(&log, 2, &[add("y"), remove("y", now)]);

        let checkpoint = write(&log, &load(&log)).unwrap();

        assert_eq!(named(&log, &checkpoint), ["add a0", "remove x", "remove y"]);
    }

    #[test]
    fn a_checkpoint_after_another_has_what_the_commits_since_left() {
        let (_, log) = table();
        create(&log, &[], &["a0", "b0"]);
        ours(&log, 1, &["a1"]);
        write(&log, &load(&log)).unwrap();
        commit(&log, 2, &[remove("a0", now_millis()), add("c2")]);
        ours(&log, 3, &["a3"]);
        commit(&log, 4, &[remove("c2", now_millis())]);

        let checkpoint = write(&log, &load(&log)).unwrap();

        assert_eq!(
            named(&log, &checkpoint),
            ["add b0", "add a1", "remove a0", "add a3", "remove c2"]
        );
    }

    #[test]
    fn a_v2_checkpoint_has_its_inline_actions_and_sidecars_carried_into_a_classic_one() {
        let (_, log) = table();
        let now = now_millis();
        // A sidecar another writer wrote, with a column this writer does not know.
        let sidecar = put_parquet(&log, &format!("{SIDECARS}/s.parquet"), &[add("s0"), add("s1")]);
        let lines = [
            json!({"checkpointMetadata": {"version": 2}}),
            protocol(),
            json!({"metaData": metadata_json(&[])}),
            txn(ME, 2),
            add("a0"),
            remove("r0", now),
            remove("r1", now - 30 * DAY_MS),
            json!({"sidecar": {"path": "s.parquet", "sizeInBytes": sidecar.size, "modificationTime": 1}}),
        ];
        let body: Vec<String> = lines.iter().map(Value::to_string).collect();
        log.put(
            "00000000000000000002.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json",
            body.join("\n").into_bytes(),
        )
        .unwrap();
        commit(&log, 3, &[remove("s1", now)]);
        ours(&log, 4, &["a4"]);
        let snapshot = load(&log);
        assert_eq!(snapshot.checkpoint.as_ref().unwrap().sidecars.len(), 1);

        let checkpoint = write(&log, &snapshot).unwrap();

        assert_eq!(
            named(&log, &checkpoint),
            ["add a0", "remove r0", "add s0", "remove s1", "add a4"]
        );
    }

    /// Each sidecar of `checkpoint`: its path, and the paths of its file actions.
    fn in_sidecars(log: &Log, checkpoint: &Checkpoint) -> Vec<(String, Vec<String>)> {
        let paths = |row: &Value| {
            let action = row.as_object().unwrap().values().next().unwrap();
            action["path"].as_str().unwrap().to_string()
        };
        (checkpoint.sidecars.iter())
            .map(|s| {
                let rows = parquet_rows(log.get(&sidecar_name(&s.path)).unwrap().unwrap().0);
                (s.path.clone(), rows.iter().map(paths).collect())
            })
            .collect()
    }

    const V2: (&str, &str) = ("delta.checkpointPolicy", "v2");

    #[test]
    fn a_table_that_asks_for_v2_checkpoints_has_its_file_actions_in_sidecars() {
        let (_, log) = table();
        create(&log, &[V2], &["a0"]);
        commit(&log, 1, &[remove("r1", now_millis())]);
        ours(&log, 2, &["a2"]);

        let checkpoint = write(&log, &load(&log)).unwrap();

        let name = "00000000000000000002.checkpoint.parquet";
        assert_eq!(checkpoint.files[0].name, name);
        let top = parquet_rows(log.get(name).unwrap().unwrap().0);
        let kinds: Vec<&String> = top.iter().flat_map(|row| row.as_object().unwrap().keys()).collect();
        assert_eq!(kinds, ["checkpointMetadata", "protocol", "metaData", "txn", "sidecar"]);
        assert_eq!(top[0], json!({"checkpointMetadata": {"version": 2}}));
        let sidecar = &checkpoint.sidecars[0];
        let size = log.get(&sidecar_name(&sidecar.path)).unwrap().unwrap().0.len() as i64;
        assert_eq!(top[4]["sidecar"]["path"], json!(sidecar.path));
        assert_eq!(top[4]["sidecar"]["sizeInBytes"], json!(size));
        let paths = ["a0", "r1", "a2"].map(str::to_string).to_vec();
        assert_eq!(in_sidecars(&log, &checkpoint), [(sidecar.path.clone(), paths)]);
        let last = last_checkpoint_file(&log);
        let bytes = checkpoint.files[0].size as i64 + size;
        assert_eq!(last, json!({"version": 2, "size": 8, "sizeInBytes": bytes}));
        assert_eq!(load(&log).checkpoint.unwrap().sidecars, checkpoint.sidecars);
    }

    #[test]
    fn a_table_without_the_v2_feature_or_without_the_v2_policy_has_a_classic_checkpoint() {
        for (feature, config) in [
            (false, &[V2][..]),
            (true, &[]),
            (true, &[("delta.checkpointPolicy", "classic")]),
        ] {
            let (_, log) = table();
            create(&log, config, &["a0"]);
            let mut snapshot = load(&log);
            if !feature {
                snapshot.protocol.reader_features = None;
            }

            let checkpoint = write(&log, &snapshot).unwrap();

            assert!(checkpoint.sidecars.is_empty());
            let rows = file_rows(&log, &checkpoint);
            assert!(rows.iter().all(|row| row.get("checkpointMetadata").is_none()));
            assert_eq!(named(&log, &checkpoint), ["add a0"]);
        }
    }

    #[test]
    fn a_full_sidecar_with_no_change_is_kept_and_the_others_are_written_again() {
        let (_, log) = table();
        // Each sidecar is full after its first batch.
        let write = |version| {
            let checkpoint = write_split(&log, &load(&log), 1).unwrap();
            assert_eq!(checkpoint.version, version);
            in_sidecars(&log, &checkpoint)
        };
        create(&log, &[V2], &["a0", "b0"]);
        let first = write(0);
        ours(&log, 1, &["a1"]);
        let second = write(1);
        commit(&log, 2, &[remove("b0", now_millis())]);
        let third = write(2);

        assert_eq!(second[0], first[0]);
        assert_eq!(second[1].1, ["a1"]);
        assert_eq!(third[0], second[1]);
        assert_eq!(third[1].1, ["a0"]);
        assert_eq!(third[2].1, ["b0"]);
        let last = last_checkpoint_file(&log);
        // Four actions of the table's state, three sidecars and the three file actions in them.
        assert_eq!(last["size"], 10);

        let merged = super::write(&log, &load(&log), Compression::Snappy).unwrap();
        assert_eq!(merged.sidecars.len(), 1, "small sidecars are merged");
        assert_eq!(named(&log, &merged), ["add a1", "add a0", "remove b0"]);
    }

    #[test]
    fn a_full_sidecar_with_typed_statistics_and_partition_values_of_any_type_is_kept() {
        let (_, log) = table();
        let mut a1 = add_with(
            "a1",
            Some(&json!({"numRecords": 1, "minValues": {"col-n": 1, "col-price": 1.5,
            "col-at": "2026-01-01T00:00:00.000Z", "col-s": {"col-x": 1}}})),
        );
        a1["add"]["partitionValues"] = json!({"col-day": "2026-01-01"});
        create_typed(&log, &[V2, ("delta.checkpoint.writeStatsAsStruct", "true")], &[a1]);
        let first = write_split(&log, &load(&log), 1).unwrap();
        ours(&log, 1, &[]);

        let second = write_split(&log, &load(&log), 1).unwrap();

        let typed = &file_rows(&log, &second)[5]["add"]["stats_parsed"]["minValues"];
        assert!(typed["col-at"].is_string(), "{typed}");
        assert_eq!((second.version, second.sidecars), (1, first.sidecars));
    }

    #[test]
    fn a_sidecar_with_statistics_in_another_form_is_written_again() {
        let (_, log) = table();
        let stats = json!({"numRecords": 1});
        create(&log, &[V2], &[]);
        commit(&log, 1, &[add_with("a1", Some(&stats))]);
        let first = write_split(&log, &load(&log), 1).unwrap();
        let config = [V2, ("delta.checkpoint.writeStatsAsStruct", "true")];
        commit(&log, 2, &[json!({"metaData": metadata_json(&config)})]);

        let second = write_split(&log, &load(&log), 1).unwrap();

        assert_ne!(second.sidecars, first.sidecars);
        let rows = file_rows(&log, &second);
        assert_eq!(rows.last().unwrap()["add"]["stats_parsed"], stats);
    }

    #[test]
    fn a_sidecar_no_checkpoint_names_is_deleted_a_day_after_the_midnight_that_follows_it() {
        let keep_log = ("delta.enableExpiredLogCleanup", "false");
        for (config, days, deleted) in [(&[V2][..], 1, false), (&[V2], 2, true), (&[V2, keep_log], 2, false)] {
            let (store, log) = table();
            create(&log, config, &["a0"]);
            let fit = Fit::of(load(&log)).unwrap();
            let checkpoint = write(&log, fit.snapshot()).unwrap();
            let theirs = put_parquet(&log, &sidecar_name("theirs.parquet"), &[add("a0")]);
            let lines = [
                json!({"checkpointMetadata": {"version": 0}}),
                json!({"sidecar": {"path": "theirs.parquet", "sizeInBytes": theirs.size, "modificationTime": 1}}),
            ];
            let body: Vec<String> = lines.iter().map(Value::to_string).collect();
            let uuid_named = "00000000000000000000.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json";
            log.put(uuid_named, body.join("\n").into_bytes()).unwrap();
            put_parquet(&log, &sidecar_name("orphan.parquet"), &[add("a0")]);
            put_parquet(&log, "_sidecars_backup/x.parquet", &[add("a0")]);
            for name in listing(&log) {
                store.aged.lock().insert(log.path(&name).unwrap().to_string(), days);
            }

            assert_eq!(sweep_sidecars(&log, &fit), Ok(deleted as usize));

            let left = listing(&log);
            assert!(left.contains(&"_sidecars_backup/x.parquet".to_string()));
            assert_eq!(
                !left.contains(&sidecar_name("orphan.parquet")),
                deleted,
                "{config:?} {days}"
            );
            assert!(left.contains(&theirs.name));
            assert!(left.contains(&sidecar_name(&checkpoint.sidecars[0].path)));
        }
    }

    /// The commit that makes a table whose checkpoints hold statistics as `config` says. It is partitioned by `day`,
    /// and the log maps its columns to physical names.
    fn create_typed(log: &Log, config: &[(&str, &str)], adds: &[Value]) {
        let field = |id: usize, name: &str, ty: Value| {
            json!({"name": name, "type": ty, "nullable": true, "metadata": {
                "delta.columnMapping.id": id, "delta.columnMapping.physicalName": format!("col-{name}")}})
        };
        let inner = json!({"type": "struct", "fields": [field(1, "x", json!("integer"))]});
        let fields = [
            field(2, "day", json!("date")),
            field(3, "n", json!("long")),
            field(4, "at", json!("timestamp")),
            field(5, "price", json!("decimal(10,2)")),
            field(6, "ok", json!("boolean")),
            field(7, "s", inner),
        ];
        let mut metadata = metadata_json(config);
        metadata["schemaString"] = json!(json!({"type": "struct", "fields": fields}).to_string());
        metadata["partitionColumns"] = json!(["day"]);
        metadata["configuration"]["delta.columnMapping.mode"] = json!("name");
        let mut protocol = protocol();
        for features in ["readerFeatures", "writerFeatures"] {
            let features = protocol["protocol"][features].as_array_mut().unwrap();
            features.push(json!("columnMapping"));
        }
        let lines = [protocol, json!({"metaData": metadata}), txn(ME, 0)];
        commit(log, 0, &[&lines[..], adds].concat());
    }

    /// An add of `path` with `stats`, on the first day of 2026.
    fn add_with(path: &str, stats: Option<&Value>) -> Value {
        let mut add = add(path);
        add["add"]["partitionValues"] = json!({"col-day": "2026-01-01"});
        if let Some(stats) = stats {
            add["add"]["stats"] = json!(stats.to_string());
        }
        add
    }

    /// Statistics of a file of the table `create_typed` makes, as a checkpoint's `stats_parsed` reads as JSON.
    fn typed_statistics() -> Value {
        let bounds = |n: i64, at: &str| json!({"col-n": n, "col-at": at, "col-price": 12.5, "col-s": {"col-x": n}});
        json!({
            "numRecords": 3,
            "tightBounds": true,
            "minValues": bounds(1, "2026-01-01T00:00:00Z"),
            "maxValues": bounds(2, "2026-01-01T00:00:00.001Z"),
            "nullCount": {"col-n": 0, "col-at": 1, "col-price": 0, "col-ok": 2, "col-s": {"col-x": 0}},
        })
    }

    #[test]
    fn a_checkpoint_holds_statistics_as_the_table_says_and_the_next_one_carries_them() {
        let forms = [
            (None, None),
            (Some("true"), Some("true")),
            (Some("false"), Some("true")),
            (Some("false"), None),
        ];
        for (as_json, as_struct) in forms {
            let config: Vec<(&str, &str)> = [
                ("delta.checkpoint.writeStatsAsJson", as_json),
                ("delta.checkpoint.writeStatsAsStruct", as_struct),
            ]
            .into_iter()
            .filter_map(|(key, value)| Some((key, value?)))
            .collect();
            let (_, log) = table();
            let stats = typed_statistics();
            create_typed(
                &log,
                &config,
                &[add_with("with", Some(&stats)), add_with("without", None)],
            );
            let mut snapshot = load(&log);

            for round in ["from the log", "from the checkpoint before"] {
                let checkpoint = write(&log, &snapshot).unwrap();
                let rows = file_rows(&log, &checkpoint);
                let adds: Vec<&Value> = rows.iter().filter_map(|row| row.get("add")).collect();
                let case = format!("{config:?} {round}");
                let (json, typed) = (as_json != Some("false"), as_struct.is_some());
                let held = |of: &Value| serde_json::from_str::<Value>(of.as_str()?).ok();
                assert_eq!(held(&adds[0]["stats"]), json.then(|| stats.clone()), "{case}");
                assert_eq!(adds[0].get("stats_parsed"), typed.then_some(&stats), "{case}");
                let day = json!({"col-day": "2026-01-01"});
                for add in &adds {
                    assert_eq!(add.get("partitionValues_parsed"), typed.then_some(&day), "{case}");
                }
                assert_eq!(
                    (adds[1].get("stats"), adds[1].get("stats_parsed")),
                    (None, None),
                    "{case}"
                );

                snapshot.checkpoint = Some(checkpoint);
                let mut live = Vec::new();
                for_each_live(&log, &snapshot, |file, add| {
                    live.push((file.path, held(&add["stats"])));
                    Ok(())
                })
                .unwrap();
                let read = (json || typed).then(|| stats.clone());
                assert_eq!(
                    live,
                    [("with".to_string(), read), ("without".to_string(), None)],
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn a_boolean_columns_typed_statistics_are_its_null_count_alone() {
        let (_, log) = table();
        create_typed(&log, &[], &[]);
        let fields = schema::typed_fields(&load(&log)).unwrap();
        let Arrow::Struct(statistics) = fields.last().unwrap().data_type() else {
            panic!("the statistics are a struct")
        };
        let of_ok: Vec<_> = (statistics.iter())
            .filter(|s| matches!(s.data_type(), Arrow::Struct(columns) if columns.find("col-ok").is_some()))
            .map(|s| s.name().as_str())
            .collect();
        assert_eq!(of_ok, ["nullCount"]);
    }

    /// `day` partitions the table, so it is not one of the two columns indexed.
    #[test]
    fn typed_statistics_are_of_the_columns_that_take_statistics() {
        for (config, expected) in [
            (
                &[("delta.dataSkippingNumIndexedCols", "2")][..],
                vec!["col-n", "col-at"],
            ),
            (&[("delta.dataSkippingStatsColumns", "s")], vec!["col-s"]),
            (
                &[("delta.dataSkippingStatsColumns", "`At`, `s`.`X`")],
                vec!["col-at", "col-s"],
            ),
            (
                &[
                    ("delta.dataSkippingNumIndexedCols", "1"),
                    ("smeltr.sortOrder", r#"[["col-ok"]]"#),
                ],
                vec!["col-n", "col-ok"],
            ),
        ] {
            let (_, log) = table();
            create_typed(&log, config, &[]);
            let fields = schema::typed_fields(&load(&log)).unwrap();
            let statistics = fields.last().unwrap().data_type();
            let Arrow::Struct(statistics) = statistics else {
                panic!("the statistics are a struct")
            };
            let (_, counts) = statistics.find("nullCount").unwrap();
            let Arrow::Struct(counts) = counts.data_type() else {
                panic!("the null counts are a struct")
            };
            let names: Vec<&str> = counts.iter().map(|count| count.name().as_str()).collect();
            assert_eq!(names, expected, "{config:?}");
        }
    }

    #[test]
    fn typed_statistics_alone_are_kept_only_of_the_columns_that_still_take_statistics() {
        let (_, log) = table();
        let config = [
            ("delta.checkpoint.writeStatsAsJson", "false"),
            ("delta.checkpoint.writeStatsAsStruct", "true"),
        ];
        create_typed(&log, &config, &[add_with("p0", Some(&typed_statistics()))]);
        let mut snapshot = load(&log);
        snapshot.checkpoint = Some(write(&log, &snapshot).unwrap());
        (snapshot.metadata.configuration).insert("delta.dataSkippingNumIndexedCols".into(), "1".into());

        let mut live = Vec::new();
        for_each_live(&log, &snapshot, |_, add| {
            live.push(serde_json::from_str::<Value>(add["stats"].as_str().unwrap()).unwrap());
            Ok(())
        })
        .unwrap();
        let next = write(&log, &snapshot).unwrap();

        let kept = json!({
            "numRecords": 3,
            "tightBounds": true,
            "minValues": {"col-n": 1},
            "maxValues": {"col-n": 2},
            "nullCount": {"col-n": 0},
        });
        assert_eq!(live, std::slice::from_ref(&kept));
        let rows = file_rows(&log, &next);
        let add = rows.iter().find_map(|row| row.get("add")).unwrap();
        assert_eq!((add.get("stats"), &add["stats_parsed"]), (None, &kept));
    }

    #[test]
    fn a_statistic_or_partition_value_not_of_its_columns_type_leaves_only_that_one_out() {
        let (_, log) = table();
        let mut wrong = typed_statistics();
        wrong["maxValues"]["col-at"] = json!("yesterday");
        let mut undated = add_with("wrong", Some(&wrong));
        undated["add"]["partitionValues"]["col-day"] = json!("someday");
        let stats = typed_statistics();
        let config = [("delta.checkpoint.writeStatsAsStruct", "true")];
        let [cut_short, half_a_character] = [
            ("cut short", r#"{"numRecords":3"#),
            ("half a character", r#"{"numRecords":3,"note":"\ud800"}"#),
        ]
        .map(|(path, text)| {
            let mut no_json = add_with(path, None);
            no_json["add"]["stats"] = json!(text);
            no_json
        });
        let right = add_with("right", Some(&stats));
        create_typed(&log, &config, &[right, undated, cut_short, half_a_character]);
        // Arrow reads a zone by its name in the tests, but not in smeltr.
        let typed = format!("{:?}", schema::typed_fields(&load(&log)).unwrap());
        assert!(typed.contains("+00:00") && !typed.contains("UTC"), "{typed}");

        let checkpoint = write(&log, &load(&log)).unwrap();

        let rows = file_rows(&log, &checkpoint);
        let adds: Vec<&Value> = rows.iter().filter_map(|row| row.get("add")).collect();
        assert_eq!(adds[0]["stats_parsed"], stats);
        let mut kept = stats.clone();
        kept["maxValues"].as_object_mut().unwrap().remove("col-at");
        assert_eq!(adds[1]["stats_parsed"], kept);
        assert_eq!(adds[2].get("stats_parsed"), None);
        assert_eq!(adds[3].get("stats_parsed"), None);
        assert_eq!(adds[1]["partitionValues_parsed"], json!({}));
        assert_eq!(adds[1]["stats"], json!(wrong.to_string()));
    }

    /// A checkpoint of another writer that holds statistics only typed. Its timestamps name their zone, a bound of
    /// `price` is of another type than the column, and `unknown` is no column of the table.
    #[test]
    fn a_checkpoints_add_of_another_shape_is_read_by_the_names_of_its_fields() {
        let (_, log) = table();
        let at = TimestampMillisecondArray::from(vec![1]).with_timezone("UTC");
        let bounds: Vec<(&str, ArrayRef)> = vec![
            ("col-at", Arc::new(at)),
            ("col-price", Arc::new(Date32Array::from(vec![1]))),
            ("unknown", Arc::new(Decimal128Array::from(vec![1]))),
        ];
        let stats: Vec<(&str, ArrayRef)> = vec![
            ("numRecords", Arc::new(Int64Array::from(vec![4]))),
            ("minValues", Arc::new(StructArray::try_from(bounds).unwrap())),
        ];
        let stats: ArrayRef = Arc::new(StructArray::try_from(stats).unwrap());
        let adds: Vec<(&str, ArrayRef)> = vec![
            ("size", Arc::new(Int32Array::from(vec![3]))),
            ("path", Arc::new(StringArray::from(vec!["p0"]))),
            ("partitionValues_parsed", stats.clone()),
            ("stats_parsed", stats),
        ];
        let adds: ArrayRef = Arc::new(StructArray::try_from(adds).unwrap());
        let theirs = RecordBatch::try_from_iter([("add", adds)]).unwrap();
        create_typed(&log, &[], &[]);
        let mut snapshot = load(&log);
        snapshot.checkpoint = Some(Checkpoint {
            version: 0,
            files: vec![put_batch(&log, "theirs.parquet", &theirs)],
            sidecars: Vec::new(),
        });

        let mut live = Vec::new();
        for_each_live(&log, &snapshot, |file, add| {
            live.push((file.size, add));
            Ok(())
        })
        .unwrap();
        let carried = write(&log, &snapshot).unwrap();

        let stats = r#"{"numRecords":4,"minValues":{"col-at":"1970-01-01T00:00:00.001Z"}}"#;
        let add = json!({"size": 3, "path": "p0", "stats": stats});
        assert_eq!(live, [(3, add.clone())]);
        assert_eq!(file_rows(&log, &carried).last(), Some(&json!({"add": add})));
    }

    #[test]
    fn a_checkpoints_path_not_marked_as_text_is_read_as_text_and_one_that_is_no_text_is_refused() {
        for (path, read) in [(&b"p0"[..], Some("p0")), (&b"\xff"[..], None)] {
            let (_, log) = table();
            create(&log, &[], &[]);
            let adds: Vec<(&str, ArrayRef)> = vec![
                ("size", Arc::new(Int64Array::from(vec![3]))),
                ("path", Arc::new(BinaryArray::from(vec![path]))),
            ];
            let adds: ArrayRef = Arc::new(StructArray::try_from(adds).unwrap());
            let theirs = RecordBatch::try_from_iter([("add", adds)]).unwrap();
            let mut snapshot = load(&log);
            snapshot.checkpoint = Some(Checkpoint {
                version: 0,
                files: vec![put_batch(&log, "theirs.parquet", &theirs)],
                sidecars: Vec::new(),
            });

            let mut paths = Vec::new();
            let done = for_each_live(&log, &snapshot, |file, _| {
                paths.push(file.path);
                Ok(())
            });

            assert_eq!(paths, Vec::from_iter(read));
            match done {
                Ok(()) => assert!(read.is_some(), "a path that is no text was read"),
                Err(why) => assert!(
                    why.starts_with("cannot read file column of type Binary as Utf8: "),
                    "{why}"
                ),
            }
        }
    }

    #[test]
    fn a_checkpoint_in_parts_is_read_whole_and_one_missing_a_part_is_passed_over() {
        let (_, log) = table();
        create(&log, &[], &[]);
        for version in 1..=4 {
            ours(&log, version, &[&format!("a{version}")]);
        }
        put_parquet(
            &log,
            "00000000000000000002.checkpoint.0000000001.0000000002.parquet",
            &[protocol(), add("p0")],
        );
        put_parquet(
            &log,
            "00000000000000000002.checkpoint.0000000002.0000000002.parquet",
            &[json!({"metaData": metadata_json(&[])}), txn(ME, 2), add("p1")],
        );
        // Part 1 of 2 at version 3 is all there is of that one.
        put_parquet(
            &log,
            "00000000000000000003.checkpoint.0000000001.0000000002.parquet",
            &[protocol()],
        );
        let snapshot = load(&log);
        let last = snapshot.checkpoint.as_ref().unwrap();
        assert_eq!((last.version, last.files.len()), (2, 2));
        assert_eq!(snapshot.version, 4);
        assert_eq!(snapshot.our_version(), Some(4));

        let checkpoint = write(&log, &snapshot).unwrap();

        assert_eq!(named(&log, &checkpoint), ["add p0", "add p1", "add a3", "add a4"]);
    }

    #[test]
    fn a_later_checkpoint_keeps_its_place_in_last_checkpoint() {
        let (_, log) = table();
        create(&log, &[], &["a0"]);
        ours(&log, 1, &["a1"]);
        let early = load(&log);
        ours(&log, 2, &["a2"]);
        write(&log, &load(&log)).unwrap();

        write(&log, &early).unwrap();

        let last = last_checkpoint_file(&log);
        assert_eq!(last["version"], 2);
    }

    #[test]
    fn a_snapshot_whose_next_commit_cleanup_deleted_reads_the_table_again_from_the_later_checkpoint() {
        let (_, log) = table();
        create(&log, &[], &["a0"]);
        let mut behind = load(&log);
        ours(&log, 1, &["a1"]);
        ours(&log, 2, &["a2"]);
        write(&log, &load(&log)).unwrap();
        log.delete(&commit_name(1)).unwrap();

        behind.advance(&log).unwrap();
        assert_eq!((behind.version, behind.our_version()), (2, Some(2)));
    }

    #[test]
    fn a_snapshot_behind_a_cleaned_up_commit_reads_the_later_checkpoint_though_commits_after_it_remain() {
        let (_, log) = table();
        create(&log, &[], &["a0"]);
        let mut behind = load(&log);
        ours(&log, 1, &["a1"]);
        ours(&log, 2, &["a2"]);
        ours(&log, 3, &["a3"]);
        write(&log, &load(&log)).unwrap();
        log.delete(&commit_name(1)).unwrap();

        behind.advance(&log).unwrap();
        assert_eq!((behind.version, behind.our_version()), (3, Some(3)));
    }

    #[test]
    fn a_file_action_of_the_wrong_type_is_refused() {
        let mut rows = Rows::default();
        rows.push("add", json!({"path": 1, "size": "x"}));
        let why = rows.take(&COLUMNS).unwrap_err();
        assert!(
            why.starts_with("Delta log contains a value with an invalid type: "),
            "{why}"
        );
        assert!(why.contains("'path'"), "{why}");
    }

    fn string_map() -> Arrow {
        let entries = Fields::from(vec![
            Field::new("key", Arrow::Utf8, false),
            Field::new("value", Arrow::Utf8, true),
        ]);
        Arrow::Map(Arc::new(Field::new("key_value", Arrow::Struct(entries), false)), false)
    }

    #[test]
    fn a_parquet_top_level_checkpoint_gives_its_actions() {
        let (_, log) = table();
        let rows = 5;
        let only = |at: usize| (0..rows).map(|r| r == at).collect::<Vec<bool>>();
        let mut features = ListBuilder::new(StringBuilder::new());
        features.values().append_value("v2Checkpoint");
        features.append(true);
        for _ in 1..rows {
            features.append_null();
        }
        let features = features.finish();
        let protocol_fields = Fields::from(vec![
            Field::new("minReaderVersion", Arrow::Int32, true),
            Field::new("minWriterVersion", Arrow::Int32, true),
            Field::new("writerFeatures", features.data_type().clone(), true),
        ]);
        let protocol = StructArray::new(
            protocol_fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(3), None, None, None, None])),
                Arc::new(Int32Array::from(vec![Some(7), None, None, None, None])),
                Arc::new(features),
            ],
            Some(NullBuffer::from(only(0))),
        );
        let metadata_type = Arrow::Struct(Fields::from(vec![
            Field::new("id", Arrow::Utf8, true),
            Field::new(
                "format",
                Arrow::Struct(Fields::from(vec![
                    Field::new("provider", Arrow::Utf8, true),
                    Field::new("options", string_map(), true),
                ])),
                true,
            ),
            Field::new("schemaString", Arrow::Utf8, true),
            Field::new("createdTime", Arrow::Int64, true),
            Field::new("configuration", string_map(), true),
        ]));
        let txn_type = Arrow::Struct(Fields::from(vec![
            Field::new("appId", Arrow::Utf8, true),
            Field::new("version", Arrow::Int64, true),
            Field::new("lastUpdated", Arrow::Int64, true),
        ]));
        let sidecar_type = Arrow::Struct(Fields::from(vec![
            Field::new("path", Arrow::Utf8, true),
            Field::new("sizeInBytes", Arrow::Int64, true),
            Field::new("modificationTime", Arrow::Int64, true),
            Field::new("tags", string_map(), true),
        ]));
        let checkpoint_type = Arrow::Struct(Fields::from(vec![Field::new("version", Arrow::Int64, true)]));
        let column = |at: usize, value: Value, to: &Arrow| {
            let values: Vec<String> = (0..rows)
                .map(|r| json!({"value": (r == at).then_some(&value)}).to_string())
                .collect();
            let schema = ArrowSchema::new(vec![Field::new("value", to.clone(), true)]);
            from_json(&values, Arc::new(schema), false).unwrap().column(0).clone()
        };
        let meta = metadata_json(&[("delta.checkpointInterval", "5")]);
        let sidecar =
            json!({"path": "s.parquet", "sizeInBytes": 100, "modificationTime": 7, "tags": {"numActions": "3"}});
        let columns: Vec<ArrayRef> = vec![
            Arc::new(protocol),
            column(1, meta, &metadata_type),
            column(2, json!({"appId": ME, "version": 3, "lastUpdated": 11}), &txn_type),
            column(3, sidecar.clone(), &sidecar_type),
            column(4, json!({"version": 3}), &checkpoint_type),
        ];
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("protocol", Arrow::Struct(protocol_fields), true),
            Field::new("metaData", metadata_type, true),
            Field::new("txn", txn_type, true),
            Field::new("sidecar", sidecar_type, true),
            Field::new("checkpointMetadata", checkpoint_type, true),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let size = bytes.len() as u64;
        let name = format!("{:020}.checkpoint.{}.parquet", 3, super::super::log::uuid());
        log.put(&name, bytes).unwrap();

        let actions = top_level(&log, &name, size).unwrap();

        assert_eq!(actions.len(), 5);
        let Action::Protocol(p) = &actions[0] else {
            panic!("{:?} is no protocol", actions[0])
        };
        assert_eq!((p.min_reader_version, p.min_writer_version), (3, 7));
        assert_eq!(p.writer_features, Some(vec!["v2Checkpoint".to_string()]));
        let Action::Metadata(m) = &actions[1] else {
            panic!("{:?} is no metaData", actions[1])
        };
        assert_eq!(**m, metadata(&[("delta.checkpointInterval", "5")]));
        let Action::Txn(t) = &actions[2] else {
            panic!("{:?} is no txn", actions[2])
        };
        assert_eq!((t.app_id.as_str(), t.version, t.last_updated), (ME, 3, Some(11)));
        let Action::Sidecar(s) = &actions[3] else {
            panic!("{:?} is no sidecar", actions[3])
        };
        assert_eq!(serde_json::to_value(s).unwrap(), sidecar);
        assert!(matches!(&actions[4], Action::CheckpointMetadata(c) if c.version == 3));

        let snapshot = load(&log);
        assert_eq!(snapshot.version, 3);
        assert_eq!(snapshot.txns[ME].version, 3);
        let checkpoint = snapshot.checkpoint.unwrap();
        assert_eq!(checkpoint.sidecars, vec![s.clone()]);
        assert_eq!(checkpoint.files.len(), 1);
    }

    #[test]
    fn file_actions_come_back_from_a_checkpoint_as_the_log_had_them() {
        let lines = [
            json!({"add": {
                "path": "day=2026-10-11/part-0.parquet",
                "partitionValues": {"day": "2026-10-11", "host": null},
                "size": 1234,
                "modificationTime": 1_700_000_000_000i64,
                "dataChange": true,
                "deletionVector": {
                    "storageType": "u",
                    "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
                    "offset": 4,
                    "sizeInBytes": 40,
                    "cardinality": 6,
                },
                "baseRowId": 10,
            }}),
            json!({"remove": {
                "path": "day=2026-10-10/part-9.parquet",
                "deletionTimestamp": 1_700_000_000_001i64,
                "dataChange": false,
                "partitionValues": {"day": "2026-10-10"},
                "size": 99,
            }}),
            json!({"add": {"path": "bare.parquet", "partitionValues": {}, "size": 1, "modificationTime": 2, "dataChange": true, "tags": {"k": "v"}}}),
        ];
        let mut rows = Rows::default();
        for l in &lines {
            let Action::File(f) = Action::parse(&l.to_string()).unwrap() else {
                panic!("{l} is no file action")
            };
            rows.push_file(&f);
        }
        let batch = rows.take(&COLUMNS).unwrap();
        for (row, l) in lines.iter().enumerate() {
            let (kind, action) = l.as_object().unwrap().iter().next().unwrap();
            assert_eq!(&to_json(batch.column_by_name(kind).unwrap()).unwrap()[row], action);
        }
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());

        assert_eq!(parquet_rows(bytes), lines);
        let mut rows = Rows::default();
        rows.push("protocol", protocol()["protocol"].clone());
        assert_eq!(
            to_json(rows.take(&COLUMNS).unwrap().column_by_name("protocol").unwrap()).unwrap(),
            [protocol()["protocol"].clone()]
        );
    }

    #[test]
    fn a_retention_is_read_as_an_interval_of_a_count_and_a_unit() {
        let read = |text: &str| retention_ms(&metadata(&[("k", text)]), "k");
        assert_eq!(read("interval 7 days"), Ok(Some(7 * DAY_MS)));
        assert_eq!(read("1 week"), Ok(Some(7 * DAY_MS)));
        assert_eq!(read("interval 2 hours"), Ok(Some(2 * 60 * 60 * 1000)));
        assert_eq!(read("INTERVAL 1 DAY"), Ok(Some(DAY_MS)));
        assert_eq!(read("interval 0 days"), Ok(Some(0)));
        assert_eq!(read("30 seconds"), Ok(Some(30_000)));
        assert_eq!(
            read("interval 365 days 1 hour"),
            Ok(Some(365 * DAY_MS + 60 * 60 * 1000))
        );
        assert!(read("garbage").is_err());
        assert!(read("interval").is_err());
        assert!(read("interval seven days").is_err());
        assert!(read("interval 2 fortnights").is_err());
        assert!(read("interval 1 month").is_err());
        assert!(read("interval 1 day 2").is_err());
        assert_eq!(retention_ms(&metadata(&[]), "k"), Ok(None));
    }

    /// A table of this writer's commits 0 to 6 with checkpoints at 2, 4 and 6, each after its commits have aged, each
    /// cleaning the log when `clean_log`.
    fn three_checkpoints(log: &Log, config: &[(&str, &str)], clean_log: bool) -> Vec<Checkpoint> {
        create(log, config, &["a0"]);
        let mut checkpoints = Vec::new();
        for version in 1..=6 {
            ours(log, version, &[&format!("a{version}")]);
            if version % 2 == 0 {
                // The entries before a checkpoint must be older than the time it is written at.
                std::thread::sleep(Duration::from_millis(5));
                let checkpoint = write(log, &load(log)).unwrap();
                if clean_log {
                    // Cleaned as of the time the checkpoint was written, which is not yet past the retention.
                    let fit = Fit::of(load(log)).unwrap();
                    clean(log, &fit, checkpoint.files[0].modified).unwrap();
                }
                checkpoints.push(checkpoint);
            }
        }
        checkpoints
    }

    #[test]
    fn log_entries_before_the_newest_expired_checkpoint_are_deleted_and_the_table_still_loads() {
        let (_, log) = table();
        let checkpoints = three_checkpoints(&log, &[("delta.logRetentionDuration", "interval 0 days")], true);

        let names = listing(&log);
        let versions: Vec<&str> = names
            .iter()
            .filter(|n| !n.starts_with('_'))
            .map(|n| n.as_str())
            .collect();
        assert_eq!(
            versions,
            [
                checkpoints[1].files[0].name.as_str(),
                &commit_name(4),
                &commit_name(5),
                checkpoints[2].files[0].name.as_str(),
                &commit_name(6),
            ]
        );
        let snapshot = load(&log);
        assert_eq!(snapshot.version, 6);
        assert_eq!(snapshot.checkpoint.unwrap().files[0].name, checkpoints[2].files[0].name);
    }

    #[test]
    fn a_table_that_turns_expired_log_cleanup_off_or_a_writer_that_may_not_clean_keeps_the_whole_log() {
        let expired = ("delta.logRetentionDuration", "interval 0 days");
        let cleanup_off = ("delta.enableExpiredLogCleanup", "false");
        for (config, clean_log) in [(&[expired, cleanup_off][..], true), (&[expired][..], false)] {
            let (_, log) = table();
            let checkpoints = three_checkpoints(&log, config, clean_log);

            let names = listing(&log);
            for version in 0..=6 {
                assert!(names.contains(&commit_name(version)), "commit {version} was deleted");
            }
            for checkpoint in &checkpoints {
                assert!(names.contains(&checkpoint.files[0].name));
            }
        }
    }

    #[test]
    fn an_entry_covers_the_last_version_it_holds() {
        assert_eq!(covered("00000000000000000003.json"), Some(3));
        assert_eq!(covered("00000000000000000003.checkpoint.parquet"), Some(3));
        assert_eq!(
            covered("00000000000000000003.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json"),
            Some(3)
        );
        assert_eq!(
            covered("00000000000000000003.checkpoint.0000000001.0000000002.parquet"),
            Some(3)
        );
        assert_eq!(covered("00000000000000000003.crc"), Some(3));
        assert_eq!(
            covered("00000000000000000003.00000000000000000007.compacted.json"),
            Some(7)
        );
        assert_eq!(covered("_last_checkpoint"), None);
        assert_eq!(covered("_sidecars/00000000000000000003.json"), None);
        assert_eq!(covered("3.json"), None);
    }
}
