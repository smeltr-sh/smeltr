//! The object store destinations -- S3, Google Cloud Storage, Azure Blob Storage and an SFTP directory -- each the
//! file destination (`io::files`) writing into its store, built by [`destination`]: one file open per prefix, and per
//! record for Parquet, Avro and CSV, across batches, finished at the file interval or at its size, and a batch
//! acknowledged once every file holding its rows is finished. Parquet files are written by `files::ParquetFormat`,
//! Avro by `avro::container` and CSV by `io::csv`; NDJSON, a JSON array, text and bytes by `lines::LineFormat`, framed
//! and then compressed as a stream, as CSV's lines are.
//!
//! ```mermaid
//! flowchart LR
//!   R[rows] --> P[partition: prefix, and record for Parquet, Avro and CSV] --> F{format}
//!   F -->|parquet| Q[Parquet row groups]
//!   F -->|avro| A[Avro blocks]
//!   F -->|csv| V[a header, then a line per row]
//!   V --> L
//!   F -->|ndjson, json, text, bytes| L[lines, then the codec]
//!   Q --> M["multipart upload &lt;prefix&gt;&lt;id&gt;.&lt;ext&gt;"]
//!   A --> M
//!   L --> M
//! ```
//!
//! Two objects never share a key, so identical rows written twice are two objects. A batch handed over again after a
//! failure goes into new files, a duplicate where a file holding it had been finished, as for every at-least-once
//! destination.
//!
//! `object_store` signs the requests and finds the host's credentials. Only [`store`] differs by cloud. Its client is
//! async, so each destination runs a small tokio runtime of its own, which the file destination's writer thread waits
//! on.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::memory_bank::{Claim, MemoryGrant, Refused};
use futures_util::StreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsAuthorizer, AwsCredential, AwsCredentialProvider};
use object_store::azure::{AzureAuthorizer, AzureConfigKey, AzureCredentialProvider, MicrosoftAzureBuilder};
use object_store::client::{HttpClient, HttpConnector, HttpRequestBody};
use object_store::gcp::{GcpCredentialProvider, GoogleCloudStorageBuilder};
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, ClientConfigKey, ClientOptions, CredentialProvider, ObjectMeta, ObjectStore,
    ObjectStoreExt,
};
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::avro::container::AvroFormat;
use super::csv::CsvFormat;
use super::files::{
    CommitError, Committer, DataFile, FileConfig, FileDestination, FileFormat, Layout, ParquetFormat, Partition,
    Partitioner, Target, UNKNOWN_RECORD, Writes,
};
use super::http::percent_encode;
use super::lines::LineFormat;
use super::parquet::Schema;
use super::{IoError, OwnedRecord};
use crate::core::column::DataType;
use crate::format::bytes_text::BytesForm;
use crate::format::json_scan::{Next, Reader};
use crate::format::xml_scan::Document;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    AssumedBy, AwsSignIn, AzureAccess, AzureCredential, AzureStore, Cloud, Compression, DestinationConfig, GcsAccess,
    GcsStore, ObjectFormat, ObjectsDestinationConfig, RecordOf, Records, S3Access, S3Store, Tls,
};
use crate::plan::config::OtherKeys;

/// The bucket a table's files are in: each call is bounded by `stall_after`, and what each read holds is counted on
/// `memory`, the account of the destination's egress queue.
#[derive(Clone, Debug)]
pub(crate) struct Objects {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) runtime: Arc<tokio::runtime::Runtime>,
    pub(crate) stall_after: Duration,
    pub(crate) memory: Arc<crate::memory_bank::MemoryAccount>,
    /// A maintenance run's place in line for room on `memory`; None for a destination's own reads and writes.
    pub(crate) room: Option<Arc<crate::sync::Mutex<Room>>>,
}

/// A maintenance run's claim (`memory_bank`, rule 5). When a grant is refused room:
/// 1. The grant notes how much more it asked for.
/// 2. The run gives back what it holds.
/// 3. The run waits with the claim for all it has asked for.
/// 4. The run starts again, taking from the claim's room first.
#[derive(Default)]
pub(crate) struct Room {
    claim: Option<Claim>,
    /// What the run's grants were refused since it last waited.
    refused: usize,
    /// What the claim last waited for.
    asked: usize,
}

impl std::fmt::Debug for Room {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Room").field("asked", &self.asked).finish()
    }
}

impl Objects {
    /// Returns these objects for a maintenance run. The run waits in line for its memory.
    pub(crate) fn maintaining(&self) -> Objects {
        Objects {
            room: Some(Arc::default()),
            ..self.clone()
        }
    }

    /// Sets what `held` holds to `bytes`, as [`MemoryGrant::resize`] does. In a maintenance run it takes from the
    /// claim's room first, and a refusal is noted for [`Objects::waiting`].
    pub(crate) fn resize(&self, held: &mut MemoryGrant, bytes: usize) -> Result<(), String> {
        let (Some(room), Some(more)) = (&self.room, bytes.checked_sub(held.bytes())) else {
            return held.resize(bytes);
        };
        let mut room = room.lock();
        match held.try_take_more_from(room.claim.as_mut(), more) {
            Ok(()) => Ok(()),
            Err(Refused::NoRoom { .. }) => {
                room.refused += more;
                Err(format!("this worker has no memory free for {more} more bytes now"))
            }
            Err(Refused::TooLarge(e)) => Err(e.to_string()),
        }
    }

    /// Takes `bytes` more for `held`, as [`Objects::resize`] does.
    pub(crate) fn take_more(&self, held: &mut MemoryGrant, bytes: usize) -> Result<(), String> {
        self.resize(held, held.bytes() + bytes)
    }

    /// The size and time of the object at `path`, or None when the store holds none.
    pub(crate) fn head(&self, path: &Path) -> Result<Option<ObjectMeta>, String> {
        super::files::wait(&self.runtime, self.stall_after, async {
            match self.store.head(path).await {
                Ok(found) => Ok(Some(found)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
    }

    /// Runs `run`, a step of a maintenance run, and runs it again each time one of its grants was refused room, once
    /// the claim holds all the run has asked for: on a busy worker, waiting in line is what lets the step run at all.
    /// `run` gives back what it holds when it returns. Without a room it runs once.
    pub(crate) fn waiting<T>(&self, mut run: impl FnMut() -> Result<T, String>) -> Result<T, String> {
        let Some(room) = &self.room else {
            return run();
        };
        // `run` may be inside a step that also waits, as writing statistics is inside a compaction. Keep what that outer
        // step was refused, so that it still runs again.
        let mut outer = std::mem::take(&mut *room.lock());
        room.lock().claim = outer.claim.take();
        let ran = loop {
            let ran = run();
            let mut held = room.lock();
            if ran.is_ok() || held.refused == 0 {
                break ran;
            }
            held.asked += std::mem::take(&mut held.refused);
            let (mut claim, need) = (held.claim.take(), held.asked);
            drop(held);
            let waited = self.memory.wait_blocking(&mut claim, need);
            room.lock().claim = claim;
            if let Err(e) = waited {
                break Err(e.to_string());
            }
        };
        // The room the claim still holds goes back to the bank.
        *room.lock() = outer;
        ran
    }
    /// Lists the objects under `prefix` whose keys sort after `after`, in key order, until `more` says to stop. A prefix is
    /// whole path segments: `a/b` holds `a/b/c`, not `a/bc`.
    pub(crate) fn list(
        &self,
        prefix: &Path,
        after: Option<&Path>,
        mut more: impl FnMut(ObjectMeta) -> bool,
    ) -> Result<(), String> {
        let mut stream = match after {
            Some(after) => self.store.list_with_offset(Some(prefix), after),
            None => self.store.list(Some(prefix)),
        };
        let mut ended = false;
        while !ended {
            // A listing comes a page at a time; the entries of one page are taken in order before the next is asked.
            let page = super::files::wait(&self.runtime, self.stall_after, async {
                let mut page = Vec::new();
                while page.len() < 1000 {
                    match stream.next().await {
                        Some(meta) => page.push(meta?),
                        None => {
                            ended = true;
                            break;
                        }
                    }
                }
                Ok::<_, object_store::Error>(page)
            })?;
            // S3 lists in key order, which `more` may rely on.
            if !page.into_iter().all(&mut more) {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Byte ranges of the object at `path`, fetched together, their bytes taken of `held`; Err when the account has no
    /// room for them.
    pub(crate) fn ranges(
        &self,
        path: &Path,
        ranges: &[std::ops::Range<u64>],
        held: &mut MemoryGrant,
    ) -> Result<Vec<Bytes>, String> {
        self.resize(held, fetched_bytes(ranges))
            .map_err(|e| format!("reading {path}: {e}"))?;
        self.fetch(path, ranges)
    }

    /// Byte ranges of the object at `path`, fetched together. The caller counts what they hold
    /// ([`fetched_bytes`]).
    pub(crate) fn fetch(&self, path: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>, String> {
        super::files::wait(&self.runtime, self.stall_after, self.store.get_ranges(path, ranges))
            .map_err(|e| format!("reading {path}: {e}"))
    }

    /// Deletes the object at `path`; an object already gone is not an error.
    pub(crate) fn delete(&self, path: &Path) -> Result<(), String> {
        super::files::wait(&self.runtime, self.stall_after, async {
            match self.store.delete(path).await {
                Err(object_store::Error::NotFound { .. }) => Ok(()),
                other => other,
            }
        })
    }
}

/// The placeholders a configured prefix may hold, each filled from the write time.
const PLACEHOLDERS: [char; 5] = ['Y', 'm', 'd', 'H', 'M'];

/// What S3 takes as an object's storage class.
pub const S3_STORAGE_CLASSES: &[&str] = &[
    "STANDARD",
    "REDUCED_REDUNDANCY",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "GLACIER",
    "GLACIER_IR",
    "DEEP_ARCHIVE",
    "SNOW",
];

/// What Google Cloud Storage takes as an object's storage class.
pub const GCS_STORAGE_CLASSES: &[&str] = &["STANDARD", "NEARLINE", "COLDLINE", "ARCHIVE"];

/// What Azure Blob Storage takes as a blob's access tier.
pub const AZURE_ACCESS_TIERS: &[&str] = &["Hot", "Cool", "Cold", "Archive"];

/// The longest key, in bytes, for every cloud. S3 and Google count bytes; Azure counts characters, which a key of
/// this many bytes never exceeds, so one limit serves all three.
pub(crate) const MAX_KEY_BYTES: usize = 1024;

/// What a key adds after its prefix: the id, a dot, and the longest extension.
const KEY_TAIL_BYTES: usize = 2 * ID_BYTES + 1 + "ndjson.zst".len();

/// Random bytes in an object's id: 128 bits, past any chance of two objects meeting.
const ID_BYTES: usize = 16;

/// Why `prefix` cannot be a destination's prefix, if it cannot: a `%` other than the placeholders, or a key S3 or
/// `object_store` would refuse or rewrite.
pub(crate) fn check_prefix(prefix: &str) -> Result<(), String> {
    let mut chars = prefix.chars();
    while let Some(c) = chars.next() {
        if c == '%' {
            match chars.next() {
                Some(p) if PLACEHOLDERS.contains(&p) => {}
                _ => return Err("a % starts one of %Y %m %d %H %M, and nothing else".to_string()),
            }
        }
    }
    check_literal(&expand(prefix, SystemTime::UNIX_EPOCH))
}

/// Why `prefix`, taken as it stands, cannot start an object key.
fn check_literal(prefix: &str) -> Result<(), String> {
    if prefix.starts_with('/') {
        return Err("a key does not start with /".to_string());
    }
    if prefix.len() + KEY_TAIL_BYTES > MAX_KEY_BYTES {
        return Err(format!(
            "a key is at most {MAX_KEY_BYTES} bytes, and this leaves no room for the object's name"
        ));
    }
    // A complete key, as `object_store` would read it: an empty segment, `.` or `..` is refused there, and the
    // object would be written somewhere other than where the prefix says.
    Path::parse(format!("{prefix}x"))
        .map(|_| ())
        .map_err(|e| format!("it is no key prefix: {e}"))
}

/// `prefix` with each placeholder filled from `at`, UTC. `check_prefix` has refused any other `%`.
fn expand(prefix: &str, at: SystemTime) -> String {
    if !prefix.contains('%') {
        return prefix.to_string();
    }
    let micros = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64);
    let mut out = Vec::with_capacity(prefix.len() + 8);
    crate::ops::timeparse::format_into(micros, prefix, &mut out);
    String::from_utf8(out).expect("a prefix and its placeholders are UTF-8")
}

/// The prefix `row` goes under: its `__destination.prefix` as it stands, else `template` filled from now.
fn prefix_of(template: &str, row: &OwnedRecord) -> Result<String, String> {
    match &row.placement {
        // Taken as it stands: a `%` in row data is data.
        Some(prefix) => {
            check_literal(prefix).map_err(|why| format!("its __destination.prefix {prefix:?} is refused: {why}"))?;
            Ok(prefix.clone())
        }
        None => Ok(expand(template, SystemTime::now())),
    }
}

/// The name a destination on `cloud` goes by in errors and thread names.
fn cloud_name(cloud: &Cloud) -> &'static str {
    match cloud {
        Cloud::S3(_) => "s3",
        Cloud::Gcs(_) => "gcs",
        Cloud::Azure(_) => "azure blob",
        Cloud::Sftp(_) => "sftp",
    }
}

/// What every object is written with: its content type, and `storage_class`, the bucket's default when `None`.
fn attributes(content_type: &'static str, storage_class: Option<&str>) -> Attributes {
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, AttributeValue::from(content_type));
    if let Some(class) = storage_class {
        attributes.insert(Attribute::StorageClass, AttributeValue::from(class.to_string()));
    }
    attributes
}

/// What an object's key ends with.
fn extension(format: &ObjectFormat, compression: Compression) -> String {
    let format = match format {
        ObjectFormat::Parquet { .. } => return "parquet".into(),
        ObjectFormat::Avro { .. } => return "avro".into(),
        ObjectFormat::Ndjson => "ndjson",
        ObjectFormat::Csv { .. } => "csv",
        ObjectFormat::Json => "json",
        ObjectFormat::Text { .. } => "txt",
        ObjectFormat::Bytes { .. } => "raw",
    };
    match compression {
        Compression::None => format.into(),
        Compression::Gzip(_) => format!("{format}.gz"),
        Compression::Snappy => format!("{format}.sz"),
        Compression::Lz4(_) => format!("{format}.lz4"),
        Compression::Zstd(_) => format!("{format}.zst"),
    }
}

/// An object's content type. Parquet and Avro compress inside the file, so their types never name the codec.
fn content_type(format: &ObjectFormat, compression: Compression) -> &'static str {
    match (format, compression) {
        (ObjectFormat::Parquet { .. }, _) => "application/vnd.apache.parquet",
        (ObjectFormat::Avro { .. }, _) => "application/avro",
        (_, Compression::Gzip(_)) => "application/gzip",
        (_, Compression::Snappy) => "application/x-snappy-framed",
        (_, Compression::Lz4(_)) => "application/x-lz4",
        (_, Compression::Zstd(_)) => "application/zstd",
        (ObjectFormat::Ndjson, Compression::None) => "application/x-ndjson",
        (ObjectFormat::Json, Compression::None) => "application/json",
        (ObjectFormat::Csv { .. }, Compression::None) => "text/csv; charset=utf-8",
        (ObjectFormat::Text { .. }, Compression::None) => "text/plain; charset=utf-8",
        (ObjectFormat::Bytes { .. }, Compression::None) => "application/octet-stream",
    }
}

/// The key of the object `id` under `prefix`.
fn key_of(prefix: &str, id: &str, extension: &str) -> String {
    format!("{prefix}{id}.{extension}")
}

/// Opens destination `d` with its kind's settings `c`, on an object store client and a runtime that it owns; it names
/// itself `d` in its log lines. `secrets` holds the credentials the client signs with. `records` is what
/// each route writes, which the formats that write columns need.
pub(crate) fn open(
    c: &ObjectsDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    records: Option<&Records>,
    secrets: &HeldSecrets,
) -> Result<Box<dyn super::Destination>, IoError> {
    let runtime = runtime()?;
    let store = store(c, d, secrets, &runtime)?;
    Ok(Box::new(
        destination(c, d, account, records, store, runtime).map_err(IoError::transient)?,
    ))
}

/// Destination `d` with its kind's settings `config`: the file destination writing its files into `store`, whose
/// requests run on `runtime`. `records` is what a Parquet, Avro or CSV destination writes, route by route
/// (`CompiledTopology::records`); a row from a route not in it is refused. The line formats write every route's rows
/// alike and do not read it.
pub fn destination(
    config: &ObjectsDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    records: Option<&Records>,
    store: Arc<dyn ObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
) -> Result<FileDestination, String> {
    let (format, part_of) = format(config, records)?;
    let layout = Layout {
        format,
        partitioner: Arc::new(ObjectsPartitioner {
            prefix: config.prefix.clone(),
            part_of,
        }),
    };
    let committer = Box::new(ObjectsCommitter {
        extension: extension(&config.format, config.compression),
    });
    let bucket = Target::new(layout, None, store, committer, config.max_object_bytes);
    let attributes = attributes(
        content_type(&config.format, config.compression),
        config.storage_class.as_deref(),
    );
    let files = FileConfig {
        attributes,
        ..FileConfig::new(d, config.file_interval, config.in_flight)
    };
    Ok(FileDestination::new(
        cloud_name(&config.cloud),
        &d.name,
        files,
        Writes::One(bucket),
        runtime,
        account.clone(),
    ))
}

/// The format `config`'s files are written in, and for Parquet, Avro and CSV each route's record as its index in the
/// format's schemas (`ObjectsPartitioner::part_of`).
fn format(
    config: &ObjectsDestinationConfig,
    records: Option<&Records>,
) -> Result<(Arc<dyn FileFormat>, Option<PartOf>), String> {
    // Records of one record type share its files.
    let mut types: Vec<&DataType> = Vec::new();
    let mut part_of = HashMap::new();
    for (&of, record) in records.into_iter().flatten() {
        let at = types.iter().position(|t| *t == record).unwrap_or_else(|| {
            types.push(record);
            types.len() - 1
        });
        part_of.insert(of, at);
    }
    let format: Arc<dyn FileFormat> = match &config.format {
        ObjectFormat::Avro { other_keys } => Arc::new(AvroFormat::new(&types, other_keys, config.compression)?),
        ObjectFormat::Csv { other_keys } => Arc::new(CsvFormat::new(&types, other_keys, config.compression)?),
        ObjectFormat::Parquet {
            native_variants,
            other_keys: OtherKeys::Each,
        } => {
            let routes: Vec<DataType> = types.iter().map(|&t| t.clone()).collect();
            let native = *native_variants;
            let widen = move |i: usize, widened: &DataType| {
                let schema = Schema::route(&routes[i])?.with_keys(widened)?;
                Ok(if native { schema.with_native_variants() } else { schema })
            };
            let options = config.compression.into();
            Arc::new(ParquetFormat::widening(&types, Box::new(widen), options))
        }
        ObjectFormat::Parquet {
            native_variants,
            other_keys,
        } => {
            let mut schemas = (types.into_iter())
                .map(|t| Schema::route(t)?.with_other_keys(other_keys))
                .collect::<Result<Vec<_>, _>>()?;
            if *native_variants {
                schemas = schemas.into_iter().map(Schema::with_native_variants).collect();
            }
            Arc::new(ParquetFormat::new(schemas, config.compression.into()))
        }
        lines => return Ok((Arc::new(LineFormat::new(lines.clone(), config.compression)), None)),
    };
    Ok((format, Some(part_of)))
}

/// A row's partition: the prefix its file goes under, and for Parquet, Avro and CSV its record's part.
struct ObjectsPartitioner {
    /// The configured prefix, before its placeholders are filled.
    prefix: String,
    /// `None` for the line formats, whose files take every route's rows.
    part_of: Option<PartOf>,
}

/// Each record type the destination writes, by whose it is, as its index in the destination's schemas: equal record
/// types share files.
type PartOf = HashMap<RecordOf, usize>;

impl Partitioner for ObjectsPartitioner {
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String> {
        let prefix = prefix_of(&self.prefix, row)?;
        let part = match &self.part_of {
            None => 0,
            Some(part_of) => *(row.record_of.and_then(|of| part_of.get(&of))).ok_or(UNKNOWN_RECORD)?,
        };
        Ok(Partition {
            table: None,
            part,
            path: vec![prefix],
            values: Vec::new(),
        })
    }
}

/// Names every file `<prefix><id>.<extension>`, and has nothing to commit: a finished upload is the object.
struct ObjectsCommitter {
    extension: String,
}

impl Committer for ObjectsCommitter {
    fn file_path(&self, partition: &Partition, id: &str) -> String {
        key_of(&partition.path[0], id, &self.extension)
    }

    fn commit(&mut self, _files: &[DataFile]) -> Result<(), CommitError> {
        Ok(())
    }
}

/// A new object's id: `ID_BYTES` random bytes as lowercase hex.
pub(crate) fn object_id() -> String {
    BytesForm::Hex.text(&crate::crypto::random_bytes(ID_BYTES))
}

/// A runtime of its own for a destination's or a source's client I/O, which its threads wait on.
pub fn runtime() -> Result<Arc<tokio::runtime::Runtime>, IoError> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("objects-io")
        .enable_all()
        .build()
        .map(Arc::new)
        .map_err(|e| IoError::transient(format!("object store: could not start its runtime: {e}")))
}

/// The bucket `config` names, signed with what it says to sign with, over `d`'s TLS. A credential this worker cannot
/// obtain is an error here, never a client that silently signs with something else.
///
/// Every cloud goes through the one [`Connector`], so the same TLS, and plain HTTP only to an address the bundle
/// names as http://.
pub fn store(
    config: &ObjectsDestinationConfig,
    d: &DestinationConfig,
    secrets: &HeldSecrets,
    runtime: &tokio::runtime::Runtime,
) -> Result<Arc<dyn ObjectStore>, IoError> {
    let connector = Connector {
        tls: client_config(d.tls.as_ref(), secrets)?,
    };
    let retry = object_store::RetryConfig {
        retry_timeout: d.stall_after,
        ..object_store::RetryConfig::default()
    };
    // Building does no I/O, but `object_store` expects to be inside a runtime when its client is made.
    let _entered = runtime.enter();
    match &config.cloud {
        Cloud::S3(s3) => self::s3(s3, connector, retry, secrets),
        Cloud::Gcs(gcs) => self::gcs(gcs, connector, retry, secrets),
        Cloud::Azure(azure) => self::azure(azure, connector, retry, secrets),
        // Over SSH, so no connector: load refuses TLS settings on it.
        Cloud::Sftp(sftp) => Ok(Arc::new(super::sftp::Sftp::new(sftp, "", false, secrets)?)),
    }
}

/// Whether `address` is plain HTTP.
fn plain(address: &Option<String>) -> bool {
    address
        .as_deref()
        .is_some_and(|a| a.to_ascii_lowercase().starts_with("http://"))
}

fn s3(
    config: &S3Store,
    connector: Connector,
    retry: object_store::RetryConfig,
    secrets: &HeldSecrets,
) -> Result<Arc<dyn ObjectStore>, IoError> {
    let mut builder = Aws::with_connector(&config.access, connector, retry, secrets)?
        .builder
        .with_bucket_name(&config.bucket);
    if let Some(key) = &config.kms_key_id {
        builder = builder.with_sse_kms_encryption(key);
    }
    let store = builder.build().map_err(|e| IoError::transient(format!("s3: {e}")))?;
    Ok(Arc::new(store))
}

/// The schemes an S3 location is written with.
pub(crate) const S3_SCHEMES: [&str; 3] = ["s3", "s3a", "s3n"];

/// Where a table's files are: a store, and a key in it, as the table writes it: `s3://bucket/key` (or `s3a`, `s3n`),
/// `gs://bucket/key`, or `abfss://container@account.dfs.core.windows.net/key` (or `abfs`, `wasb`, `wasbs`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Location {
    /// The URI up to the key, as the table writes it: `s3a://bucket`.
    root: String,
    /// The same store whichever of its cloud's schemes names it.
    pub(crate) store: Store,
    /// Without a slash at either end. Empty for the store's root.
    pub(crate) key: String,
}

/// A bucket, or an Azure container.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Store {
    S3(String),
    Gcs(String),
    /// `host` is its account's address, `account.dfs.core.windows.net`.
    Azure {
        container: String,
        host: String,
    },
}

impl Location {
    pub(crate) fn parse(uri: &str) -> Result<Location, String> {
        let (scheme, rest) = uri.split_once("://").unwrap_or(("", uri));
        let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
        let store = match scheme {
            "gs" => Store::Gcs(authority.to_string()),
            "abfs" | "abfss" | "wasb" | "wasbs" => {
                let (container, host) = authority.split_once('@').unwrap_or(("", authority));
                Store::Azure {
                    container: container.to_string(),
                    host: host.to_string(),
                }
            }
            s3 if S3_SCHEMES.contains(&s3) => Store::S3(authority.to_string()),
            _ => {
                return Err(format!(
                    "its location {uri:?} is not in S3, Google Cloud Storage or Azure Blob Storage: write it as \
                     s3://bucket/path, gs://bucket/path or abfss://container@account.dfs.core.windows.net/path"
                ));
            }
        };
        match &store {
            Store::S3(bucket) | Store::Gcs(bucket) if bucket.is_empty() => {
                Err(format!("its location {uri:?} names no bucket"))
            }
            Store::Azure { container, host } if container.is_empty() || host.is_empty() => Err(format!(
                "its location {uri:?} names no container and account: write it as \
                 abfss://container@account.dfs.core.windows.net/path"
            )),
            _ => Ok(Location {
                root: format!("{scheme}://{authority}"),
                store,
                key: key.trim_matches('/').to_string(),
            }),
        }
    }

    /// Returns the key `name` under this location.
    pub(crate) fn key(&self, name: &str) -> String {
        match (self.key.is_empty(), name.is_empty()) {
            (true, _) => name.to_string(),
            (false, true) => self.key.clone(),
            (false, false) => format!("{}/{name}", self.key),
        }
    }

    /// Returns the location `name` under this one.
    pub(crate) fn join(&self, name: &str) -> Location {
        Location {
            key: self.key(name),
            ..self.clone()
        }
    }

    /// Returns the URI of `key` in this location's store, written as this location is.
    pub(crate) fn at(&self, key: &str) -> String {
        format!("{}/{key}", self.root)
    }

    /// Returns the URI of `name` under this location.
    pub(crate) fn uri(&self, name: &str) -> String {
        self.at(&self.key(name))
    }

    /// Returns the key of `uri` in this location's store; `Err` when `uri` is in another store.
    pub(crate) fn key_of(&self, uri: &str) -> Result<Path, String> {
        let file = Location::parse(uri)?;
        if file.store != self.store {
            return Err(format!("{uri:?} is in another store than {:?}", self.root));
        }
        Path::parse(&file.key).map_err(|e| format!("{uri:?} is no path: {e}"))
    }

    /// Opens the store this location is in, retrying each request for up to `stall_after`. `grant`, when given, signs
    /// every request. Else S3 is signed as `access` says, and another cloud with the host's credentials.
    /// `access.endpoint` is the store's address in any cloud.
    pub(crate) fn open(
        &self,
        access: &S3Access,
        grant: Option<CatalogGrant>,
        tls: Option<&Tls>,
        stall_after: Duration,
        secrets: &HeldSecrets,
        runtime: &tokio::runtime::Runtime,
    ) -> Result<Arc<dyn ObjectStore>, IoError> {
        let failed = |e: object_store::Error| IoError::transient(format!("{}: {e}", self.root));
        let connector = Connector {
            tls: client_config(tls, secrets)?,
        };
        let retry = object_store::RetryConfig {
            retry_timeout: stall_after,
            ..object_store::RetryConfig::default()
        };
        let _entered = runtime.enter();
        let (credentials, access_point) = match grant {
            Some(grant) => (Some(grant.credentials), grant.access_point),
            None => (None, None),
        };
        let store: Arc<dyn ObjectStore> = match (&self.store, credentials) {
            (Store::S3(bucket), credentials @ (None | Some(Credentials::Aws(_)))) => {
                let mut builder = Aws::with_connector(access, connector, retry, secrets)?
                    .builder
                    .with_bucket_name(bucket);
                if let Some(Credentials::Aws(credentials)) = credentials {
                    builder = builder.with_credentials(credentials);
                }
                if let Some(arn) = access_point {
                    let (endpoint, region) =
                        access_point_address(&arn).map_err(|e| IoError::transient(format!("{}: {e}", self.root)))?;
                    // The access point's address names the bucket, so a request's path holds only the key.
                    builder = builder
                        .with_region(region)
                        .with_endpoint(&endpoint)
                        .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint)
                        .with_virtual_hosted_style_request(true);
                }
                Arc::new(builder.build().map_err(failed)?)
            }
            _ if !matches!(access.sign_in, AwsSignIn::Host) => {
                return Err(IoError::rejected(format!(
                    "{}: AWS credentials sign only for a table in S3; take out the access key or role",
                    self.root
                )));
            }
            (Store::Gcs(bucket), credentials @ (None | Some(Credentials::Gcp(_)))) => {
                let gcs = GcsAccess {
                    endpoint: access.endpoint.clone(),
                    service_account_key: None,
                };
                let mut builder = Gcp::with_connector(&gcs, connector, retry, secrets)?
                    .builder
                    .with_bucket_name(bucket);
                if let Some(Credentials::Gcp(credentials)) = credentials {
                    builder = builder.with_credentials(credentials);
                }
                Arc::new(builder.build().map_err(failed)?)
            }
            (Store::Azure { container, host }, credentials @ (None | Some(Credentials::Azure(_)))) => {
                let (account, blob) = blob_address(host);
                let azure = AzureAccess {
                    account: account.to_string(),
                    endpoint: Some(access.endpoint.clone().unwrap_or(blob)),
                    auth_endpoint: None,
                    credential: None,
                };
                let mut builder = Azure::with_connector(&azure, connector, retry, secrets)?
                    .builder
                    .with_container_name(container);
                if let Some(Credentials::Azure(credentials)) = credentials {
                    builder = builder.with_credentials(credentials);
                }
                Arc::new(builder.build().map_err(failed)?)
            }
            _ => {
                return Err(IoError::transient(format!(
                    "{}: the catalog vends credentials for another cloud than the table's",
                    self.root
                )));
            }
        };
        Ok(store)
    }
}

/// Returns the account an Azure storage `host` names, and its blob address in the cloud the host is in:
/// `https://acct.blob.core.windows.net` for `acct.dfs.core.windows.net`.
fn blob_address(host: &str) -> (&str, String) {
    let (account, service) = host.split_once('.').unwrap_or((host, ""));
    let cloud = service.split_once('.').map_or(service, |(_, cloud)| cloud);
    (account, format!("https://{account}.blob.{cloud}"))
}

/// What a table's catalog vends for the table's storage.
pub(crate) struct CatalogGrant {
    pub(crate) credentials: Credentials,
    /// The ARN of the S3 access point the credentials are for, which every request then goes to.
    pub(crate) access_point: Option<String>,
}

/// Credentials for a store, of the cloud it is in.
pub(crate) enum Credentials {
    Aws(AwsCredentialProvider),
    Azure(AzureCredentialProvider),
    Gcp(GcpCredentialProvider),
}

/// AWS as one [`S3Access`] reaches it: a store for any bucket, and the signature for any other AWS call, all under
/// one credential provider, so an assumed role is assumed once for every bucket and the queue.
#[derive(Clone)]
pub struct Aws {
    /// Everything a bucket's store takes but the bucket.
    builder: AmazonS3Builder,
    region: String,
    credentials: AwsCredentialProvider,
    connector: Connector,
}

impl Aws {
    /// AWS as `access` and `tls` say to reach it. A credential this worker cannot obtain is an error here.
    pub fn new(
        access: &S3Access,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        runtime: &tokio::runtime::Runtime,
    ) -> Result<Aws, IoError> {
        let connector = Connector {
            tls: client_config(tls, secrets)?,
        };
        let _entered = runtime.enter();
        Aws::with_connector(access, connector, object_store::RetryConfig::default(), secrets)
    }

    fn with_connector(
        access: &S3Access,
        connector: Connector,
        retry: object_store::RetryConfig,
        secrets: &HeldSecrets,
    ) -> Result<Aws, IoError> {
        // With no access key named, the host's settings, credentials among them, and then what the bundle says over
        // them. With one, nothing of the host's but its region: a host's session token belongs to the host's key.
        let host = match access.access_key() {
            None => AmazonS3Builder::from_env(),
            Some(_) => match ["AWS_REGION", "AWS_DEFAULT_REGION"]
                .iter()
                .find_map(|v| std::env::var(v).ok())
            {
                Some(region) => AmazonS3Builder::new().with_region(region),
                None => AmazonS3Builder::new(),
            },
        };
        let mut builder = host
            .with_http_connector(connector.clone())
            .with_retry(retry)
            // The bundle's endpoint decides this; a host's allow-http setting must not.
            .with_allow_http(plain(&access.endpoint));
        if let Some(region) = &access.region {
            builder = builder.with_region(region);
        }
        let region = builder
            .get_config_value(&AmazonS3ConfigKey::Region)
            .unwrap_or_else(|| "us-east-1".to_string());
        // AWS's own addresses are in the region's partition; object_store assumes the commercial one. What the bundle
        // or the host names wins.
        let domain = aws_domain(&region);
        let sts = format!("https://sts.{region}.{domain}");
        if builder.get_config_value(&AmazonS3ConfigKey::StsEndpoint).is_none() {
            builder = builder.with_config(AmazonS3ConfigKey::StsEndpoint, &sts);
        }
        let named = [AmazonS3ConfigKey::Endpoint, AmazonS3ConfigKey::S3Endpoint];
        let endpoint = match &access.endpoint {
            Some(endpoint) => Some(endpoint.clone()),
            None if named.iter().all(|k| builder.get_config_value(k).is_none()) => {
                Some(format!("https://s3.{region}.{domain}"))
            }
            None => None,
        };
        if let Some(endpoint) = endpoint {
            // Over the host's S3-only endpoint variable too, which object_store would otherwise prefer.
            builder = builder
                .with_endpoint(&endpoint)
                .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint);
        }
        if let Some(key) = access.access_key() {
            builder = builder
                .with_access_key_id(super::held(secrets, &key.id, "the destination", "access key id")?)
                .with_secret_access_key(super::held(
                    secrets,
                    &key.secret,
                    "the destination",
                    "secret access key",
                )?);
        }
        // What object_store finds for the settings above. Building needs a bucket, which credentials never depend on.
        let found = builder
            .clone()
            .with_bucket_name("smeltr")
            .build()
            .map_err(|e| IoError::transient(format!("s3: {e}")))?
            .credentials()
            .clone();
        let credentials: AwsCredentialProvider = match access.role() {
            None => found,
            Some(role) => {
                // The endpoint is the bundle's, else the host's for STS, else the region's own, as set on the builder
                // above.
                let (grant, endpoint, signing_region) = match &role.by {
                    // The base credentials sign the AssumeRole call; everything else is signed with what it returns.
                    AssumedBy::Sts { external_id, .. } => (
                        Grant::Sts {
                            base: found,
                            external_id: external_id.clone(),
                        },
                        access
                            .auth_endpoint
                            .clone()
                            .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::StsEndpoint))
                            .unwrap_or(sts),
                        region.clone(),
                    ),
                    AssumedBy::RolesAnywhere {
                        certificate,
                        trust_anchor_arn,
                        profile_arn,
                    } => {
                        // Sessions are asked for in the trust anchor's region, which may not be the bucket's.
                        let anchored = super::roles_anywhere::region_of(
                            trust_anchor_arn,
                            super::roles_anywhere::Resource::TrustAnchor,
                        )
                        .ok_or_else(|| IoError::transient(format!("s3: {trust_anchor_arn} is no trust anchor")))?;
                        let endpoint = access
                            .auth_endpoint
                            .clone()
                            .unwrap_or_else(|| format!("https://rolesanywhere.{anchored}.{}", aws_domain(anchored)));
                        let certificate = super::roles_anywhere::Certificate::held("s3", certificate, secrets)?;
                        let grant = Grant::RolesAnywhere {
                            certificate,
                            trust_anchor_arn: trust_anchor_arn.clone(),
                            profile_arn: profile_arn.clone(),
                        };
                        (grant, endpoint, anchored.to_string())
                    }
                };
                let client = connector
                    .connect(&ClientOptions::new().with_allow_http(plain(&access.auth_endpoint)))
                    .map_err(|e| IoError::transient(format!("s3: {e}")))?;
                Arc::new(AssumeRole {
                    grant,
                    client,
                    endpoint,
                    region: signing_region,
                    arn: role.arn.clone(),
                    cached: tokio::sync::Mutex::new(None),
                })
            }
        };
        Ok(Aws {
            builder: builder.with_credentials(credentials.clone()),
            region,
            credentials,
            connector,
        })
    }

    /// The store for `bucket`. Call it inside the runtime its requests will run on.
    pub fn bucket(&self, bucket: &str) -> Result<Arc<dyn ObjectStore>, IoError> {
        let store = self
            .builder
            .clone()
            .with_bucket_name(bucket)
            .build()
            .map_err(|e| IoError::transient(format!("s3 bucket {bucket}: {e}")))?;
        Ok(Arc::new(store))
    }

    /// Signs `request` for `service` with the current credentials.
    async fn sign(&self, request: &mut http::Request<HttpRequestBody>, service: &str) -> Result<(), String> {
        let credential = self.credentials.get_credential().await.map_err(|e| e.to_string())?;
        AwsAuthorizer::new(&credential, service, &self.region)
            .try_authorize(request, None)
            .map_err(|e| e.to_string())
    }

    /// This AWS signing for one `service`, such as `sqs`.
    pub(crate) fn service(self, service: impl Into<String>) -> AwsService {
        AwsService {
            aws: self,
            service: service.into(),
        }
    }
}

/// AWS bound to the one service a client calls, since an AWS signature names its service.
pub(crate) struct AwsService {
    aws: Aws,
    service: String,
}

impl Signing for AwsService {
    const CLOUD: &'static str = "aws";

    fn connector(&self) -> &Connector {
        &self.aws.connector
    }

    async fn sign(&self, request: &mut http::Request<HttpRequestBody>) -> Result<(), String> {
        self.aws.sign(request, &self.service).await
    }
}

/// What signs a client's calls to a cloud beside its stores: the connector the stores use, and a signature from the same
/// credentials.
pub(crate) trait Signing: Send + Sync {
    /// The cloud, as an error names it.
    const CLOUD: &'static str;

    /// What connects to the cloud: the stores' TLS and proxy.
    fn connector(&self) -> &Connector;

    /// Signs `request` with the current credentials.
    fn sign(&self, request: &mut http::Request<HttpRequestBody>) -> impl Future<Output = Result<(), String>> + Send;
}

/// What a call answered, at any status.
pub(crate) struct Answered {
    pub(crate) status: http::StatusCode,
    pub(crate) headers: http::HeaderMap,
    pub(crate) body: Bytes,
}

/// A cloud's calls from one client: each signed, bounded by a timeout, over the same TLS and proxy as the stores.
pub(crate) struct Signed<C> {
    cloud: C,
    /// The service, as an error names it.
    name: &'static str,
    client: HttpClient,
    runtime: Arc<tokio::runtime::Runtime>,
    /// Cancelled once its source closes, which ends every wait for messages under way.
    stop: CancellationToken,
}

/// What ends a call besides its timeout.
#[derive(Clone, Copy)]
pub(crate) enum Until {
    /// Its answer.
    Answer,
    /// Its answer, or [`Signed::stop`]: for a call that waits for messages to come, whose answer a closing source
    /// does not need.
    AnswerOrStop,
}

impl<C: Signing> Signed<C> {
    /// Calls to `address` on `cloud`, run on `runtime`. Plain HTTP only if `address` is http://.
    pub(crate) fn new(
        cloud: C,
        name: &'static str,
        address: &str,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Signed<C>, IoError> {
        let client = cloud
            .connector()
            .connect(&ClientOptions::new().with_allow_http(plain(&Some(address.to_string()))))
            .map_err(|e| IoError::transient(format!("{}: {e}", C::CLOUD)))?;
        Ok(Signed {
            cloud,
            name,
            client,
            runtime,
            stop: CancellationToken::new(),
        })
    }

    /// `request` with `body`, signed and sent: what it answered within `timeout`, or why there is none. `what` names
    /// the call in that reason.
    pub(crate) fn call(
        &self,
        request: http::request::Builder,
        body: HttpRequestBody,
        what: &str,
        timeout: Duration,
        until: Until,
    ) -> Result<Answered, String> {
        let call = async {
            let mut request = request.body(body).map_err(|e| e.to_string())?;
            self.cloud.sign(&mut request).await?;
            let response = self.client.execute(request).await.map_err(|e| e.to_string())?;
            let status = response.status();
            let headers = response.headers().clone();
            let body = response.into_body().bytes().await.map_err(|e| e.to_string())?;
            Ok(Answered { status, headers, body })
        };
        let stoppable = matches!(until, Until::AnswerOrStop);
        self.runtime.block_on(async {
            tokio::select! {
                answered = tokio::time::timeout(timeout, call) => answered
                    .unwrap_or_else(|_| Err(format!("{} did not answer {what} within {timeout:?}", self.name))),
                () = self.stop.cancelled(), if stoppable => Err(format!("{what} was stopped: its source is closing")),
            }
        })
    }

    /// Waits `pause`, or until stopped if that is sooner, and answers whether it was stopped.
    pub(crate) fn pause(&self, pause: Duration) -> bool {
        self.runtime.block_on(async {
            tokio::select! {
                () = tokio::time::sleep(pause) => false,
                () = self.stop.cancelled() => true,
            }
        })
    }

    /// Its source is closing: ends every wait for messages, those under way and those to come.
    pub(crate) fn stop(&self) {
        self.stop.cancel();
    }
}

fn gcs(
    config: &GcsStore,
    connector: Connector,
    retry: object_store::RetryConfig,
    secrets: &HeldSecrets,
) -> Result<Arc<dyn ObjectStore>, IoError> {
    Gcp::with_connector(&config.access, connector, retry, secrets)?.bucket(&config.bucket)
}

/// Google Cloud, reached and signed as its [`GcsAccess`] says: one credential for every bucket's store and for the
/// Pub/Sub calls a source makes.
#[derive(Clone)]
pub struct Gcp {
    /// Everything a bucket's store takes but the bucket.
    builder: GoogleCloudStorageBuilder,
    credentials: GcpCredentialProvider,
    connector: Connector,
    /// The domain Google's services are under: `googleapis.com`, or the sovereign universe the key names.
    universe: String,
}

impl Gcp {
    /// Google Cloud as `access` and `tls` say to reach it. A credential this worker cannot obtain is an error
    /// here.
    pub fn new(
        access: &GcsAccess,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        runtime: &tokio::runtime::Runtime,
    ) -> Result<Gcp, IoError> {
        let connector = Connector {
            tls: client_config(tls, secrets)?,
        };
        let _entered = runtime.enter();
        Gcp::with_connector(access, connector, object_store::RetryConfig::default(), secrets)
    }

    fn with_connector(
        access: &GcsAccess,
        connector: Connector,
        retry: object_store::RetryConfig,
        secrets: &HeldSecrets,
    ) -> Result<Gcp, IoError> {
        // As for S3: the host's settings only when the bundle names no key.
        let key = match &access.service_account_key {
            None => None,
            Some(key) => Some(super::held(secrets, key, "the destination", "service account key")?),
        };
        let universe = key
            .as_deref()
            .and_then(universe)
            .unwrap_or_else(|| GOOGLE_UNIVERSE.to_string());
        // The key's own `gcs_base_url`, which object_store reads, wins over the universe's address as the bundle's
        // endpoint does.
        let named = key.as_deref().and_then(|k| key_text(k, "gcs_base_url")).is_some();
        let mut builder = match key {
            None => GoogleCloudStorageBuilder::from_env(),
            Some(key) => GoogleCloudStorageBuilder::new().with_service_account_key(key),
        }
        .with_http_connector(connector.clone())
        .with_retry(retry)
        .with_client_options(ClientOptions::new().with_allow_http(plain(&access.endpoint)));
        // object_store knows only Google's own universe.
        let storage = access
            .endpoint
            .clone()
            .or_else(|| (universe != GOOGLE_UNIVERSE && !named).then(|| format!("https://storage.{universe}")));
        if let Some(storage) = &storage {
            builder = builder.with_base_url(storage);
        }
        // What object_store finds for the settings above. Building needs a bucket, which credentials never depend on.
        let credentials = builder
            .clone()
            .with_bucket_name("smeltr")
            .build()
            .map_err(|e| IoError::transient(format!("gcs: {e}")))?
            .credentials()
            .clone();
        Ok(Gcp {
            builder: builder.with_credentials(credentials.clone()),
            credentials,
            connector,
            universe,
        })
    }

    /// The address of Google's service `name`, such as `pubsub`, in the universe the key names.
    pub(crate) fn service(&self, name: &str) -> String {
        format!("https://{name}.{}", self.universe)
    }

    /// The store for `bucket`. Call it inside the runtime its requests will run on.
    pub fn bucket(&self, bucket: &str) -> Result<Arc<dyn ObjectStore>, IoError> {
        let store = self
            .builder
            .clone()
            .with_bucket_name(bucket)
            .build()
            .map_err(|e| IoError::transient(format!("gcs bucket {bucket}: {e}")))?;
        Ok(Arc::new(store))
    }
}

impl Signing for Gcp {
    const CLOUD: &'static str = "gcp";

    fn connector(&self) -> &Connector {
        &self.connector
    }

    /// A service account key's token is scoped to `cloud-platform`, which covers Pub/Sub as well as Cloud Storage. The
    /// host's token carries whatever scopes the host was given.
    async fn sign(&self, request: &mut http::Request<HttpRequestBody>) -> Result<(), String> {
        let credential = self.credentials.get_credential().await.map_err(|e| e.to_string())?;
        // An emulator's key disables OAuth and yields no token, and an empty bearer is not a header Pub/Sub takes.
        if !credential.bearer.is_empty() {
            let value =
                http::HeaderValue::from_str(&format!("Bearer {}", credential.bearer)).map_err(|e| e.to_string())?;
            request.headers_mut().insert(http::header::AUTHORIZATION, value);
        }
        Ok(())
    }
}

/// The domain of Google's own universe, which a key that names none is in.
const GOOGLE_UNIVERSE: &str = "googleapis.com";

/// The universe a service account key names in its `universe_domain`, as a sovereign cloud's keys do. None for a key
/// that names none or names no host name; one that is no JSON is refused when the store is built.
fn universe(key: &str) -> Option<String> {
    let domain = key_text(key, "universe_domain")?;
    let domain = domain.trim().trim_matches('.').to_ascii_lowercase();
    let host = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '.';
    (!domain.is_empty() && domain.chars().all(host)).then_some(domain)
}

/// The text of `key`'s top-level member `field`. None when the key has none, or it is not text.
fn key_text(key: &str, field: &str) -> Option<String> {
    let mut key = Reader::of_str(key);
    if key.value().ok()? != Next::Object {
        return None;
    }
    loop {
        if key.key().ok()?? == field {
            return match key.value().ok()? {
                Next::Str(text) => Some(text.into_owned()),
                _ => None,
            };
        }
        key.skip().ok()?;
    }
}

fn azure(
    config: &AzureStore,
    connector: Connector,
    retry: object_store::RetryConfig,
    secrets: &HeldSecrets,
) -> Result<Arc<dyn ObjectStore>, IoError> {
    Azure::with_connector(&config.access, connector, retry, secrets)?.container(&config.container)
}

/// An Azure storage account, reached and signed as its [`AzureAccess`] says: one credential for every container's
/// store and for the queue calls a source makes.
#[derive(Clone)]
pub struct Azure {
    /// Everything a container's store takes but the container.
    builder: MicrosoftAzureBuilder,
    account: String,
    credentials: AzureCredentialProvider,
    connector: Connector,
}

impl Azure {
    /// The account as `access` and `tls` say to reach it. A credential this worker cannot obtain is an error
    /// here.
    pub fn new(
        access: &AzureAccess,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        runtime: &tokio::runtime::Runtime,
    ) -> Result<Azure, IoError> {
        let connector = Connector {
            tls: client_config(tls, secrets)?,
        };
        let _entered = runtime.enter();
        Azure::with_connector(access, connector, object_store::RetryConfig::default(), secrets)
    }

    fn with_connector(
        access: &AzureAccess,
        connector: Connector,
        retry: object_store::RetryConfig,
        secrets: &HeldSecrets,
    ) -> Result<Azure, IoError> {
        // As for S3: the host's settings only when the bundle names no credential.
        let mut builder = match &access.credential {
            None => MicrosoftAzureBuilder::from_env(),
            Some(AzureCredential::AccessKey(key)) => MicrosoftAzureBuilder::new().with_access_key(super::held(
                secrets,
                key,
                "the destination",
                "access key",
            )?),
            Some(AzureCredential::SasToken(token)) => {
                let token = super::held(secrets, token, "the destination", "SAS token")?;
                let pairs = object_store::azure::split_sas(&token)
                    .map_err(|e| IoError::transient(format!("azure blob: its SAS token: {e}")))?;
                MicrosoftAzureBuilder::new().with_sas_authorization(pairs)
            }
            // The host's metadata service alone, for that identity: none of the host's other settings.
            Some(AzureCredential::ManagedIdentity { client_id }) => {
                MicrosoftAzureBuilder::new().with_client_id(client_id)
            }
            Some(AzureCredential::ClientSecret {
                tenant_id,
                client_id,
                secret,
            }) => MicrosoftAzureBuilder::new().with_client_secret_authorization(
                client_id,
                super::held(secrets, secret, "the destination", "client secret")?,
                tenant_id,
            ),
        }
        .with_account(&access.account)
        .with_use_emulator(false)
        .with_http_connector(connector.clone())
        .with_retry(retry)
        // Every address the bundle names decides this, never the host's settings: a token exchange carries the
        // secret.
        .with_allow_http(plain(&access.endpoint) || plain(&access.auth_endpoint));
        if let Some(endpoint) = &access.endpoint {
            builder = builder.with_endpoint(endpoint.clone());
        }
        // Unnamed, Entra is the one in the cloud the account is in, unless the host's own settings name one.
        let cloud = access.endpoint.as_deref().map(crate::io::entra_authority);
        if let Some(host) = &access.auth_endpoint {
            builder = builder.with_authority_host(host);
        } else if let Some(authority) = cloud
            && builder.get_config_value(&AzureConfigKey::AuthorityHost).is_none()
        {
            builder = builder.with_authority_host(authority);
        }
        // What object_store finds for the settings above. Building needs a container, which credentials never
        // depend on.
        let credentials = builder
            .clone()
            .with_container_name("smeltr")
            .build()
            .map_err(|e| IoError::transient(format!("azure blob: {e}")))?
            .credentials()
            .clone();
        Ok(Azure {
            builder: builder.with_credentials(credentials.clone()),
            account: access.account.clone(),
            credentials,
            connector,
        })
    }

    /// The store for `container`. Call it inside the runtime its requests will run on.
    pub fn container(&self, container: &str) -> Result<Arc<dyn ObjectStore>, IoError> {
        let store = self
            .builder
            .clone()
            .with_container_name(container)
            .build()
            .map_err(|e| IoError::transient(format!("azure blob: {e}")))?;
        Ok(Arc::new(store))
    }
}

impl Signing for Azure {
    const CLOUD: &'static str = "azure";

    fn connector(&self) -> &Connector {
        &self.connector
    }

    /// Signs as a request to this account's storage.
    async fn sign(&self, request: &mut http::Request<HttpRequestBody>) -> Result<(), String> {
        let credential = self.credentials.get_credential().await.map_err(|e| e.to_string())?;
        AzureAuthorizer::new(&credential, &self.account)
            .try_authorize(request)
            .map_err(|e| e.to_string())
    }
}

/// The address and the region of the S3 access point `arn`, `arn:{partition}:s3:{region}:{account}:accesspoint/{name}`.
fn access_point_address(arn: &str) -> Result<(String, String), String> {
    let refused = || format!("{arn:?} is not an S3 access point's ARN");
    let Some(super::arn::Arn {
        service: "s3",
        region,
        account,
        resource,
    }) = super::arn::Arn::read(arn)
    else {
        return Err(refused());
    };
    let name = resource
        .strip_prefix("accesspoint/")
        .filter(|name| !name.is_empty() && !name.contains('/'))
        .ok_or_else(refused)?;
    // The ARN comes from the catalog's answer and becomes the host every request, and its credentials, go to.
    let lower = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    let account_ok = account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit());
    if !account_ok {
        return Err(refused());
    }
    if region.is_empty() {
        return Err(format!(
            "the access point {arn:?} is multi-region, whose requests take a SigV4A signature, which this writer \
             does not make"
        ));
    }
    if !lower(name) || !lower(region) {
        return Err(refused());
    }
    let domain = aws_domain(region);
    Ok((
        format!("https://{name}-{account}.s3-accesspoint.{region}.{domain}"),
        region.to_string(),
    ))
}

/// The DNS domain of the AWS partition `region` is in. Any other name, such as an S3-compatible store's own region, is
/// taken as commercial AWS's, and needs its endpoint named.
fn aws_domain(region: &str) -> &'static str {
    const PARTITIONS: &[(&str, &str)] = &[
        ("cn-", "amazonaws.com.cn"),
        ("us-iso-", "c2s.ic.gov"),
        ("us-isob-", "sc2s.sgov.gov"),
        ("us-isof-", "csp.hci.ic.gov"),
        ("eu-isoe-", "cloud.adc-e.uk"),
        ("eusc-", "amazonaws.eu"),
    ];
    PARTITIONS
        .iter()
        .find(|(prefix, _)| region.starts_with(prefix))
        .map_or("amazonaws.com", |(_, domain)| domain)
}

/// The client the store and the AssumeRole call go through: this process's TLS, so its FIPS provider and the
/// connector's authorities, and the environment's proxy, which never covers loopback.
#[derive(Clone, Debug)]
pub(crate) struct Connector {
    tls: rustls::ClientConfig,
}

impl HttpConnector for Connector {
    /// Plain HTTP only where the caller allows it: the store and the AssumeRole call as the bundle says, which load
    /// allows, whatever address a host's settings name; the host's metadata credentials always.
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let allow_http = options.get_config_value(&ClientConfigKey::AllowHttp).as_deref() == Some("true");
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(self.tls.clone())
            .https_only(!allow_http)
            .build()
            .map_err(|e| object_store::Error::Generic {
                store: "object store",
                source: Box::new(e),
            })?;
        Ok(HttpClient::new(client))
    }
}

/// What the client presents and trusts (`io::trust`). Speaking no TLS of its own, no certificate.
pub(crate) fn client_config(tls: Option<&Tls>, secrets: &HeldSecrets) -> Result<rustls::ClientConfig, IoError> {
    let builder = rustls::ClientConfig::builder_with_provider(crate::crypto::in_use())
        .with_safe_default_protocol_versions()
        .map_err(|e| IoError::transient(format!("object store: {e}")))?
        .with_root_certificates(super::trust::store(tls)?);
    let Some(tls) = tls else {
        return Ok(builder.with_no_client_auth());
    };
    let Some(presented) = super::trust::presented(tls, secrets)? else {
        return Ok(builder.with_no_client_auth());
    };
    builder
        .with_client_auth_cert(presented.chain, presented.key)
        .map_err(|e| IoError::transient(format!("{}: its certificate and key: {e}", tls.of)))
}

/// How long before they expire storage credentials are renewed, an assumed role's or what a table's catalog vends: a
/// put signed just before expiry must still be valid when it lands, retries included.
pub(crate) const RENEW_BEFORE: Duration = Duration::from_secs(5 * 60);

/// Credentials for a role, assumed as `grant` says and kept until shortly before they expire.
#[derive(Debug)]
struct AssumeRole {
    grant: Grant,
    client: HttpClient,
    /// STS's address, or Roles Anywhere's.
    endpoint: String,
    /// The region the endpoint signs for.
    region: String,
    /// The role's ARN.
    arn: String,
    cached: tokio::sync::Mutex<Option<(Arc<AwsCredential>, SystemTime)>>,
}

#[async_trait::async_trait]
impl CredentialProvider for AssumeRole {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut cached = self.cached.lock().await;
        if let Some((credential, expires)) = &*cached
            && SystemTime::now() + RENEW_BEFORE < *expires
        {
            return Ok(credential.clone());
        }
        let (credential, expires) = self.assume().await.map_err(|why| object_store::Error::Generic {
            store: "S3",
            source: format!("assuming {}: {why}", self.arn).into(),
        })?;
        let credential = Arc::new(credential);
        *cached = Some((credential.clone(), expires));
        Ok(credential)
    }
}

/// What a role is assumed with.
#[derive(Debug)]
enum Grant {
    /// STS's AssumeRole, signed with these base credentials.
    Sts {
        base: AwsCredentialProvider,
        /// What the role's trust policy asks the caller to quote.
        external_id: Option<String>,
    },
    /// Roles Anywhere's CreateSession, signed with this certificate's key.
    RolesAnywhere {
        certificate: super::roles_anywhere::Certificate,
        trust_anchor_arn: String,
        profile_arn: String,
    },
}

impl AssumeRole {
    async fn assume(&self) -> Result<(AwsCredential, SystemTime), String> {
        let request = match &self.grant {
            Grant::Sts { base, external_id } => {
                let mut form = format!(
                    "Action=AssumeRole&Version=2011-06-15&RoleSessionName=smeltr&DurationSeconds=3600&RoleArn={}",
                    percent_encode(&self.arn)
                );
                if let Some(external_id) = external_id {
                    form.push_str(&format!("&ExternalId={}", percent_encode(external_id)));
                }
                let mut request = http::Request::builder()
                    .method(http::Method::POST)
                    .uri(&self.endpoint)
                    .header(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(HttpRequestBody::from(form))
                    .map_err(|e| e.to_string())?;
                let base = base.get_credential().await.map_err(|e| e.to_string())?;
                AwsAuthorizer::new(&base, "sts", &self.region)
                    .try_authorize(&mut request, None)
                    .map_err(|e| e.to_string())?;
                request
            }
            Grant::RolesAnywhere {
                certificate,
                trust_anchor_arn,
                profile_arn,
            } => certificate.session_request(
                &self.endpoint,
                &self.region,
                &super::roles_anywhere::SessionFor {
                    role_arn: &self.arn,
                    trust_anchor_arn,
                    profile_arn,
                },
                SystemTime::now(),
            )?,
        };
        let response = self.client.execute(request).await.map_err(|e| e.to_string())?;
        let status = response.status();
        let body = response.into_body().bytes().await.map_err(|e| e.to_string())?;
        let body = String::from_utf8_lossy(&body);
        let service = match self.grant {
            Grant::Sts { .. } => "STS",
            Grant::RolesAnywhere { .. } => "Roles Anywhere",
        };
        if !status.is_success() {
            return Err(format!(
                "{service} answered {status}: {}",
                crate::io::http::said(body.as_bytes())
            ));
        }
        match self.grant {
            Grant::Sts { .. } => read_assumed(&body),
            Grant::RolesAnywhere { .. } => super::roles_anywhere::read_session(&body),
        }
    }
}

/// The credentials and their expiry out of an `AssumeRoleResponse`.
fn read_assumed(xml: &str) -> Result<(AwsCredential, SystemTime), String> {
    let answer = Document::of(xml);
    let field = |name: &str| -> Result<String, String> {
        answer
            .text(None, name)
            .map(str::to_string)
            .ok_or_else(|| format!("STS's answer has no {name}"))
    };
    let expiration = field("Expiration")?;
    let micros = crate::ops::timeparse::parse_auto(&expiration)
        .ok_or_else(|| format!("STS's Expiration {expiration:?} is no time"))?;
    let expires = SystemTime::UNIX_EPOCH + Duration::from_micros(micros.max(0) as u64);
    Ok((
        AwsCredential {
            key_id: field("AccessKeyId")?,
            secret_key: field("SecretAccessKey")?,
            token: Some(field("SessionToken")?),
        },
        expires,
    ))
}

/// The bytes that fetching `ranges` of one object together holds. The store fetches two close ranges as one, and each
/// range keeps the whole response in memory, so the bytes between them count too.
pub(crate) fn fetched_bytes(ranges: &[std::ops::Range<u64>]) -> usize {
    let mut ranges = ranges.to_vec();
    ranges.sort_unstable_by_key(|r| r.start);
    let (mut bytes, mut end) = (0, 0);
    for range in ranges {
        let joined = range.start.saturating_sub(end) <= object_store::OBJECT_STORE_COALESCE_DEFAULT && bytes > 0;
        let from = if joined { end } else { range.start };
        bytes += range.end.saturating_sub(from);
        end = end.max(range.end);
    }
    // What does not fit `usize` is more than any account holds.
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use object_store::gcp::GoogleConfigKey;
    use serde_json::json;

    use super::*;
    use crate::io::settings::{AccessKey, SecretRef};

    /// How long a maintenance run is watched to show it waits.
    const WAITS_FOR: Duration = Duration::from_millis(200);

    #[test]
    fn ranges_fetched_together_hold_the_bytes_between_those_the_store_joins() {
        const JOINED: u64 = object_store::OBJECT_STORE_COALESCE_DEFAULT;
        assert_eq!(fetched_bytes(&[]), 0);
        assert_eq!(
            fetched_bytes(std::slice::from_ref(&(5_000_000..5_000_010))),
            10,
            "what comes before the first is not fetched"
        );
        assert_eq!(fetched_bytes(&[20..30, 0..10]), 30, "in any order");
        assert_eq!(fetched_bytes(&[0..30, 10..20]), 30, "one within another");
        assert_eq!(fetched_bytes(&[0..10, 10 + JOINED..20 + JOINED]) as u64, 20 + JOINED);
        assert_eq!(
            fetched_bytes(&[0..10, 11 + JOINED..21 + JOINED]),
            20,
            "too far apart to join"
        );
    }

    #[test]
    fn a_maintenance_run_refused_room_waits_in_line_and_then_runs_again() {
        let bank = crate::memory_bank::MemoryBank::new(100);
        let queue = bank.open(0);
        let delivering = queue.try_take(90).unwrap().expect("the bank is empty");
        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: bank.open(0),
            room: None,
        };
        let mut held = objects.memory.grant();
        assert!(
            objects.take_more(&mut held, 50).is_err(),
            "a destination's own read is refused at once"
        );
        drop(held);

        let maintaining = objects.maintaining();
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let run = std::thread::spawn({
            let (maintaining, runs) = (maintaining.clone(), runs.clone());
            move || {
                maintaining.waiting(|| {
                    runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let mut held = maintaining.memory.grant();
                    maintaining.take_more(&mut held, 50)?;
                    Ok(held.bytes())
                })
            }
        });
        std::thread::sleep(WAITS_FOR);
        assert!(!run.is_finished(), "it waits while the queue holds the bank");
        drop(delivering);
        assert_eq!(run.join().unwrap(), Ok(50));
        assert_eq!(runs.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(bank.borrowed(), 0, "the claim's room went back to the bank");
    }

    /// A maintenance run and its destination's deliveries take from one reserve, and neither is refused while the
    /// reserve has room for both.
    #[test]
    fn a_maintenance_run_and_deliveries_take_the_reserve_at_the_same_moment() {
        let maintaining = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: crate::memory_bank::MemoryBank::new(0).open(20),
            room: None,
        }
        .maintaining();
        let times = 0..20_000;
        std::thread::scope(|threads| {
            threads.spawn(|| {
                for _ in times.clone() {
                    let mut held = maintaining.memory.grant();
                    maintaining.take_more(&mut held, 10).expect("room for the run");
                }
            });
            for _ in times.clone() {
                let delivering = maintaining.memory.try_take(10).unwrap();
                assert!(delivering.is_some(), "room for the delivery");
            }
        });
    }

    /// A compaction refused memory for one group still runs again, though the next group's commit writes statistics, which
    /// waits on its own.
    #[test]
    fn a_step_refused_room_runs_again_though_a_part_of_it_waited_since() {
        let bank = crate::memory_bank::MemoryBank::new(100);
        let objects = Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: runtime().unwrap(),
            stall_after: Duration::from_secs(10),
            memory: bank.open(0),
            room: None,
        }
        .maintaining();
        let grown = |bytes: usize| {
            let mut held = objects.memory.grant();
            objects.take_more(&mut held, bytes).map(|()| held)
        };
        let mut delivering = Some(bank.open(0).try_take(90).unwrap().expect("the bank is empty"));
        let mut asked = Vec::new();
        let ran = objects.waiting(|| {
            let first = grown(50).map(|held| held.bytes());
            delivering = None;
            objects.waiting(|| grown(10)).expect("room for this part");
            asked.push(objects.room.as_ref().unwrap().lock().asked);
            first
        });
        assert_eq!((ran, asked), (Ok(50), vec![0, 50]), "it asks for more each time");
        assert_eq!(bank.borrowed(), 0, "the claim's room went back to the bank");
    }

    #[test]
    fn a_prefix_fills_its_placeholders_from_the_write_time() {
        // 2026-10-04T15:07:09Z
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_791_126_429);
        assert_eq!(expand("logs/%Y/%m/%d/%H/%M/", at), "logs/2026/10/04/15/07/");
        assert_eq!(expand("plain/", at), "plain/");
    }

    #[test]
    fn a_prefix_is_refused_for_what_would_misplace_its_objects() {
        assert!(check_prefix("%Y/%m/%d/%H/").is_ok());
        assert!(check_prefix("").is_ok());
        assert!(check_prefix("logs-").is_ok());
        for bad in ["/logs/", "a//b/", "a/../b/", "%S/", "100%", &"x".repeat(1000)] {
            assert!(check_prefix(bad).is_err(), "{bad:?} should be refused");
        }
    }

    #[test]
    fn a_region_finds_its_partitions_domain() {
        assert_eq!(aws_domain("us-east-1"), "amazonaws.com");
        assert_eq!(aws_domain("us-gov-west-1"), "amazonaws.com");
        assert_eq!(aws_domain("cn-north-1"), "amazonaws.com.cn");
        assert_eq!(aws_domain("us-isob-east-1"), "sc2s.sgov.gov");
        assert_eq!(aws_domain("minio"), "amazonaws.com");
    }

    #[test]
    fn an_access_point_is_reached_at_its_own_address() {
        assert_eq!(
            access_point_address("arn:aws:s3:us-west-2:123456789012:accesspoint/lake-writer"),
            Ok((
                "https://lake-writer-123456789012.s3-accesspoint.us-west-2.amazonaws.com".to_string(),
                "us-west-2".to_string()
            ))
        );
        assert_eq!(
            access_point_address("arn:aws-cn:s3:cn-north-1:123456789012:accesspoint/lake").map(|(at, _)| at),
            Ok("https://lake-123456789012.s3-accesspoint.cn-north-1.amazonaws.com.cn".to_string())
        );
        let multi_region = access_point_address("arn:aws:s3::123456789012:accesspoint/mfzwi23gnjvgw.mrap");
        assert!(multi_region.unwrap_err().contains("SigV4A"));
        for bad in [
            "lake-writer",
            "arn:aws:s3:us-west-2:123456789012:bucket/lake",
            "arn:aws:s3:us-west-2::accesspoint/lake",
            "arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-1/accesspoint/lake",
            "arn:aws:s3:us-west-2:123456789012:accesspoint/",
            "arn:aws:s3:us-west-2:123456789012:accesspoint/evil.example#",
            "arn:aws:s3:us-west-2?:123456789012:accesspoint/lake",
        ] {
            assert!(access_point_address(bad).is_err(), "{bad:?} should be refused");
        }
    }

    #[test]
    fn every_key_is_new() {
        let key = || key_of("p/", &object_id(), "ndjson.gz");
        let (one, two) = (key(), key());
        assert_ne!(one, two);
        assert!(one.starts_with("p/") && one.ends_with(".ndjson.gz"), "{one}");
        assert_eq!(one.len(), "p/".len() + 2 * ID_BYTES + ".ndjson.gz".len());
    }

    #[test]
    fn sts_answers_are_read() {
        let xml = "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
            <AccessKeyId>ASIA</AccessKeyId><SecretAccessKey>s/k+</SecretAccessKey>\
            <SessionToken>tok</SessionToken><Expiration>2026-10-04T16:00:00Z</Expiration>\
            </Credentials></AssumeRoleResult></AssumeRoleResponse>";
        let (credential, expires) = read_assumed(xml).unwrap();
        assert_eq!(
            (credential.key_id.as_str(), credential.secret_key.as_str()),
            ("ASIA", "s/k+")
        );
        assert_eq!(credential.token.as_deref(), Some("tok"));
        assert_eq!(expires, SystemTime::UNIX_EPOCH + Duration::from_secs(1_791_129_600));
        assert!(read_assumed("<Error>denied</Error>").is_err());
    }

    /// Secrets that hold `value` as the leader-stored `secret`, a reference to it, and a client for the store.
    fn holding(value: &str) -> (HeldSecrets, SecretRef, Connector) {
        let mut secrets = HeldSecrets::default();
        secrets.set_stored([("secret".to_string(), 1, value.to_string())]);
        let secret = SecretRef::LeaderStored {
            name: "secret".to_string(),
            version: 1,
        };
        let connector = Connector {
            tls: client_config(None, &secrets).unwrap(),
        };
        (secrets, secret, connector)
    }

    /// A service principal signs in in the cloud its account is in, unless the bundle names where.
    #[test]
    fn an_azure_account_signs_in_in_its_own_cloud() {
        let runtime = runtime().unwrap();
        let _entered = runtime.enter();
        let authority = |endpoint: Option<&str>, auth_endpoint: Option<&str>| {
            let (secrets, secret, connector) = holding("s");
            let access = AzureAccess {
                account: "acme".to_string(),
                endpoint: endpoint.map(str::to_string),
                auth_endpoint: auth_endpoint.map(str::to_string),
                credential: Some(AzureCredential::ClientSecret {
                    tenant_id: "t".to_string(),
                    client_id: "c".to_string(),
                    secret,
                }),
            };
            let azure = Azure::with_connector(&access, connector, object_store::RetryConfig::default(), &secrets);
            azure.unwrap().builder.get_config_value(&AzureConfigKey::AuthorityHost)
        };
        let gov = Some("https://acme.blob.core.usgovcloudapi.net");
        assert_eq!(
            authority(gov, None).as_deref(),
            Some("https://login.microsoftonline.us")
        );
        assert_eq!(
            authority(Some("https://acme.blob.core.chinacloudapi.cn/"), None).as_deref(),
            Some("https://login.chinacloudapi.cn")
        );
        assert_eq!(
            authority(gov, Some("https://login.example")).as_deref(),
            Some("https://login.example")
        );
        assert_eq!(
            authority(Some("https://acme.blob.core.windows.net"), None).as_deref(),
            Some("https://login.microsoftonline.com")
        );
    }

    /// A key from a sovereign universe reaches Google's services in that universe; an address the bundle or the key
    /// names wins.
    #[test]
    fn a_keys_universe_names_googles_addresses() {
        let runtime = runtime().unwrap();
        let _entered = runtime.enter();
        let gcp = |universe: Option<&str>, endpoint: Option<&str>, base: Option<&str>| {
            let mut key = json!({"private_key": "", "private_key_id": "", "client_email": "", "disable_oauth": true});
            if let Some(universe) = universe {
                key["universe_domain"] = json!(universe);
            }
            if let Some(base) = base {
                key["gcs_base_url"] = json!(base);
            }
            let (secrets, secret, connector) = holding(&key.to_string());
            let access = GcsAccess {
                endpoint: endpoint.map(str::to_string),
                service_account_key: Some(secret),
            };
            let gcp = Gcp::with_connector(&access, connector, object_store::RetryConfig::default(), &secrets).unwrap();
            let storage = gcp.builder.get_config_value(&GoogleConfigKey::BaseUrl);
            (gcp.service("pubsub"), storage)
        };
        assert_eq!(
            gcp(None, None, None),
            ("https://pubsub.googleapis.com".to_string(), None)
        );
        assert_eq!(gcp(Some("googleapis.com"), None, None).1, None);
        assert_eq!(gcp(Some("evil.example/x?"), None, None).1, None);
        // The key's own address is object_store's to take, as before.
        assert_eq!(gcp(Some("s3nsapis.fr"), None, Some("https://gcs.example")).1, None);
        assert_eq!(
            gcp(Some(" S3nsAPIs.fr. "), None, None),
            (
                "https://pubsub.s3nsapis.fr".to_string(),
                Some("https://storage.s3nsapis.fr".to_string())
            )
        );
        assert_eq!(
            gcp(Some("s3nsapis.fr"), Some("https://gcs.example"), None).1,
            Some("https://gcs.example".to_string())
        );
    }

    /// With Roles Anywhere, a worker with no AWS credentials of its own asks for a session with its certificate,
    /// signs with what comes back, and asks again only once that nears its expiry.
    #[test]
    fn a_role_is_assumed_through_roles_anywhere_with_a_certificate() {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec!["worker-1".to_string()]).unwrap();
        let chain = params.self_signed(&key).unwrap().pem();
        let secrets = crate::io::secrets::tests::holding_certificate(chain, key.serialize_pem());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (asked, requests) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut request = [0; 8192];
                let n = std::io::Read::read(&mut stream, &mut request).unwrap();
                let _ = asked.send(String::from_utf8_lossy(&request[..n]).to_string());
                let body = json!({"credentialSet": [{"credentials": {
                    "accessKeyId": "ASIAROLE", "secretAccessKey": "s", "sessionToken": "t",
                    "expiration": "2999-01-01T00:00:00Z"}}]})
                .to_string();
                let answer = format!("HTTP/1.1 201 Created\r\nContent-Length: {}\r\n\r\n{body}", body.len());
                std::io::Write::write_all(&mut stream, answer.as_bytes()).unwrap();
            }
        });
        let access = S3Access {
            region: Some("us-east-1".to_string()),
            auth_endpoint: Some(address),
            sign_in: AwsSignIn::Role(crate::io::settings::AssumedRole {
                arn: "arn:aws:iam::123456789012:role/writer".to_string(),
                by: AssumedBy::RolesAnywhere {
                    certificate: "acme".to_string(),
                    trust_anchor_arn: "arn:aws:rolesanywhere:eu-west-2:123456789012:trust-anchor/ta".to_string(),
                    profile_arn: "arn:aws:rolesanywhere:eu-west-2:123456789012:profile/p".to_string(),
                },
            }),
            ..S3Access::default()
        };
        let runtime = runtime().unwrap();
        let aws = Aws::new(&access, None, &secrets, &runtime).unwrap();
        for _ in 0..2 {
            let credential = runtime.block_on(aws.credentials.get_credential()).unwrap();
            assert_eq!(credential.key_id, "ASIAROLE");
        }
        let request = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(request.starts_with("POST /sessions "), "{request}");
        assert_eq!(
            request.to_lowercase().matches("\r\nhost: ").count(),
            1,
            "expected one Host header, the one signed, in {request}"
        );
        assert!(
            request.contains("AWS4-X509-ECDSA-SHA256 Credential=") && request.contains("/eu-west-2/rolesanywhere/"),
            "signed for the trust anchor's region: {request}"
        );
        assert!(
            request.contains(r#""roleArn":"arn:aws:iam::123456789012:role/writer""#),
            "{request}"
        );
        assert!(
            requests.try_recv().is_err(),
            "the session is kept until it nears expiry"
        );
    }

    /// A signer that signs nothing.
    struct Unsigned(Connector);

    impl Signing for Unsigned {
        const CLOUD: &'static str = "test";

        fn connector(&self) -> &Connector {
            &self.0
        }

        async fn sign(&self, _: &mut http::Request<HttpRequestBody>) -> Result<(), String> {
            Ok(())
        }
    }

    /// A server that answers `{}` to every request except a `POST /wait`, which it never answers; it says on
    /// `waiting` when one comes.
    fn server(waiting: std::sync::mpsc::Sender<()>) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut request = [0; 1024];
                let n = std::io::Read::read(&mut stream, &mut request).unwrap();
                if request[..n].starts_with(b"POST /wait ") {
                    held.push(stream);
                    let _ = waiting.send(());
                } else {
                    let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                    std::io::Write::write_all(&mut stream, answer).unwrap();
                }
            }
        });
        address
    }

    fn signed(address: &str) -> Signed<Unsigned> {
        let connector = Connector {
            tls: client_config(None, &HeldSecrets::default()).unwrap(),
        };
        Signed::new(Unsigned(connector), "test", address, runtime().unwrap()).unwrap()
    }

    fn post(
        signed: &Signed<Unsigned>,
        address: &str,
        path: &str,
        timeout: Duration,
        until: Until,
    ) -> Result<u16, String> {
        let request = http::Request::post(format!("{address}{path}"));
        (signed.call(request, HttpRequestBody::empty(), path, timeout, until)).map(|a| a.status.as_u16())
    }

    /// A stop ends a call waiting for messages, and no other: a call made after it that does not wait is still answered.
    #[test]
    fn a_stop_ends_a_call_waiting_for_messages_and_no_other() {
        let (waiting, came) = std::sync::mpsc::channel();
        let address = server(waiting);
        let signed = signed(&address);
        const LONG: Duration = Duration::from_secs(60);
        let started = std::time::Instant::now();
        std::thread::scope(|s| {
            let call = s.spawn(|| post(&signed, &address, "/wait", LONG, Until::AnswerOrStop));
            came.recv_timeout(LONG).unwrap();
            signed.stop();
            let stopped = call.join().unwrap().unwrap_err();
            assert!(stopped.contains("stopped"), "{stopped}");
        });
        assert!(started.elapsed() < LONG, "it waited for its timeout");
        assert_eq!(post(&signed, &address, "/answer", LONG, Until::Answer), Ok(200));
        let unstopped = post(&signed, &address, "/wait", Duration::from_millis(200), Until::Answer).unwrap_err();
        assert!(unstopped.contains("did not answer"), "{unstopped}");
    }

    /// A pause ends once stopped, and one begun after the stop ends at once.
    #[test]
    fn a_pause_ends_once_stopped() {
        let signed = signed("http://127.0.0.1:1");
        assert!(!signed.pause(Duration::from_millis(1)), "not stopped");
        const LONG: Duration = Duration::from_secs(60);
        let started = std::time::Instant::now();
        std::thread::scope(|s| {
            let pause = s.spawn(|| signed.pause(LONG));
            signed.stop();
            assert!(pause.join().unwrap(), "stopped");
        });
        assert!(started.elapsed() < LONG, "it paused for all of it");
        assert!(signed.pause(LONG), "a pause after the stop ends at once");
    }

    /// A client speaks plain HTTP only where its caller allows it, whatever address it is handed.
    #[test]
    fn plain_http_needs_a_caller_that_allows_it() {
        let runtime = runtime().unwrap();
        let get = |allow_http| {
            let client = Connector {
                tls: client_config(None, &HeldSecrets::default()).unwrap(),
            }
            .connect(&ClientOptions::new().with_allow_http(allow_http))
            .unwrap();
            let request = http::Request::get("http://127.0.0.1:1/")
                .body(HttpRequestBody::empty())
                .unwrap();
            format!("{:?}", runtime.block_on(client.execute(request)).unwrap_err())
        };
        let refused = get(false);
        assert!(refused.contains("BadScheme"), "{refused}");
        let tried = get(true);
        assert!(!tried.contains("BadScheme"), "{tried}");
    }

    #[test]
    fn a_location_names_its_store_and_a_key_in_it() {
        let at = |uri: &str| Location::parse(uri).unwrap();
        let s3 = at("s3a://bucket/wh/t/");
        assert_eq!((&s3.store, s3.key.as_str()), (&Store::S3("bucket".into()), "wh/t"));
        assert_eq!(s3.uri("data/x.parquet"), "s3a://bucket/wh/t/data/x.parquet");
        assert_eq!(s3.key_of("s3://bucket/wh/t/m.avro").unwrap().as_ref(), "wh/t/m.avro");
        assert!(s3.key_of("s3://other/wh/t/m.avro").is_err());
        assert!(s3.key_of("gs://bucket/wh/t/m.avro").is_err());
        assert_eq!(at("gs://b").store, Store::Gcs("b".into()));
        assert_eq!(at("gs://b").uri("x"), "gs://b/x");
        let azure = at("abfss://lake@acct.dfs.core.windows.net/t");
        let store = Store::Azure {
            container: "lake".into(),
            host: "acct.dfs.core.windows.net".into(),
        };
        assert_eq!(azure.store, store);
        assert_eq!(
            azure.join("data").uri("x"),
            "abfss://lake@acct.dfs.core.windows.net/t/data/x"
        );
        assert!(azure.key_of("abfss://other@acct.dfs.core.windows.net/t/x").is_err());
        for (uri, why) in [
            ("s3:///t", "names no bucket"),
            ("gs://", "names no bucket"),
            ("abfss://acct.dfs.core.windows.net/t", "names no container"),
            ("wasbs://lake@/t", "names no container"),
            ("http://b/t", "is not in S3"),
            ("b/t", "is not in S3"),
        ] {
            let e = Location::parse(uri).unwrap_err();
            assert!(e.contains(why), "{uri}: {e}");
        }
    }

    #[test]
    fn an_azure_host_names_its_account_and_blob_address() {
        for (host, account, blob) in [
            (
                "acct.dfs.core.windows.net",
                "acct",
                "https://acct.blob.core.windows.net",
            ),
            (
                "acct.blob.core.windows.net",
                "acct",
                "https://acct.blob.core.windows.net",
            ),
            (
                "acct.dfs.core.usgovcloudapi.net",
                "acct",
                "https://acct.blob.core.usgovcloudapi.net",
            ),
        ] {
            assert_eq!(blob_address(host), (account, blob.to_string()), "{host}");
        }
    }

    #[test]
    fn a_location_opens_the_store_of_its_cloud() {
        let runtime = runtime().unwrap();
        let open = |uri: &str, access: &S3Access, credentials: Option<Credentials>| {
            let grant = credentials.map(|credentials| CatalogGrant {
                credentials,
                access_point: None,
            });
            let stall = Duration::from_secs(1);
            Location::parse(uri)
                .unwrap()
                .open(access, grant, None, stall, &HeldSecrets::default(), &runtime)
        };
        let host = S3Access {
            region: Some("us-east-1".into()),
            ..S3Access::default()
        };
        let sas = || {
            let sas = object_store::azure::AzureCredential::SASToken(vec![("sig".into(), "x".into())]);
            Credentials::Azure(Arc::new(object_store::StaticCredentialProvider::new(sas)))
        };
        let azure = open("abfss://lake@acct.dfs.core.windows.net/t", &host, Some(sas())).unwrap();
        assert_eq!(azure.to_string(), "MicrosoftAzure { account: acct, container: lake }");
        let token = object_store::gcp::GcpCredential { bearer: "t".into() };
        let token = Credentials::Gcp(Arc::new(object_store::StaticCredentialProvider::new(token)));
        assert_eq!(
            open("gs://lake/t", &host, Some(token)).unwrap().to_string(),
            "GoogleCloudStorage(lake)"
        );
        assert!(open("s3://lake/t", &host, None).unwrap().to_string().contains("lake"));

        let e = open("s3://lake/t", &host, Some(sas())).err().unwrap();
        assert!(e.to_string().contains("credentials for another cloud"), "{e}");
        // Credentials the destination names for AWS sign nothing in another cloud.
        let keyed = S3Access {
            sign_in: AwsSignIn::Key(AccessKey {
                id: SecretRef::WorkerLocal("AWS_ACCESS_KEY_ID".into()),
                secret: SecretRef::WorkerLocal("AWS_SECRET_ACCESS_KEY".into()),
            }),
            ..host
        };
        let e = open("gs://lake/t", &keyed, None).err().unwrap();
        assert!(
            e.to_string().contains("AWS credentials sign only for a table in S3"),
            "{e}"
        );
    }
}
