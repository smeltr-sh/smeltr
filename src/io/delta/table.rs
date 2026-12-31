//! The Delta destination: the file destination writing the table's Parquet files, and the committer that adds them
//! as the log's next entry.
//!
//! ```mermaid
//! sequenceDiagram
//!   participant D as destination start
//!   participant W as writer thread
//!   participant S as bucket
//!   D->>S: read the log from its last checkpoint, or create the table from the record
//!   D->>S: add the record's new columns, before any file
//!   W->>S: data files, under the table's root
//!   W->>S: _delta_log/N+1.json, only where none is: this writer's transaction and the files' adds
//!   S-->>W: written. If taken or lost, read the commits since, and commit again unless this commit is among them
//! ```
//!
//! Each commit carries this writer's transaction, its application a random id per destination start and its version
//! a count of its commits, so a commit whose answer was lost is found in the log and not made twice. A table is
//! written in S3, or a store that speaks its API, in Google Cloud Storage or in Azure Blob Storage, as its location
//! says.

use crate::core::time::now_millis;
use crate::sync::Mutex;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ::parquet::basic::Compression as Codec;
use ::parquet::file::metadata::ParquetMetaData;
use ::parquet::file::properties::{WriterProperties, WriterPropertiesBuilder, WriterVersion};
use arrow_schema::{Field, Schema as ArrowSchema};
use object_store::ObjectStore;
use serde_json::{Map, Value, json};

use super::checkpoint;
use super::checksum::Checksum;
use super::identity::{self, Identity, Sequences};
use super::log::{
    Action, DomainMetadata, Format, Log, Metadata, Protocol, Snapshot, Txn, commit_name, compact_commits, line, uuid,
};
use super::schema::{self, Defaulted, Mapping, StructField, StructType, Type, Variants};
use super::sort;
use super::source::{needs, supported};
use super::unity::{Operation, UnityCatalog};
use crate::core::column::DataType;
use crate::io::compact::longest_name;
use crate::io::files::{
    Ask, CommitError, Committer, DataFile, FileConfig, FileDestination, FileFormat, Layout, ParquetFormat, Partition,
    Partitioner, Refused, Retry, Tables, Target, Writes,
};
use crate::io::iceberg::manifest::truncate_string;
use crate::io::objects::Location;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    Compression, DeltaDestinationConfig, DeltaTable, DestinationConfig, Records, TableChanges, Tls, UnityCatalogTable,
    WrittenRecord,
};
use crate::io::sort::curve::Day;
use crate::io::sort::{Asked, SortOrder, log_asked};
use crate::io::table::{
    Kind, Listed, Literal, Maintain, Maintenance, NOT_CREATED, ROW_GROUPS, TableKey, column_at, column_stats, in_chunk,
    iso_date, log_commented, not_evolved, read, url_encode, variant_bounds,
};
use crate::io::vended::vended;
use crate::io::writers::{WriterId, Writers};
use crate::io::{IoError, ListedColumns, OwnedRecord, objects, parquet};
use crate::memory_bank::MemoryAccount;
use crate::ops::civil::MICROS_PER_DAY;
use crate::plan::config::OtherKeys;

const CODEC: &str = "delta.parquet.compression.codec";
const PAGE_VERSION: &str = "delta.parquet.format.version";

/// The writer features of a table this writer can write. A table needing any other is refused.
const WRITER_FEATURES: [&str; 20] = [
    "appendOnly",
    "invariants",
    "checkConstraints",
    "changeDataFeed",
    "columnMapping",
    "v2Checkpoint",
    "domainMetadata",
    "deletionVectors",
    "vacuumProtocolCheck",
    "timestampNtz",
    // Our files are sorted by the clustering columns, and carry stats for them.
    "clustering",
    // Each file's rows take fresh ids above the table's high-water mark. An append moves no row, so every id is stable.
    "rowTracking",
    // Columns are widened only at open, and only where the table enables it; earlier type changes are kept.
    "typeWidening",
    // Each identity column the record does not write is generated, from values reserved ahead in the log.
    "identityColumns",
    // Each commit's timestamp follows the one before it, which the snapshot keeps.
    "inCommitTimestamp",
    // A table that has it gets its partition columns in every file, each with its file's partition value.
    "materializePartitionColumns",
    // Its tables map their columns and give arrays' elements ids of their own, which our files carry; the rest of what
    // it asks, our files already are.
    "icebergCompatV2",
    // Its variant columns are written in Parquet's variant encoding (`io::parquet_variant`).
    "variantType",
    // Its variant columns are written shredded while `delta.enableVariantShredding` is true, and whole otherwise.
    "variantShredding",
    // Each column the record does not write takes its default, where it is a literal; any other refuses the table.
    "allowColumnDefaults",
];

/// The domain that holds a row-tracking table's highest row id.
mod compact;
pub(crate) use compact::{in_file, partition_values};

const ROW_TRACKING: &str = "delta.rowTracking";

/// The domain that holds a clustered table's clustering columns.
const CLUSTERING: &str = "delta.clustering";

/// A string bound in a file's statistics is cut to this many characters, as Delta's own writer cuts it.
const STRING_PREFIX: usize = 32;

/// How many leaf columns take statistics when the table does not say.
const INDEXED_COLUMNS: usize = 32;

/// What a null partition value reads as in a data file's path.
const NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Returns the destination `config` names, writing its default table and, through Unity Catalog, any other a row
/// names, each opened when the first row for it arrives, for that row's record type. `Err` when Unity Catalog cannot
/// be signed in to; a restart tries again.
pub(crate) fn destination(
    config: &DeltaDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    records: Option<&Records>,
    secrets: &HeldSecrets,
) -> Result<FileDestination, IoError> {
    let runtime = objects::runtime()?;
    // One sign-in for every table the destination opens.
    let signed_in = signed_in(
        &config.table,
        "the delta destination",
        Operation::ReadWrite,
        d.stall_after,
        secrets,
    )?;
    let default = config.table.name().to_string();
    let open = {
        let (config, d, account, secrets, runtime) = (
            config.clone(),
            d.clone(),
            account.clone(),
            secrets.clone(),
            runtime.clone(),
        );
        move |table: &str, record: &WrittenRecord, listed: &ListedColumns, comment: Option<String>| {
            let mut config = config.clone();
            config.listed = listed.clone();
            config.comment = comment;
            if let Some(unity) = &mut config.table.unity_catalog {
                unity.table = table.to_string();
            }
            target(&config, &d, &account, record, &secrets, &runtime, signed_in.as_ref())
        }
    };
    let tables = Tables {
        default,
        records: records.cloned().unwrap_or_default(),
        sort_order: config.sort_order.clone(),
        open: Box::new(open),
    };
    let files = FileConfig::new(d, config.file_interval, config.in_flight);
    Ok(FileDestination::new(
        "delta",
        &d.name,
        files,
        Writes::Tables(tables),
        runtime,
        account.clone(),
    ))
}

/// The table `config` names, found through `signed_in` when Unity Catalog holds it. It is read, or created from
/// `record` when missing, and the record's new columns are added to it before any file is written. A rejection is a
/// table the destination cannot write as it is set up; any other error is transient.
fn target(
    config: &DeltaDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    written: &WrittenRecord,
    secrets: &HeldSecrets,
    runtime: &Arc<tokio::runtime::Runtime>,
    signed_in: Option<&UnityCatalog>,
) -> Result<Target, IoError> {
    let record = &written.record;
    let name = config.table.name();
    let refused = |why: String| IoError::rejected(format!("delta table {name}: {why}"));
    let (root, store) = opened(
        &config.table,
        signed_in,
        d.tls.as_ref(),
        d.stall_after,
        secrets,
        runtime,
    )?;
    let objects = objects::Objects {
        store: store.clone(),
        runtime: runtime.clone(),
        stall_after: d.stall_after,
        memory: account.clone(),
    };
    let mut log = Log::new(objects, &root.key).named(&d.name);
    log.to_shorten = crate::io::table::to_shorten(key(&log, &root));
    let mut committer =
        DeltaCommitter::open(log, root, record, config).map_err(|e| e.prefixed(&format!("delta table {name}")))?;
    // The protocol names no codec and no row group's size; a table names its files' size.
    let file_bytes = (committer.snapshot.metadata.property("delta.targetFileSize"))
        .and_then(size_bytes)
        .unwrap_or(config.max_object_bytes);
    committer.list();
    let committer = Arc::new(Mutex::new(committer));
    let layout = layout(&committer, record, config).map_err(refused)?;
    committer.lock().describe(&written.schemas);
    let ask: Ask = Box::new({
        let table = committer.clone();
        move |listed, format| {
            let mut held = table.lock();
            held.ask(listed.sort_order.as_deref().unwrap_or_default());
            format.set_options(held.options(), Some(held.order.clone()));
        }
    });
    Ok(Target::new(layout, store, Box::new(committer), file_bytes).asking(ask))
}

/// How `record`'s rows become files of the table `table` holds, as `table` last read it.
fn layout(
    table: &Arc<Mutex<DeltaCommitter>>,
    record: &DataType,
    config: &DeltaDestinationConfig,
) -> Result<Layout, String> {
    let options = table.lock().options();
    let format: Arc<dyn FileFormat> = match config.other_keys {
        OtherKeys::Each => {
            let table = table.clone();
            let widen = move |_: usize, widened: &DataType| table.lock().widen(widened);
            Arc::new(ParquetFormat::widening(&[record], Box::new(widen), options.clone()))
        }
        _ => Arc::new(ParquetFormat::new(vec![table.lock().file_schema()?], options.clone())),
    };
    format.set_options(options, Some(table.lock().order.clone()));
    let partitioner = Arc::new(table.lock().partitioner()?);
    Ok(Layout { format, partitioner })
}

/// The location of `table`, found through `signed_in` when Unity Catalog holds it, and the store it is in.
pub(super) fn opened(
    table: &DeltaTable,
    signed_in: Option<&UnityCatalog>,
    tls: Option<&Tls>,
    stall_after: Duration,
    secrets: &HeldSecrets,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<(Location, Arc<dyn ObjectStore>), IoError> {
    let what = format!("delta table {}", table.name());
    let (location, grant) = match table.unity_catalog.as_ref().zip(signed_in) {
        None => (table.location.clone(), None),
        Some((unity, signed_in)) => {
            let (location, grant) = unity_table(signed_in.clone(), unity).map_err(|e| e.prefixed(&what))?;
            (location, Some(grant))
        }
    };
    let root = Location::parse(&location).map_err(|why| IoError::rejected(format!("{what}: {why}")))?;
    let store = root.open(&table.storage, grant, tls, stall_after, secrets, runtime)?;
    Ok((root, store))
}

/// A client of the workspace `table` is in, signed in to as its service principal, for `whose` calls. `None` when Unity
/// Catalog does not hold it. It asks for credentials to do `operation`, and a table's credentials take at most
/// `stall_after` to arrive.
pub(super) fn signed_in(
    table: &DeltaTable,
    whose: &str,
    operation: Operation,
    stall_after: Duration,
    secrets: &HeldSecrets,
) -> Result<Option<UnityCatalog>, IoError> {
    let Some(table) = &table.unity_catalog else {
        return Ok(None);
    };
    let secret = crate::io::held(secrets, &table.client_secret, whose, "client secret")?;
    // The connector's TLS is for storage: one trusting a private CA would refuse the workspace's certificate.
    let agent = crate::io::http::agent(crate::io::http::agent_config(None, secrets)?);
    // A sign-in and a call each take at most half a stall, so asking for credentials takes at most one.
    Ok(Some(UnityCatalog::new(
        &table.workspace,
        table.client_id.clone(),
        secret,
        operation,
        agent,
        stall_after / 2,
    )))
}

/// The root of the Unity Catalog table `table`, and what Unity Catalog vends for its storage, the credentials renewed
/// before they expire. `catalog` is the provider's own: a put may need fresh credentials at any time.
fn unity_table(
    mut catalog: UnityCatalog,
    table: &UnityCatalogTable,
) -> Result<(String, objects::CatalogGrant), IoError> {
    let found = catalog.table(&table.table)?;
    let first = catalog.credentials(&found.id)?;
    let access_point = first.access_point.clone();
    let catalog = Mutex::new(catalog);
    let id = found.id;
    let first_access_point = access_point.clone();
    let credentials = vended(
        "Unity Catalog".to_string(),
        (first.credential, first.expires),
        move || {
            let mut catalog = catalog.lock();
            let grant = catalog.credentials(&id).map_err(|e| e.to_string())?;
            // The store sends every request to the first grant's access point.
            if grant.access_point != first_access_point {
                return Err(format!(
                    "Unity Catalog now vends the table's storage through the access point {:?}, not {:?}, the \
                     one in use",
                    grant.access_point, first_access_point
                ));
            }
            Ok((grant.credential, grant.expires))
        },
    );
    let grant = objects::CatalogGrant {
        credentials,
        access_point,
    };
    Ok((found.location, grant))
}

/// A column the table is partitioned by.
#[derive(Clone, Debug, PartialEq)]
struct PartitionColumn {
    name: String,
    physical: String,
    kind: Kind,
    nullable: bool,
}

/// Names the table at `root`, whose log is `log`.
fn key(log: &Log, root: &Location) -> TableKey {
    TableKey {
        destination: log.subject().to_string(),
        place: root.uri(""),
    }
}

/// Adds closed files to the table as the log's next commit.
struct DeltaCommitter {
    log: Log,
    root: Location,
    /// This worker's id in the table, which the name of each data file has when this worker maintains the table.
    writer: WriterId,
    /// The table as last read or committed.
    snapshot: Snapshot,
    /// The table's id when the destination started: one of another id at the location replaced it.
    table_id: String,
    /// The table's identity columns when the destination started, and the ones of them its files generate.
    identities: Vec<Identity>,
    sequences: Arc<Sequences>,
    /// The route's record, the record its files write (under `each`, widened by the keys seen), and the schema the
    /// Parquet writer writes it with (`parquet::Schema::named`).
    record: DataType,
    widened: DataType,
    arrow: Arc<ArrowSchema>,
    /// The destination's config: what it may change of the table, and how it writes the table's files.
    config: DeltaDestinationConfig,
    /// `arrow` as the data files carry it, under the table's physical names, then `defaulted`.
    written: Arc<ArrowSchema>,
    /// The table's columns the record does not write that take a default.
    defaulted: Vec<Defaulted>,
    /// The table's schema as last read.
    schema: StructType,
    partitions: Vec<PartitionColumn>,
    /// Whether the files' variants are shredded.
    shreds: bool,
    /// Whether the files leave out the partition columns.
    leaves_out_partitions: bool,
    /// The sort order files are written in, and the columns it was made from (`sort::columns`).
    order: SortOrder,
    sorted_by: Result<Vec<Vec<String>>, String>,
    /// The paths of the last commit's files, and its transaction's version. Every try to commit them carries this
    /// version, so a commit whose answer was lost is found in the log by it.
    tried: Vec<String>,
    txn_version: i64,
    /// The table, listed for this worker's maintenance. None before it is listed.
    maintained: Option<Listed>,
}

impl Committer for DeltaCommitter {
    fn file_path(&self, partition: &Partition, id: &str) -> String {
        let id = self.writer.data_name(self.config.changes.maintain_table, id);
        self.root.key(&relative(partition, &id))
    }

    fn commit(&mut self, files: &[DataFile]) -> Result<(), CommitError> {
        if files.is_empty() {
            return Ok(());
        }
        if !self.tried.iter().eq(files.iter().map(|f| &f.path)) {
            self.tried = files.iter().map(|f| f.path.clone()).collect();
            self.txn_version += 1;
        }
        // Other writers may have committed since the log was last read, and a commit lands only as its next version.
        self.snapshot.advance(&self.log)?;
        if self.landed() {
            tracing::debug!(name: "commit_found", target: "destinations", destination = self.log.subject(), version = self.snapshot.version, "a commit whose answer was lost had landed");
            return Ok(());
        }
        // Checked before every commit, not only after a new version was read: a read that failed may have read a change
        // first.
        self.fit().map_err(CommitError::Unfit)?;
        let now = now_millis();
        let version = self.snapshot.version + 1;
        let mut commit_info = self.snapshot.commit_info(now, "WRITE");
        commit_info["operationParameters"] = json!({"mode": "Append"});
        commit_info["isBlindAppend"] = json!(true);
        if self.snapshot.metadata.flag("delta.enableRowTracking") == Some(true) {
            commit_info["tags"] = json!({"delta.rowTracking.preserved": "true"});
        }
        // Values are reserved ahead: those the files hold were reserved in an earlier commit.
        let raised = self
            .sequences
            .raised(&self.snapshot.metadata, identity::BLOCK)
            .map_err(CommitError::Transient)?;
        let mut lines = vec![
            line("commitInfo", &commit_info),
            line(
                "txn",
                &Txn {
                    app_id: self.snapshot.app_id.clone(),
                    version: self.txn_version,
                    last_updated: Some(now),
                },
            ),
        ];
        if let Some(raised) = &raised {
            lines.push(line("metaData", &raised.metadata));
        }
        let added = (files.iter())
            .map(|file| add_action(&self.root, &self.snapshot, &self.schema, file, now, true))
            .collect::<Result<Vec<_>, String>>()
            .map_err(CommitError::Transient)?;
        lines.extend(add_lines(&self.snapshot, version, &added).map_err(CommitError::Transient)?);
        let actions = lines
            .iter()
            .map(|l| Action::parse(l))
            .collect::<Result<Vec<_>, String>>()
            .map_err(CommitError::Transient)?;
        match self.log.commit(&self.snapshot, lines.join("\n")) {
            Ok(true) => {
                self.snapshot.committed(actions);
                if let Some(raised) = raised {
                    self.sequences.reserved(raised);
                }
                Ok(())
            }
            // Refused or lost. A refusal may be of our own commit: after a server error, the store's client sends it
            // again, and the first may have landed.
            written => {
                let read = self.snapshot.advance(&self.log);
                if read.is_ok() && self.landed() {
                    return Ok(());
                }
                match written.and(read.map_err(|e| e.to_string())) {
                    Ok(()) => Err(CommitError::Conflict),
                    Err(why) => Err(CommitError::Unknown(format!(
                        "the commit may be in the table, so Smeltr reads the log before it commits again: {why}"
                    ))),
                }
            }
        }
    }
}

impl DeltaCommitter {
    /// Each partition column the files hold, by its physical name, with its place among the record's columns.
    fn partition_columns(&self) -> Vec<(String, usize)> {
        (self.partitions.iter())
            .filter_map(|p| Some((p.physical.clone(), self.written.index_of(&p.physical).ok()?)))
            .collect()
    }

    fn options(&self) -> WriterProperties {
        options(&self.snapshot.metadata, self.config.compression, None).build()
    }

    /// The schema the record's files are written with: under the table's physical names, each column the record does
    /// not write taking its default or its identity values, and the partition columns holding their partition's.
    fn file_schema(&self) -> Result<parquet::Schema, String> {
        Ok(written(&self.record, &self.widened, &self.config.other_keys)?
            .with_written(self.written.clone())
            .with_defaults(self.defaults())
            .with_computed(self.sequences.computed(&self.schema))
            .with_partition_columns(self.partition_columns(), self.leaves_out_partitions)
            .with_shredding(shredding(&self.snapshot, &self.log, &self.options()))
            .with_row_groups(ROW_GROUPS))
    }

    /// The partitioner of the record's rows, by the table's partition columns.
    fn partitioner(&self) -> Result<DeltaPartitioner, String> {
        let in_chunk = (self.partitions.iter())
            .map(|p| in_chunk(&self.record, &self.config.other_keys, std::slice::from_ref(&p.name)))
            .collect();
        Ok(DeltaPartitioner {
            columns: self.partitions.clone(),
            in_chunk,
            defaults: self.partition_defaults()?,
            unpartitioned_key_bytes: self
                .root
                .key(&format!("{}.parquet", "0".repeat(longest_name(&self.order))))
                .len(),
        })
    }

    /// What each of the files' columns takes in a row: the record's value, or its column's default.
    fn defaults(&self) -> Vec<parquet::WriteDefault> {
        // A column may be a key's (`OtherKeys::Each`), and a row that lacks the key writes the column's default.
        let written = self.arrow.fields().iter().map(|f| {
            let column = self.schema.fields.iter().find(|c| c.name == *f.name());
            (column.and_then(schema::default_of))
                .map_or(parquet::WriteDefault::Written, |(_, v)| parquet::WriteDefault::Value(v))
        });
        written
            .chain(
                self.defaulted
                    .iter()
                    .map(|d| parquet::WriteDefault::Value(d.value.clone())),
            )
            .collect()
    }

    /// The value each partition column the record does not write takes: its default, else null.
    fn partition_defaults(&self) -> Result<Vec<Option<Literal>>, String> {
        (self.partitions.iter())
            .map(|p| match self.defaulted.iter().find(|d| d.name == p.name) {
                Some(d) => read(&d.value, 0, &p.kind, std::slice::from_ref(&p.name)),
                None => Ok(None),
            })
            .collect()
    }

    /// Opens the committer of the table whose log is `log`, as `config` says. A missing table is created from `record`,
    /// and the record's new columns are added, each as far as `config.changes` allows. Err when the table cannot be
    /// written.
    fn open(
        log: Log,
        root: Location,
        record: &DataType,
        config: &DeltaDestinationConfig,
    ) -> Result<DeltaCommitter, IoError> {
        let (other_keys, changes) = (&config.other_keys, config.changes);
        // Before anything is written for it: a record Parquet cannot hold must leave the log as it was.
        let arrow = written(record, record, other_keys)
            .map_err(IoError::rejected)?
            .named()
            .clone();
        let app_id = uuid();
        let mut retry = Retry::new(Instant::now(), log.stall_after());
        let mut snapshot = loop {
            if let Some(snapshot) = Snapshot::load(&log, &app_id).map_err(IoError::transient)? {
                break snapshot;
            }
            if !changes.auto_create {
                return Err(IoError::rejected(NOT_CREATED));
            }
            let created = create(record, config).map_err(IoError::rejected)?;
            // Taken or lost, the table is read again: whoever made it, it is there.
            let error = match log.create(&commit_name(0), created.into_bytes()) {
                Ok(true) => {
                    tracing::info!(name: "table_created", target: "destinations", destination = log.subject(), partition_by = config.partition_by.len(), "a Delta table was created with the pipeline's record as its schema");
                    continue;
                }
                Ok(false) => CommitError::Conflict,
                Err(why) => CommitError::Unknown(why),
            };
            retry
                .again(error)
                .map_err(|e| e.prefixed("the table could not be created"))?;
        };
        let Evolved {
            schema,
            identities,
            generated,
            partitions,
        } = evolved(&log, &mut snapshot, record, other_keys, &arrow, changes)?;
        let named = snapshot.metadata.property(CODEC);
        if parquet::codec(named, config.compression).is_none() {
            tracing::warn!(name: "codec_not_written", target: "destinations", destination = log.subject(), table = config.table.name(), codec = named, "the table asks for a codec Smeltr does not write, so Smeltr uses the destination's codec");
        }
        let defaulted = schema::defaulted(&arrow, &schema);
        let written = files(&arrow, &schema, &defaulted);
        let sequences = Arc::new(Sequences::new(generated, log.clone()));
        Ok(DeltaCommitter {
            writer: WriterId::of(&key(&log, &root)),
            log,
            root,
            order: sort::order(&snapshot, &schema, config.table.name()),
            sorted_by: sort::columns(&snapshot),
            shreds: shreds(&snapshot),
            leaves_out_partitions: leaves_out_partitions(&snapshot),
            identities,
            sequences,
            table_id: snapshot.metadata.id.clone(),
            snapshot,
            record: record.clone(),
            widened: record.clone(),
            arrow,
            config: config.clone(),
            written,
            defaulted,
            schema,
            partitions,
            txn_version: 0,
            tried: Vec::new(),
            maintained: None,
        })
    }

    /// Gives the table the comment its rows give it, and each column the description `schemas` give its field, when
    /// `evolve schema` lets the destination change the table. A comment that is already there stays.
    fn describe(&mut self, schemas: &[Arc<crate::schema::Schema>]) {
        if !self.config.changes.evolve_schema {
            return;
        }
        let commented = change(&self.log, &mut self.snapshot, "the comments", |table| {
            fits(table).map_err(IoError::rejected)?;
            let mut metadata = table.metadata.clone();
            let mut schema = StructType::parse(&metadata.schema_string).map_err(IoError::rejected)?;
            let described = schema::describe(&mut schema.fields, "", schemas);
            if described {
                metadata.schema_string = schema.to_json();
            }
            let blank = metadata.description.as_deref().is_none_or(str::is_empty);
            if blank && self.config.comment.is_some() {
                metadata.description = self.config.comment.clone();
            } else if !described {
                return Ok(Next::Done(()));
            }
            let operation = if described {
                "CHANGE COLUMN"
            } else {
                "SET TBLPROPERTIES"
            };
            Ok(Next::Commit(operation, Box::new(metadata)))
        });
        let commented = commented.map(|(_, committed)| committed.is_some());
        log_commented(
            self.log.subject(),
            self.config.table.name(),
            commented.map_err(|e| e.to_string()),
        );
    }

    /// Asks the table for the sort order `columns`, and sorts the files written from now on by the order it then has.
    fn ask(&mut self, columns: &[String]) {
        let asked = self.add_sort_order(columns);
        log_asked(self.log.subject(), self.config.table.name(), columns, asked);
        // An order that has not changed is not read again, so a warning that it cannot be applied comes once.
        let sorted_by = sort::columns(&self.snapshot);
        self.order = match sorted_by == self.sorted_by {
            true => sort::with_ranges(self.order.clone(), &self.snapshot),
            false => sort::order(&self.snapshot, &self.schema, self.config.table.name()),
        };
        self.sorted_by = sorted_by;
    }

    /// Sorts the table by `columns`, when `evolve schema` lets the destination change the table and it has no sort order.
    /// Any other table stays as it is, and so does a clustered one, which is sorted by its clustering columns.
    fn add_sort_order(&mut self, columns: &[String]) -> Result<Asked, String> {
        if columns.is_empty() {
            return Ok(Asked::Had);
        }
        // Another writer may have given the table an order, or removed it, since the last commit.
        self.snapshot.advance(&self.log).map_err(|e| e.to_string())?;
        self.fit()?;
        let paths = sort::paths(columns, &self.schema)?;
        let evolves = self.config.changes.evolve_schema;
        let changed = change(&self.log, &mut self.snapshot, "the sort order", |table| {
            fits(table).map_err(IoError::rejected)?;
            let columns = sort::columns(table);
            let given = table.metadata.property(sort::SORT_ORDER).is_some() || columns != Ok(Vec::new());
            if given || !evolves {
                return Ok(Next::Done(columns.as_ref() == Ok(&paths)));
            }
            let mut metadata = table.metadata.clone();
            (metadata.configuration).insert(sort::SORT_ORDER.into(), json!(paths).to_string());
            Ok(Next::Commit("SET TBLPROPERTIES", Box::new(metadata)))
        });
        Ok(match changed.map_err(|e| e.to_string())? {
            (_, Some(_)) => Asked::Set,
            (true, None) => Asked::Had,
            (false, None) => Asked::Kept,
        })
    }

    /// Lists the table for this worker to maintain.
    fn list(&mut self) {
        let maintainer = DeltaMaintainer {
            log: self.log.clone(),
            root: self.root.clone(),
            writers: Writers::seen_by(self.writer.clone()),
            config: self.config.clone(),
            day: Day::default(),
        };
        let key = key(&self.log, &self.root);
        self.maintained = Some(Listed::new(key, Box::new(maintainer)));
    }

    /// Takes the table as last read when the files this destination writes fit it: its columns hold the record's
    /// fields under the physical names the files carry, and its partitioning is the one the files are written by.
    /// Columns another writer added, and features this writer supports, change nothing. Err names what does not fit.
    fn fit(&mut self) -> Result<(), String> {
        let (now, evolution) = seen(
            &self.snapshot,
            &self.widened,
            &self.config.other_keys,
            &self.arrow,
            self.config.changes,
        )?;
        let defaulted = schema::defaulted(&self.arrow, &now.schema);
        // A column another writer widened still takes this writer's files of its earlier type, as the protocol lets a
        // table hold, and their stats are read by the schema they were written by.
        let widened = files(&self.arrow, &now.schema, &defaulted) != self.written;
        let why = if self.snapshot.metadata.id != self.table_id {
            "another table replaced the one at its location"
        } else if now.identities != self.identities {
            "another writer changed the table's identity columns"
        } else if !evolution.changed.is_empty() {
            "another writer dropped a column the record writes"
        } else if defaulted != self.defaulted {
            "another writer changed the default of a column the record does not write"
        } else if widened && !schema::only_widened(&self.schema, &now.schema) {
            "another writer changed a column the record writes"
        } else if now.partitions != self.partitions {
            "another writer changed the table's partitioning"
        } else if shreds(&self.snapshot) != self.shreds {
            "another writer changed whether the table's variants are shredded"
        } else if leaves_out_partitions(&self.snapshot) != self.leaves_out_partitions {
            "another writer changed whether the table's files have its partition columns"
        } else {
            if !widened {
                self.schema = now.schema;
            }
            return Ok(());
        };
        Err(why.to_string())
    }

    /// The schema that files of the record widened by its keys (`OtherKeys::Each`) are written with, once the table
    /// holds a column for each key. Err when the table no longer fits the files, cannot take a key's column, or cannot
    /// be read yet.
    fn widen(&mut self, widened: &DataType) -> Result<parquet::Schema, Refused> {
        let arrow = written(&self.record, widened, &self.config.other_keys)?.named().clone();
        self.snapshot.advance(&self.log)?;
        self.fit().map_err(Refused::Unfit)?;
        let evolved = evolved(
            &self.log,
            &mut self.snapshot,
            widened,
            &self.config.other_keys,
            &arrow,
            self.config.changes,
        );
        // Committing the columns reads any commit another writer made first, and the files open now must fit the table
        // as that leaves it.
        self.fit().map_err(Refused::Unfit)?;
        let evolved = evolved?;
        let generating = generated(&self.identities, &self.arrow, &self.snapshot.metadata.partition_columns)?;
        if evolved.generated != generating {
            return Err(
                "a key has the name of an identity column, which the table generates: rename the key"
                    .to_string()
                    .into(),
            );
        }
        self.defaulted = schema::defaulted(&arrow, &evolved.schema);
        self.written = files(&arrow, &evolved.schema, &self.defaulted);
        self.arrow = arrow;
        self.schema = evolved.schema;
        self.widened = widened.clone();
        Ok(self.file_schema()?)
    }

    /// Whether the last commit is in the log as last read.
    fn landed(&self) -> bool {
        self.snapshot.our_version() == Some(self.txn_version)
    }
}

/// A data file to add to the table, by its add action, which has no row ids until the commit ([`add_lines`]).
struct Added {
    action: Value,
    rows: u64,
}

/// Returns `file` as an [`Added`] for the table at `root`, which `snapshot` shows and whose schema is `schema`.
/// `data_change` says whether its rows are new to the table.
fn add_action(
    root: &Location,
    snapshot: &Snapshot,
    schema: &StructType,
    file: &DataFile,
    now: i64,
    data_change: bool,
) -> Result<Added, String> {
    let partition_values: Map<String, Value> = (file.partition.values.iter())
        .map(|(physical, text)| {
            let value = if text.is_empty() { Value::Null } else { json!(text) };
            (physical.clone(), value)
        })
        .collect();
    let relative = file
        .path
        .strip_prefix(&root.key(""))
        .ok_or_else(|| format!("{} is not under the table's root", file.path))?
        .trim_start_matches('/');
    let mut action = json!({
        "path": uri_path(relative),
        "partitionValues": partition_values,
        "size": file.size_bytes,
        "modificationTime": now,
        "dataChange": data_change,
    });
    if let Some(metadata) = file.metadata.as_deref() {
        let columns = stats_columns(schema, &snapshot.metadata, &ordered(snapshot)?);
        let stats = stats(metadata, schema, &columns, file.record_count);
        action["stats"] = json!(stats.to_string());
    }
    if let Some(order) = file.sort_order.as_ref().filter(|order| order.declared_id().is_some()) {
        action["tags"] = json!({ sort::SORT_ORDER: sort::text(order) });
    }
    Ok(Added {
        action,
        rows: file.record_count,
    })
}

/// The `add` line of each of `files`, for a commit at `version`. In a table that tracks rows, each file takes row ids of
/// its own, and a last line raises the high-water mark.
fn add_lines<'a>(
    snapshot: &Snapshot,
    version: i64,
    files: impl IntoIterator<Item = &'a Added>,
) -> Result<Vec<String>, String> {
    let mut high_water_mark = high_water_mark(snapshot)?;
    let mut lines = Vec::new();
    for Added { action, rows } in files {
        let mut add = action.clone();
        if let Some(high) = &mut high_water_mark {
            add["baseRowId"] = json!(*high + 1);
            add["defaultRowCommitVersion"] = json!(version);
            *high += *rows as i64;
        }
        lines.push(line("add", &add));
    }
    if let Some(high) = high_water_mark {
        let domain = DomainMetadata {
            domain: ROW_TRACKING.into(),
            configuration: json!({"rowIdHighWaterMark": high}).to_string(),
            removed: false,
        };
        lines.push(line("domainMetadata", &domain));
    }
    Ok(lines)
}

/// The table as this worker maintains it. It shares nothing with the destination's writes: it reads the table itself.
struct DeltaMaintainer {
    log: Log,
    root: Location,
    /// The writers of the files that this worker has read of the table.
    writers: Writers,
    config: DeltaDestinationConfig,
    /// The new files that compaction has read since it last checked the table's ranges.
    day: Day,
}

/// The table as a run of maintenance read it, which this writer supports (`fits`). Each step that deletes or rewrites
/// files takes one, so none runs on a table this writer does not support.
pub(crate) struct Fit {
    snapshot: Snapshot,
    schema: StructType,
}

impl Fit {
    /// Returns the table `snapshot` shows as a `Fit`. Err names what this writer does not support of it.
    pub(crate) fn of(snapshot: Snapshot) -> Result<Fit, String> {
        fits(&snapshot)?;
        let schema = StructType::of(&snapshot.protocol, &snapshot.metadata)?;
        Ok(Fit { snapshot, schema })
    }

    pub(crate) fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// Reads the commits since the last read. Err when the table no longer fits, and the run then changes nothing more.
    fn advance(&mut self, log: &Log) -> Result<(), String> {
        let shredded = shreds(&self.snapshot);
        self.snapshot.advance(log).map_err(|e| e.to_string())?;
        fits(&self.snapshot)?;
        // The run may have written shredded files, which the table no longer accepts.
        if shredded && !shreds(&self.snapshot) {
            return Err("another writer turned off the shredding of the table's variants".to_string());
        }
        self.schema = StructType::of(&self.snapshot.protocol, &self.snapshot.metadata)?;
        Ok(())
    }
}

impl DeltaMaintainer {
    /// The table as it is now. Err when it is gone or this writer does not support it.
    fn read(&self) -> Result<Fit, String> {
        Fit::of(Snapshot::load(&self.log, &uuid())?.ok_or("the table is gone")?)
    }

    /// Writes a checkpoint when a version in `landed` makes one due, then the version checksum files and the compacted
    /// commits. It logs what it leaves undone, and returns whether it left nothing.
    fn shorten_log(&self, fit: &mut Fit, landed: &[i64]) -> bool {
        let subject = self.log.subject();
        let newest_checkpoint = |fit: &Fit| fit.snapshot.checkpoint.as_ref().map(|checkpoint| checkpoint.version);
        let before = newest_checkpoint(fit);
        let checkpointed = !checkpoint::due(&fit.snapshot, landed) || self.checkpoint(fit);
        // Checksum files are written from the previous checkpoint as well as the newest, so that no version between them
        // is left out. After a commit whose files cannot be counted, the checksum files start again at the newest
        // checkpoint.
        let last = fit.snapshot.version;
        let summed = (BTreeSet::from([before, newest_checkpoint(fit)]).into_iter().flatten())
            .try_for_each(|checkpoint| Checksum::newest(&self.log, checkpoint, last)?.write_through(&self.log, last));
        if let Err(why) = &summed {
            tracing::warn!(name: "checksums_not_written", target: "destinations", destination = subject, error = %why, "failed to write a Delta table's version checksum files; will retry on the next run");
        }
        let compacted = compact_commits(&self.log, &mut fit.snapshot);
        if let Err(why) = &compacted {
            tracing::warn!(name: "commits_not_compacted", target: "destinations", destination = subject, error = %why, "a Delta table's commits could not be compacted, so they are read one by one until its next checkpoint: the worker tries again at its next run");
        }
        checkpointed && summed.is_ok() && compacted.is_ok()
    }

    /// Writes a checkpoint of the table's newest version, then deletes the log entries that have expired before it.
    /// Returns whether it wrote the checkpoint.
    fn checkpoint(&self, fit: &mut Fit) -> bool {
        let subject = self.log.subject();
        match checkpoint::write(&self.log, &fit.snapshot, self.config.compression) {
            Ok(written) => fit.snapshot.checkpoint = Some(written),
            Err(why) => {
                tracing::warn!(name: "checkpoint_failed", target: "destinations", destination = subject, error = %why, version = fit.snapshot.version, "failed to checkpoint Delta table; reading full log until a checkpoint is written, will retry on the next run");
                return false;
            }
        }
        if self.config.changes.maintain_table
            && let Err(why) =
                checkpoint::clean(&self.log, fit, now_millis()).and(checkpoint::sweep_sidecars(&self.log, fit))
        {
            tracing::warn!(name: "log_not_cleaned", target: "destinations", destination = subject, error = %why, "the table's expired log entries could not be deleted: the worker that writes the next checkpoint tries again");
        }
        true
    }
}

impl Maintain for DeltaMaintainer {
    fn maintain(&mut self, maintenance: Maintenance, memory: &Arc<MemoryAccount>) {
        let compacts = self.config.changes.maintain_table && maintenance != Maintenance::EveryMinute;
        let landed = std::mem::take(&mut *self.log.to_shorten.lock());
        if !compacts && landed.is_empty() {
            return;
        }
        self.log.charge_to(memory);
        let read = self.read();
        if let Err(why) = &read {
            tracing::warn!(name: "table_not_maintained", target: "destinations", destination = self.log.subject(), error = %why, "failed to read table for maintenance; will retry on the next run");
        }
        let mut read = read.ok();
        if !landed.is_empty() && !read.as_mut().is_some_and(|fit| self.shorten_log(fit, &landed)) {
            self.log.to_shorten.lock().extend(landed);
        }
        if compacts && let Some(fit) = &mut read {
            self.compact_and_sweep(fit, maintenance);
        }
    }
}

impl DeltaMaintainer {
    /// Compacts the table's files. In a daily run, the caretaker then removes the orphan files. It logs what it leaves
    /// undone.
    fn compact_and_sweep(&mut self, fit: &mut Fit, maintenance: Maintenance) {
        // First, because it reads which workers wrote the table's files.
        if let Err(why) = self.compact(fit, maintenance) {
            tracing::warn!(name: "files_not_compacted", target: "destinations", destination = self.log.subject(), error = %why, "the table's files could not all be compacted");
        }
        // Compaction may have stopped at a commit that this writer does not support, so the table is read again.
        if maintenance == Maintenance::Daily
            && self.writers.caretaker()
            && let Err(why) = (self.read()).and_then(|fit| checkpoint::sweep(&self.log, &self.root, &fit))
        {
            tracing::warn!(name: "orphan_files_left", target: "destinations", destination = self.log.subject(), error = %why, "the table's orphan files could not all be removed: the worker tries again in a day");
        }
    }
}

/// The table as `snapshot` shows it, read for files of `record`, which carry `arrow`: its schema, identity columns and
/// partition columns, and how the record's columns change its schema. Err when this writer cannot write it.
fn seen(
    snapshot: &Snapshot,
    record: &DataType,
    other_keys: &OtherKeys,
    arrow: &ArrowSchema,
    changes: TableChanges,
) -> Result<(Evolved, schema::Evolution), String> {
    fits(snapshot)?;
    let current = StructType::of(&snapshot.protocol, &snapshot.metadata)?;
    // Before the record's columns are committed: a table this writer refuses keeps its log as it was.
    let identities = identity::columns(&current)?;
    let generated = generated(&identities, arrow, &snapshot.metadata.partition_columns)?;
    let mapping = mapping(&snapshot.protocol, &snapshot.metadata)?;
    let evolution = schema::table_schema(
        record,
        other_keys,
        Some(&current),
        mapping,
        // With evolve schema off, a column the table holds narrower is written as the table holds it, as in a table
        // that widens none.
        widens(snapshot).filter(|_| changes.evolve_schema),
        variants(snapshot),
    )?;
    if evolution.mapping != mapping && snapshot.metadata.property("delta.columnMapping.maxColumnId").is_none() {
        // An id above the schema's may still be in the files of a column another writer dropped.
        return Err(
            "the table uses column mapping but lacks `delta.columnMapping.maxColumnId`, so new record columns cannot be \
             assigned IDs"
                .to_string(),
        );
    }
    if let Some(why) = schema::refused_column(&evolution.schema) {
        return Err(why);
    }
    let evolved = Evolved {
        partitions: partition_columns(&snapshot.metadata, &evolution.schema)?,
        schema: current,
        identities,
        generated,
    };
    Ok((evolved, evolution))
}

/// Commits `record`'s new or wider columns to the table, and returns the table's columns once it holds them. The
/// record's files are written with the Arrow schema `arrow`. The table is taken as `snapshot` last read it, and
/// `snapshot` takes each commit.
fn evolved(
    log: &Log,
    snapshot: &mut Snapshot,
    record: &DataType,
    other_keys: &OtherKeys,
    arrow: &ArrowSchema,
    changes: TableChanges,
) -> Result<Evolved, IoError> {
    let what = "the record's new or wider columns";
    let (evolved, committed) = change(log, snapshot, what, |table| {
        let (evolved, evolution) = seen(table, record, other_keys, arrow, changes).map_err(IoError::rejected)?;
        if evolution.changed.is_empty() {
            return Ok(Next::Done(evolved));
        }
        if !changes.evolve_schema {
            return Err(IoError::rejected(not_evolved(&evolution.changed)));
        }
        let mut metadata = table.metadata.clone();
        metadata.schema_string = evolution.schema.to_json();
        // A table that records no highest id stays without one: a column another writer dropped may have had a higher id
        // than its schema shows.
        let max = metadata.configuration.get_mut("delta.columnMapping.maxColumnId");
        if let (Mapping::Name { max_column_id, .. }, Some(max)) = (evolution.mapping, max) {
            *max = max_column_id.to_string();
        }
        // Named as Delta names its own: a commit that both widens and adds is named for the widening.
        let operation = if evolution.widened {
            "CHANGE COLUMN"
        } else {
            "ADD COLUMNS"
        };
        Ok(Next::Commit(operation, Box::new(metadata)))
    })?;
    if let Some(operation) = committed {
        tracing::info!(name: "schema_evolved", target: "destinations", destination = log.subject(), operation, version = snapshot.version, "a Delta table's schema gained the pipeline's new columns");
    }
    Ok(evolved)
}

/// What a change to a table's metadata needs next ([`change`]).
enum Next<T> {
    /// Nothing: the table is as it should be.
    Done(T),
    /// A commit of this metadata, by this operation's name.
    Commit(&'static str, Box<Metadata>),
}

/// Commits the metadata that `next` asks for, until it asks for none. `next` is given the table as last read, and
/// `snapshot` takes each commit. Returns what `next` then gives, and the operation of this writer's last commit, None
/// when it made none. Err names `what` could not be committed.
fn change<T>(
    log: &Log,
    snapshot: &mut Snapshot,
    what: &str,
    mut next: impl FnMut(&Snapshot) -> Result<Next<T>, IoError>,
) -> Result<(T, Option<&'static str>), IoError> {
    let mut retry = Retry::new(Instant::now(), log.stall_after());
    let mut committed = None;
    loop {
        let (operation, metadata) = match next(snapshot)? {
            Next::Done(done) => return Ok((done, committed)),
            Next::Commit(operation, metadata) => (operation, metadata),
        };
        let info = line("commitInfo", &snapshot.commit_info(now_millis(), operation));
        let parsed = Action::parse(&info).map_err(IoError::transient)?;
        let body = [info, line("metaData", &metadata)].join("\n");
        // Whether another writer took this version or the answer was lost, the log is read again, and the change is made
        // if the table still needs it.
        match log.commit(snapshot, body) {
            Ok(true) => {
                snapshot.committed(vec![parsed, Action::Metadata(metadata)]);
                committed = Some(operation);
            }
            taken_or_lost => {
                let error = taken_or_lost.map_or_else(CommitError::Unknown, |_| CommitError::Conflict);
                retry
                    .again(error)
                    .map_err(|e| e.prefixed(&format!("{what} could not be committed")))?;
                snapshot.advance(log).map_err(|e| IoError::transient(e.to_string()))?;
            }
        }
    }
}

/// A table's columns once a record's are committed (`evolved`).
struct Evolved {
    /// The table's schema.
    schema: StructType,
    /// The table's identity columns, and the ones of them the record's files generate.
    identities: Vec<Identity>,
    generated: Vec<Identity>,
    /// The table's partition columns, as its schema will have them once the record's columns are added.
    partitions: Vec<PartitionColumn>,
}

/// The schema that files of `record` are written with, before the table names their columns: under `each`,
/// `widened` by the keys seen.
fn written(record: &DataType, widened: &DataType, other_keys: &OtherKeys) -> Result<parquet::Schema, String> {
    let route = parquet::Schema::route(record)?;
    match other_keys {
        OtherKeys::Each => route.with_keys(widened),
        _ => route.with_other_keys(other_keys),
    }
}

/// The identity columns of `identities` whose values this writer generates: the ones the record, of `arrow`, does not
/// write. Err when the record writes one the table lets no writer set, or one it generates partitions the table.
fn generated(
    identities: &[Identity],
    arrow: &ArrowSchema,
    partition_columns: &[String],
) -> Result<Vec<Identity>, String> {
    let mut generated = Vec::new();
    for column in identities {
        if arrow.field_with_name(&column.name).is_ok() {
            if !column.explicit {
                return Err(format!(
                    "the record writes {}, an identity column the table generates and lets no writer set",
                    column.name
                ));
            }
        } else if partition_columns.contains(&column.name) {
            return Err(format!(
                "the table is partitioned by its identity column {}, which this writer generates",
                column.name
            ));
        } else {
            generated.push(column.clone());
        }
    }
    Ok(generated)
}

/// The schema the data files are written with: `arrow` under the table's physical names (`schema::physical`), then each
/// of `defaulted`.
fn files(arrow: &ArrowSchema, schema: &StructType, defaulted: &[Defaulted]) -> Arc<ArrowSchema> {
    let physical = schema::physical(arrow, schema);
    if defaulted.is_empty() {
        return physical;
    }
    let fields: Vec<Arc<Field>> = (physical.fields().iter().cloned())
        .chain(defaulted.iter().map(|d| Arc::new(d.field.clone())))
        .collect();
    Arc::new(ArrowSchema::new_with_metadata(fields, physical.metadata().clone()))
}

/// Commit 0 of a table of `record`, its other keys, partition columns and sort order as `config` says, which every Delta
/// reader opens. With a sort order and no partition columns, it is a table clustered by the order's columns. Its files
/// name their columns as the record does.
fn create(record: &DataType, config: &DeltaDestinationConfig) -> Result<String, String> {
    let (other_keys, partition_by) = (&config.other_keys, &config.partition_by);
    let evolution = schema::table_schema(record, other_keys, None, Mapping::None, None, Variants::Json)?;
    for name in partition_by {
        written_partition_column(&evolution.schema, name)?;
    }
    // A table no data file of the record fits is refused before it is made, not after.
    if let Some(why) = schema::refused_column(&evolution.schema) {
        return Err(why);
    }
    parquet::Schema::route(record)?.with_other_keys(other_keys)?;
    let now = now_millis();
    // The rows that name the order may have a column that `record` lacks. The table is then created unsorted.
    let order = (config.listed.sort_order.as_ref()).and_then(|columns| sort::paths(columns, &evolution.schema).ok());
    // A table cannot be both partitioned and clustered.
    let (clustering, sorted) = match partition_by.is_empty() {
        true => (order, None),
        false => (None, order),
    };
    let protocol = Protocol {
        min_reader_version: 1,
        min_writer_version: if clustering.is_some() { 7 } else { 2 },
        reader_features: None,
        // Writer version 7 has only the features it names, so it names the ones version 2 has too.
        writer_features: (clustering.as_ref()).map(|_| {
            ["appendOnly", "invariants", "domainMetadata", "clustering"]
                .map(String::from)
                .to_vec()
        }),
    };
    let metadata = Metadata {
        id: uuid(),
        name: None,
        description: None,
        format: Format {
            provider: "parquet".to_string(),
            options: Default::default(),
        },
        schema_string: evolution.schema.to_json(),
        partition_columns: partition_by.to_vec(),
        created_time: Some(now),
        configuration: (sorted.iter())
            .map(|paths| (sort::SORT_ORDER.to_string(), json!(paths).to_string()))
            // Trino plans queries on a large table faster from a checkpoint with typed statistics than from one with JSON
            // alone.
            .chain([("delta.checkpoint.writeStatsAsStruct".to_string(), "true".to_string())])
            .collect(),
        rest: Map::new(),
    };
    let mut lines = vec![
        line(
            "commitInfo",
            &json!({"timestamp": now, "operation": "CREATE TABLE", "engineInfo": "smeltr"}),
        ),
        line("protocol", &protocol),
        line("metaData", &metadata),
    ];
    lines.extend(clustering.map(|paths| {
        let domain = DomainMetadata {
            domain: CLUSTERING.into(),
            configuration: json!({"clusteringColumns": paths}).to_string(),
            removed: false,
        };
        line("domainMetadata", &domain)
    }));
    Ok(lines.join("\n"))
}

/// Err names what keeps this writer from writing the table: a protocol or a feature it does not support, or
/// constraints it cannot check.
fn fits(snapshot: &Snapshot) -> Result<(), String> {
    let protocol = &snapshot.protocol;
    let features = protocol.writer_features.as_deref().unwrap_or_default();
    if protocol.min_writer_version > 7 {
        return Err(needs(&format!("writer version {}", protocol.min_writer_version)));
    }
    if let Some(feature) = features.iter().find(|f| !WRITER_FEATURES.contains(&f.as_str())) {
        return Err(needs(&format!("the writer feature {feature}")));
    }
    let metadata = &snapshot.metadata;
    supported(protocol, metadata)?;
    if let Some(key) = metadata
        .configuration
        .keys()
        .find(|k| k.starts_with("delta.constraints."))
    {
        return Err(format!(
            "the table has the check constraint {key}, which this writer does not check"
        ));
    }
    page_version(metadata)?;
    let mapping = mapping(protocol, metadata)?;
    if iceberg_compat_v2(metadata) {
        if mapping == Mapping::None {
            return Err("the table is IcebergCompatV2 and maps no columns, which IcebergCompatV2 requires".to_string());
        }
        if features.iter().any(|f| f == "deletionVectors") && metadata.flag("delta.enableDeletionVectors") == Some(true)
        {
            return Err(
                "the table is IcebergCompatV2 and enables deletion vectors, which IcebergCompatV2 forbids".to_string(),
            );
        }
        if let Some(why) = schema::not_iceberg(&StructType::parse(&metadata.schema_string)?) {
            return Err(why);
        }
    }
    Ok(())
}

/// Whether the table is IcebergCompatV2, which an Iceberg reader can read once its metadata is converted.
fn iceberg_compat_v2(metadata: &Metadata) -> bool {
    metadata.flag("delta.enableIcebergCompatV2") == Some(true)
}

/// The table's column mapping. Err for a mode this writer does not write.
fn mapping(protocol: &Protocol, metadata: &Metadata) -> Result<Mapping, String> {
    match schema::mapping_mode(protocol, metadata) {
        "none" => Ok(Mapping::None),
        // A writer writes both alike: physical names, and each column's id as its field id. Only readers differ.
        "name" | "id" => {
            // Without its highest id, a table is written only as long as no new column needs one; see `open`.
            let max_column_id = (metadata.property("delta.columnMapping.maxColumnId"))
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0);
            let iceberg = iceberg_compat_v2(metadata);
            // The highest id a table records may be below one its schema gives: another writer may leave the ids of
            // arrays' elements out of its count, and Smeltr 1.5.0 and earlier could record 0.
            let max_column_id = max_column_id.max(schema::max_id(&StructType::parse(&metadata.schema_string)?));
            Ok(Mapping::Name { max_column_id, iceberg })
        }
        other => Err(format!("column mapping mode {other} is not supported")),
    }
}

/// The table's partition columns, each a top-level column of a type this writer writes a partition value of.
fn partition_columns(metadata: &Metadata, schema: &StructType) -> Result<Vec<PartitionColumn>, String> {
    (metadata.partition_columns.iter())
        .map(|name| {
            let (physical, kind) = written_partition_column(schema, name)?;
            Ok(PartitionColumn {
                name: name.clone(),
                physical,
                kind,
                nullable: schema
                    .fields
                    .iter()
                    .find(|f| f.name == *name)
                    .is_none_or(|f| f.nullable),
            })
        })
        .collect()
}

/// Why a table created for `record` could not be partitioned by `partitionBy`; `None` when it could. Compile asks for
/// it, so a save is refused whenever a creation would be. `None` too when the record makes no table at all, which
/// compile reports on its own.
pub(crate) fn partition_refusal(config: &DeltaDestinationConfig, record: &DataType) -> Option<String> {
    let evolution = schema::table_schema(record, &config.other_keys, None, Mapping::None, None, Variants::Json).ok()?;
    (config.partition_by.iter()).find_map(|name| written_partition_column(&evolution.schema, name).err())
}

/// `name`'s physical name and kind, where it is a partition column this writer writes values of.
fn written_partition_column(schema: &StructType, name: &str) -> Result<(String, Kind), String> {
    let (physical, kind) = schema::partition_column(schema, name)?;
    if kind == Kind::Binary {
        return Err(format!(
            "the table is partitioned by {name}, a {kind} column, which this writer does not write"
        ));
    }
    Ok((physical, kind))
}

/// A data file's path under the table's root: Hive-style partition directories, then the file.
fn relative(partition: &Partition, id: &str) -> String {
    let mut name = partition.path.join("/");
    if !name.is_empty() {
        name.push('/');
    }
    name.push_str(id);
    name.push_str(".parquet");
    name
}

/// `path` as an add action names it: a URI path, so a `%` the directory names carry is escaped again.
fn uri_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for &b in path.as_bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'_' | b'~' | b'/' | b'=' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Partitions rows by the table's partition columns: one directory per column, the value in the log as Delta writes
/// it, an empty string for null.
struct DeltaPartitioner {
    columns: Vec<PartitionColumn>,
    /// The path each of `columns` has in a row's chunk (`table::in_chunk`).
    in_chunk: Vec<Vec<String>>,
    /// The value each of `columns` takes in a row that does not write it.
    defaults: Vec<Option<Literal>>,
    /// The length of a data file's key with no partition directories.
    unpartitioned_key_bytes: usize,
}

impl Partitioner for DeltaPartitioner {
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String> {
        if self.columns.is_empty() {
            return Ok(Partition {
                table: None,
                part: 0,
                path: Vec::new(),
                values: Vec::new(),
            });
        }
        let columns = row
            .columns
            .as_ref()
            .ok_or("the row has no columns, and a table is partitioned by its columns")?;
        let batch = columns.chunk.batch();
        let at = columns.row as usize;
        let mut path = Vec::with_capacity(self.columns.len());
        let mut values = Vec::with_capacity(self.columns.len());
        for ((column, default), in_chunk) in self.columns.iter().zip(&self.defaults).zip(&self.in_chunk) {
            let value = match column_at(batch, in_chunk, at)? {
                Some((c, at)) => read(&c, at, &column.kind, in_chunk)?,
                None => default.clone(),
            };
            let text = value
                .as_ref()
                .map(|v| partition_text(v, &column.kind))
                .unwrap_or_default();
            // A partition's empty value reads as null, so a file of it holds the column null.
            if text.is_empty() && !column.nullable {
                return Err(format!(
                    "{} is empty. Delta reads an empty partition value as null, which the table's column cannot hold.",
                    column.name
                ));
            }
            let segment = if text.is_empty() {
                NULL_PARTITION.to_string()
            } else {
                url_encode(&text)
            };
            path.push(format!("{}={segment}", url_encode(&column.name)));
            values.push((column.physical.clone(), text));
        }
        let key_bytes = self.unpartitioned_key_bytes + path.iter().map(|p| p.len() + 1).sum::<usize>();
        if key_bytes > objects::MAX_KEY_BYTES {
            return Err(format!(
                "the row's partition values make a key of {key_bytes} bytes, past the {} a key may hold",
                objects::MAX_KEY_BYTES
            ));
        }
        Ok(Partition {
            table: None,
            part: 0,
            path,
            values,
        })
    }
}

/// Bytes `value` says, as Delta writes a size: `104857600`, `100mb`. None for none, or nothing.
fn size_bytes(value: &str) -> Option<usize> {
    let value = value.trim().to_ascii_lowercase();
    let digits = value.find(|c: char| !c.is_ascii_digit()).unwrap_or(value.len());
    let unit = match value[digits..].trim() {
        "" | "b" => 1,
        "k" | "kb" => 1 << 10,
        "m" | "mb" => 1 << 20,
        "g" | "gb" => 1 << 30,
        _ => return None,
    };
    value[..digits]
        .parse::<usize>()
        .ok()?
        .checked_mul(unit)
        .filter(|&n| n > 0)
}

/// A partition value of a `kind` column as the log holds it. A timestamp is in UTC, as ISO 8601 writes it; a time
/// without zone is its wall clock, as the protocol writes it.
fn partition_text(value: &Literal, kind: &Kind) -> String {
    match value {
        Literal::Boolean(b) => b.to_string(),
        Literal::Int(v) => v.to_string(),
        Literal::Long(v) => v.to_string(),
        // As Java writes it, which is how Spark and the kernel read it back.
        Literal::Double(v) if v.is_infinite() => if *v > 0.0 { "Infinity" } else { "-Infinity" }.to_string(),
        Literal::Double(v) if *kind == Kind::Float => (*v as f32).to_string(),
        Literal::Double(v) => v.to_string(),
        Literal::Date(d) => iso_date(*d as i64),
        Literal::Micros(us) if *kind == Kind::Timestamp => wall_clock(*us, 6, ' '),
        Literal::Micros(us) => timestamp(*us, 6),
        Literal::String(s) => s.clone(),
        Literal::Binary(_) => unreachable!("a binary partition column is refused at start"),
    }
}

/// `micros` since the epoch as ISO 8601 in UTC, with `digits` of the second's fraction: 3 or 6.
fn timestamp(micros: i64, digits: u32) -> String {
    format!("{}Z", wall_clock(micros, digits, 'T'))
}

/// `micros` since the epoch as the date and the time of day in UTC, with no zone, `separator` between them.
fn wall_clock(micros: i64, digits: u32, separator: char) -> String {
    let (day, time) = (micros.div_euclid(MICROS_PER_DAY), micros.rem_euclid(MICROS_PER_DAY));
    let secs = time / 1_000_000;
    let fraction = time % 1_000_000 / 10i64.pow(6 - digits);
    format!(
        "{}{separator}{:02}:{:02}:{:02}.{fraction:0width$}",
        iso_date(day),
        secs / 3600,
        secs / 60 % 60,
        secs % 60,
        width = digits as usize
    )
}

/// How the table stores a new variant column: natively where the table has the `variantType` feature, but as text while
/// the table is IcebergCompatV2, which allows no variant column.
fn variants(snapshot: &Snapshot) -> Variants {
    match snapshot.protocol.writes("variantType") && !iceberg_compat_v2(&snapshot.metadata) {
        true => Variants::Native,
        false => Variants::Json,
    }
}

/// Whether the table asks for files without its partition columns, and has no feature that requires them there.
fn leaves_out_partitions(snapshot: &Snapshot) -> bool {
    snapshot.metadata.flag("delta.writePartitionColumnsToParquet") == Some(false)
        && !snapshot.protocol.writes("materializePartitionColumns")
        && !iceberg_compat_v2(&snapshot.metadata)
}

/// The version of the Parquet pages the table asks for, 1 when it asks for none. Err for a version the protocol does
/// not have.
fn page_version(metadata: &Metadata) -> Result<WriterVersion, String> {
    let version = metadata.property(PAGE_VERSION).unwrap_or("1.0.0");
    let is_number = |part: &str| part.parse::<u32>().is_ok();
    match version.split('.').collect::<Vec<_>>()[..] {
        ["1", "0", "0"] => Ok(WriterVersion::PARQUET_1_0),
        ["2", minor, patch] if is_number(minor) && is_number(patch) => Ok(WriterVersion::PARQUET_2_0),
        _ => Err(format!(
            "the table property {PAGE_VERSION} is {version:?}, which is neither 1.0.0 nor a version 2, such as 2.12.0"
        )),
    }
}

/// The settings the table's data files and checkpoints are written with: its own codec, or `destination`'s when it
/// names none this writer has, at `level` where the codec has it (`parquet::properties`). `fits` refuses a table whose
/// page version is not valid.
pub(super) fn options(metadata: &Metadata, destination: Compression, level: Option<i32>) -> WriterPropertiesBuilder {
    let name = metadata.property(CODEC);
    let codec = parquet::codec(name, destination).unwrap_or(destination);
    let options = parquet::properties(codec, level)
        .set_writer_version(page_version(metadata).unwrap_or(WriterVersion::PARQUET_1_0));
    match name {
        // The protocol's `lz4` has Hadoop's framing, and Smeltr's own is `lz4_raw`.
        Some(name) if name.eq_ignore_ascii_case("lz4") => options.set_compression(Codec::LZ4),
        _ => options,
    }
}

/// Whether the table asks for its variants shredded. The protocol forbids shredding them in any other table.
fn shreds(snapshot: &Snapshot) -> bool {
    snapshot.protocol.writes("variantShredding") && snapshot.metadata.flag("delta.enableVariantShredding") == Some(true)
}

/// How files written with `props` to the table in `log` shred their variants, if `snapshot` asks for shredding.
fn shredding(snapshot: &Snapshot, log: &Log, props: &WriterProperties) -> Option<parquet::Shredding> {
    shreds(snapshot).then(|| parquet::Shredding::within(parquet::SHRED_BY_ROWS, props, &log.objects().memory))
}

/// How the table lets a writer widen its columns, or None when it does not.
fn widens(snapshot: &Snapshot) -> Option<schema::TypeWidening> {
    let has = |feature: &str| snapshot.protocol.writes(feature);
    let enabled = snapshot.metadata.flag("delta.enableTypeWidening") == Some(true);
    (has("typeWidening") && enabled).then(|| schema::TypeWidening {
        partition_columns: snapshot.metadata.partition_columns.clone(),
        timestamp_ntz: snapshot.protocol.reads("timestampNtz") && has("timestampNtz"),
    })
}

/// The highest row id a row-tracking table has given, -1 when none; None when the table tracks no rows or suspends it.
fn high_water_mark(snapshot: &Snapshot) -> Result<Option<i64>, String> {
    if !snapshot.protocol.writes("rowTracking") || snapshot.metadata.flag("delta.rowTrackingSuspended") == Some(true) {
        return Ok(None);
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct RowTracking {
        row_id_high_water_mark: i64,
    }
    let domain = snapshot.domain::<RowTracking>(ROW_TRACKING)?;
    Ok(Some(domain.map_or(-1, |r| r.row_id_high_water_mark)))
}

/// The physical paths of the columns the table is clustered by, from its `delta.clustering` domain; none when it is
/// not clustered.
pub(super) fn clustering_columns(snapshot: &Snapshot) -> Result<Vec<Vec<String>>, String> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Clustering {
        clustering_columns: Vec<Vec<String>>,
    }
    let domain = snapshot.domain::<Clustering>(CLUSTERING)?;
    Ok(domain.map_or_else(Vec::new, |c| c.clustering_columns))
}

/// The physical paths of the columns whose statistics help a reader wherever they are in the table: those it is clustered
/// by, for which the protocol asks for statistics, and those it is sorted by.
pub(super) fn ordered(snapshot: &Snapshot) -> Result<Vec<Vec<String>>, String> {
    // A sort order that cannot be read asks for no statistics. Clustering columns that cannot be read are an error.
    sort::columns(snapshot).or_else(|_| clustering_columns(snapshot))
}

/// A data file's statistics as an add action carries them: its row count, and the null count and bounds of each of
/// `columns`, keyed by physical names. A column that is an array or a map has none.
fn stats(file: &ParquetMetaData, schema: &StructType, columns: &BTreeSet<Vec<String>>, rows: u64) -> Value {
    let (mut nulls, mut mins, mut maxes) = (Map::new(), Map::new(), Map::new());
    let descr = file.file_metadata().schema_descr();
    for i in 0..descr.num_columns() {
        let mut parts = descr.column(i).path().parts().to_vec();
        // A variant's statistics are those of its metadata, which is null exactly when the variant is null.
        let variant = is_variant_metadata(schema, &parts);
        if variant {
            parts.pop();
        }
        if !columns.contains(&parts) {
            continue;
        }
        let kind = bounded_kind(schema, &parts);
        let stats = column_stats(file, i, kind.as_ref());
        if let Some(n) = stats.nulls {
            insert(&mut nulls, &parts, json!(n));
        }
        if variant && let Some((low, high)) = variant_bounds(file, i, STRING_PREFIX) {
            insert(&mut mins, &parts, json!(checkpoint::to_z85(low)));
            insert(&mut maxes, &parts, json!(checkpoint::to_z85(high)));
        }
        let Some((low, high)) = stats.bounds else {
            continue;
        };
        if let Some(low) = kind.as_ref().and_then(|k| bound(k, &low, false)) {
            insert(&mut mins, &parts, low);
        }
        if let Some(high) = kind.as_ref().and_then(|k| bound(k, &high, true)) {
            insert(&mut maxes, &parts, high);
        }
    }
    json!({
        "numRecords": rows,
        "minValues": mins,
        "maxValues": maxes,
        "nullCount": nulls,
    })
}

/// The physical paths of the columns that take statistics: those the table names, or else its first ones, as many as it
/// says, and `ordered`. Delta counts them in the schema's order, a struct's fields one by one and any other column, an
/// array or a map too, as one. A partition column takes none and is not counted, as its value is in the add's partition
/// values.
pub(super) fn stats_columns(
    schema: &StructType,
    metadata: &Metadata,
    ordered: &[Vec<String>],
) -> BTreeSet<Vec<String>> {
    /// Adds each leaf under `fields` to `out`, as the fields on the way to it from the table.
    fn leaves<'a>(fields: &'a [StructField], above: &[&'a StructField], out: &mut Vec<Vec<&'a StructField>>) {
        for field in fields {
            let path = [above, &[field]].concat();
            match &field.data_type {
                Type::Struct(s) => leaves(&s.fields, &path, out),
                _ => out.push(path),
            }
        }
    }
    let indexed = match (metadata.property("delta.dataSkippingNumIndexedCols")).map(str::parse::<i64>) {
        Some(Ok(n)) => usize::try_from(n).unwrap_or(usize::MAX),
        _ => INDEXED_COLUMNS,
    };
    // As in SQL, a name may be in backticks and in any case.
    let named = (metadata.property("delta.dataSkippingStatsColumns")).map(|v| v.replace('`', "").to_lowercase());
    let named: Option<Vec<&str>> = named.as_deref().map(|v| v.split(',').map(str::trim).collect());
    let mut columns = Vec::new();
    leaves(&schema.fields, &[], &mut columns);
    (columns.into_iter())
        .filter(|path| !metadata.partition_columns.contains(&path[0].name))
        .enumerate()
        .filter_map(|(at, path)| {
            let name = (path.iter().map(|f| f.name.to_lowercase()).collect::<Vec<_>>()).join(".");
            let physical: Vec<String> = path.iter().map(|f| f.physical_name().to_string()).collect();
            let taken = match &named {
                Some(named) => (named.iter()).any(|n| name == *n || name.starts_with(&format!("{n}."))),
                None => at < indexed,
            };
            (taken || ordered.contains(&physical)).then_some(physical)
        })
        .collect()
}

/// The kind of the table column at physical path `parts`, when it takes bounds.
fn bounded_kind(schema: &StructType, parts: &[String]) -> Option<Kind> {
    let fields = schema.path(parts.iter().map(String::as_str), StructField::physical_name)?;
    match &fields.last()?.data_type {
        Type::Primitive(primitive) => schema::kind(primitive).filter(|_| schema::has_bounds(primitive)),
        _ => None,
    }
}

/// Whether the leaf at `parts` of a data file is the metadata of one of the table's variant columns.
fn is_variant_metadata(schema: &StructType, parts: &[String]) -> bool {
    let Some((leaf, column)) = parts.split_last() else {
        return false;
    };
    let fields = schema.path(column.iter().map(String::as_str), StructField::physical_name);
    let field = fields.and_then(|fields| fields.last().copied());
    leaf == "metadata" && field.is_some_and(|f| matches!(&f.data_type, Type::Primitive(p) if p == schema::VARIANT))
}

/// A footer bound as the statistics store it: a timestamp cut to milliseconds, a string to its prefix, which for a max is
/// raised to stay above the file's strings. None when it cannot be held: a float JSON has no number for, or a string max
/// that no string of the prefix's length is above.
fn bound(kind: &Kind, bound: &crate::io::table::Bound, max: bool) -> Option<Value> {
    use crate::io::table::Bound as B;
    Some(match (kind, bound) {
        (Kind::Byte | Kind::Short | Kind::Int | Kind::Long, B::Int(v)) => json!(v),
        (Kind::Int | Kind::Long, B::Long(v)) => json!(v),
        (Kind::Float | Kind::Double, B::Float(v)) => serde_json::Number::from_f64(*v as f64).map(Value::Number)?,
        (Kind::Float | Kind::Double, B::Double(v)) => serde_json::Number::from_f64(*v).map(Value::Number)?,
        (Kind::Date, B::Int(d)) => json!(iso_date(*d as i64)),
        (Kind::Timestamp, B::Long(us)) => json!(wall_clock(us.div_euclid(1000).checked_mul(1000)?, 3, 'T')),
        (Kind::Timestamptz, B::Long(us)) => json!(timestamp(us.div_euclid(1000).checked_mul(1000)?, 3)),
        (Kind::String, B::Bytes(b)) => {
            let text = std::str::from_utf8(b).ok()?;
            json!(truncate_string(text, STRING_PREFIX, max)?)
        }
        _ => return None,
    })
}

/// Sets `value` at `path` in `object`, making the objects on the way.
fn insert(object: &mut Map<String, Value>, path: &[String], value: Value) {
    let (last, parents) = path.split_last().expect("a leaf has a name");
    let mut at = object;
    for part in parents {
        at = at
            .entry(part.clone())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .expect("a struct's statistics are an object");
    }
    at.insert(last.clone(), value);
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use ::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType as Arrow, Field, Fields, Schema as ArrowSchema, TimeUnit};
    use futures_util::StreamExt;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt, PutMode};
    use tokio_util::bytes::Bytes;

    use super::*;
    use crate::core::buffer::BufferPool;
    use crate::core::column::{Column, StrBuilder, VarType};
    use crate::format::record::RecordView;
    use crate::io::delta::fake_store::{FakeStore, Fault};
    use crate::io::delta::log::each_since;
    use crate::io::files::FileRow;
    use crate::io::parquet::{Chunk, Columns};
    use crate::io::sort::curve::tests::{day_of_numbers, rows_described};
    use crate::io::writers::tests::{lowest_writer, named_by, path};

    /// 2017-11-16T22:31:08 UTC.
    const SPEC_TIME: i64 = 1_510_871_468_000_000;

    /// A table at `tbl/` in a bucket of its own.
    pub(super) struct Table {
        pub(super) store: Arc<FakeStore>,
        pub(super) runtime: Arc<tokio::runtime::Runtime>,
    }

    impl Table {
        pub(super) fn new() -> Table {
            Table {
                store: Arc::new(FakeStore::default()),
                runtime: objects::runtime().unwrap(),
            }
        }

        pub(super) fn log(&self) -> Log {
            self.log_on(crate::memory_bank::ample())
        }

        /// The log, counting what it holds on `memory`.
        pub(super) fn log_on(&self, memory: Arc<crate::memory_bank::MemoryAccount>) -> Log {
            let (store, runtime) = (self.store.clone(), self.runtime.clone());
            Log::new(
                objects::Objects {
                    store,
                    runtime,
                    stall_after: Duration::from_secs(10),
                    memory,
                },
                "tbl",
            )
        }

        pub(super) fn open(&self, record: &DataType, partition_by: &[&str]) -> Result<DeltaCommitter, String> {
            self.open_with(record, partition_by, &OtherKeys::default())
        }

        /// The table opened for `record`, its other keys as `other_keys` says.
        pub(super) fn open_with(
            &self,
            record: &DataType,
            partition_by: &[&str],
            other_keys: &OtherKeys,
        ) -> Result<DeltaCommitter, String> {
            self.open_changing(record, partition_by, other_keys, TableChanges::ALL)
                .map_err(|e| e.to_string())
        }

        /// The table opened for `record`, its other keys as `other_keys` says, changed only as `changes` lets it.
        pub(super) fn open_changing(
            &self,
            record: &DataType,
            partition_by: &[&str],
            other_keys: &OtherKeys,
            changes: TableChanges,
        ) -> Result<DeltaCommitter, IoError> {
            let config = DeltaDestinationConfig {
                other_keys: other_keys.clone(),
                changes,
                ..config(partition_by)
            };
            self.open_as(record, &config)
        }

        /// The table opened for `record`, as `config` says.
        pub(super) fn open_as(
            &self,
            record: &DataType,
            config: &DeltaDestinationConfig,
        ) -> Result<DeltaCommitter, IoError> {
            let root = Location::parse("s3://b/tbl").unwrap();
            let mut committer = DeltaCommitter::open(self.log(), root, record, config)?;
            committer.list();
            Ok(committer)
        }

        fn refused(&self, record: &DataType, partition_by: &[&str]) -> String {
            match self.open(record, partition_by) {
                Ok(_) => panic!("the table was opened"),
                Err(why) => why,
            }
        }

        pub(super) fn arm(&self, fault: Fault) {
            self.store.faults.lock().push_back(fault);
        }

        /// Arms another writer's commit of `actions` to take the version of this writer's next create.
        pub(super) fn take_next(&self, actions: &[Value]) {
            let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
            *self.store.taken.lock() = Some(body.into_bytes().into());
            self.arm(Fault::Taken);
        }

        /// Writes the late create, where none is.
        fn land(&self) {
            let (path, payload) = self.store.late.lock().take().expect("a late create");
            self.runtime
                .block_on(self.store.inner.put_opts(&path, payload, PutMode::Create.into()))
                .unwrap();
        }

        /// Commit `version`'s actions; None when there is none.
        fn commit(&self, version: i64) -> Option<Vec<Value>> {
            let path = Path::from(format!("tbl/_delta_log/{}", commit_name(version)));
            let bytes = self.runtime.block_on(async {
                match self.store.inner.get(&path).await {
                    Ok(got) => Some(got.bytes().await.unwrap()),
                    Err(object_store::Error::NotFound { .. }) => None,
                    Err(e) => panic!("{e}"),
                }
            })?;
            let text = std::str::from_utf8(&bytes).unwrap();
            Some(text.lines().map(|l| serde_json::from_str(l).unwrap()).collect())
        }

        /// Another writer's commit `version` of `actions`.
        fn put(&self, version: i64, actions: &[Value]) {
            let body = actions.iter().map(Value::to_string).collect::<Vec<_>>().join("\n");
            assert!(self.log().create(&commit_name(version), body.into_bytes()).unwrap());
        }

        /// The names under `_delta_log/`.
        fn names(&self) -> Vec<String> {
            let prefix = Path::from("tbl/_delta_log");
            self.runtime.block_on(async {
                let mut names = Vec::new();
                let mut listing = self.store.inner.list(Some(&prefix));
                while let Some(meta) = listing.next().await {
                    names.push(meta.unwrap().location.as_ref()["tbl/_delta_log/".len()..].to_string());
                }
                names.sort();
                names
            })
        }
    }

    /// A destination's config, writing files of 1 MiB to a table partitioned by `partition_by`.
    pub(super) fn config(partition_by: &[&str]) -> DeltaDestinationConfig {
        DeltaDestinationConfig {
            table: DeltaTable {
                location: "s3://b/tbl".into(),
                unity_catalog: None,
                storage: crate::io::settings::S3Access::default(),
            },
            partition_by: partition_by.iter().map(|p| p.to_string()).collect(),
            sort_order: Vec::new(),
            compression: crate::io::settings::Compression::Snappy,
            in_flight: 1,
            max_object_bytes: 1 << 20,
            file_interval: Duration::from_secs(1),
            other_keys: OtherKeys::default(),
            changes: TableChanges::ALL,
            listed: ListedColumns::default(),
            comment: None,
        }
    }

    fn st(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), false)
    }

    fn action<'a>(actions: &'a [Value], key: &str) -> &'a Value {
        actions
            .iter()
            .find_map(|a| a.get(key))
            .unwrap_or_else(|| panic!("no {key} in {actions:?}"))
    }

    fn adds(actions: &[Value]) -> Vec<&Value> {
        actions.iter().filter_map(|a| a.get("add")).collect()
    }

    fn physical(schema: &StructType, name: &str) -> String {
        let field = schema.fields.iter().find(|f| f.name == name).unwrap();
        field.physical_name().to_string()
    }

    /// A file of `committer`'s in the partition of `path` and `values`, the values keyed by column name.
    fn file(
        committer: &DeltaCommitter,
        path: &[&str],
        values: &[(&str, &str)],
        metadata: Option<Arc<ParquetMetaData>>,
    ) -> DataFile {
        let partition = Partition {
            table: None,
            part: 0,
            path: path.iter().map(|s| s.to_string()).collect(),
            values: values
                .iter()
                .map(|(n, v)| (physical(&committer.schema, n), v.to_string()))
                .collect(),
        };
        DataFile {
            path: committer.file_path(&partition, &crate::io::writers::file_id()),
            partition,
            size_bytes: 100,
            record_count: 2,
            metadata,
            sketches: Vec::new(),
            sort_order: None,
        }
    }

    /// The footer of a Parquet file of `columns`.
    fn footer(fields: Vec<Field>, columns: Vec<ArrayRef>) -> Arc<ParquetMetaData> {
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        Arc::new(writer.close().unwrap())
    }

    fn metadata(schema: &StructType, configuration: &[(&str, &str)], partition_by: &[&str]) -> Metadata {
        Metadata {
            id: "id".into(),
            name: None,
            description: None,
            format: Format {
                provider: "parquet".into(),
                options: Default::default(),
            },
            schema_string: schema.to_json(),
            partition_columns: partition_by.iter().map(|p| p.to_string()).collect(),
            created_time: None,
            configuration: (configuration.iter())
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            rest: Map::new(),
        }
    }

    fn new_schema(record: &DataType) -> StructType {
        schema::table_schema(
            record,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema
    }

    #[test]
    fn a_missing_table_is_created_plain_with_its_partition_columns() {
        let table = Table::new();
        let record = st(&[("host", DataType::Str), ("n", DataType::I64)]);
        let committer = table.open(&record, &["host"]).unwrap();
        assert_eq!(committer.snapshot.version, 0);

        let actions = table.commit(0).unwrap();
        assert_eq!(action(&actions, "commitInfo")["operation"], "CREATE TABLE");
        assert_eq!(
            *action(&actions, "protocol"),
            json!({"minReaderVersion": 1, "minWriterVersion": 2})
        );
        let meta = action(&actions, "metaData");
        assert_eq!(meta["format"]["provider"], "parquet");
        assert_eq!(meta["partitionColumns"], json!(["host"]));
        assert_eq!(meta["configuration"], created_configuration(None));

        let schema = StructType::parse(meta["schemaString"].as_str().unwrap()).unwrap();
        assert_eq!(
            schema.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            ["host", "n"]
        );
        for field in &schema.fields {
            assert!(field.metadata.is_empty(), "{field:?}");
        }
        assert_eq!(committer.schema, schema);
        assert_eq!(committer.partitions.len(), 1);
        assert_eq!(committer.partitions[0].physical, "host");
        assert_eq!(committer.written, committer.arrow);
        assert!(table.commit(1).is_none());
    }

    /// A record with a field named like the default other keys column (`rest`) can still create its table when its
    /// other keys are written under another name, or dropped.
    #[test]
    fn a_record_declaring_rest_creates_its_table_when_its_other_keys_go_elsewhere() {
        let record = DataType::Struct(vec![("rest".into(), DataType::Str)], true);
        for other_keys in [OtherKeys::Drop, OtherKeys::Column("extra".into())] {
            let table = Table::new();
            table.open_with(&record, &[], &other_keys).unwrap();
            assert!(table.commit(0).is_some(), "{other_keys:?}");
        }
    }

    #[test]
    fn a_table_it_may_not_change_is_refused_before_anything_is_committed() {
        let fixed = |auto_create, evolve_schema| TableChanges {
            auto_create,
            evolve_schema,
            ..TableChanges::ALL
        };
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let Err(why) = table.open_changing(&record, &[], &OtherKeys::default(), fixed(false, true)) else {
            panic!("a missing table must be refused with auto-create off");
        };
        assert!(
            why.is_rejection() && why.message.contains("`auto-create` is off"),
            "{why}"
        );
        assert!(table.commit(0).is_none(), "no table is created");

        table.open(&record, &[]).unwrap();
        let wider = st(&[("a", DataType::Str), ("b", DataType::I64), ("c", DataType::Bool)]);
        let Err(why) = table.open_changing(&wider, &[], &OtherKeys::default(), fixed(true, false)) else {
            panic!("a record the table lacks columns of must be refused with evolve schema off");
        };
        assert!(
            why.is_rejection() && why.message.contains("has no columns for: b, c."),
            "{why}"
        );
        assert!(table.commit(1).is_none(), "no column is added");
        // A record the table holds every column of is written as before.
        table
            .open_changing(&record, &[], &OtherKeys::default(), fixed(false, false))
            .unwrap();
    }

    #[test]
    fn a_new_key_is_refused_where_the_schema_may_not_change() {
        let table = Table::new();
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let changes = TableChanges {
            auto_create: true,
            evolve_schema: false,
            ..TableChanges::ALL
        };
        let mut committer = table.open_changing(&route, &[], &OtherKeys::Each, changes).unwrap();

        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let why = String::from(committer.widen(&widened).unwrap_err());
        assert!(why.contains("has no columns for: k."), "{why}");
        assert!(table.commit(1).is_none());
    }

    #[test]
    fn a_key_written_in_a_column_of_its_own_adds_the_column_in_a_metadata_commit_as_it_arrives() {
        let table = Table::new();
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = table.open_with(&route, &[], &OtherKeys::Each).unwrap();
        assert_eq!(committer.schema.fields.len(), 1, "no key has arrived");

        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let schema = committer.widen(&widened).unwrap();
        let actions = table.commit(1).unwrap();
        assert_eq!(action(&actions, "commitInfo")["operation"], "ADD COLUMNS");
        let meta = action(&actions, "metaData");
        let held = StructType::parse(meta["schemaString"].as_str().unwrap()).unwrap();
        assert_eq!(
            held.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            ["a", "k"]
        );
        assert_eq!(committer.schema, held);
        assert!(schema.written().field_with_name("k").is_ok());
        // Widened again by the same key, the table already holds its column and nothing is committed.
        committer.widen(&widened).unwrap();
        assert!(table.commit(2).is_none());
    }

    /// Under `each`, a partition column the record does not declare takes the row's key of its name as the key's own
    /// column holds it; a row without the key takes the column's default, as its file does.
    #[test]
    fn under_each_a_partition_on_a_key_the_record_lacks_reads_the_key() {
        let table = defaults_table(
            &st(&[("a", DataType::Str)]),
            &["region"],
            &[defaulted("region", "string", true, "'eu'")],
        );
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = table.open_with(&route, &["region"], &OtherKeys::Each).unwrap();
        let partitioner = committer.partitioner().unwrap();
        let schema = parquet::Schema::route(&route).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["x", "y"])),
            Arc::new(StringArray::from(vec![Some(r#"{"region":"us"}"#), None])),
        ];
        let batch = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let row = |row| OwnedRecord {
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            ..Default::default()
        };
        let region = physical(&committer.schema, "region");
        let us = partitioner.partition(&row(0)).unwrap();
        assert_eq!(us.values, [(region.clone(), "us".to_string())]);
        assert_eq!(us.path, ["region=us"]);
        let none = partitioner.partition(&row(1)).unwrap();
        assert_eq!(none.values, [(region, "eu".to_string())]);
        // Once the key's column is added, a row without the key still writes the default it partitions by.
        let widened = DataType::Struct(
            vec![("a".into(), DataType::Str), ("region".into(), DataType::Variant)],
            true,
        );
        committer.widen(&widened).unwrap();
        let defaults = committer.defaults();
        let Some(parquet::WriteDefault::Value(eu)) = defaults.get(1) else {
            panic!("the key's column takes its default: {defaults:?}")
        };
        assert_eq!(arrow_array::cast::AsArray::as_string::<i32>(eu).value(0), "eu");
    }

    #[test]
    fn a_key_whose_column_the_table_holds_as_another_type_is_refused() {
        let table = Table::new();
        table
            .open(&st(&[("a", DataType::Str), ("k", DataType::I64)]), &[])
            .unwrap();
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = table.open_with(&route, &[], &OtherKeys::Each).unwrap();
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let refused = committer.widen(&widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Row(why) if why.contains('k')),
            "{refused:?}"
        );
        assert!(table.commit(1).is_none());
    }

    #[test]
    fn a_table_partitioned_by_a_column_this_writer_cannot_write_is_not_created() {
        let table = Table::new();
        let record = st(&[("raw", DataType::Bytes), ("n", DataType::I64)]);
        let error = table.open(&record, &["raw"]).err().unwrap();
        assert!(error.contains("partitioned by raw"), "{error}");
        assert!(table.commit(0).is_none());
    }

    #[test]
    fn a_record_with_a_new_field_adds_its_column_in_a_metadata_commit_and_an_unchanged_one_commits_nothing() {
        let table = Table::new();
        table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let wider = st(&[("a", DataType::Str), ("b", DataType::I64)]);
        let committer = table.open(&wider, &[]).unwrap();
        assert_eq!(committer.snapshot.version, 1);

        let actions = table.commit(1).unwrap();
        assert_eq!(action(&actions, "commitInfo")["operation"], "ADD COLUMNS");
        assert!(adds(&actions).is_empty());
        let meta = action(&actions, "metaData");
        let schema = StructType::parse(meta["schemaString"].as_str().unwrap()).unwrap();
        assert_eq!(
            schema.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(committer.schema, schema);

        let again = table.open(&wider, &[]).unwrap();
        assert_eq!(again.snapshot.version, 1);
        assert!(table.commit(2).is_none());
    }

    /// A table whose commit 0 is this writer's own, changed by `change`.
    fn table_with(record: &DataType, partition_by: &[&str], change: impl Fn(&mut Value)) -> Table {
        let table = Table::new();
        let mut actions: Vec<Value> = create(record, &config(partition_by))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        actions.iter_mut().for_each(&change);
        table.put(0, &actions);
        table
    }

    #[test]
    fn a_table_this_writer_cannot_write_is_refused() {
        let record = st(&[("a", DataType::Str), ("raw", DataType::Bytes)]);
        let protocol = |key: &'static str, features: Value| {
            move |a: &mut Value| {
                if let Some(p) = a.get_mut("protocol") {
                    p[key] = features.clone();
                }
            }
        };
        let configured = |key: &'static str, value: &'static str| {
            move |a: &mut Value| {
                if let Some(m) = a.get_mut("metaData") {
                    m["configuration"][key] = json!(value);
                }
            }
        };

        let why = table_with(&record, &[], protocol("minWriterVersion", json!(8))).refused(&record, &[]);
        assert!(why.contains("needs writer version 8"), "{why}");
        // Features the protocol names that this writer lacks, and so refuses whatever property enables them.
        for feature in ["generatedColumns", "icebergCompatV1", "catalogManaged"] {
            let why = table_with(&record, &[], |a| {
                protocol("minWriterVersion", json!(7))(a);
                protocol("writerFeatures", json!(["v2Checkpoint", feature]))(a);
            })
            .refused(&record, &[]);
            assert!(why.contains(&format!("writer feature {feature}")), "{why}");
        }
        // A V2 table is written classic checkpoints, which the protocol always allows.
        table_with(&record, &[], |a| {
            protocol("minReaderVersion", json!(3))(a);
            protocol("minWriterVersion", json!(7))(a);
            protocol("readerFeatures", json!(["v2Checkpoint"]))(a);
            protocol("writerFeatures", json!(["v2Checkpoint"]))(a);
        })
        .open(&record, &[])
        .unwrap();
        let why = table_with(&record, &[], configured("delta.constraints.positive", "a > 0")).refused(&record, &[]);
        assert!(why.contains("check constraint delta.constraints.positive"), "{why}");
        let why = table_with(&record, &[], |a| {
            protocol("minReaderVersion", json!(2))(a);
            configured("delta.columnMapping.mode", "Name")(a);
        })
        .refused(&record, &[]);
        assert!(why.contains("column mapping mode Name is not supported"), "{why}");
        let why = table_with(&record, &[], |a| {
            if let Some(m) = a.get_mut("metaData") {
                m["format"]["provider"] = json!("orc");
            }
        })
        .refused(&record, &[]);
        assert!(why.contains("orc, not Parquet"), "{why}");
        let why = Table::new().refused(&record, &["raw"]);
        assert!(why.contains("partitioned by raw, a binary column"), "{why}");
    }

    #[test]
    fn a_table_whose_protocol_maps_no_columns_is_written_under_its_columns_own_names() {
        let record = st(&[("a", DataType::Str)]);
        for (reader, features, name) in [(1, None, "a"), (2, None, "col-a"), (3, Some("columnMapping"), "col-a")] {
            let table = table_with(&record, &[], |a| {
                if let Some(p) = a.get_mut("protocol") {
                    *p = json!({"minReaderVersion": reader, "minWriterVersion": if reader == 3 { 7 } else { 5 }});
                    if let Some(feature) = features {
                        p["readerFeatures"] = json!([feature]);
                        p["writerFeatures"] = json!([feature]);
                    }
                }
                if let Some(m) = a.get_mut("metaData") {
                    let a = json!({"name": "a", "type": "string", "nullable": true, "metadata": {
                        "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-a"}});
                    m["schemaString"] = json!(json!({"type": "struct", "fields": [a]}).to_string());
                    m["configuration"] = json!({"delta.columnMapping.mode": "name",
                                                "delta.columnMapping.maxColumnId": "1"});
                }
            });
            let committer = table.open(&record, &[]).unwrap();
            assert_eq!(committer.written.field(0).name(), name, "reader version {reader}");
        }
    }

    #[test]
    fn compaction_stops_at_a_type_change_the_protocol_does_not_have() {
        let record = st(&[("a", DataType::Str)]);
        let table = table_with(&record, &[], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["typeWidening"],
                            "writerFeatures": ["typeWidening"]});
            }
            if let Some(m) = a.get_mut("metaData") {
                let a = json!({"name": "a", "type": "string", "nullable": true, "metadata": {
                    "delta.typeChanges": [{"fromType": "long", "toType": "string"}]}});
                m["schemaString"] = json!(json!({"type": "struct", "fields": [a]}).to_string());
            }
        });
        // An append reads no file, so the table is still written.
        let mut committer = table.open(&record, &[]).unwrap();
        for value in ["x", "y"] {
            committer.commit(&[written(&table, &committer, &[value])]).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let why = compact(&committer, Maintenance::Daily).unwrap_err();
        assert!(
            why.contains("column a changed type in a way Delta does not allow"),
            "{why}"
        );
        assert!(table.commit(committer.snapshot.version + 1).is_none());
    }

    #[test]
    fn a_table_that_enables_type_widening_has_a_narrower_column_widened_at_open() {
        let record = st(&[("n", DataType::I64)]);
        let narrow = |widening: &'static str| {
            move |a: &mut Value| {
                if let Some(p) = a.get_mut("protocol") {
                    *p = json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["typeWidening"],
                                "writerFeatures": ["typeWidening"]});
                }
                if let Some(m) = a.get_mut("metaData") {
                    let schema = json!({"type": "struct", "fields": [
                        {"name": "n", "type": "integer", "nullable": true, "metadata": {}}]});
                    m["schemaString"] = json!(schema.to_string());
                    m["configuration"] = json!({"delta.enableTypeWidening": widening});
                }
            }
        };

        let table = table_with(&record, &[], narrow("false"));
        let kept = table.open(&record, &[]).unwrap();
        assert_eq!(kept.written.field(0).data_type(), &arrow_schema::DataType::Int32);
        assert!(
            table.commit(1).is_none(),
            "a table that does not widen is left as it is"
        );

        let table = table_with(&record, &[], narrow("true"));
        let widened = table.open(&record, &[]).unwrap();
        assert_eq!(widened.written.field(0).data_type(), &arrow_schema::DataType::Int64);
        let actions = table.commit(1).unwrap();
        assert_eq!(action(&actions, "commitInfo")["operation"], "CHANGE COLUMN");
        let meta = action(&actions, "metaData").clone();
        let schema = StructType::parse(meta["schemaString"].as_str().unwrap()).unwrap();
        assert_eq!(schema.fields[0].data_type, Type::Primitive("long".into()));
        assert_eq!(
            schema.fields[0].metadata["delta.typeChanges"],
            json!([{"fromType": "integer", "toType": "long"}])
        );

        // Another writer widens the column of a table this writer holds open: its files are still added, of the
        // earlier type.
        let table = table_with(&record, &[], narrow("false"));
        let mut committer = table.open(&record, &[]).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let widened = json!({"type": "struct", "fields": [{"name": "n", "type": "long", "nullable": true,
                             "metadata": {"delta.typeChanges": [{"fromType": "integer", "toType": "long"}]}}]});
        meta["schemaString"] = json!(widened.to_string());
        table.put(1, &[json!({"metaData": meta.clone()})]);
        let files = [file(&committer, &[], &[], None)];
        committer.commit(&files).unwrap();
        assert_eq!(committer.written.field(0).data_type(), &arrow_schema::DataType::Int32);
        assert_eq!(adds(&table.commit(2).unwrap()).len(), 1);

        // A change no widening makes is still refused, though the record could be written narrower still.
        let changed = json!({"type": "struct", "fields": [{"name": "n", "type": "short", "nullable": true,
                             "metadata": {}}]});
        meta["schemaString"] = json!(changed.to_string());
        table.put(3, &[json!({"metaData": meta})]);
        let files = [file(&committer, &[], &[], None)];
        let refused = committer.commit(&files);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("changed a column")),
            "{refused:?}"
        );
    }

    /// Without the feature the table's own type stays, and the record's time is written as its date.
    #[test]
    fn a_date_column_is_widened_to_a_time_only_where_the_table_has_the_feature_for_it() {
        let record = st(&[("t", DataType::DateTime)]);
        let written = |readers: &[&str], writers: &[&str]| {
            let table = table_with(&record, &[], |a| {
                if let Some(p) = a.get_mut("protocol") {
                    *p = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                                "readerFeatures": readers, "writerFeatures": writers});
                }
                if let Some(m) = a.get_mut("metaData") {
                    let schema = json!({"type": "struct", "fields": [
                        {"name": "t", "type": "date", "nullable": true, "metadata": {}}]});
                    m["schemaString"] = json!(schema.to_string());
                    m["configuration"] = json!({"delta.enableTypeWidening": "true"});
                }
            });
            let committer = table.open(&record, &[]).unwrap();
            let changed = table.commit(1).is_some();
            if readers.contains(&"timestampNtz") == writers.contains(&"timestampNtz") {
                crate::delta_read_back::read(&table.store.objects(), "s3://b/tbl/", i64::from(changed)).unwrap();
            }
            (committer.written.field(0).data_type().clone(), changed)
        };

        let time = Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
        let (with, without) = (["typeWidening", "timestampNtz"], ["typeWidening"]);
        assert_eq!(written(&with, &with), (time, true));
        assert_eq!(written(&without, &without), (Arrow::Date32, false));
        assert_eq!(
            written(&without, &with),
            (Arrow::Date32, false),
            "a feature listed for writers alone"
        );
    }

    /// A row-tracking table whose rows are given up to id 9, and that sets `configuration`.
    fn row_tracking_table(record: &DataType, configuration: Value) -> Table {
        let table = Table::new();
        let mut actions: Vec<Value> = (create(record, &config(&[])).unwrap().lines())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        for action in &mut actions {
            if let Some(p) = action.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                            "writerFeatures": ["domainMetadata", "rowTracking"]});
            }
            if let Some(m) = action.get_mut("metaData") {
                m["configuration"] = configuration.clone();
            }
        }
        actions.push(json!({"domainMetadata": {"domain": ROW_TRACKING,
                                               "configuration": "{\"rowIdHighWaterMark\":9}", "removed": false}}));
        table.put(0, &actions);
        table
    }

    #[test]
    fn a_row_tracking_tables_new_rows_take_fresh_ids_above_its_high_water_mark() {
        let record = st(&[("host", DataType::Str)]);
        let table = row_tracking_table(&record, json!({"delta.enableRowTracking": "true"}));
        let mut committer = table.open(&record, &[]).unwrap();
        let files = [file(&committer, &[], &[], None), file(&committer, &[], &[], None)];
        committer.commit(&files).unwrap();

        let actions = table.commit(1).unwrap();
        let rows: Vec<(&Value, &Value)> = (adds(&actions).into_iter())
            .map(|a| (&a["baseRowId"], &a["defaultRowCommitVersion"]))
            .collect();
        assert_eq!(rows, [(&json!(10), &json!(1)), (&json!(12), &json!(1))]);
        let domain = action(&actions, "domainMetadata");
        assert_eq!(domain["domain"], ROW_TRACKING);
        assert_eq!(domain["configuration"], "{\"rowIdHighWaterMark\":13}");
        assert_eq!(
            action(&actions, "commitInfo")["tags"]["delta.rowTracking.preserved"],
            "true"
        );
    }

    #[test]
    fn a_table_that_suspends_row_tracking_is_given_no_row_ids() {
        let record = st(&[("host", DataType::Str)]);
        let table = row_tracking_table(&record, json!({"delta.rowTrackingSuspended": "true"}));
        let mut committer = table.open(&record, &[]).unwrap();
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();

        let actions = table.commit(1).unwrap();
        assert_eq!(adds(&actions)[0].get("baseRowId"), None);
        assert!(!actions.iter().any(|a| a.get("domainMetadata").is_some()));
        assert_eq!(action(&actions, "commitInfo").get("tags"), None);
    }

    impl DeltaCommitter {
        /// Opens the table again.
        pub(super) fn reopen(&mut self) -> Result<(), String> {
            let (log, root) = (self.log.clone(), self.root.clone());
            *self = DeltaCommitter::open(log, root, &self.record, &self.config).map_err(|e| e.to_string())?;
            self.list();
            Ok(())
        }
    }

    /// A table of `record`'s columns and the identity column `id`, of `metadata` and nullable as `nullable` says,
    /// partitioned by `partition_by`.
    fn identity_table(record: &DataType, partition_by: &[&str], nullable: bool, metadata: Value) -> Table {
        let table = Table::new();
        let mut actions: Vec<Value> = (create(record, &config(&[])).unwrap().lines())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        for action in &mut actions {
            if let Some(p) = action.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["identityColumns"]});
            }
            if let Some(m) = action.get_mut("metaData") {
                let mut schema: Value = serde_json::from_str(m["schemaString"].as_str().unwrap()).unwrap();
                let fields = schema["fields"].as_array_mut().unwrap();
                fields.retain(|f| f["name"] != "id");
                fields.push(json!({"name": "id", "type": "long", "nullable": nullable, "metadata": metadata}));
                m["schemaString"] = json!(schema.to_string());
                m["partitionColumns"] = json!(partition_by);
            }
        }
        table.put(0, &actions);
        table
    }

    /// `rows` rows of `host`, as the file schema `schema` takes them.
    fn host_rows(schema: &parquet::Schema, rows: usize) -> Vec<Columns> {
        let mut pool = BufferPool::new();
        let hosts: Vec<Option<&str>> = (0..rows).map(|_| Some("h")).collect();
        let host = str_col(&mut pool, &hosts);
        let view = RecordView::from_named([("host", &host)]);
        let at: Vec<u32> = (0..rows as u32).collect();
        let chunk = Arc::new(Chunk::cut(schema, &[(&view, &at)], 0, &mut pool));
        host.reclaim(&mut pool);
        (0..rows as u32)
            .map(|row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect()
    }

    fn identity_field(table: &Table, version: i64) -> StructField {
        let metadata = action(&table.commit(version).unwrap(), "metaData").clone();
        let schema = StructType::parse(metadata["schemaString"].as_str().unwrap()).unwrap();
        schema.fields.into_iter().find(|f| f.name == "id").unwrap()
    }

    #[test]
    fn an_identity_column_the_record_does_not_write_takes_values_reserved_ahead_beyond_its_mark() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        let record = st(&[("host", DataType::Str)]);
        let metadata = json!({"delta.identity.start": 1, "delta.identity.step": 2, "delta.identity.highWaterMark": 9});
        // Not nullable: every row takes a value.
        let table = identity_table(&record, &[], false, metadata);
        let mut committer = table.open(&record, &[]).unwrap();
        let schema = committer.file_schema().unwrap();
        let rows = host_rows(&schema, 3);
        assert!(matches!(schema.admit(&rows[0]), Err(Refused::Waits(_))));
        assert!(table.commit(1).is_none(), "admitting a row does not write the log");
        schema.prepare(0).unwrap();
        for row in &rows {
            schema.admit(row).unwrap();
        }

        // `prepare` reserved a block in a commit of its own.
        let reserved = table.commit(1).unwrap();
        assert_eq!(action(&reserved, "commitInfo")["operation"], "CHANGE COLUMN");
        let mark = 9 + identity::BLOCK as i64 * 2;
        assert_eq!(
            identity_field(&table, 1).metadata["delta.identity.highWaterMark"],
            json!(mark)
        );

        let mut writer = parquet::FileWriter::open(
            &schema,
            &::parquet::file::properties::WriterProperties::from(crate::io::settings::Compression::None),
        );
        writer.write(&rows);
        let (bytes, footer) = writer.finish();
        let read = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let ids = read.column_by_name("id").unwrap().as_primitive::<Int64Type>();
        assert_eq!(ids.values(), &[11, 13, 15]);

        // The data commit reads the reservation first. Plenty is left, so it reserves no more, and its stats count the
        // column.
        let mut data = file(&committer, &[], &[], Some(Arc::new(footer.metadata)));
        data.record_count = 3;
        let files = [data];
        committer.commit(&files).unwrap();
        let actions = table.commit(2).unwrap();
        assert!(!actions.iter().any(|a| a.get("metaData").is_some()));
        let stats: Value = serde_json::from_str(adds(&actions)[0]["stats"].as_str().unwrap()).unwrap();
        assert_eq!(
            (&stats["minValues"]["id"], &stats["maxValues"]["id"]),
            (&json!(11), &json!(15))
        );

        // Once fewer than half a block is left, a data commit reserves a block more.
        let claims = identity::BLOCK as usize / 2 + 1;
        for _ in 0..claims {
            schema.admit(&rows[0]).unwrap();
        }
        schema.prepare(0).unwrap();
        assert!(table.commit(3).is_none(), "values are left, so `prepare` reserves none");
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(
            identity_field(&table, 3).metadata["delta.identity.highWaterMark"],
            json!(mark + identity::BLOCK as i64 * 2)
        );
    }

    #[test]
    fn a_batch_of_more_rows_than_a_block_finds_a_value_for_each() {
        const ROWS: u64 = identity::BLOCK + 10;
        let record = st(&[("host", DataType::Str)]);
        let metadata = json!({"delta.identity.start": 1, "delta.identity.step": 1});
        let table = identity_table(&record, &[], true, metadata);
        let committer = table.open(&record, &[]).unwrap();
        let schema = committer.file_schema().unwrap();
        let row = host_rows(&schema, 1).pop().unwrap();
        schema.prepare(ROWS).unwrap();
        for _ in 0..ROWS {
            schema.admit(&row).unwrap();
        }
    }

    #[test]
    fn a_row_past_the_last_identity_value_a_long_holds_is_refused() {
        let record = st(&[("host", DataType::Str)]);
        let metadata = json!({"delta.identity.start": 1, "delta.identity.step": 1,
                              "delta.identity.highWaterMark": i64::MAX - 2});
        let table = identity_table(&record, &[], true, metadata);
        let committer = table.open(&record, &[]).unwrap();
        let schema = parquet::Schema::new(&record)
            .unwrap()
            .with_computed(committer.sequences.computed(&committer.schema));
        let rows = host_rows(&schema, 3);
        schema.prepare(0).unwrap();
        schema.admit(&rows[0]).unwrap();
        schema.admit(&rows[1]).unwrap();
        let refused = schema.admit(&rows[2]).unwrap_err();
        assert!(
            matches!(&refused, Refused::Row(why) if why.contains("identity column id has no value left")),
            "{refused:?}"
        );
        assert_eq!(
            identity_field(&table, 1).metadata["delta.identity.highWaterMark"],
            json!(i64::MAX)
        );
        assert!(table.commit(2).is_none());
    }

    /// Its files would be named by a log that no reader reads from its start.
    #[test]
    fn a_table_deleted_while_it_is_written_takes_no_commit() {
        let record = st(&[("a", DataType::Str)]);
        for created_again in [false, true] {
            let table = Table::new();
            let mut committer = table.open(&record, &[]).unwrap();
            committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            for name in table.names() {
                table.log().delete(&name).unwrap();
            }
            if created_again {
                table.open(&record, &[]).unwrap();
            }
            let left = table.names();

            let refused = committer.commit(&[file(&committer, &[], &[], None)]);

            assert_eq!(refused, Err(CommitError::Unfit("the table is gone".to_string())));
            assert_eq!(table.names(), left);
        }
    }

    impl DeltaCommitter {
        /// Reads the commits since.
        fn advance(&mut self) -> Result<(), CommitError> {
            self.snapshot.advance(&self.log)
        }
    }

    /// The first try to commit after the change reads the change and then fails to read a later version. The next try
    /// finds nothing new to read.
    #[test]
    fn a_change_read_before_a_read_that_failed_refuses_files_that_do_not_fit() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        meta["partitionColumns"] = json!(["a"]);
        table.put(1, &[json!({"metaData": meta})]);
        table.put(2, &[json!("unreadable")]);
        let mut commit = || {
            let files = [file(&committer, &[], &[], None)];
            committer.commit(&files).unwrap_err()
        };
        assert!(matches!(commit(), CommitError::Transient(_)));
        table.log().delete(&commit_name(2)).unwrap();
        assert!(matches!(commit(), CommitError::Unfit(why) if why.contains("partitioning")));
        assert_eq!(table.names(), [commit_name(0), commit_name(1)]);
    }

    /// The destination opens the new table without a restart, or creates it, and writes each row once.
    #[test]
    fn a_table_deleted_while_a_destination_writes_to_it_is_opened_again() {
        use crate::io::RecordOf;
        let record = st(&[("host", DataType::Str)]);
        for created_again in [true, false] {
            let table = Table::new();
            let opened = Arc::new(Mutex::new(0));
            let open = {
                let (store, runtime) = (table.store.clone(), table.runtime.clone());
                let (record, opened) = (record.clone(), opened.clone());
                move |_: &str, _: &WrittenRecord, _: &ListedColumns, _: Option<String>| {
                    *opened.lock() += 1;
                    let (store, runtime) = (store.clone(), runtime.clone());
                    let table = Table { store, runtime };
                    let committer = Arc::new(Mutex::new(table.open_as(&record, &config(&[]))?));
                    let layout = layout(&committer, &record, &config(&[])).map_err(IoError::rejected)?;
                    Ok(Target::new(layout, table.store, Box::new(committer), 1 << 20))
                }
            };
            let tables = Tables {
                default: "tbl".into(),
                records: Records::from([(RecordOf::Route(0), record.clone().into())]),
                sort_order: Vec::new(),
                open: Box::new(open),
            };
            let files = FileConfig {
                commit_interval: Duration::from_millis(100),
                head_start: Duration::ZERO,
                stall_after: Duration::from_secs(10),
                attributes: Default::default(),
                encoders: 1,
                parts_in_flight: 1,
            };
            let dest = FileDestination::new(
                "delta",
                "d",
                files,
                Writes::Tables(tables),
                table.runtime.clone(),
                crate::memory_bank::ample(),
            );
            let row = [OwnedRecord {
                record_of: Some(RecordOf::Route(0)),
                columns: host_rows(&parquet::Schema::route(&record).unwrap(), 1).pop(),
                ..Default::default()
            }];
            crate::fake::hand_over(&dest, 1, &row).unwrap();
            crate::fake::answered(&dest, 1).unwrap();

            for name in table.names() {
                table.log().delete(&name).unwrap();
            }
            if created_again {
                table.open(&record, &[]).unwrap();
            }
            // The commit finds the table gone, so the batch is handed over again, as the egress thread does.
            crate::fake::hand_over(&dest, 2, &row).unwrap();
            crate::fake::answered(&dest, 1).unwrap_err();
            crate::fake::hand_over(&dest, 3, &row).unwrap();
            crate::fake::answered(&dest, 1).unwrap();

            assert_eq!(*opened.lock(), 2);
            assert_eq!(table.names(), [commit_name(0), commit_name(1)]);
            assert_eq!(adds(&table.commit(1).unwrap()).len(), 1);
        }
    }

    /// Under `each`, a new key's column is not committed to a table that was deleted.
    #[test]
    fn a_deleted_table_gets_no_column() {
        let record = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("b".into(), DataType::Str)], true);
        let table = Table::new();
        let mut committer = table.open_with(&record, &[], &OtherKeys::Each).unwrap();
        for name in table.names() {
            table.log().delete(&name).unwrap();
        }

        let refused = committer.widen(&widened).map(|_| ());

        assert_eq!(refused, Err(Refused::Unfit("the table is gone".to_string())));
        assert_eq!(table.names(), [""; 0]);
    }

    /// Under `each`, opening a table reads its log a second time, for the schema of its files.
    #[test]
    fn a_log_that_is_away_or_moved_on_while_the_table_opens_refuses_no_row() {
        let record = DataType::Struct(vec![("host".into(), DataType::Str)], true);
        let table = Table::new();
        let log = Log::new(
            objects::Objects {
                stall_after: Duration::from_millis(100),
                ..table.log().objects().clone()
            },
            "tbl",
        );
        let config = DeltaDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&[])
        };
        let root = Location::parse("s3://b/tbl").unwrap();
        let committer = Arc::new(Mutex::new(DeltaCommitter::open(log, root, &record, &config).unwrap()));
        let row = OwnedRecord {
            columns: host_rows(&parquet::Schema::route(&record).unwrap(), 1).pop(),
            ..Default::default()
        };
        let partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };

        // A commit that cannot be read, as while the store is away.
        table.put(1, &[json!("unreadable")]);
        let open = layout(&committer, &record, &config).unwrap();
        let admit = |open: &Layout| open.format.admit(&row, &mut partition.clone()).map(|_| ());
        assert!(matches!(admit(&open), Err(Refused::Waits(_))));
        assert!(!open.format.prepare(&row, &partition, 1).unwrap_err().is_rejection());
        let readable = json!({"commitInfo": {}}).to_string();
        table.log().put(&commit_name(1), readable.into_bytes()).unwrap();
        open.format.prepare(&row, &partition, 1).unwrap();
        assert_eq!(admit(&open), Ok(()));

        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        meta["partitionColumns"] = json!(["host"]);
        table.put(2, &[json!({"metaData": meta})]);
        let open = layout(&committer, &record, &config).unwrap();
        let moved_on = admit(&open);
        assert!(
            matches!(&moved_on, Err(Refused::Unfit(why)) if why.contains("partitioning")),
            "{moved_on:?}"
        );
    }

    #[test]
    fn a_batch_no_identity_value_could_be_reserved_for_is_sent_again_and_none_of_its_rows_refused() {
        let record = st(&[("host", DataType::Str)]);
        let metadata = json!({"delta.identity.start": 1, "delta.identity.step": 1});
        let table = identity_table(&record, &[], true, metadata);
        let log = Log::new(
            objects::Objects {
                stall_after: Duration::from_millis(200),
                ..table.log().objects().clone()
            },
            "tbl",
        );
        let root = Location::parse("s3://b/tbl").unwrap();
        let committer = DeltaCommitter::open(log, root, &record, &config(&[])).unwrap();
        let schema = committer.file_schema().unwrap();
        let row = OwnedRecord {
            columns: host_rows(&schema, 1).pop(),
            ..Default::default()
        };
        let committer = Arc::new(Mutex::new(committer));
        let mut partition = Partition {
            table: None,
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        };

        let open = layout(&committer, &record, &config(&[])).unwrap();
        for _ in 0..10_000 {
            table.arm(Fault::Dropped);
        }
        let waits = |partition: &mut Partition| matches!(open.format.admit(&row, partition), Err(Refused::Waits(_)));
        assert!(waits(&mut partition));
        let down = open.format.prepare(&row, &partition, 1);
        assert!(
            matches!(&down, Err(e) if !e.is_rejection() && e.message.contains("no identity values could be reserved")),
            "{down:?}"
        );
        table.store.faults.lock().clear();
        assert!(waits(&mut partition), "an outage is not remembered");
        open.format.prepare(&row, &partition, 1).unwrap();
        assert!(open.format.admit(&row, &mut partition).is_ok(), "the store is back");

        // Another writer changes the column before a row needs a value.
        committer.lock().reopen().unwrap();
        let open = layout(&committer, &record, &config(&[])).unwrap();
        let mut meta = action(&table.commit(1).unwrap(), "metaData").clone();
        let schema = meta["schemaString"].as_str().unwrap();
        meta["schemaString"] = json!(schema.replace("\"delta.identity.step\":1", "\"delta.identity.step\":3"));
        table.put(2, &[json!({"metaData": meta})]);
        open.format.prepare(&row, &partition, 1).unwrap();
        let changed = open.format.admit(&row, &mut partition).map(|_| ());
        assert!(
            matches!(&changed, Err(Refused::Unfit(why)) if why.contains("changed the identity column id")),
            "{changed:?}"
        );
        committer.lock().reopen().unwrap();
        let open = layout(&committer, &record, &config(&[])).unwrap();
        open.format.prepare(&row, &partition, 1).unwrap();
        assert!(
            open.format.admit(&row, &mut partition).is_ok(),
            "the table is read again"
        );

        // The table is deleted before a row needs a value.
        committer.lock().reopen().unwrap();
        let open = layout(&committer, &record, &config(&[])).unwrap();
        for name in table.names() {
            table.log().delete(&name).unwrap();
        }
        open.format.prepare(&row, &partition, 1).unwrap();
        let gone = open.format.admit(&row, &mut partition).map(|_| ());
        assert!(
            matches!(&gone, Err(Refused::Unfit(why)) if why.contains("the table is gone")),
            "{gone:?}"
        );
    }

    #[test]
    fn a_record_writes_an_identity_column_only_where_the_table_allows_it() {
        let record = st(&[("host", DataType::Str), ("id", DataType::I64)]);
        let fixed = json!({"delta.identity.start": 1, "delta.identity.step": 1});
        let why = identity_table(&record, &[], true, fixed).refused(&record, &[]);
        assert!(why.contains("the record writes id, an identity column"), "{why}");

        let explicit = json!({"delta.identity.start": 1, "delta.identity.step": 1,
                              "delta.identity.allowExplicitInsert": true});
        let table = identity_table(&record, &[], true, explicit);
        let mut committer = table.open(&record, &[]).unwrap();
        assert!(committer.sequences.computed(&committer.schema).is_empty());
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert!(!table.commit(1).unwrap().iter().any(|a| a.get("metaData").is_some()));
    }

    #[test]
    fn a_table_partitioned_by_a_type_this_writer_cannot_write_is_refused_before_anything_is_committed() {
        for t in ["decimal(10,2)", "binary"] {
            let table = table_with(&st(&[("a", DataType::Str)]), &[], |action| {
                if let Some(m) = action.get_mut("metaData") {
                    let schema = json!({"type": "struct", "fields": [
                        {"name": "a", "type": "string", "nullable": true, "metadata": {}},
                        {"name": "p", "type": t, "nullable": true, "metadata": {}}]});
                    m["schemaString"] = json!(schema.to_string());
                    m["partitionColumns"] = json!(["p"]);
                }
            });
            let why = table.refused(&st(&[("a", DataType::Str), ("b", DataType::Str)]), &[]);
            assert!(why.contains("the table is partitioned by p"), "{why}");
            assert!(table.commit(1).is_none(), "{t}: a refused table gained a commit");
        }
    }

    #[test]
    fn a_column_this_writer_cannot_fill_is_refused_before_anything_is_committed() {
        let record = st(&[("host", DataType::Str)]);
        // The record adds a column, which an open that took the table would commit first.
        let wider = st(&[("host", DataType::Str), ("n", DataType::I64)]);
        let refused = |partition_by: &[&str], identity: Value| {
            let table = identity_table(&record, partition_by, true, identity);
            let why = table.refused(&wider, &[]);
            assert!(table.commit(1).is_none(), "{why}");
            why
        };
        let why = refused(&["id"], json!({"delta.identity.start": 1, "delta.identity.step": 1}));
        assert!(why.contains("partitioned by its identity column id"), "{why}");
        let why = refused(&[], json!({"delta.identity.start": 1, "delta.identity.step": 0}));
        assert!(why.contains("steps by 0"), "{why}");
        let why = refused(&[], json!({"delta.identity.step": 1}));
        assert!(why.contains("has no delta.identity.start"), "{why}");
        // Nor is a column whose values this writer does not compute.
        let why = refused(&[], json!({"delta.generationExpression": "1"}));
        assert!(why.contains("carries delta.generationExpression"), "{why}");

        let writes = st(&[("host", DataType::Str), ("id", DataType::I64), ("n", DataType::I64)]);
        let table = identity_table(
            &record,
            &[],
            true,
            json!({"delta.identity.start": 1, "delta.identity.step": 1}),
        );
        let why = table.refused(&writes, &[]);
        assert!(why.contains("the record writes id"), "{why}");
        assert!(table.commit(1).is_none());
    }

    #[test]
    fn an_identity_column_another_writer_changes_is_generated_once_the_table_is_reopened() {
        let record = st(&[("host", DataType::Str)]);
        let identity = json!({"delta.identity.start": 1, "delta.identity.step": 1});
        let table = identity_table(&record, &[], true, identity);
        let mut committer = table.open(&record, &[]).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let schema = meta["schemaString"]
            .as_str()
            .unwrap()
            .replace("\"delta.identity.step\":1", "\"delta.identity.step\":3");
        meta["schemaString"] = json!(schema);
        table.put(1, &[json!({"metaData": meta})]);
        let files = [file(&committer, &[], &[], None)];
        let refused = committer.commit(&files);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("changed the table's identity columns")),
            "{refused:?}"
        );

        committer.reopen().unwrap();
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(adds(&table.commit(2).unwrap()).len(), 1);
    }

    /// A table of `record` with the `allowColumnDefaults` feature and `columns` after the record's, partitioned by
    /// `partition_by`.
    fn defaults_table(record: &DataType, partition_by: &[&str], columns: &[Value]) -> Table {
        let table = Table::new();
        let mut actions: Vec<Value> = (create(record, &config(&[])).unwrap().lines())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        for action in &mut actions {
            if let Some(p) = action.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["allowColumnDefaults"]});
            }
            if let Some(m) = action.get_mut("metaData") {
                let mut schema: Value = serde_json::from_str(m["schemaString"].as_str().unwrap()).unwrap();
                schema["fields"].as_array_mut().unwrap().extend_from_slice(columns);
                m["schemaString"] = json!(schema.to_string());
                m["partitionColumns"] = json!(partition_by);
            }
        }
        table.put(0, &actions);
        table
    }

    fn defaulted(name: &str, t: &str, nullable: bool, sql: &str) -> Value {
        json!({"name": name, "type": t, "nullable": nullable, "metadata": {"CURRENT_DEFAULT": sql}})
    }

    #[test]
    fn a_column_the_record_does_not_write_takes_its_default_in_every_row() {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Date32Type, Int16Type};
        let record = st(&[("host", DataType::Str)]);
        let table = defaults_table(
            &record,
            &["p"],
            &[
                defaulted("n", "short", false, "7S"),
                defaulted("d", "date", true, "DATE '1970-01-02'"),
                defaulted("z", "string", true, "NULL"),
                defaulted("p", "string", true, "'x'"),
            ],
        );
        let mut committer = table.open(&record, &[]).unwrap();
        let schema = committer.file_schema().unwrap();
        let rows = host_rows(&schema, 3);

        // The partition column takes its default too.
        let partitioner = committer.partitioner().unwrap();
        let owned = OwnedRecord {
            columns: Some(rows[0].clone()),
            ..Default::default()
        };
        let partition = partitioner.partition(&owned).unwrap();
        assert_eq!(partition.path, ["p=x"]);
        assert_eq!(partition.values, [("p".to_string(), "x".to_string())]);

        let options = ::parquet::file::properties::WriterProperties::from(crate::io::settings::Compression::None);
        let mut writer = parquet::FileWriter::of_partition(&schema, &options, &partition.values);
        writer.write(&rows);
        let (bytes, footer) = writer.finish();
        let read = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let n = read.column_by_name("n").unwrap().as_primitive::<Int16Type>();
        assert_eq!((n.values().as_ref(), n.null_count()), (&[7, 7, 7][..], 0));
        let d = read.column_by_name("d").unwrap().as_primitive::<Date32Type>();
        assert_eq!(d.values().as_ref(), &[1, 1, 1]);
        assert_eq!(read.column_by_name("z").unwrap().null_count(), 3);
        let p = read.column_by_name("p").unwrap().as_string::<i32>();
        assert_eq!(p.iter().collect::<Vec<_>>(), [Some("x"); 3]);

        // Its stats are the file's own.
        let mut data = file(&committer, &["p=x"], &[("p", "x")], Some(Arc::new(footer.metadata)));
        data.record_count = 3;
        committer.commit(&[data]).unwrap();
        let actions = table.commit(1).unwrap();
        let stats: Value = serde_json::from_str(adds(&actions)[0]["stats"].as_str().unwrap()).unwrap();
        assert_eq!(
            (&stats["minValues"]["n"], &stats["maxValues"]["n"]),
            (&json!(7), &json!(7))
        );
        assert_eq!(adds(&actions)[0]["partitionValues"], json!({"p": "x"}));
    }

    #[test]
    fn a_field_that_never_holds_a_value_takes_its_columns_default_in_the_file_and_partition() {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Int16Type, Int64Type};
        let null = || DataType::Null;
        let record = st(&[("host", DataType::Str), ("n", null()), ("w", null()), ("p", null())]);
        let table = defaults_table(
            &record,
            &["p"],
            &[
                defaulted("n", "short", false, "7S"),
                defaulted("w", "long", false, "8"),
                defaulted("p", "string", true, "'x'"),
            ],
        );
        let committer = table.open(&record, &[]).unwrap();
        let schema = committer.file_schema().unwrap();
        // The record is cut as the route cuts it, for every destination the route feeds.
        let rows = host_rows(&parquet::Schema::route(&record).unwrap(), 3);

        assert!(schema.matches(&rows[0]), "the destination takes the route's rows");
        let partitioner = committer.partitioner().unwrap();
        let owned = OwnedRecord {
            columns: Some(rows[0].clone()),
            ..Default::default()
        };
        let partition = partitioner.partition(&owned).unwrap();
        assert_eq!(partition.path, ["p=x"]);
        let options = ::parquet::file::properties::WriterProperties::from(crate::io::settings::Compression::None);
        let mut writer = parquet::FileWriter::of_partition(&schema, &options, &partition.values);
        writer.write(&rows);
        let (bytes, _) = writer.finish();
        let read = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let n = read.column_by_name("n").unwrap().as_primitive::<Int16Type>();
        assert_eq!((n.values().as_ref(), n.null_count()), (&[7, 7, 7][..], 0));
        let w = read.column_by_name("w").unwrap().as_primitive::<Int64Type>();
        assert_eq!((w.values().as_ref(), w.null_count()), (&[8, 8, 8][..], 0));
        let p = read.column_by_name("p").unwrap().as_string::<i32>();
        assert_eq!(p.iter().collect::<Vec<_>>(), [Some("x"); 3]);
    }

    #[test]
    fn a_default_this_writer_cannot_read_refuses_the_table() {
        let record = st(&[("host", DataType::Str)]);
        let refused = |column: Value| defaults_table(&record, &[], &[column]).refused(&record, &[]);
        let why = refused(defaulted("t", "timestamp", true, "current_timestamp()"));
        assert_eq!(
            why,
            "the table's column t carries CURRENT_DEFAULT, which this writer cannot honour"
        );
        let why = refused(defaulted("n", "long", false, "NULL"));
        assert_eq!(
            why,
            "the table's column n is not nullable, and the record may leave it null"
        );
    }

    #[test]
    fn a_default_another_writer_changes_is_written_once_the_table_is_reopened() {
        let record = st(&[("host", DataType::Str)]);
        let table = defaults_table(&record, &[], &[defaulted("n", "long", true, "1")]);
        let mut committer = table.open(&record, &[]).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let schema = meta["schemaString"]
            .as_str()
            .unwrap()
            .replace("\"CURRENT_DEFAULT\":\"1\"", "\"CURRENT_DEFAULT\":\"2\"");
        assert_ne!(schema, meta["schemaString"].as_str().unwrap());
        meta["schemaString"] = json!(schema);
        table.put(1, &[json!({"metaData": meta})]);
        let files = [file(&committer, &[], &[], None)];
        let refused = committer.commit(&files);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("changed the default of a column")),
            "{refused:?}"
        );

        committer.reopen().unwrap();
        let value =
            arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(&committer.defaulted[0].value);
        assert_eq!(value.value(0), 2);
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(adds(&table.commit(2).unwrap()).len(), 1);
    }

    #[test]
    fn a_key_after_another_writer_changed_the_table_waits_for_it_to_be_read_again() {
        let route = DataType::Struct(vec![("host".into(), DataType::Str)], true);
        let table = defaults_table(&route, &[], &[defaulted("n", "long", true, "1")]);
        let mut committer = table.open_with(&route, &[], &OtherKeys::Each).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let schema = meta["schemaString"]
            .as_str()
            .unwrap()
            .replace("\"CURRENT_DEFAULT\":\"1\"", "\"CURRENT_DEFAULT\":\"2\"");
        meta["schemaString"] = json!(schema);
        table.put(1, &[json!({"metaData": meta})]);
        let widened = DataType::Struct(
            vec![("host".into(), DataType::Str), ("k".into(), DataType::Variant)],
            true,
        );

        let refused = committer.widen(&widened);

        assert!(
            matches!(&refused, Err(Refused::Unfit(why)) if why.contains("changed the default of a column")),
            "{refused:?}"
        );
    }

    #[test]
    fn a_new_column_whose_commit_keeps_failing_is_tried_until_the_stall_timeout() {
        let table = Table::new();
        table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        for _ in 0..10_000 {
            table.arm(Fault::Dropped);
        }
        let stall_after = Duration::from_secs(1);
        let log = Log::new(
            objects::Objects {
                stall_after,
                ..table.log().objects().clone()
            },
            "tbl",
        );

        let started = Instant::now();
        let wider = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let root = Location::parse("s3://b/tbl").unwrap();
        let opened = DeltaCommitter::open(log, root, &wider, &config(&[]));
        let Err(e) = opened else {
            panic!("no commit was let through");
        };

        assert!(started.elapsed() >= stall_after, "{:?}", started.elapsed());
        assert!(!e.is_rejection(), "{e}");
    }

    /// The record is not at fault, so it waits, and its key gets a column once the log takes the commit.
    #[test]
    fn a_key_whose_column_the_log_does_not_take_waits() {
        let route = DataType::Struct(vec![("host".into(), DataType::Str)], true);
        let table = Table::new();
        let log = Log::new(
            objects::Objects {
                stall_after: Duration::from_millis(100),
                ..table.log().objects().clone()
            },
            "tbl",
        );
        let config = DeltaDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&[])
        };
        let root = Location::parse("s3://b/tbl").unwrap();
        let mut committer = DeltaCommitter::open(log, root, &route, &config).unwrap();
        let widened = DataType::Struct(
            vec![("host".into(), DataType::Str), ("k".into(), DataType::Variant)],
            true,
        );

        for _ in 0..10_000 {
            table.arm(Fault::Dropped);
        }
        let refused = committer.widen(&widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Waits(why) if why.contains("could not be committed")),
            "{refused:?}"
        );

        table.store.faults.lock().clear();
        committer.widen(&widened).unwrap();
        assert!(
            action(&table.commit(1).unwrap(), "metaData")["schemaString"]
                .to_string()
                .contains("k")
        );
    }

    #[test]
    fn a_change_another_writer_commits_before_a_keys_column_is_checked_against_the_open_files() {
        let route = DataType::Struct(vec![("host".into(), DataType::Str)], true);
        let table = defaults_table(&route, &[], &[defaulted("n", "long", true, "1")]);
        let mut committer = table.open_with(&route, &[], &OtherKeys::Each).unwrap();
        let files = [file(&committer, &[], &[], None)];
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let schema = meta["schemaString"]
            .as_str()
            .unwrap()
            .replace("\"CURRENT_DEFAULT\":\"1\"", "\"CURRENT_DEFAULT\":\"2\"");
        meta["schemaString"] = json!(schema);
        table.take_next(&[json!({"metaData": meta})]);
        let widened = DataType::Struct(
            vec![("host".into(), DataType::Str), ("k".into(), DataType::Variant)],
            true,
        );

        let refused = committer.widen(&widened);

        assert!(
            matches!(&refused, Err(Refused::Unfit(why)) if why.contains("changed the default of a column")),
            "{refused:?}"
        );
        assert!(
            table.commit(2).is_some(),
            "the key's column is committed after the other writer's change"
        );
        assert!(matches!(committer.commit(&files), Err(CommitError::Unfit(_))));
        assert!(table.commit(3).is_none(), "the open files are not committed");
    }

    #[test]
    fn a_partitioning_this_writer_cannot_write_that_arrives_before_a_keys_column_refuses_the_open_files() {
        let route = DataType::Struct(vec![("host".into(), DataType::Str)], true);
        let table = Table::new();
        let mut committer = table.open_with(&route, &[], &OtherKeys::Each).unwrap();
        let files = [file(&committer, &[], &[], None)];
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let schema = json!({"type": "struct", "fields": [
            {"name": "host", "type": "string", "nullable": true, "metadata": {}},
            {"name": "p", "type": "decimal(10,2)", "nullable": true, "metadata": {}}]});
        meta["schemaString"] = json!(schema.to_string());
        meta["partitionColumns"] = json!(["p"]);
        table.take_next(&[json!({"metaData": meta})]);
        let widened = DataType::Struct(
            vec![("host".into(), DataType::Str), ("k".into(), DataType::Variant)],
            true,
        );

        let refused = committer.widen(&widened);

        assert!(
            matches!(&refused, Err(Refused::Unfit(why)) if why.contains("the table is partitioned by p")),
            "{refused:?}"
        );
        assert!(matches!(committer.commit(&files), Err(CommitError::Unfit(_))));
        assert!(
            table.commit(2).is_none(),
            "neither the key's column nor the open files are committed"
        );
    }

    #[test]
    fn a_table_that_maps_its_columns_by_name_or_id_has_them_written_under_their_physical_names_and_ids() {
        let record = st(&[("host", DataType::Str), ("n", DataType::I64)]);
        let mapped = schema::table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        for mode in ["name", "id"] {
            let table = table_with(&record, &["host"], |a| {
                if let Some(p) = a.get_mut("protocol") {
                    *p = json!({"minReaderVersion": 2, "minWriterVersion": 5});
                }
                if let Some(m) = a.get_mut("metaData") {
                    m["schemaString"] = json!(mapped.to_json());
                    m["configuration"] =
                        json!({"delta.columnMapping.mode": mode, "delta.columnMapping.maxColumnId": "2"});
                }
            });

            let committer = table.open(&record, &["host"]).unwrap();

            let names: Vec<&String> = committer.written.fields().iter().map(|f| f.name()).collect();
            assert_eq!(names, [&physical(&mapped, "host"), &physical(&mapped, "n")]);
            assert!(names[0].starts_with("col-"), "{names:?}");
            let ids: Vec<Option<&str>> = (committer.written.fields().iter())
                .map(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY).map(String::as_str))
                .collect();
            assert_eq!(ids, [Some("1"), Some("2")], "{mode}");
            assert_eq!(committer.partitions[0].physical, physical(&mapped, "host"));
        }
    }

    #[test]
    fn a_mapped_table_without_its_highest_id_takes_a_record_that_adds_no_column() {
        let record = st(&[("host", DataType::Str), ("n", DataType::I64)]);
        let mapped = schema::table_schema(
            &record,
            &OtherKeys::default(),
            None,
            Mapping::name(0),
            None,
            Variants::Json,
        )
        .unwrap()
        .schema;
        let table = table_with(&record, &["host"], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 2, "minWriterVersion": 5});
            }
            if let Some(m) = a.get_mut("metaData") {
                m["schemaString"] = json!(mapped.to_json());
                m["configuration"] = json!({"delta.columnMapping.mode": "name"});
            }
        });

        let committer = table.open(&record, &["host"]).unwrap();
        let ids: Vec<Option<&str>> = (committer.written.fields().iter())
            .map(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY).map(String::as_str))
            .collect();
        assert_eq!(ids, [Some("1"), Some("2")]);
        let grown = st(&[("host", DataType::Str), ("n", DataType::I64), ("msg", DataType::Str)]);
        let why = table.refused(&grown, &["host"]);
        assert!(why.contains("lacks `delta.columnMapping.maxColumnId`"), "{why}");
    }

    #[test]
    fn widening_a_column_of_a_mapped_table_without_its_highest_id_gives_it_none() {
        let column = |name: &str, ty: &str, id: i64| {
            json!({"name": name, "type": ty, "nullable": true, "metadata": {
                "delta.columnMapping.id": id, "delta.columnMapping.physicalName": format!("col-{name}")}})
        };
        let held = json!({"type": "struct", "fields": [column("host", "string", 1), column("n", "integer", 2)]});
        let record = st(&[("host", DataType::Str), ("n", DataType::I64)]);
        let grown = st(&[("host", DataType::Str), ("n", DataType::I64), ("msg", DataType::Str)]);
        let mapped = |configuration: Value| {
            table_with(&record, &[], |a| {
                if let Some(p) = a.get_mut("protocol") {
                    let features = json!(["columnMapping", "typeWidening"]);
                    *p = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                                "readerFeatures": features, "writerFeatures": features});
                }
                if let Some(m) = a.get_mut("metaData") {
                    m["schemaString"] = json!(held.to_string());
                    m["configuration"] = configuration.clone();
                }
            })
        };

        let table = mapped(json!({"delta.columnMapping.mode": "name", "delta.enableTypeWidening": "true"}));
        table.open(&record, &[]).unwrap();
        let widened = action(&table.commit(1).unwrap(), "metaData").clone();
        assert!(widened["schemaString"].as_str().unwrap().contains("typeChanges"));
        assert_eq!(widened["configuration"].get("delta.columnMapping.maxColumnId"), None);
        let why = table.refused(&grown, &[]);
        assert!(why.contains("lacks `delta.columnMapping.maxColumnId`"), "{why}");

        // A table that records an id below its columns' gives a new column one above them.
        let table = mapped(
            json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "0",
                                  "delta.enableTypeWidening": "true"}),
        );
        let committer = table.open(&grown, &[]).unwrap();
        assert_eq!(committer.schema.fields[2].column_id(), Some(3));
        let metadata = action(&table.commit(1).unwrap(), "metaData").clone();
        assert_eq!(metadata["configuration"]["delta.columnMapping.maxColumnId"], "3");
    }

    #[test]
    fn a_table_that_materializes_its_partition_columns_has_them_in_its_files() {
        let record = st(&[("n", DataType::I64), ("host", DataType::Str)]);
        let table = table_with(&record, &["host"], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                            "writerFeatures": ["materializePartitionColumns"]});
            }
        });
        let committer = table.open(&record, &["host"]).unwrap();
        assert_eq!(committer.partition_columns(), [("host".to_string(), 1)]);
        assert_eq!(committer.written.field(1).name(), "host");
    }

    #[test]
    fn an_iceberg_table_has_its_arrays_elements_written_with_their_ids_and_an_invalid_one_is_refused() {
        let xs = DataType::Array(Box::new(DataType::I64));
        let record = st(&[("host", DataType::Str), ("xs", xs.clone())]);
        let iceberg = Mapping::iceberg(0);
        let mapped = schema::table_schema(&record, &OtherKeys::default(), None, iceberg, None, Variants::Json)
            .unwrap()
            .schema;
        let table = |schema: &StructType, configuration: Value| {
            let schema = schema.to_json();
            table_with(&record, &[], move |a| {
                if let Some(p) = a.get_mut("protocol") {
                    *p = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                                "readerFeatures": ["columnMapping", "variantType"],
                                "writerFeatures": ["columnMapping", "icebergCompatV2", "deletionVectors",
                                                   "variantType"]});
                }
                if let Some(m) = a.get_mut("metaData") {
                    m["schemaString"] = json!(schema);
                    m["configuration"] = configuration.clone();
                }
            })
        };
        // A writer that counts its arrays' elements apart from its columns records 2, its columns' highest id.
        let v2 = json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2",
                        "delta.enableIcebergCompatV2": "true"});
        let element_id = |committer: &DeltaCommitter, i: usize| match committer.written.field(i).data_type() {
            Arrow::List(element) => element.metadata().get(PARQUET_FIELD_ID_META_KEY).cloned(),
            other => panic!("{other} is no list"),
        };

        let grown = st(&[("host", DataType::Str), ("xs", xs.clone()), ("ys", xs)]);
        let written = table(&mapped, v2.clone());
        let committer = written.open(&grown, &[]).unwrap();
        assert_eq!(element_id(&committer, 1), Some("3".to_string()));
        assert_eq!(element_id(&committer, 2), Some("5".to_string()));
        let actions = written.commit(1).unwrap();
        let metadata = action(&actions, "metaData");
        assert_eq!(metadata["configuration"]["delta.columnMapping.maxColumnId"], "5");

        let grown = st(&[
            ("host", DataType::Str),
            ("xs", DataType::Array(Box::new(DataType::I64))),
            ("doc", DataType::Variant),
        ]);
        let committer = table(&mapped, v2.clone()).open(&grown, &[]).unwrap();
        assert_eq!(
            committer.schema.fields[2].data_type,
            Type::Primitive("string".to_string())
        );

        let mut unmapped = v2.clone();
        unmapped["delta.columnMapping.mode"] = json!("none");
        let why = table(&mapped, unmapped).refused(&record, &[]);
        assert!(why.contains("IcebergCompatV2 and maps no columns"), "{why}");
        let mut deleting = v2.clone();
        deleting["delta.enableDeletionVectors"] = json!("true");
        let why = table(&mapped, deleting).refused(&record, &[]);
        assert!(why.contains("enables deletion vectors"), "{why}");
        let mut bare = mapped.clone();
        bare.fields[1].metadata.remove("delta.columnMapping.nested.ids");
        let why = table(&bare, v2).refused(&record, &[]);
        assert!(why.contains("its column xs gives"), "{why}");
    }

    #[test]
    fn a_commit_adds_its_files_with_this_writers_transaction_as_the_next_version() {
        let table = Table::new();
        let record = st(&[("host", DataType::Str), ("n", DataType::I64), ("msg", DataType::Str)]);
        let mut committer = table.open(&record, &["host", "n"]).unwrap();
        let msg = physical(&committer.schema, "msg");
        let stats = footer(
            vec![Field::new(&msg, Arrow::Utf8, true)],
            vec![Arc::new(StringArray::from(vec!["x", "y"]))],
        );
        let first = file(
            &committer,
            &["host=a%2Fb", "n=__HIVE_DEFAULT_PARTITION__"],
            &[("host", "a/b"), ("n", "")],
            Some(stats),
        );
        let second = file(&committer, &["host=c", "n=7"], &[("host", "c"), ("n", "7")], None);
        let id = first.path.rsplit('/').next().unwrap().to_string();
        assert_eq!(first.path, format!("tbl/host=a%2Fb/n=__HIVE_DEFAULT_PARTITION__/{id}"));

        committer.commit(&[first, second]).unwrap();
        assert_eq!(committer.snapshot.version, 1);
        let actions = table.commit(1).unwrap();
        assert_eq!(action(&actions, "commitInfo")["operation"], "WRITE");
        let txn = action(&actions, "txn");
        assert_eq!(txn["appId"], json!(committer.snapshot.app_id));
        assert_eq!(txn["version"], 1);
        let adds = adds(&actions);
        assert_eq!(adds.len(), 2);
        let (host, n) = (physical(&committer.schema, "host"), physical(&committer.schema, "n"));
        assert_eq!(
            adds[0]["path"],
            format!("host=a%252Fb/n=__HIVE_DEFAULT_PARTITION__/{id}")
        );
        assert_eq!(
            adds[0]["partitionValues"],
            json!({host.clone(): "a/b", n.clone(): null})
        );
        assert_eq!(adds[0]["size"], 100);
        assert_eq!(adds[0]["dataChange"], true);
        let stats: Value = serde_json::from_str(adds[0]["stats"].as_str().unwrap()).unwrap();
        assert_eq!(
            stats,
            json!({"numRecords": 2, "minValues": {msg.clone(): "x"}, "maxValues": {msg.clone(): "y"},
                   "nullCount": {msg: 0}})
        );
        assert_eq!(adds[1]["partitionValues"], json!({host: "c", n: "7"}));
        assert!(adds[1].get("stats").is_none());

        let third = file(&committer, &["host=c", "n=7"], &[("host", "c"), ("n", "7")], None);
        committer.commit(&[third]).unwrap();
        assert_eq!(action(&table.commit(2).unwrap(), "txn")["version"], 2);
        assert_eq!(committer.commit(&[]), Ok(()));
        assert!(table.commit(3).is_none());
    }

    fn other_writers_commit() -> Vec<Value> {
        vec![
            json!({"commitInfo": {"operation": "WRITE"}}),
            json!({"txn": {"appId": "other", "version": 1}}),
            json!({"add": {"path": "other.parquet", "partitionValues": {}, "size": 1, "modificationTime": 0,
                           "dataChange": true}}),
        ]
    }

    #[test]
    fn a_commit_that_loses_a_race_is_a_conflict_and_the_next_lands_after_every_other_writers() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        table.take_next(&other_writers_commit());
        let files = [file(&committer, &[], &[], None)];

        assert_eq!(committer.commit(&files), Err(CommitError::Conflict));
        // Another writer commits again while this one waits to try again.
        table.put(2, &other_writers_commit());
        committer.commit(&files).unwrap();
        let actions = table.commit(3).unwrap();
        assert_eq!(adds(&actions)[0]["path"], files[0].path.trim_start_matches("tbl/"));
        assert_eq!(action(&table.commit(1).unwrap(), "txn")["appId"], "other");
    }

    #[test]
    fn a_commit_the_destination_has_no_memory_for_is_tried_again() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        table.put(1, &other_writers_commit());
        let files = [file(&committer, &[], &[], None)];
        let none = crate::memory_bank::MemoryBank::new(0).open(0);
        committer.log = table.log_on(none);

        let Err(CommitError::Transient(why)) = committer.commit(&files) else {
            panic!("a commit with no memory to read the other writer's commit is transient");
        };

        assert!(why.contains("this worker"), "{why}");
        committer.log = table.log();
        committer.commit(&files).unwrap();
        assert_eq!(adds(&table.commit(2).unwrap()).len(), 1);
    }

    #[test]
    fn a_commit_whose_answer_is_lost_but_landed_is_found_and_not_made_twice() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let files = [file(&committer, &[], &[], None)];
        table.arm(Fault::Lost);

        assert_eq!(committer.commit(&files), Ok(()));
        assert_eq!(adds(&table.commit(1).unwrap()).len(), 1);
        assert!(table.commit(2).is_none());

        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(action(&table.commit(2).unwrap(), "txn")["version"], 2);
    }

    #[test]
    fn a_commit_refused_because_it_had_landed_is_found_on_the_same_try() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        table.arm(Fault::Resent);

        // If this were a conflict, a writer that gave up now would delete the file, which the log names.
        assert_eq!(committer.commit(&[file(&committer, &[], &[], None)]), Ok(()));
        assert_eq!(adds(&table.commit(1).unwrap()).len(), 1);
        assert!(table.commit(2).is_none());
    }

    #[test]
    fn a_refused_commit_may_have_landed_when_the_log_cannot_be_read() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        *table.store.taken.lock() = Some("not an action".into());
        table.arm(Fault::Taken);

        let failed = committer.commit(&[file(&committer, &[], &[], None)]);
        assert!(matches!(failed, Err(CommitError::Unknown(_))), "{failed:?}");
    }

    #[test]
    fn a_lost_commit_that_lands_late_is_found_by_its_transaction_on_the_next_try() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let files = [file(&committer, &[], &[], None)];
        table.arm(Fault::Late);

        assert!(matches!(committer.commit(&files), Err(CommitError::Unknown(_))));
        assert!(table.commit(1).is_none());
        table.land();
        assert_eq!(committer.commit(&files), Ok(()));
        let actions = table.commit(1).unwrap();
        assert_eq!(action(&actions, "txn")["appId"], json!(committer.snapshot.app_id));
        assert_eq!(action(&actions, "txn")["version"], 1);
        assert!(table.commit(2).is_none(), "the files are committed once");

        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(action(&table.commit(2).unwrap(), "txn")["version"], 2);
    }

    #[test]
    fn a_lost_commit_that_did_not_land_is_made_on_the_next_try() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let files = [file(&committer, &[], &[], None)];
        table.arm(Fault::Dropped);

        assert!(matches!(committer.commit(&files), Err(CommitError::Unknown(_))));
        assert!(table.commit(1).is_none());
        assert_eq!(committer.commit(&files), Ok(()));
        let actions = table.commit(1).unwrap();
        assert_eq!(adds(&actions)[0]["path"], files[0].path.trim_start_matches("tbl/"));
        assert_eq!(action(&actions, "txn")["version"], 1);
        assert!(table.commit(2).is_none());
    }

    #[test]
    fn other_files_than_a_lost_commits_forget_it() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let lost = [file(&committer, &[], &[], None)];
        table.arm(Fault::Late);
        assert!(matches!(committer.commit(&lost), Err(CommitError::Unknown(_))));
        table.land();

        // Were the lost commit still remembered, finding it would take these files as committed.
        let others = [file(&committer, &[], &[], None)];
        committer.commit(&others).unwrap();
        let actions = table.commit(2).unwrap();
        assert_eq!(adds(&actions)[0]["path"], others[0].path.trim_start_matches("tbl/"));
    }

    #[test]
    fn a_partitioning_another_writer_gives_the_table_is_written_by_once_it_is_reopened() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("host", DataType::Str)]), &[]).unwrap();
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        meta["partitionColumns"] = json!(["host"]);
        table.put(1, &[json!({"metaData": meta})]);
        let files = [file(&committer, &[], &[], None)];
        let refused = committer.commit(&files);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("partitioning")),
            "{refused:?}"
        );

        committer.reopen().unwrap();
        assert_eq!(
            committer.partitions.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["host"]
        );
        committer
            .commit(&[file(&committer, &["host=a"], &[("host", "a")], None)])
            .unwrap();
        assert_eq!(
            adds(&table.commit(2).unwrap())[0]["partitionValues"],
            json!({"host": "a"})
        );
    }

    #[test]
    fn a_column_another_writer_adds_changes_nothing_and_one_it_drops_is_added_again_on_reopening() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        table
            .open(&st(&[("a", DataType::Str), ("b", DataType::I64)]), &[])
            .unwrap();
        let files = [file(&committer, &[], &[], None)];
        committer.commit(&files).unwrap();
        assert_eq!(adds(&table.commit(2).unwrap()).len(), 1);

        let mut meta = action(&table.commit(1).unwrap(), "metaData").clone();
        let mut schema = StructType::parse(meta["schemaString"].as_str().unwrap()).unwrap();
        let a = schema.fields.remove(0);
        meta["schemaString"] = json!(schema.to_json());
        table.put(3, &[json!({"metaData": meta.clone()})]);
        let files = [file(&committer, &[], &[], None)];
        let Err(CommitError::Unfit(why)) = committer.commit(&files) else {
            panic!("the files were taken by a table without their column");
        };
        assert!(why.contains("dropped a column"), "{why}");
        assert!(table.commit(4).is_none());

        committer.reopen().unwrap();
        let fields = StructType::parse(
            action(&table.commit(4).unwrap(), "metaData")["schemaString"]
                .as_str()
                .unwrap(),
        );
        assert!(fields.unwrap().fields.iter().any(|f| f.name == a.name));
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(adds(&table.commit(5).unwrap()).len(), 1);
    }

    /// A table with a checkpoint due every other commit, open to write records of one text `a`, and the versions of its
    /// checkpoints.
    fn checkpointed_every_other() -> (Table, DeltaCommitter, impl Fn(&Table) -> Vec<i64>) {
        checkpointed_every(2)
    }

    fn checkpointed_every(commits: i64) -> (Table, DeltaCommitter, impl Fn(&Table) -> Vec<i64>) {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut meta = table.open(&record, &[]).unwrap().snapshot.metadata.clone();
        meta.configuration
            .insert("delta.checkpointInterval".into(), commits.to_string());
        table.put(1, &[json!({"metaData": meta})]);
        let committer = table.open(&record, &[]).unwrap();
        let checkpoints = |table: &Table| {
            (table.names().iter())
                .filter_map(|name| name.strip_suffix(".checkpoint.parquet")?.parse().ok())
                .collect()
        };
        (table, committer, checkpoints)
    }

    #[test]
    fn the_worker_that_lands_a_due_commit_writes_the_checkpoint_within_a_minute_and_no_commit_does() {
        let (table, mut committer, checkpoints) = checkpointed_every_other();
        // A worker writes checkpoints and compacted commits even when no destination on it maintains its table.
        let memory = crate::memory_bank::ample();
        let mut maintainer = maintainer(&committer);
        maintainer.config.changes.maintain_table = false;
        let commit = |committer: &mut DeltaCommitter| {
            committer.commit(&[file(committer, &[], &[], None)]).unwrap();
        };

        commit(&mut committer);
        commit(&mut committer);
        assert_eq!(checkpoints(&table), [0; 0]);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(
            checkpoints(&table),
            [3],
            "a due version is passed, and the newest is checkpointed"
        );
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [3], "none is due");

        commit(&mut committer);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [3, 4]);

        commit(&mut committer);
        commit(&mut committer);
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        commit(&mut committer);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [3, 4, 6], "another writer wrote the one due");
    }

    #[test]
    fn a_checkpoint_is_written_while_the_destination_holds_all_it_may() {
        use crate::worker::memory::CHECKPOINT_RESERVE;
        for maintain_table in [true, false] {
            let (table, mut committer, checkpoints) = checkpointed_every_other();
            let bank = crate::memory_bank::MemoryBank::new(CHECKPOINT_RESERVE + 1000);
            let (queue, maintenance) = (bank.open(0), bank.open(CHECKPOINT_RESERVE));
            committer.log.charge_to(&queue);
            // Its codecs hold the most of any.
            committer.config.compression = Compression::Zstd(Default::default());
            committer.config.changes.maintain_table = maintain_table;
            let mut maintainer = maintainer(&committer);
            committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            let _queued = queue.try_take(1000).unwrap().unwrap();

            maintainer.maintain(Maintenance::EveryMinute, &maintenance);

            assert_eq!(checkpoints(&table), [2], "maintain table: {maintain_table}");
            assert_eq!(maintenance.held(), 0);
        }
    }

    #[test]
    fn the_worker_that_lands_each_tenth_commit_compacts_the_ten_before_it() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let memory = crate::memory_bank::ample();
        let mut kept = maintainer(&committer);
        // Done even when the destination does not maintain the table.
        kept.config.changes.maintain_table = false;
        let mut commit_through = |version: i64| {
            while committer.snapshot.version < version {
                committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            }
        };
        let compacted = || -> Vec<String> {
            let names = table.names().into_iter();
            names.filter(|name| name.contains("compacted")).collect()
        };
        let (first, second, after_checkpoint) = (
            "00000000000000000000.00000000000000000009.compacted.json",
            "00000000000000000010.00000000000000000019.compacted.json",
            "00000000000000000101.00000000000000000110.compacted.json",
        );

        commit_through(9);
        kept.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [""; 0]);
        // Another worker, which has landed no tenth commit, leaves it to the one that did.
        let mut other = maintainer(&table.open(&st(&[("a", DataType::Str)]), &[]).unwrap());
        commit_through(10);
        other.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [""; 0]);
        kept.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [first]);

        commit_through(23);
        kept.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [first, second]);

        commit_through(100);
        kept.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [first, second], "the checkpoint holds the rest");
        commit_through(111);
        kept.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(compacted(), [first, second, after_checkpoint]);
    }

    #[test]
    fn a_due_checkpoint_is_left_to_the_worker_that_landed_it() {
        let (table, mut committer, checkpoints) = checkpointed_every(100);
        let memory = crate::memory_bank::ample();
        let commit_through = |committer: &mut DeltaCommitter, version: i64| {
            while committer.snapshot.version < version {
                committer.commit(&[file(committer, &[], &[], None)]).unwrap();
            }
        };
        commit_through(&mut committer, 100);
        // The first worker is still writing the checkpoint when the other lands a tenth commit.
        let mut other = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        commit_through(&mut other, 110);
        maintainer(&other).maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [0; 0]);

        maintainer(&committer).maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [110]);

        // The first worker stops before it writes the next one.
        commit_through(&mut committer, 200);
        commit_through(&mut other, 300);
        maintainer(&other).maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [110, 300]);
    }

    /// The checksum files in `table`'s log, by the version of each: how many files each counts, and their size.
    fn checksums(table: &Table) -> BTreeMap<i64, (i64, i64)> {
        let names = table.names().into_iter().filter(|name| name.ends_with(".crc"));
        names
            .map(|name| {
                let (bytes, _held) = table.log().get(&name).unwrap().unwrap();
                let checksum: Value = serde_json::from_slice(&bytes).unwrap();
                let counted = ["numFiles", "tableSizeBytes"].map(|total| checksum[total].as_i64().unwrap());
                (name[..20].parse().unwrap(), counted.into())
            })
            .collect()
    }

    #[test]
    fn a_worker_that_shortens_the_log_writes_each_checksum_file_missing_since_the_checkpoint() {
        let (table, mut committer, checkpoints) = checkpointed_every_other();
        let memory = crate::memory_bank::ample();
        let mut maintainer = maintainer(&committer);
        // Done even when the destination does not maintain the table.
        maintainer.config.changes.maintain_table = false;
        let size = file(&committer, &[], &[], None).size_bytes as i64;
        let mut commit = |times: usize| {
            for _ in 0..times {
                committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            }
        };

        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checksums(&table), BTreeMap::new(), "the table has no checkpoint yet");
        commit(2);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [3]);
        assert_eq!(checksums(&table), BTreeMap::from([(3, (2, 2 * size))]));
        commit(4);
        maintainer.maintain(Maintenance::Hourly, &memory);
        assert_eq!(checkpoints(&table), [3, 7]);
        let each = (3..=7).map(|version| (version, (version - 1, (version - 1) * size)));
        assert_eq!(checksums(&table), each.collect());
    }

    #[test]
    fn after_a_commit_that_cannot_be_counted_checksum_files_start_again_at_the_checkpoint_that_follows() {
        let (table, mut committer, checkpoints) = checkpointed_every_other();
        let memory = crate::memory_bank::ample();
        let mut maintainer = maintainer(&committer);
        let mut commit = || committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        commit();
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        let add = json!({"add": {"path": "b.parquet", "partitionValues": {}, "size": 1, "modificationTime": 0,
                                 "dataChange": true}});
        // Another tool's commit, which does not say what operation it is.
        table.put(3, &[add]);
        commit();

        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [2, 4]);
        assert_eq!(checksums(&table).into_keys().collect::<Vec<_>>(), [2, 4]);
    }

    #[test]
    fn a_checksum_file_that_fails_is_written_a_minute_later() {
        let (table, mut committer, _) = checkpointed_every_other();
        let memory = crate::memory_bank::ample();
        let mut maintainer = maintainer(&committer);
        let mut commit = || committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        commit();
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        commit();
        commit();
        let bytes = table.log().get(&commit_name(3)).unwrap().unwrap().0;
        table.log().put(&commit_name(3), b"not JSON".to_vec()).unwrap();

        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checksums(&table).into_keys().collect::<Vec<_>>(), [2]);

        table.log().put(&commit_name(3), bytes.to_vec()).unwrap();
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checksums(&table).into_keys().collect::<Vec<_>>(), [2, 3, 4]);
    }

    #[test]
    fn a_checkpoint_that_fails_is_tried_again_a_minute_later() {
        let (table, mut committer, checkpoints) = checkpointed_every_other();
        let memory = crate::memory_bank::ample();
        let mut maintainer = maintainer(&committer);
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        let refuse = &table.store.refuse_overwrites;

        refuse.store(true, std::sync::atomic::Ordering::Relaxed);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [0; 0]);

        refuse.store(false, std::sync::atomic::Ordering::Relaxed);
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        assert_eq!(checkpoints(&table), [2]);
    }

    #[test]
    fn a_run_that_writes_a_checkpoint_then_reads_only_the_commits_after_it() {
        let (_, mut committer, _) = checkpointed_every_other();
        let maintainer = maintainer(&committer);
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        let mut fit = maintainer.read().unwrap();
        assert!(maintainer.checkpoint(&mut fit));
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();

        fit.advance(&maintainer.log).unwrap();

        assert_eq!(fit.snapshot.checkpoint.as_ref().map(|c| c.version), Some(2));
        let mut read = 0;
        each_since(&maintainer.log, &fit.snapshot, |_| {
            read += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(read, 1);
    }

    #[test]
    fn maintenance_deletes_nothing_in_a_table_that_needs_a_writer_feature_this_writer_lacks() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut meta = table.open(&record, &[]).unwrap().snapshot.metadata.clone();
        // No retention, so a file put before the sweep is old enough to go.
        (meta.configuration).insert("delta.deletedFileRetentionDuration".into(), "interval 0 seconds".into());
        table.put(1, &[json!({"metaData": meta})]);
        let mut committer = table.open(&record, &[]).unwrap();
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        let protocol = json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["notYetMade"]});
        table.put(committer.snapshot.version + 1, &[json!({ "protocol": protocol })]);
        let orphan = Path::from("tbl/orphan.parquet");
        table
            .runtime
            .block_on(table.store.inner.put(&orphan, vec![0].into()))
            .unwrap();

        maintainer(&committer).maintain(Maintenance::Daily, &crate::memory_bank::ample());

        assert!(
            table.runtime.block_on(table.store.inner.head(&orphan)).is_ok(),
            "the orphan file was deleted"
        );
    }

    #[test]
    fn the_caretaker_removes_orphan_files_once_a_day_and_any_other_worker_none() {
        let record = st(&[("a", DataType::Str)]);
        let orphans = |maintain_table: bool, caretaker: bool| {
            let table = Table::new();
            let mut meta = table.open(&record, &[]).unwrap().snapshot.metadata.clone();
            // No retention, so a file put before the sweep is old enough to go.
            (meta.configuration).insert("delta.deletedFileRetentionDuration".into(), "interval 0 seconds".into());
            table.put(1, &[json!({"metaData": meta})]);
            let changes = TableChanges {
                maintain_table,
                ..TableChanges::ALL
            };
            let mut committer = table
                .open_changing(&record, &[], &OtherKeys::default(), changes)
                .unwrap();
            if !caretaker {
                let mut other = table.open(&record, &[]).unwrap();
                other.writer = lowest_writer();
                other.commit(&[file(&other, &[], &[], None)]).unwrap();
                // Maintenance reads the table's files from its checkpoint.
                checkpoint::write(&other.log, &other.snapshot, Compression::Snappy).unwrap();
            }
            let put = |key: &str| {
                let path = Path::from(key);
                table
                    .runtime
                    .block_on(table.store.inner.put(&path, vec![0].into()))
                    .unwrap();
            };
            let left = |key: &str| table.runtime.block_on(table.store.inner.head(&Path::from(key))).is_ok();
            // Every table here has one location, whose daily run is due once. A table that keeps its orphan files is run
            // whether or not one is due.
            let maintain = || match maintain_table && caretaker {
                true => crate::io::table::maintain_due(&crate::memory_bank::ample()),
                false => crate::io::table::maintain_now(Maintenance::Daily, "", &crate::memory_bank::ample()),
            };
            put("tbl/first.parquet");
            committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            maintain();
            put("tbl/second.parquet");
            maintain();
            (left("tbl/first.parquet"), left("tbl/second.parquet"))
        };

        // The caretaker's table goes last: its sweep marks the location swept for the day.
        assert_eq!(orphans(false, true), (true, true));
        assert_eq!(orphans(true, false), (true, true));
        assert_eq!(
            orphans(true, true),
            (false, true),
            "the second sweep comes within the day"
        );
    }

    #[test]
    fn a_checkpoint_deletes_unused_sidecars_unless_the_destination_does_not_maintain_the_table() {
        let table = table_with(&st(&[("a", DataType::Str)]), &[], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                            "readerFeatures": ["v2Checkpoint"], "writerFeatures": ["v2Checkpoint"]});
            }
            if let Some(metadata) = a.get_mut("metaData") {
                metadata["configuration"]["delta.checkpointInterval"] = json!("1");
            }
        });
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let sidecar = Path::from("tbl/_delta_log/_sidecars/unused.parquet");
        table
            .runtime
            .block_on(table.store.inner.put(&sidecar, vec![0].into()))
            .unwrap();
        table.store.aged.lock().insert(sidecar.to_string(), 3);
        let mut maintainer = maintainer(&committer);
        let mut left_by = |maintain_table: bool| {
            maintainer.config.changes.maintain_table = maintain_table;
            committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            maintainer.maintain(Maintenance::EveryMinute, &crate::memory_bank::ample());
            table.runtime.block_on(table.store.inner.head(&sidecar)).is_ok()
        };
        assert!(left_by(false));
        assert!(!left_by(true));
    }

    /// The table's small files rewritten as a run of `committer`'s maintenance rewrites them, on the table as it is
    /// now.
    fn compact(committer: &DeltaCommitter, maintenance: Maintenance) -> Result<usize, String> {
        let mut maintainer = maintainer(committer);
        maintainer.compact(&mut maintainer.read()?, maintenance)
    }

    #[test]
    fn a_file_has_its_writers_id_only_when_the_destination_maintains_the_table() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let file = file(&committer, &[], &[], None);
        let id = crate::io::writers::file_id();
        assert!(named_by(&committer.writer, &committer.file_path(&file.partition, &id)));
        committer.config.changes.maintain_table = false;
        assert_eq!(committer.file_path(&file.partition, &id), format!("tbl/{id}.parquet"));
    }

    #[test]
    fn each_worker_merges_its_own_files_and_names_the_merged_file_for_itself() {
        let table = Table::new();
        let open = || table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        let (mut one, mut other) = (open(), open());
        other.writer = lowest_writer();
        for value in ["w", "x"] {
            for committer in [&mut one, &mut other] {
                let file = written(&table, committer, &[value]);
                committer.commit(&[file]).unwrap();
            }
        }
        checkpoint::write(&other.log, &other.snapshot, Compression::Snappy).unwrap();
        for (committer, version) in [(&one, 5), (&other, 6)] {
            assert_eq!(compact(committer, Maintenance::Daily), Ok(1));
            let actions = table.commit(version).unwrap();
            let paths = |action: &str| -> Vec<&str> {
                let files = actions.iter().filter_map(|a| a.get(action));
                files.map(|file| file["path"].as_str().unwrap()).collect()
            };
            assert_eq!((paths("remove").len(), paths("add").len()), (2, 1));
            let paths = [paths("remove"), paths("add")].concat();
            assert!(paths.iter().all(|path| named_by(&committer.writer, path)));
        }
    }

    #[test]
    fn a_compaction_another_writer_beats_until_the_stall_timeout_logs_it() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        for value in ["x", "y"] {
            let file = written(&table, &committer, &[value]);
            committer.commit(&[file]).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let mut maintainer = maintainer(&committer);
        let objects = objects::Objects {
            stall_after: Duration::from_secs(1),
            ..table.log().objects().clone()
        };
        maintainer.log = Log::new(objects, "tbl");
        let memory = crate::memory_bank::ample();
        // The checksum files are written now, so the next create is the compaction's commit.
        maintainer.maintain(Maintenance::EveryMinute, &memory);
        table.take_next(&[json!({"commitInfo": {}})]);
        *table.store.faults.lock() = vec![Fault::Taken; 10_000].into();

        let said = crate::logs::said(|| maintainer.maintain(Maintenance::Daily, &memory));

        let taken = 10_000 - table.store.faults.lock().len();
        assert!(taken > 1, "{taken}");
        let error = format!("commit did not land within 1s: other writer commits interrupted the write {taken} times");
        let told = |fields: &[(String, String)]| fields.contains(&("error".to_string(), error.clone()));
        assert!(
            (said.iter()).any(|(_, _, name, fields)| name == "files_not_compacted" && told(fields)),
            "{said:?}"
        );
    }

    /// Maintenance has memory of its own, so a destination whose own is all taken still has its table compacted.
    #[test]
    fn maintenance_compacts_while_the_destination_has_no_memory_free() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        for value in ["x", "y"] {
            let file = written(&table, &committer, &[value]);
            committer.commit(&[file]).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;
        let mut full = maintainer(&committer);
        full.log.charge_to(&crate::memory_bank::MemoryBank::new(0).open(0));
        assert!(full.read().is_err(), "the destination has no memory for a read");

        let memory = crate::memory_bank::ample();
        full.maintain(Maintenance::Daily, &memory);

        assert!(
            table.commit(version + 1).is_some(),
            "the two files were rewritten as one"
        );
        assert_eq!(memory.held(), 0, "a run gives back all it held");
    }

    #[test]
    fn a_file_that_the_caretaker_merges_while_its_writer_drops_its_deleted_rows_is_replaced_once() {
        for caretaker_first in [true, false] {
            let table = Table::new();
            let open = || table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
            let (writer, mut caretaker) = (open(), open());
            caretaker.writer = lowest_writer();
            // Its name says that it is years old.
            let mut old = written(&table, &writer, &["w", "x", "y"]);
            let path = format!("tbl/{}", path(&writer.writer, std::time::UNIX_EPOCH));
            let (from, to) = (Path::from(old.path.as_str()), Path::from(path.as_str()));
            table.runtime.block_on(table.store.inner.copy(&from, &to)).unwrap();
            old.path = path;
            let mut old = add(&writer, &old, 0).unwrap();
            old["deletionVector"] = deletion_vector(&table, &[0]);
            let new = add(&caretaker, &written(&table, &caretaker, &["z"]), now_millis()).unwrap();
            table.put(1, &[json!({"add": old}), json!({"add": new})]);
            caretaker.advance().unwrap();
            checkpoint::write(&caretaker.log, &caretaker.snapshot, Compression::Snappy).unwrap();

            // Both read the table before either commits.
            let mut runs = [&caretaker, &writer].map(|committer| {
                let maintainer = maintainer(committer);
                let fit = maintainer.read().unwrap();
                (maintainer, fit)
            });
            if !caretaker_first {
                runs.reverse();
            }
            let rewritten = runs.map(|(mut maintainer, mut fit)| maintainer.compact(&mut fit, Maintenance::Daily));

            assert_eq!(rewritten, [Ok(1), Ok(0)], "caretaker first: {caretaker_first}");
            let actions = table.commit(2).unwrap();
            let (expected, removed): (&[&str], _) = match caretaker_first {
                true => (&["x", "y", "z"], 2),
                false => (&["x", "y"], 1),
            };
            assert_eq!(texts_of(&table, adds(&actions)[0], "a"), expected);
            assert_eq!(actions.iter().filter(|a| a.get("remove").is_some()).count(), removed);
            assert_eq!(table.commit(3), None);
        }
    }

    /// The deletion vector that deletes the rows at `deleted`, in a file of its own: a version, then the vector's size, its
    /// magic number and bitmap, and a checksum.
    fn deletion_vector(table: &Table, deleted: &[u64]) -> Value {
        let mut vector = 1681511377u32.to_le_bytes().to_vec();
        (deleted.iter().copied().collect::<roaring::RoaringTreemap>())
            .serialize_into(&mut vector)
            .unwrap();
        let mut file = vec![1];
        file.extend((vector.len() as u32).to_be_bytes());
        file.extend(&vector);
        file.extend([0; 4]);
        let path = Path::from("tbl/dv.bin");
        (table.runtime)
            .block_on(table.store.inner.put(&path, file.into()))
            .unwrap();
        json!({"storageType": "p", "pathOrInlineDv": "s3://b/tbl/dv.bin", "offset": 1,
               "sizeInBytes": vector.len(), "cardinality": deleted.len()})
    }

    /// The maintainer `committer` lists.
    fn maintainer(committer: &DeltaCommitter) -> DeltaMaintainer {
        DeltaMaintainer {
            log: committer.log.clone(),
            root: committer.root.clone(),
            writers: Writers::seen_by(committer.writer.clone()),
            config: committer.config.clone(),
            day: Day::default(),
        }
    }

    /// `file`'s add action, as `committer` commits it.
    fn add(committer: &DeltaCommitter, file: &DataFile, now: i64) -> Result<Value, String> {
        add_action(&committer.root, &committer.snapshot, &committer.schema, file, now, true).map(|added| added.action)
    }

    /// A data file of `values` in column `a` under the table's root, as `committer` commits it.
    fn written(table: &Table, committer: &DeltaCommitter, values: &[&str]) -> DataFile {
        written_in(table, committer, None, values)
    }

    /// A data file of `values` in column `a`, in partition `p` when it is given, as `committer` commits it.
    fn written_in(table: &Table, committer: &DeltaCommitter, p: Option<&str>, values: &[&str]) -> DataFile {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("a", Arrow::Utf8, true)])),
            vec![Arc::new(StringArray::from(values.to_vec()))],
        )
        .unwrap();
        written_batch(table, committer, p, &batch)
    }

    /// A data file of `batch`, in partition `p` when it is given, as `committer` commits it.
    fn written_batch(table: &Table, committer: &DeltaCommitter, p: Option<&str>, batch: &RecordBatch) -> DataFile {
        let values = batch.num_rows();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        let metadata = writer.close().unwrap();
        let file = DataFile {
            size_bytes: bytes.len() as u64,
            record_count: values as u64,
            metadata: Some(Arc::new(metadata)),
            ..match p {
                Some(p) => file(committer, &[&format!("p={p}")], &[("p", p)], None),
                None => file(committer, &[], &[], None),
            }
        };
        let path = Path::from(file.path.as_str());
        table
            .runtime
            .block_on(table.store.inner.put(&path, bytes.into()))
            .unwrap();
        file
    }

    #[test]
    fn compaction_rewrites_small_files_without_their_deleted_rows_in_one_commit_of_no_data_change() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let first = written(&table, &committer, &["x", "y"]);
        let rows: Vec<String> = (0..30).map(|i| format!("r{i}")).collect();
        let second = written(&table, &committer, &rows.iter().map(String::as_str).collect::<Vec<_>>());
        let third = written(&table, &committer, &["z"]);
        for file in [&first, &second, &third] {
            committer.commit(std::slice::from_ref(file)).unwrap();
        }
        // Another writer deletes rows 3, 4, 7, 11, 18 and 29 of the second file.
        let deleted = [3, 4, 7, 11, 18, 29];
        let version = committer.snapshot.version;
        let mut add = add(&committer, &second, 0).unwrap();
        let mut remove = json!({"path": add["path"], "dataChange": true, "deletionTimestamp": 1});
        remove["size"] = add["size"].clone();
        add["deletionVector"] = deletion_vector(&table, &deleted);
        table.put(version + 1, &[json!({"remove": remove}), json!({"add": add})]);
        committer.advance().unwrap();
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        assert_eq!(
            compact(&committer, Maintenance::Hourly),
            Ok(0),
            "three small files short of the target"
        );
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 2).unwrap();
        let removed: Vec<&Value> = actions.iter().filter_map(|a| a.get("remove")).collect();
        assert_eq!(removed.len(), 3);
        assert!(removed.iter().all(|r| r["dataChange"] == json!(false)));
        assert!(removed.iter().any(|r| r.get("deletionVector").is_some()));
        let added = adds(&actions);
        assert_eq!(added.len(), 1);
        assert_eq!(added[0]["dataChange"], json!(false));
        let path = Path::from(format!("tbl/{}", added[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let read: Vec<String> = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|b| {
                let b = b.unwrap();
                (arrow_array::cast::AsArray::as_string::<i32>(b.column(0)).iter())
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut expected: Vec<String> = ["x", "y", "z"].map(String::from).to_vec();
        expected.extend((0..30).filter(|i| !deleted.contains(i)).map(|i| format!("r{i}")));
        let mut read = read;
        read.sort();
        expected.sort();
        assert_eq!(read, expected);
    }

    /// `delta.appendOnly` lets a commit rearrange a table's rows, but not change or remove them, and
    /// `delta.enableChangeDataFeed` asks for `cdc` actions only from a commit that changes or removes rows.
    #[test]
    fn a_table_that_is_append_only_and_feeds_changes_has_its_rows_only_added_and_rearranged() {
        let table = table_with(&st(&[("a", DataType::Str)]), &[], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                            "writerFeatures": ["appendOnly", "changeDataFeed"]});
            }
            if let Some(m) = a.get_mut("metaData") {
                m["configuration"] = json!({"delta.appendOnly": "true", "delta.enableChangeDataFeed": "true"});
            }
        });
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        for value in ["x", "y"] {
            let file = written(&table, &committer, &[value]);
            committer.commit(&[file]).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));

        for (version, data_change) in [(1, true), (2, true), (3, false)] {
            let actions = table.commit(version).unwrap();
            assert!(actions.iter().all(|a| a.get("cdc").is_none()), "{actions:?}");
            let removes: Vec<&Value> = actions.iter().filter_map(|a| a.get("remove")).collect();
            assert_eq!(removes.len(), if data_change { 0 } else { 2 }, "{actions:?}");
            let files = adds(&actions).into_iter().chain(removes);
            assert!(files.into_iter().all(|f| f["dataChange"] == data_change), "{actions:?}");
        }
    }

    /// A table for `record`, whose second column is a variant, that asks for its variants shredded when `asks`.
    fn variant_table(record: &DataType, asks: bool) -> Table {
        let features = json!(["variantType", "variantShredding"]);
        table_with(record, &[], |action| {
            if let Some(protocol) = action.get_mut("protocol") {
                *protocol = json!({"minReaderVersion": 3, "minWriterVersion": 7,
                                   "readerFeatures": features, "writerFeatures": features});
            }
            if let Some(metadata) = action.get_mut("metaData") {
                let mut schema = StructType::parse(metadata["schemaString"].as_str().unwrap()).unwrap();
                schema.fields[1].data_type = Type::Primitive(schema::VARIANT.to_string());
                metadata["schemaString"] = json!(schema.to_json());
                metadata["configuration"] = json!({"delta.enableVariantShredding": asks.to_string()});
            }
        })
    }

    /// The table `record` makes, partitioned by `partition_by`, with the properties `configuration`.
    fn configured(record: &DataType, partition_by: &[&str], configuration: Value) -> Table {
        table_with(record, partition_by, move |a| {
            if let Some(m) = a.get_mut("metaData") {
                m["configuration"] = configuration.clone();
            }
        })
    }

    /// The object `path` of `table`.
    fn object(table: &Table, path: &str) -> Bytes {
        let read = async { table.store.inner.get(&Path::from(path)).await.unwrap().bytes().await };
        table.runtime.block_on(read).unwrap()
    }

    /// The codec and the page version of each kind of file this writer makes: a data file, a checkpoint and a compacted
    /// file.
    #[test]
    fn new_files_have_the_codec_and_the_page_version_the_table_asks_for() {
        use ::parquet::column::page::Page;
        use ::parquet::file::reader::{FileReader, SerializedFileReader};
        let record = st(&[("a", DataType::Str)]);
        let cases = [
            (json!({}), Codec::SNAPPY, false),
            (json!({CODEC: "GZIP"}), Codec::GZIP(Default::default()), false),
            (json!({CODEC: "none"}), Codec::UNCOMPRESSED, false),
            (json!({CODEC: "uncompressed"}), Codec::UNCOMPRESSED, false),
            (
                json!({CODEC: "zstd", PAGE_VERSION: "2.12.0"}),
                Codec::ZSTD(Default::default()),
                true,
            ),
            (json!({CODEC: "lz4_raw", PAGE_VERSION: "1.0.0"}), Codec::LZ4_RAW, false),
            (json!({CODEC: "lz4"}), Codec::LZ4, false),
            (json!({CODEC: "brotli", PAGE_VERSION: "2.0.0"}), Codec::SNAPPY, true),
        ];
        for (properties, codec, second) in cases {
            let table = configured(&record, &[], properties.clone());
            let mut committer = table.open(&record, &[]).unwrap();
            let mut writer = parquet::FileWriter::open(&committer.file_schema().unwrap(), &committer.options());
            let values: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
            let batch = RecordBatch::try_new(committer.arrow.clone(), vec![values]).unwrap();
            writer.write(&[Columns {
                chunk: Arc::new(Chunk::new(batch, None, Vec::new())),
                row: 0,
            }]);
            let (data, _) = writer.finish();
            for value in ["x", "y"] {
                let file = written(&table, &committer, &[value]);
                committer.commit(&[file]).unwrap();
            }
            let compression = committer.config.compression;
            let checkpoint = checkpoint::write(&committer.log, &committer.snapshot, compression).unwrap();
            let checkpointed = object(&table, &format!("tbl/_delta_log/{}", checkpoint.files[0].name));
            assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
            let actions = table.commit(3).unwrap();
            let compacted = object(&table, &format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
            for bytes in [data.into(), checkpointed, compacted] {
                let file = SerializedFileReader::new(bytes).unwrap();
                let group = file.get_row_group(0).unwrap();
                let named = |codec: Codec| format!("{codec:?}").split('(').next().map(str::to_string);
                assert_eq!(
                    named(group.metadata().column(0).compression()),
                    named(codec),
                    "{properties}"
                );
                let mut pages = group.get_column_page_reader(0).unwrap();
                let page = pages.find(|page| !matches!(page, Ok(Page::DictionaryPage { .. })));
                assert_eq!(
                    matches!(page, Some(Ok(Page::DataPageV2 { .. }))),
                    second,
                    "{properties}"
                );
            }
        }
    }

    #[test]
    fn a_table_with_a_page_version_the_protocol_does_not_have_is_refused() {
        let record = st(&[("a", DataType::Str)]);
        for version in ["", "1", "1.1.0", "2", "2.12", "2.x.x", "2.1.0.0", "3.0.0", "v2"] {
            let table = configured(&record, &[], json!({PAGE_VERSION: version}));
            let why = table.refused(&record, &[]);
            assert!(why.contains("is neither 1.0.0 nor a version 2"), "{version:?}: {why}");
        }
    }

    #[test]
    fn files_leave_out_the_partition_columns_when_the_table_says_so() {
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let left_out = json!({"delta.writePartitionColumnsToParquet": "false"});
        for (configuration, columns) in [
            (json!({}), &["a", "p"][..]),
            (json!({"delta.writePartitionColumnsToParquet": "true"}), &["a", "p"]),
            (left_out.clone(), &["a"]),
        ] {
            let table = configured(&record, &["p"], configuration);
            let mut committer = table.open(&record, &["p"]).unwrap();
            let names =
                |schema: &ArrowSchema| -> Vec<String> { schema.fields().iter().map(|f| f.name().clone()).collect() };
            for value in ["x", "y"] {
                let batch = RecordBatch::try_new(
                    committer.arrow.clone(),
                    vec![
                        Arc::new(StringArray::from(vec![value])),
                        Arc::new(StringArray::from(vec!["north"])),
                    ],
                );
                let row = Columns {
                    chunk: Arc::new(Chunk::new(batch.unwrap(), None, Vec::new())),
                    row: 0,
                };
                let partition = [("p".to_string(), "north".to_string())];
                let schema = committer.file_schema().unwrap();
                let mut writer = parquet::FileWriter::of_partition(&schema, &committer.options(), &partition);
                writer.write(&[row]);
                let (bytes, metadata) = writer.finish();
                let read = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone()));
                assert_eq!(names(read.unwrap().schema()), columns);
                let file = DataFile {
                    size_bytes: bytes.len() as u64,
                    record_count: 1,
                    metadata: Some(Arc::new(metadata.metadata)),
                    ..file(&committer, &["p=north"], &[("p", "north")], None)
                };
                let path = Path::from(file.path.as_str());
                (table.runtime.block_on(table.store.inner.put(&path, bytes.into()))).unwrap();
                committer.commit(&[file]).unwrap();
            }
            checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
            assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
            let actions = table.commit(3).unwrap();
            let add = adds(&actions)[0];
            assert_eq!(add["partitionValues"], json!({"p": "north"}));
            let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
            assert_eq!(stats["maxValues"], json!({"a": "y"}));
            let compacted = object(&table, &format!("tbl/{}", add["path"].as_str().unwrap()));
            let read = ParquetRecordBatchReaderBuilder::try_new(compacted).unwrap();
            assert_eq!(names(read.schema()), columns);
        }

        // A file of the partition columns alone keeps them, as it has no rows without a column.
        let only = st(&[("p", DataType::Str)]);
        let committer = configured(&only, &["p"], left_out).open(&only, &["p"]).unwrap();
        let writer = parquet::FileWriter::open(&committer.file_schema().unwrap(), &committer.options());
        assert_eq!(
            writer.finish().1.metadata.file_metadata().schema_descr().num_columns(),
            1
        );
    }

    #[test]
    fn a_table_that_starts_to_need_its_partition_columns_in_its_files_takes_no_file_without_them() {
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let left_out = json!({"delta.writePartitionColumnsToParquet": "false"});
        let table = configured(&record, &["p"], left_out);
        let mut committer = table.open(&record, &["p"]).unwrap();
        assert!(committer.leaves_out_partitions);
        let protocol = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                              "writerFeatures": ["materializePartitionColumns"]});
        table.put(1, &[json!({"protocol": protocol})]);
        let refused = committer.commit(&[file(&committer, &["p=x"], &[("p", "x")], None)]);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("have its partition columns")),
            "{refused:?}"
        );
        committer.reopen().unwrap();
        assert!(!committer.leaves_out_partitions);
    }

    /// As `a_change_read_before_a_read_that_failed_refuses_files_that_do_not_fit`, for maintenance.
    #[test]
    fn a_run_stops_at_a_change_read_before_a_read_that_failed() {
        let table = Table::new();
        let maintainer = maintainer(&table.open(&st(&[("a", DataType::Str)]), &[]).unwrap());
        let mut fit = maintainer.read().unwrap();
        let protocol = json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["notYetMade"]});
        table.put(1, &[json!({"protocol": protocol})]);
        table.put(2, &[json!("unreadable")]);
        fit.advance(&maintainer.log).unwrap_err();
        table.log().delete(&commit_name(2)).unwrap();

        let refused = fit.advance(&maintainer.log).unwrap_err();

        assert!(refused.contains("notYetMade"), "{refused}");
    }

    /// The new table has fewer versions than the old one. It has a checkpoint at the version that the run read its files
    /// from in the old table.
    #[test]
    fn a_run_stops_when_another_table_replaces_the_one_it_read() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let checkpointed_at_1 = || {
            let mut committer = table.open(&record, &[]).unwrap();
            committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
            checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
            committer
        };
        let mut committer = checkpointed_at_1();
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        let maintainer = maintainer(&committer);
        let mut fit = maintainer.read().unwrap();
        for name in table.names() {
            table.log().delete(&name).unwrap();
        }
        checkpointed_at_1();

        let refused = fit.advance(&maintainer.log).unwrap_err();

        assert!(refused.contains("the table is gone"), "{refused}");
    }

    #[test]
    fn a_run_stops_only_when_another_writer_turns_off_the_tables_shredding() {
        let record = st(&[("id", DataType::I64), ("doc", DataType::Variant)]);
        for asked in [true, false] {
            let table = variant_table(&record, asked);
            let maintainer = maintainer(&table.open(&record, &[]).unwrap());
            let mut fit = maintainer.read().unwrap();
            let mut metadata = serde_json::to_value(&fit.snapshot.metadata).unwrap();
            metadata["configuration"]["delta.enableVariantShredding"] = json!((!asked).to_string());
            table.put(fit.snapshot.version + 1, &[json!({"metaData": metadata})]);

            let advanced = fit.advance(&maintainer.log);

            assert_eq!(advanced.is_err(), asked, "{advanced:?}");
        }
    }

    /// Another writer turns the table's shredding on and off between this writer's files. A file is shredded only while
    /// the table asks for it, and one written before a change is refused until the table is opened again. Compaction
    /// shreds as the table then asks, and every row holds the variant it was given.
    #[test]
    fn variant_shredding_fuzz_files_are_shredded_only_while_the_table_asks() {
        use std::collections::BTreeMap;

        use crate::io::parquet_variant::{tests::docs, whole};

        let mut coverage = crate::fuzz::Coverage::new([
            "file shredded",
            "file whole",
            "file refused after shredding was turned on",
            "file refused after shredding was turned off",
            "compacted shredded",
            "compacted whole",
        ]);
        let record = st(&[("id", DataType::I64), ("doc", DataType::Variant)]);
        let values = |ids: &ArrayRef, docs: &ArrayRef| -> Vec<(i64, crate::io::values::Value)> {
            let doc = Field::new("doc", docs.data_type().clone(), true);
            let docs = crate::io::arrow_values::values(&doc, docs).unwrap();
            let ids = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(ids);
            ids.values().iter().copied().zip(docs).collect()
        };
        crate::fuzz::run(1..101, |seed| {
            let mut rng = crate::fuzz::Rng::seeded(seed);
            let mut asks = rng.chance(2);
            let table = variant_table(&record, asks);
            let mut committer = table.open(&record, &[]).unwrap();
            let mut given = BTreeMap::new();
            let mut write = |committer: &DeltaCommitter, rng: &mut crate::fuzz::Rng| {
                let texts: Vec<String> = (0..1 + rng.below(5))
                    .map(|n| match rng.below(4) {
                        // Another type than the other rows', or a key they lack.
                        0 => json!({"every": "text", "some": [n, null]}),
                        _ => json!({"every": n, "in": {"a": "x"}}),
                    })
                    .map(|doc| doc.to_string())
                    .collect();
                let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
                let first = 100 * given.len() as i64;
                let ids: ArrayRef = Arc::new(Int64Array::from_iter_values((0..texts.len() as i64).map(|n| first + n)));
                let docs = whole(&docs(&texts)).unwrap();
                given.extend(values(&ids, &docs));
                let schema = committer.file_schema().unwrap();
                let mut writer = parquet::FileWriter::open(&schema, &committer.config.compression.into());
                writer.write_batch(RecordBatch::try_new(committer.written.clone(), vec![ids, docs]).unwrap());
                let (bytes, footer) = writer.finish();
                let written = DataFile {
                    size_bytes: bytes.len() as u64,
                    record_count: texts.len() as u64,
                    ..file(committer, &[], &[], Some(Arc::new(footer.metadata)))
                };
                let path = Path::from(written.path.as_str());
                (table.runtime)
                    .block_on(table.store.inner.put(&path, bytes.into()))
                    .unwrap();
                written
            };
            let shredded = |add: &Value| {
                let rows = rows_of(&table, add);
                let docs = rows.column_by_name("doc").unwrap();
                arrow_array::cast::AsArray::as_struct(docs)
                    .column_by_name("typed_value")
                    .is_some()
            };
            for _ in 0..2 + rng.below(3) {
                let file = write(&committer, &mut rng);
                if rng.chance(3) {
                    asks = !asks;
                    let mut metadata = serde_json::to_value(&committer.snapshot.metadata).unwrap();
                    metadata["configuration"]["delta.enableVariantShredding"] = json!(asks.to_string());
                    table.put(committer.snapshot.version + 1, &[json!({"metaData": metadata})]);
                    match committer.commit(std::slice::from_ref(&file)) {
                        Err(CommitError::Unfit(why)) if why.contains("shredded") => {}
                        other => return Err(format!("a file from before the change was answered {other:?}")),
                    }
                    let turned = if asks { "on" } else { "off" };
                    coverage.reach(format!("file refused after shredding was turned {turned}"));
                    committer.reopen()?;
                    continue;
                }
                committer.commit(&[file]).map_err(|e| format!("{e:?}"))?;
                let actions = table.commit(committer.snapshot.version).unwrap();
                if shredded(adds(&actions)[0]) != asks {
                    return Err(format!("the table asks {asks}, and its file is shredded {}", !asks));
                }
                coverage.reach(if asks { "file shredded" } else { "file whole" });
            }
            let (replaced, added) = compacted(&table, &mut committer);
            for add in &added {
                if shredded(add) != asks {
                    return Err(format!(
                        "the table asks {asks}, and its compacted file is shredded {}",
                        !asks
                    ));
                }
                coverage.reach(if asks { "compacted shredded" } else { "compacted whole" });
            }
            assert_eq!(replaced, added.len());

            let mut live: BTreeMap<String, Value> = BTreeMap::new();
            for action in (0..).map_while(|version| table.commit(version)).flatten() {
                if let Some(add) = action.get("add") {
                    live.insert(add["path"].to_string(), add.clone());
                }
                if let Some(remove) = action.get("remove") {
                    live.remove(&remove["path"].to_string());
                }
            }
            for add in live.values() {
                let rows = rows_of(&table, add);
                let docs = whole(rows.column_by_name("doc").unwrap()).unwrap();
                for (id, doc) in values(rows.column_by_name("id").unwrap(), &docs) {
                    if given.get(&id) != Some(&doc) {
                        return Err(format!("row {id} holds {doc:?}, not {:?}", given.get(&id)));
                    }
                }
            }
            Ok(())
        });
        coverage.assert_complete();
    }

    #[test]
    fn compaction_removes_a_group_whose_rows_are_all_deleted_and_adds_no_file() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let files = [written(&table, &committer, &["x"]), written(&table, &committer, &["y"])];
        committer.commit(&files).unwrap();
        // Another writer deletes the one row of each file, in a deletion vector file of its own: a version, then the
        // vector's size, its magic number and bitmap, and a checksum.
        for (at, file) in files.iter().enumerate() {
            let mut vector = 1681511377u32.to_le_bytes().to_vec();
            roaring::RoaringTreemap::from_iter([0u64])
                .serialize_into(&mut vector)
                .unwrap();
            let mut dv_file = vec![1];
            dv_file.extend((vector.len() as u32).to_be_bytes());
            dv_file.extend(&vector);
            dv_file.extend([0; 4]);
            let dv_path = Path::from(format!("tbl/dv{at}.bin"));
            table
                .runtime
                .block_on(table.store.inner.put(&dv_path, dv_file.into()))
                .unwrap();
            let mut add = add(&committer, file, 0).unwrap();
            let remove = json!({"path": add["path"], "dataChange": true, "deletionTimestamp": 1, "size": add["size"]});
            add["deletionVector"] = json!({"storageType": "p", "pathOrInlineDv": format!("s3://b/tbl/dv{at}.bin"),
                "offset": 1, "sizeInBytes": vector.len(), "cardinality": 1});
            table.put(
                committer.snapshot.version + 1,
                &[json!({"remove": remove}), json!({"add": add})],
            );
            committer.advance().unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let version = committer.snapshot.version;
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 1).unwrap();
        assert_eq!(actions.iter().filter(|a| a.get("remove").is_some()).count(), 2);
        assert!(adds(&actions).is_empty(), "{actions:?}");
    }

    #[test]
    fn the_live_files_compaction_reads_stay_charged_while_they_are_held() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        for values in [&["x"][..], &["y", "z"]] {
            let file = written(&table, &committer, values);
            committer.commit(std::slice::from_ref(&file)).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let maintainer = maintainer(&committer);
        let fit = maintainer.read().unwrap();
        let live = maintainer.live_files(&fit, 2).unwrap();
        assert_eq!(live.files.len(), 2);
        assert!(live.held.bytes() > 2 * size_of::<Value>(), "{}", live.held.bytes());
    }

    #[test]
    fn compaction_keeps_a_widened_columns_type_when_a_newer_file_holds_the_narrower_one() {
        let table = Table::new();
        let record = st(&[("n", DataType::I64)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let batch = |column: ArrayRef| {
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![Field::new(
                    "n",
                    column.data_type().clone(),
                    true,
                )])),
                vec![column],
            )
            .unwrap()
        };
        // A writer that opened the table before the column was widened still adds files of 32-bit integers. The newer
        // file holds the narrower type. It has more rows, so it is larger and comes first in its group.
        let wider = written_batch(
            &table,
            &committer,
            None,
            &batch(Arc::new(arrow_array::Int64Array::from(vec![1 << 40]))),
        );
        let narrower = written_batch(
            &table,
            &committer,
            None,
            &batch(Arc::new(arrow_array::Int32Array::from_iter_values(0..30))),
        );
        for file in [&wider, &narrower] {
            let add = add(&committer, file, 0).unwrap();
            table.put(committer.snapshot.version + 1, &[json!({ "add": add })]);
            committer.advance().unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let version = committer.snapshot.version;
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 1).unwrap();
        let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let mut read: Vec<i64> = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|b| {
                let b = b.unwrap();
                assert_eq!(b.column(0).data_type(), &Arrow::Int64);
                arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(b.column(0))
                    .values()
                    .to_vec()
            })
            .collect();
        read.sort();
        let mut expected: Vec<i64> = (0..30).collect();
        expected.push(1 << 40);
        assert_eq!(read, expected);
    }

    #[test]
    fn compaction_keeps_the_rows_of_a_table_whose_every_column_is_a_partition_column() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("p", DataType::Str)]), &["p"]).unwrap();
        let p: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let row = RecordBatch::try_from_iter([("p", p)]).unwrap();
        for _ in 0..2 {
            let files = [written_batch(&table, &committer, Some("a"), &row)];
            committer.commit(&files).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(3).unwrap();
        let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let file = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert_eq!(file.metadata().file_metadata().num_rows(), 2);
    }

    #[test]
    fn compaction_keeps_a_column_another_writer_added_while_widening_one_the_record_writes() {
        let record = st(&[("n", DataType::I64)]);
        let narrow = |a: &mut Value| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["typeWidening"],
                            "writerFeatures": ["typeWidening"]});
            }
            if let Some(m) = a.get_mut("metaData") {
                let schema = json!({"type": "struct", "fields": [
                    {"name": "n", "type": "integer", "nullable": true, "metadata": {}}]});
                m["schemaString"] = json!(schema.to_string());
                m["configuration"] = json!({"delta.enableTypeWidening": "false"});
            }
        };
        let table = table_with(&record, &[], narrow);
        let mut committer = table.open(&record, &[]).unwrap();
        let batch = |columns: Vec<(&str, ArrayRef)>| {
            let fields: Vec<Field> = (columns.iter())
                .map(|(name, c)| Field::new(*name, c.data_type().clone(), true))
                .collect();
            RecordBatch::try_new(
                Arc::new(ArrowSchema::new(fields)),
                columns.into_iter().map(|(_, c)| c).collect(),
            )
            .unwrap()
        };
        let narrower = batch(vec![("n", Arc::new(arrow_array::Int32Array::from(vec![1])))]);
        committer
            .commit(&[written_batch(&table, &committer, None, &narrower)])
            .unwrap();
        // Another writer widens `n` and adds column `b` in one commit, then adds a file that holds `b`.
        let mut meta = action(&table.commit(0).unwrap(), "metaData").clone();
        let changed = json!({"type": "struct", "fields": [
            {"name": "n", "type": "long", "nullable": true,
             "metadata": {"delta.typeChanges": [{"fromType": "integer", "toType": "long"}]}},
            {"name": "b", "type": "string", "nullable": true, "metadata": {}}]});
        meta["schemaString"] = json!(changed.to_string());
        table.put(committer.snapshot.version + 1, &[json!({"metaData": meta})]);
        let both = batch(vec![
            ("n", Arc::new(arrow_array::Int64Array::from(vec![2]))),
            ("b", Arc::new(StringArray::from(vec!["kept"]))),
        ]);
        let add = add(&committer, &written_batch(&table, &committer, None, &both), 0).unwrap();
        table.put(committer.snapshot.version + 2, &[json!({ "add": add })]);
        committer.advance().unwrap();
        assert_eq!(committer.fit(), Ok(()));
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let version = committer.snapshot.version;
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 1).unwrap();
        let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let b: Vec<Option<String>> = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let column = batch
                    .column_by_name("b")
                    .expect("the rewritten file has column b")
                    .clone();
                (arrow_array::cast::AsArray::as_string::<i32>(&column).iter())
                    .map(|v| v.map(String::from))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(b.contains(&Some("kept".to_string())), "{b:?}");
    }

    #[test]
    fn compaction_leaves_a_group_with_an_int96_timestamp_as_it_is() {
        use ::parquet::data_type::{Int96, Int96Type};
        let table = Table::new();
        let record = st(&[("ts", DataType::DateTime)]);
        let mut committer = table.open(&record, &[]).unwrap();
        // Another writer adds files that store the timestamp as INT96, as the protocol allows.
        for at in 0..2 {
            let schema = ::parquet::schema::parser::parse_message_type("message m { optional int96 ts; }").unwrap();
            let mut bytes = Vec::new();
            let mut writer =
                ::parquet::file::writer::SerializedFileWriter::new(&mut bytes, Arc::new(schema), Default::default())
                    .unwrap();
            let mut group = writer.next_row_group().unwrap();
            let mut column = group.next_column().unwrap().unwrap();
            let mut value = Int96::new();
            value.set_data(0, 0, 2_440_588);
            (column.typed::<Int96Type>())
                .write_batch(&[value], Some(&[1]), None)
                .unwrap();
            column.close().unwrap();
            group.close().unwrap();
            writer.close().unwrap();
            let path = format!("tbl/int96-{at}.parquet");
            let size = bytes.len();
            table
                .runtime
                .block_on(table.store.inner.put(&Path::from(path.as_str()), bytes.into()))
                .unwrap();
            let add = json!({"path": format!("int96-{at}.parquet"), "size": size, "partitionValues": {},
                             "modificationTime": 1, "dataChange": true, "stats": "{\"numRecords\":1}"});
            table.put(committer.snapshot.version + 1, &[json!({ "add": add })]);
            committer.advance().unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let version = committer.snapshot.version;
        let failed = compact(&committer, Maintenance::Daily).unwrap_err();
        assert!(failed.contains("Timestamp(µs)"), "{failed}");
        assert!(table.commit(version + 1).is_none());
    }

    #[test]
    fn compaction_writes_a_materialized_partition_column_an_input_file_lacks() {
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let table = table_with(&record, &["p"], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                            "writerFeatures": ["materializePartitionColumns"]});
            }
        });
        let mut committer = table.open(&record, &["p"]).unwrap();
        // Another writer adds files in partition `x` that hold only column `a`.
        for values in [&["y"][..], &["z"]] {
            let add = add(&committer, &written_in(&table, &committer, Some("x"), values), 0).unwrap();
            table.put(committer.snapshot.version + 1, &[json!({ "add": add })]);
            committer.advance().unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        let version = committer.snapshot.version;
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 1).unwrap();
        let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let p: Vec<Option<String>> = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let column = batch
                    .column_by_name("p")
                    .expect("the rewritten file has column p")
                    .clone();
                (arrow_array::cast::AsArray::as_string::<i32>(&column).iter())
                    .map(|v| v.map(String::from))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(p, [Some("x".to_string()), Some("x".to_string())]);
    }

    #[test]
    fn compaction_keeps_each_rows_id_and_commit_version_in_the_materialized_columns() {
        let record = st(&[("a", DataType::Str)]);
        let table = row_tracking_table(
            &record,
            json!({"delta.enableRowTracking": "true",
                   "delta.rowTracking.materializedRowIdColumnName": "_row_id",
                   "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version"}),
        );
        let mut committer = table.open(&record, &[]).unwrap();
        let files = [
            written(&table, &committer, &["x", "y"]),
            written(&table, &committer, &["z"]),
        ];
        for file in &files {
            committer.commit(std::slice::from_ref(file)).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));
        let actions = table.commit(version + 1).unwrap();
        // The first commit took ids 10 and 11 at version 1, the second 12 at version 2; the rewrite takes fresh ones.
        assert_eq!(adds(&actions)[0]["baseRowId"], json!(13));
        let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
        let bytes = table
            .runtime
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let mut rows: Vec<(String, i64, i64)> = Vec::new();
        for batch in ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let column = |name: &str| batch.column(batch.schema().index_of(name).unwrap()).clone();
            let (a, id, version) = (column("a"), column("_row_id"), column("_row_version"));
            for row in 0..batch.num_rows() {
                rows.push((
                    arrow_array::cast::AsArray::as_string::<i32>(&a).value(row).to_string(),
                    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(&id).value(row),
                    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(&version).value(row),
                ));
            }
        }
        rows.sort();
        assert_eq!(rows, [("x".into(), 10, 1), ("y".into(), 11, 1), ("z".into(), 12, 2)]);
    }

    #[test]
    fn compaction_matches_columns_by_field_id_in_a_table_that_maps_them_by_id() {
        use ::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        use arrow_array::Int64Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        for ids in [true, false] {
            let record = st(&[("a", DataType::Str)]);
            let table = row_tracking_table(
                &record,
                json!({"delta.enableRowTracking": "true",
                       "delta.columnMapping.mode": "id", "delta.columnMapping.maxColumnId": "1",
                       "delta.rowTracking.materializedRowIdColumnName": "_row_id",
                       "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version"}),
            );
            let mut actions = table.commit(0).unwrap();
            for action in &mut actions {
                if let Some(p) = action.get_mut("protocol") {
                    *p = json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["columnMapping"],
                                "writerFeatures": ["columnMapping", "domainMetadata", "rowTracking"]});
                }
                if let Some(m) = action.get_mut("metaData") {
                    let a = json!({"name": "a", "type": "string", "nullable": true, "metadata": {
                        "delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "a"}});
                    m["schemaString"] = json!(json!({"type": "struct", "fields": [a]}).to_string());
                }
            }
            // Another writer has the table map its columns by id.
            actions.retain(|a| a.get("protocol").or(a.get("metaData")).is_some());
            table.put(1, &actions);
            let mut committer = table.open(&record, &[]).unwrap();
            // Another writer names column `a` otherwise in its files, and one of its rows keeps an earlier id.
            for (value, row_id) in [("x", Some(3)), ("y", None)] {
                let id: std::collections::HashMap<_, _> = (ids
                    .then(|| (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())))
                .into_iter()
                .collect();
                let batch = RecordBatch::try_new(
                    Arc::new(ArrowSchema::new(vec![
                        Field::new("other", Arrow::Utf8, true).with_metadata(id),
                        Field::new("_row_id", Arrow::Int64, true),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec![value])),
                        Arc::new(Int64Array::from(vec![row_id])),
                    ],
                )
                .unwrap();
                committer
                    .commit(&[written_batch(&table, &committer, None, &batch)])
                    .unwrap();
            }
            checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
            let version = committer.snapshot.version;
            let compacted = compact(&committer, Maintenance::Daily);
            if !ids {
                let why = compacted.unwrap_err();
                assert!(why.contains("a file's field other carries no field id"), "{why}");
                assert!(table.commit(version + 1).is_none());
                continue;
            }
            assert_eq!(compacted, Ok(1));
            let actions = table.commit(version + 1).unwrap();
            let path = Path::from(format!("tbl/{}", adds(&actions)[0]["path"].as_str().unwrap()));
            let bytes = (table.runtime)
                .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
                .unwrap();
            let mut rows = Vec::new();
            for batch in ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
            {
                let batch = batch.unwrap();
                let (a, id) = (
                    batch.column_by_name("a").unwrap(),
                    batch.column_by_name("_row_id").unwrap(),
                );
                for row in 0..batch.num_rows() {
                    rows.push((
                        a.as_string::<i32>().value(row).to_string(),
                        id.as_primitive::<Int64Type>().value(row),
                    ));
                }
            }
            rows.sort();
            // The high-water mark is 9, so the second commit's row has id 11.
            assert_eq!(rows, [("x".to_string(), 3), ("y".to_string(), 11)]);
        }
    }

    #[test]
    fn a_group_that_cannot_be_rewritten_leaves_the_other_partitions_to_be() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let mut committer = table.open(&record, &["p"]).unwrap();
        let files = [("a", "x"), ("a", "y"), ("b", "z"), ("b", "w")]
            .map(|(p, v)| written_in(&table, &committer, Some(p), &[v]));
        for file in &files {
            committer.commit(std::slice::from_ref(file)).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        // Gone from the store, as when another tool deleted it.
        let gone = Path::from(files[0].path.as_str());
        table.runtime.block_on(table.store.inner.delete(&gone)).unwrap();
        let version = committer.snapshot.version;

        let failed = compact(&committer, Maintenance::Daily).unwrap_err();

        assert!(failed.contains(gone.as_ref()), "{failed}");
        let actions = table
            .commit(version + 1)
            .expect("partition b's files are rewritten all the same");
        let mut removed: Vec<&str> = (actions.iter().filter_map(|a| a.get("remove")))
            .map(|r| r["path"].as_str().unwrap())
            .collect();
        removed.sort();
        let mut expected: Vec<&str> = files[2..]
            .iter()
            .map(|f| f.path.strip_prefix("tbl/").unwrap())
            .collect();
        expected.sort();
        assert_eq!(removed, expected);
        assert_eq!(table.commit(version + 2), None, "partition a's files stay");
    }

    /// The number of rows is read from statistics as text or as a checkpoint's struct.
    #[test]
    fn a_full_size_file_is_rewritten_daily_once_over_5_percent_of_its_rows_are_deleted() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        // Every file is full-size.
        committer.config.max_object_bytes = 4;
        let values: Vec<String> = (0..40).map(|i| format!("r{i}")).collect();
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let files = [(); 3].map(|()| written(&table, &committer, &values));
        committer.commit(&files).unwrap();
        let version = committer.snapshot.version;
        // Another writer deletes 3 rows of the first file and 2 of the second, in deletion vector files: a version, then
        // the vector's size, its magic number and bitmap, and a checksum.
        let mut lines = Vec::new();
        for (file, deleted) in files.iter().zip([3u64, 2]) {
            let mut vector = 1681511377u32.to_le_bytes().to_vec();
            let positions: roaring::RoaringTreemap = (0..deleted).collect();
            positions.serialize_into(&mut vector).unwrap();
            let mut dv_file = vec![1];
            dv_file.extend((vector.len() as u32).to_be_bytes());
            dv_file.extend(&vector);
            dv_file.extend([0; 4]);
            let dv_path = Path::from(format!("tbl/dv{deleted}.bin"));
            (table.runtime)
                .block_on(table.store.inner.put(&dv_path, dv_file.into()))
                .unwrap();
            let mut add = add(&committer, file, 0).unwrap();
            lines.push(json!({"remove": {"path": add["path"], "dataChange": true, "deletionTimestamp": 1}}));
            add["deletionVector"] = json!({"storageType": "p", "pathOrInlineDv": format!("s3://b/tbl/dv{deleted}.bin"),
                                           "offset": 1, "sizeInBytes": vector.len(), "cardinality": deleted});
            lines.push(json!({"add": add}));
        }
        table.put(version + 1, &lines);
        committer.advance().unwrap();
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();

        assert_eq!(compact(&committer, Maintenance::Hourly), Ok(0), "not due yet");
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(1));

        let actions = table.commit(version + 2).unwrap();
        let path = &add(&committer, &files[0], 0).unwrap()["path"];
        assert_eq!(action(&actions, "remove")["path"], *path);
        let [added] = adds(&actions)[..] else {
            panic!("one file in place of one")
        };
        let stats: Value = serde_json::from_str(added["stats"].as_str().unwrap()).unwrap();
        assert_eq!(stats["numRecords"], json!(37));
        assert_eq!(table.commit(version + 3), None);

        let deleted = json!({"cardinality": 3});
        let of =
            |stats: &str| super::compact::worn(Maintenance::Daily, &json!({"deletionVector": deleted, "stats": stats}));
        assert!(of("{\"numRecords\":40}") && !of("{\"numRecords\":60}"));
        assert!(!of("{}"), "a file whose rows are not known");
    }

    #[test]
    fn compaction_merges_files_in_the_order_they_were_written() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut file = |rows: usize| {
            let values: Vec<String> = (0..rows).map(|_| rng.next_u64().to_string()).collect();
            let values: Vec<&str> = values.iter().map(String::as_str).collect();
            written(&table, &committer, &values)
        };
        let files = [1000, 1, 1000, 2].map(&mut file);
        // The log lists the last written first.
        let adds: Vec<Value> = (files.iter().enumerate().rev())
            .map(|(at, file)| json!({"add": add(&committer, file, at as i64).unwrap()}))
            .collect();
        table.put(committer.snapshot.version + 1, &adds);
        committer.advance().unwrap();
        // Room for one large file and one small, but not for two large ones.
        committer.config.max_object_bytes = files[0].size_bytes as usize * 8 / 5;
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;

        assert_eq!(compact(&committer, Maintenance::Daily), Ok(2));

        let rows: Vec<i64> = [1, 2]
            .into_iter()
            .filter_map(|n| table.commit(version + n))
            .flat_map(|actions| self::adds(&actions).into_iter().cloned().collect::<Vec<Value>>())
            .map(|add| {
                let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
                stats["numRecords"].as_i64().unwrap()
            })
            .collect();
        assert_eq!(rows, [1001, 1002]);
    }

    #[test]
    fn groups_are_committed_together_until_their_files_add_up_to_the_target() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let mut committer = table.open(&record, &["p"]).unwrap();
        let mut size = 0;
        for p in ["a", "b", "c", "d", "e"] {
            for v in ["x", "y"] {
                let file = written_in(&table, &committer, Some(p), &[v]);
                size = file.size_bytes;
                committer.commit(&[file]).unwrap();
            }
        }
        // Two partitions' new files, each larger than one of the files it replaces, add up to this.
        committer.config.max_object_bytes = 2 * size as usize;
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;

        assert_eq!(compact(&committer, Maintenance::Daily), Ok(5));

        let counts = |version: i64| {
            let actions = table.commit(version)?;
            let removed = actions.iter().filter(|a| a.get("remove").is_some()).count();
            Some((removed, adds(&actions).len()))
        };
        assert_eq!(
            [1, 2, 3, 4].map(|n| counts(version + n)),
            [Some((4, 2)), Some((4, 2)), Some((2, 1)), None]
        );
    }

    #[test]
    fn files_committed_together_take_row_ids_of_their_own() {
        let record = st(&[("a", DataType::Str)]);
        let table = row_tracking_table(&record, json!({"delta.enableRowTracking": "true"}));
        let mut committer = table.open(&record, &[]).unwrap();
        let files = ["w", "x", "y", "z"].map(|v| written(&table, &committer, &[v]));
        committer.commit(&files).unwrap();
        // Two groups of two files, whose new files add up to this.
        committer.config.max_object_bytes = 2 * files[0].size_bytes as usize;
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;

        assert_eq!(compact(&committer, Maintenance::Daily), Ok(2));

        // The four rows took ids 10 to 13.
        let actions = table.commit(version + 1).unwrap();
        let ids: Vec<&Value> = adds(&actions).into_iter().map(|add| &add["baseRowId"]).collect();
        assert_eq!(ids, [14, 16]);
        assert_eq!(
            action(&actions, "domainMetadata")["configuration"],
            json!({"rowIdHighWaterMark": 17}).to_string()
        );
    }

    #[test]
    fn a_group_another_writer_changes_meanwhile_does_not_hold_back_those_committed_with_it() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("p", DataType::Str)]);
        let mut committer = table.open(&record, &["p"]).unwrap();
        let files = [("a", "x"), ("a", "y"), ("b", "x"), ("b", "y"), ("c", "x"), ("c", "y")]
            .map(|(p, v)| written_in(&table, &committer, Some(p), &[v]));
        committer.commit(&files).unwrap();
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let version = committer.snapshot.version;
        let mut maintainer = maintainer(&committer);
        let mut fit = maintainer.read().unwrap();
        // Another writer removes one of partition b's files once the maintainer has read the table.
        let add = add(&committer, &files[2], 0).unwrap();
        table.put(
            version + 1,
            &[json!({"remove": {"path": add["path"], "dataChange": true, "deletionTimestamp": 1}})],
        );

        assert_eq!(maintainer.compact(&mut fit, Maintenance::Daily), Ok(2));

        let actions = table.commit(version + 2).unwrap();
        let partitions: Vec<&Value> = (adds(&actions).into_iter())
            .map(|add| &add["partitionValues"]["p"])
            .collect();
        assert_eq!(partitions, ["a", "c"], "only partition b's files stay");
        assert_eq!(table.commit(version + 3), None);
    }

    #[test]
    fn a_compaction_run_reads_each_commit_after_the_checkpoint_once_more() {
        let table = Table::new();
        let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let remove = |path: &str| json!({"remove": {"path": path, "dataChange": true, "deletionTimestamp": 1}});
        table.put(2, &[remove("early")]);
        let maintainer = maintainer(&committer);
        let mut fit = maintainer.read().unwrap();
        let mut changed = maintainer.live_files(&fit, 1).unwrap().changed;
        assert!(changed.paths.contains("early"));

        let unreadable = |version| table.log().put(&commit_name(version), b"not json".to_vec()).unwrap();
        unreadable(2);
        table.put(3, &[remove("later")]);
        fit.advance(&maintainer.log).unwrap();
        unreadable(3);
        changed.read(&maintainer.log, &fit.snapshot).unwrap_err();
        committer.log.delete(&commit_name(3)).unwrap();
        table.put(3, &[remove("later")]);
        changed.read(&maintainer.log, &fit.snapshot).unwrap();

        assert!(changed.paths.contains("early") && changed.paths.contains("later"));
    }

    #[test]
    fn compaction_leaves_a_group_another_writer_changed_meanwhile() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let files = [written(&table, &committer, &["x"]), written(&table, &committer, &["y"])];
        for file in &files {
            committer.commit(std::slice::from_ref(file)).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        // Another writer removes the first file after the checkpoint.
        let version = committer.snapshot.version;
        let add = add(&committer, &files[0], 0).unwrap();
        table.put(
            version + 1,
            &[json!({"remove": {"path": add["path"], "dataChange": true, "deletionTimestamp": 1}})],
        );
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(0));
        assert_eq!(table.commit(version + 2), None);
    }

    /// Another writer deletes rows after a run read the table, writes a checkpoint, and removes the delete's commit from
    /// the log.
    #[test]
    fn compaction_commits_nothing_once_the_table_is_read_from_a_later_checkpoint() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        let files = [written(&table, &committer, &["x"]), written(&table, &committer, &["y"])];
        for file in &files {
            committer.commit(std::slice::from_ref(file)).unwrap();
        }
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let mut maintainer = maintainer(&committer);
        let mut fit = maintainer.read().unwrap();

        let deleted = committer.snapshot.version + 1;
        let add = add(&committer, &files[0], 0).unwrap();
        table.put(
            deleted,
            &[json!({"remove": {"path": add["path"], "dataChange": true, "deletionTimestamp": 1}})],
        );
        let theirs = Snapshot::load(&committer.log, "theirs").unwrap().unwrap();
        checkpoint::write(&committer.log, &theirs, Compression::Snappy).unwrap();
        committer.log.delete(&commit_name(deleted)).unwrap();

        maintainer.compact(&mut fit, Maintenance::Daily).unwrap_err();
        assert_eq!(table.commit(deleted + 1), None);
        // The next run starts from the later checkpoint, which has one file left.
        assert_eq!(compact(&committer, Maintenance::Daily), Ok(0));
    }

    /// A destination's config, writing to a table partitioned by `partition_by` rows that name the sort order `columns`.
    pub(super) fn sorted_config(partition_by: &[&str], columns: &[&str]) -> DeltaDestinationConfig {
        DeltaDestinationConfig {
            listed: ListedColumns {
                sort_order: Some(columns.iter().map(|c| c.to_string()).collect()),
                ..ListedColumns::default()
            },
            ..config(partition_by)
        }
    }

    /// Asks an open table for the sort order `columns`, and returns the names of the events it logs.
    fn asked(committer: &mut DeltaCommitter, columns: &[&str]) -> Vec<String> {
        let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
        let said = crate::logs::said(|| committer.ask(&columns));
        said.into_iter().map(|(_, _, name, _)| name).collect()
    }

    /// Gives an open table's columns the comments of `schemas`, and returns the names of the events it logs.
    fn described(committer: &mut DeltaCommitter, schemas: &[Arc<crate::schema::Schema>]) -> Vec<String> {
        let said = crate::logs::said(|| committer.describe(schemas));
        said.into_iter().map(|(_, _, name, _)| name).collect()
    }

    /// Every column without a comment takes its field's description in one commit, nested ones too. A comment the table
    /// has is kept, an empty one is not, and `evolve schema` off gives none.
    #[test]
    fn a_tables_columns_take_the_descriptions_of_their_fields_as_comments() {
        let users = DataType::Array(Box::new(st(&[("name", DataType::Str)])));
        let record = st(&[
            ("a", DataType::Str),
            ("kept", DataType::Str),
            ("cleared", DataType::Str),
            ("own", DataType::Str),
            ("source", st(&[("ip", DataType::Str)])),
            ("users", users),
        ]);
        let schemas = [crate::schema::tests::describing(&[
            ("a", "str", "two\n  lines"),
            ("kept", "str", "not this"),
            ("cleared", "str", "again"),
            ("source.ip", "str", "an address"),
            ("users.name", "str", "a name"),
        ])];
        for evolve_schema in [true, false] {
            let table = table_with(&record, &[], |a| {
                if let Some(m) = a.get_mut("metaData") {
                    let mut schema: Value = serde_json::from_str(m["schemaString"].as_str().unwrap()).unwrap();
                    schema["fields"][1]["metadata"]["comment"] = json!("an analyst's");
                    schema["fields"][2]["metadata"]["comment"] = json!("");
                    m["schemaString"] = json!(schema.to_string());
                }
            });
            let config = DeltaDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                ..config(&[])
            };
            let mut open = table.open_as(&record, &config).unwrap();
            if !evolve_schema {
                assert!(described(&mut open, &schemas).is_empty());
                assert!(table.commit(1).is_none());
                continue;
            }
            assert_eq!(described(&mut open, &schemas), ["comments_added"]);
            assert!(described(&mut open, &schemas).is_empty(), "nothing to add");
            assert!(table.commit(2).is_none());

            let actions = table.commit(1).unwrap();
            assert_eq!(action(&actions, "commitInfo")["operation"], "CHANGE COLUMN");
            let schema = |version| -> Value {
                let actions = table.commit(version).unwrap();
                serde_json::from_str(action(&actions, "metaData")["schemaString"].as_str().unwrap()).unwrap()
            };
            let mut expected = schema(0);
            for (at, comment) in [
                ("/fields/0", "two lines"),
                ("/fields/2", "again"),
                ("/fields/4/type/fields/0", "an address"),
                ("/fields/5/type/elementType/fields/0", "a name"),
            ] {
                expected.pointer_mut(at).unwrap()["metadata"]["comment"] = json!(comment);
            }
            assert_eq!(schema(1), expected, "nothing else of the schema changes");

            open.commit(&[file(&open, &[], &[], None)]).unwrap();
            assert_eq!(adds(&table.commit(2).unwrap()).len(), 1, "the table still takes files");
        }
    }

    /// With `evolve schema` on, a table with no description, or an empty one, takes its rows' comment in the commit
    /// that gives its columns theirs. A description that is already there stays.
    #[test]
    fn a_table_takes_the_comment_of_its_rows() {
        let record = st(&[("a", DataType::Str)]);
        let schemas = [crate::schema::tests::describing(&[("a", "str", "of a")])];
        for (theirs, evolve_schema, schemas, operation) in [
            (None, true, &schemas[..], Some("CHANGE COLUMN")),
            (None, true, &[], Some("SET TBLPROPERTIES")),
            (Some(""), true, &[], Some("SET TBLPROPERTIES")),
            (Some("an analyst's"), true, &[], None),
            (None, false, &schemas[..], None),
        ] {
            let table = table_with(&record, &[], |a| {
                if let (Some(m), Some(theirs)) = (a.get_mut("metaData"), theirs) {
                    m["description"] = json!(theirs);
                }
            });
            let config = DeltaDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                comment: Some("Logins".into()),
                ..config(&[])
            };
            let mut open = table.open_as(&record, &config).unwrap();
            let events = described(&mut open, schemas);
            let Some(operation) = operation else {
                assert!(events.is_empty() && table.commit(1).is_none(), "{theirs:?}");
                continue;
            };
            assert_eq!(events, ["comments_added"]);
            let actions = table.commit(1).unwrap();
            assert_eq!(action(&actions, "commitInfo")["operation"], operation);
            let metadata = action(&actions, "metaData");
            assert_eq!(metadata["description"], "Logins");
            let columns = metadata["schemaString"].as_str().unwrap();
            assert_eq!(columns.contains("of a"), !schemas.is_empty());
            assert!(described(&mut open, schemas).is_empty(), "nothing to add");
            assert!(table.commit(2).is_none());
        }
    }

    /// Another writer's commit, and an answer that was lost, leave the table with its comments.
    #[test]
    fn comments_are_given_past_a_conflict_and_a_lost_answer() {
        let schemas = [crate::schema::tests::describing(&[("a", "str", "of a")])];
        for fault in [Fault::Taken, Fault::Dropped, Fault::Lost] {
            let table = Table::new();
            let mut committer = table.open(&st(&[("a", DataType::Str)]), &[]).unwrap();
            match fault {
                Fault::Taken => table.take_next(&other_writers_commit()),
                fault => table.arm(fault),
            }
            described(&mut committer, &schemas);
            let schema = StructType::parse(&committer.snapshot.metadata.schema_string).unwrap();
            assert_eq!(schema.fields[0].metadata["comment"], "of a", "{fault:?}");
        }
    }

    /// The table's configuration as `committer` last read it.
    fn configuration(committer: &DeltaCommitter) -> Value {
        json!(committer.snapshot.metadata.configuration)
    }

    /// The configuration of a table this writer created, in the sort order `order`, a list of paths as JSON, if any.
    fn created_configuration(order: Option<&str>) -> Value {
        let mut configuration = json!({"delta.checkpoint.writeStatsAsStruct": "true"});
        if let Some(order) = order {
            configuration["smeltr.sortOrder"] = json!(order);
        }
        configuration
    }

    /// The data file that the destination of `committer` writes for `rows` of text columns, in partition `p` when it is
    /// given.
    fn destination_file<const N: usize>(
        table: &Table,
        committer: &Arc<Mutex<DeltaCommitter>>,
        p: Option<&str>,
        rows: &[[&str; N]],
    ) -> DataFile {
        let (record, config) = {
            let held = committer.lock();
            (held.record.clone(), held.config.clone())
        };
        let format = layout(committer, &record, &config).unwrap().format;
        let columns = (0..N)
            .map(|at| Arc::new(rows.iter().map(|row| Some(row[at])).collect::<StringArray>()) as ArrayRef)
            .collect();
        let schema = parquet::Schema::route(&record).unwrap();
        let batch = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
        let chunk = Arc::new(Chunk::new(batch, None, Vec::new()));
        let rows: Vec<FileRow> = (0..rows.len() as u32)
            .map(|row| {
                FileRow::Columns(Columns {
                    chunk: chunk.clone(),
                    row,
                })
            })
            .collect();
        let file = match p {
            Some(p) => file(&committer.lock(), &[&format!("p={p}")], &[("p", p)], None),
            None => file(&committer.lock(), &[], &[], None),
        };
        let mut encoder = format.open(&file.partition);
        let path = committer.lock().file_path(&file.partition, &encoder.new_name());
        encoder.write(&rows);
        let (bytes, written) = encoder.finish();
        let written = written.unwrap();
        let file = DataFile {
            path,
            size_bytes: bytes.len() as u64,
            record_count: rows.len() as u64,
            metadata: Some(Arc::new(written.metadata)),
            sort_order: written.sort_order,
            ..file
        };
        (table.runtime)
            .block_on(table.store.inner.put(&Path::from(file.path.as_str()), bytes.into()))
            .unwrap();
        file
    }

    /// The rows of the file that `add` adds.
    fn rows_of(table: &Table, add: &Value) -> RecordBatch {
        let path = Path::from(format!("tbl/{}", add["path"].as_str().unwrap()));
        let bytes = (table.runtime)
            .block_on(async { table.store.inner.get(&path).await.unwrap().bytes().await })
            .unwrap();
        let reader = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let schema = reader.schema().clone();
        let batches: Vec<RecordBatch> = reader.build().unwrap().map(|batch| batch.unwrap()).collect();
        arrow_select::concat::concat_batches(&schema, &batches).unwrap()
    }

    /// The values of the text column `name` in the file that `add` adds.
    fn texts_of(table: &Table, add: &Value, name: &str) -> Vec<String> {
        let rows = rows_of(table, add);
        let column = arrow_array::cast::AsArray::as_string::<i32>(rows.column_by_name(name).unwrap());
        column.iter().map(|v| v.unwrap().to_string()).collect()
    }

    /// Runs the daily compaction from a checkpoint of the table as `committer` last read it, and returns how many
    /// replacements it committed and the files they added.
    fn compacted(table: &Table, committer: &mut DeltaCommitter) -> (usize, Vec<Value>) {
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let replaced = compact(committer, Maintenance::Daily).unwrap();
        let commits = (committer.snapshot.version + 1..).map_while(|version| table.commit(version));
        let added = commits
            .flat_map(|actions| adds(&actions).into_iter().cloned().collect::<Vec<_>>())
            .collect();
        (replaced, added)
    }

    /// A created table is sorted by what its first rows name, whether or not it may change later. One already there is
    /// given an order only where it may change and has none, and keeps any other.
    #[test]
    fn a_table_without_a_sort_order_takes_the_first_its_rows_name() {
        let record = st(&[
            ("a", DataType::Str),
            ("p", DataType::Str),
            ("source", st(&[("ip", DataType::Str)])),
        ]);
        for evolve_schema in [true, false] {
            let may_change = |config: DeltaDestinationConfig| DeltaDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                ..config
            };
            let table = Table::new();
            let config = may_change(sorted_config(&["p"], &["source.ip", "a"]));
            let mut created = table.open_as(&record, &config).unwrap();
            let property = created_configuration(Some(r#"[["source","ip"],["a"]]"#));
            let metadata = |version| action(&table.commit(version).unwrap(), "metaData").clone();
            assert_eq!(metadata(0)["configuration"], property);
            assert!(asked(&mut created, &["source.ip", "a"]).is_empty(), "it has that order");
            assert_eq!(asked(&mut created, &["a"]), ["sort_order_kept"]);
            assert!(table.commit(1).is_none(), "a table with an order is not changed");

            let table = Table::new();
            let mut open = table.open_as(&record, &may_change(super::tests::config(&[]))).unwrap();
            assert_eq!(configuration(&open), created_configuration(None));
            if !evolve_schema {
                assert_eq!(asked(&mut open, &["a"]), ["sort_order_kept"]);
                assert!(table.commit(1).is_none());
                continue;
            }
            assert_eq!(asked(&mut open, &["a"]), ["sort_order_set"]);
            let mut expected = action(&table.commit(0).unwrap(), "metaData").clone();
            expected["configuration"] = created_configuration(Some(r#"[["a"]]"#));
            let actions = table.commit(1).unwrap();
            assert_eq!(
                *action(&actions, "metaData"),
                expected,
                "nothing else of the table changes"
            );
            assert_eq!(action(&actions, "commitInfo")["operation"], "SET TBLPROPERTIES");
            assert_eq!(open.order.keys[0].names, ["a"]);
        }
    }

    #[test]
    fn a_table_that_another_writer_leaves_unsorted_by_an_empty_order_stays_so() {
        let record = st(&[("a", DataType::Str)]);
        let table = table_with(&record, &[], |a| {
            if let Some(m) = a.get_mut("metaData") {
                m["configuration"] = json!({"smeltr.sortOrder": "[]"});
            }
        });
        let mut committer = table.open(&record, &[]).unwrap();
        assert_eq!(asked(&mut committer, &["a"]), ["sort_order_kept"]);
        assert!(table.commit(1).is_none());
        assert!(committer.order.applied().is_none());
    }

    /// Whatever the columns' types and however many there are. Another writer reads the features version 7 names, so the
    /// table names those a plain table has.
    #[test]
    fn a_table_created_with_a_sort_order_and_no_partition_columns_is_clustered() {
        let record = st(&[
            ("a", DataType::Str),
            ("ok", DataType::Bool),
            ("raw", DataType::Bytes),
            ("n", DataType::I64),
            ("source", st(&[("ip", DataType::Str)])),
        ]);
        let columns = ["ok", "source.ip", "raw", "n", "a"];
        let created = |partition_by| {
            let table = Table::new();
            let committer = table.open_as(&record, &sorted_config(partition_by, &columns)).unwrap();
            (table.commit(0).unwrap(), committer)
        };
        let paths = r#"[["ok"],["source","ip"],["raw"],["n"],["a"]]"#;

        let (actions, mut committer) = created(&[]);
        assert_eq!(
            *action(&actions, "protocol"),
            json!({"minReaderVersion": 1, "minWriterVersion": 7,
                   "writerFeatures": ["appendOnly", "invariants", "domainMetadata", "clustering"]})
        );
        assert_eq!(
            *action(&actions, "domainMetadata"),
            json!({"domain": "delta.clustering", "configuration": format!(r#"{{"clusteringColumns":{paths}}}"#),
                   "removed": false})
        );
        assert_eq!(
            action(&actions, "metaData")["configuration"],
            created_configuration(None)
        );
        assert_eq!(committer.order.keys.len(), 5);
        assert!(asked(&mut committer, &columns).is_empty(), "it has that order");

        let (actions, _) = created(&["n"]);
        assert_eq!(
            *action(&actions, "protocol"),
            json!({"minReaderVersion": 1, "minWriterVersion": 2})
        );
        assert!(actions.iter().all(|a| a.get("domainMetadata").is_none()));
        assert_eq!(
            action(&actions, "metaData")["configuration"],
            created_configuration(Some(paths))
        );
    }

    /// The way to change a table's order: another writer removes the property, and the rows then name another order.
    #[test]
    fn a_table_whose_sort_order_was_removed_takes_the_next_its_rows_name() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        assert_eq!(asked(&mut committer, &["a"]), ["sort_order_set"]);
        let mut metadata = committer.snapshot.metadata.clone();
        metadata.configuration.remove("smeltr.sortOrder");
        table.put(2, &[json!({"metaData": metadata})]);
        assert_eq!(asked(&mut committer, &["b"]), ["sort_order_set"]);
        assert_eq!(configuration(&committer), created_configuration(Some(r#"[["b"]]"#)));
        assert_eq!(committer.order.keys[0].names, ["b"]);
    }

    /// The order may come from rows of another record type than the one the table is created for.
    #[test]
    fn a_table_whose_record_lacks_a_column_of_the_sort_order_is_created_unsorted() {
        let table = Table::new();
        let mut committer = table
            .open_as(&st(&[("a", DataType::Str)]), &sorted_config(&[], &["a", "b"]))
            .unwrap();
        assert_eq!(configuration(&committer), created_configuration(None));
        assert_eq!(asked(&mut committer, &["a", "b"]), ["sort_order_not_set"]);
        assert!(table.commit(1).is_none());
    }

    /// The order is asked for again after a conflict or a lost answer.
    #[test]
    fn a_sort_order_is_set_past_a_conflict_and_a_lost_answer() {
        let record = st(&[("a", DataType::Str)]);
        for (fault, event) in [
            (Fault::Taken, Some("sort_order_set")),
            (Fault::Dropped, Some("sort_order_set")),
            (Fault::Lost, None),
        ] {
            let table = Table::new();
            let mut committer = table.open(&record, &[]).unwrap();
            match fault {
                Fault::Taken => table.take_next(&other_writers_commit()),
                fault => table.arm(fault),
            }
            assert_eq!(asked(&mut committer, &["a"]), Vec::from_iter(event), "{fault:?}");
            assert_eq!(configuration(&committer), created_configuration(Some(r#"[["a"]]"#)));
        }
    }

    /// Two workers that open one table name different orders: the first to commit gives it, and the other keeps that.
    #[test]
    fn of_two_workers_that_give_a_table_a_sort_order_the_first_does() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let mut workers = [(); 2].map(|()| table.open(&record, &[]).unwrap());
        let events: Vec<Vec<String>> = std::thread::scope(|scope| {
            let asks: Vec<_> = (workers.iter_mut().zip(["a", "b"]))
                .map(|(committer, column)| scope.spawn(move || asked(committer, &[column])))
                .collect();
            asks.into_iter().map(|ask| ask.join().unwrap()).collect()
        });
        assert!(table.commit(1).is_some() && table.commit(2).is_none());
        let given = if events[0] == ["sort_order_set"] { 0 } else { 1 };
        assert_eq!(events[given], ["sort_order_set"]);
        assert_eq!(events[1 - given], ["sort_order_kept"]);
        for committer in &workers {
            assert_eq!(committer.order.keys[0].names, [["a", "b"][given]]);
        }
    }

    /// A clustered table of the text columns `a` and `b`, with `configuration`, and the actions that cluster it by
    /// `columns`.
    fn clustered_table(configuration: &Value, columns: &str) -> (Table, DataType) {
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let table = table_with(&record, &[], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 1, "minWriterVersion": 7,
                            "writerFeatures": ["domainMetadata", "clustering"]});
            }
            if let Some(m) = a.get_mut("metaData") {
                m["configuration"] = configuration.clone();
            }
        });
        table.put(1, &[clustered_by(columns)]);
        (table, record)
    }

    /// The action that clusters a table by `columns`, a JSON list of physical paths.
    fn clustered_by(columns: &str) -> Value {
        let configuration = format!(r#"{{"clusteringColumns":{columns}}}"#);
        json!({"domainMetadata": {"domain": "delta.clustering", "configuration": configuration, "removed": false}})
    }

    /// Neither the property nor the order the rows name replaces the clustering columns, and the table is not changed.
    #[test]
    fn a_clustered_table_is_sorted_by_its_clustering_columns() {
        for configuration in [json!({}), json!({"smeltr.sortOrder": r#"[["a"]]"#})] {
            let (table, record) = clustered_table(&configuration, r#"[["b"]]"#);
            let mut committer = table.open(&record, &[]).unwrap();
            assert_eq!(asked(&mut committer, &["a"]), ["sort_order_kept"]);
            assert!(asked(&mut committer, &["b"]).is_empty(), "it has that order");
            assert!(table.commit(2).is_none());

            let committer = Arc::new(Mutex::new(committer));
            let files = [[["1", "z"], ["2", "x"]], [["3", "y"], ["4", "w"]]]
                .map(|rows| destination_file(&table, &committer, None, &rows));
            let mut held = committer.lock();
            held.commit(&files).unwrap();
            let actions = table.commit(2).unwrap();
            let (replaced, merged) = compacted(&table, &mut held);
            assert_eq!((replaced, merged.len()), (1, 1));

            let written = adds(&actions).into_iter().chain(&merged);
            let expected = [
                (Value::Null, &["x", "z"][..]),
                (Value::Null, &["w", "y"]),
                (json!("smeltr"), &["w", "x", "y", "z"]),
            ];
            for (add, (provider, b)) in written.zip(expected) {
                assert_eq!(add["clusteringProvider"], provider);
                assert_eq!(add["tags"], json!({"smeltr.sortOrder": r#"[["b"]]"#}));
                assert_eq!(texts_of(&table, add, "b"), b);
                let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
                assert_eq!(stats["minValues"]["b"], b[0]);
                assert_eq!(stats["maxValues"]["b"], b[b.len() - 1]);
            }
        }
    }

    /// One sorted file is rewritten because another writer deleted one of its rows.
    #[test]
    fn a_file_compaction_rewrites_alone_names_no_clustering_provider() {
        let (table, record) = clustered_table(&json!({}), r#"[["a"]]"#);
        let shared = Arc::new(Mutex::new(table.open(&record, &[]).unwrap()));
        let file = destination_file(&table, &shared, None, &[["1", "x"], ["2", "x"], ["3", "x"]]);
        let mut committer = shared.lock();
        committer.commit(&[file]).unwrap();
        let mut add = adds(&table.commit(2).unwrap())[0].clone();
        let remove = json!({"path": add["path"], "dataChange": true, "deletionTimestamp": 1});
        add["deletionVector"] = deletion_vector(&table, &[1]);
        table.put(3, &[json!({"remove": remove}), json!({"add": add})]);
        committer.advance().unwrap();

        let (replaced, added) = compacted(&table, &mut committer);

        assert_eq!((replaced, added.len()), (1, 1));
        assert_eq!(texts_of(&table, &added[0], "a"), ["1", "3"]);
        assert_eq!(added[0]["tags"], json!({"smeltr.sortOrder": r#"[["a"]]"#}));
        assert_eq!(added[0]["clusteringProvider"], Value::Null);
    }

    /// Two of the four small files name another engine as their clustering provider, one of them with a row deleted.
    #[test]
    fn compaction_leaves_the_files_another_engine_clustered() {
        let (table, record) = clustered_table(&json!({}), r#"[["a"]]"#);
        let mut committer = table.open(&record, &[]).unwrap();
        let shared = Arc::new(Mutex::new(table.open(&record, &[]).unwrap()));
        let files = ["1", "2", "3", "4"].map(|a| destination_file(&table, &shared, None, &[[a, "x"], [a, "y"]]));
        shared.lock().commit(&files).unwrap();
        let actions = table.commit(2).unwrap();
        let mut lines = Vec::new();
        for add in &adds(&actions)[..2] {
            let mut add = (*add).clone();
            add["clusteringProvider"] = json!("liquid");
            add["tags"] = json!({"ZCUBE_ID": "cube"});
            lines.push(json!({"add": add}));
        }
        lines[1]["add"]["deletionVector"] = json!({"storageType": "u", "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
                                                   "offset": 4, "sizeInBytes": 40, "cardinality": 1});
        lines.push(json!({"remove": {"path": adds(&actions)[1]["path"], "dataChange": true, "deletionTimestamp": 1}}));
        table.put(3, &lines);
        committer.advance().unwrap();

        let (replaced, added) = compacted(&table, &mut committer);

        assert_eq!((replaced, added.len()), (1, 1));
        assert_eq!(texts_of(&table, &added[0], "a"), ["3", "3", "4", "4"]);
    }

    /// Another engine changes the clustering columns, then removes them. The files after each change follow it, and small
    /// files in the order before are sorted again.
    #[test]
    fn files_follow_a_change_of_the_clustering_columns() {
        let (table, record) = clustered_table(&json!({}), r#"[["a"]]"#);
        let committer = Arc::new(Mutex::new(table.open(&record, &[]).unwrap()));
        let write = || {
            let file = destination_file(&table, &committer, None, &[["1", "y"], ["2", "x"]]);
            let mut held = committer.lock();
            held.commit(&[file]).unwrap();
            assert!(asked(&mut held, &[]).is_empty());
            adds(&table.commit(held.snapshot.version).unwrap())[0]["tags"].clone()
        };
        let change = |columns| table.put(committer.lock().snapshot.version + 1, &[clustered_by(columns)]);
        assert_eq!(write(), json!({"smeltr.sortOrder": r#"[["a"]]"#}));
        change(r#"[["b"]]"#);
        assert_eq!(
            write(),
            json!({"smeltr.sortOrder": r#"[["a"]]"#}),
            "written before the change was read"
        );
        assert_eq!(write(), json!({"smeltr.sortOrder": r#"[["b"]]"#}));

        let (_, sorted) = compacted(&table, &mut committer.lock());
        committer.lock().advance().unwrap();
        assert_eq!(
            sorted.len(),
            1,
            "the two files by a are sorted into one, and the file by b stays"
        );
        assert_eq!(sorted[0]["tags"], json!({"smeltr.sortOrder": r#"[["b"]]"#}));
        assert_eq!(
            sorted[0]["clusteringProvider"],
            Value::Null,
            "sorted by itself, not merged"
        );
        assert_eq!(texts_of(&table, &sorted[0], "b"), ["x", "x", "y", "y"]);

        change("[]");
        write();
        assert_eq!(write(), Value::Null, "a table clustered by no column is not sorted");
    }

    #[test]
    fn each_file_of_a_partition_is_sorted_and_tagged_with_its_order() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str), ("p", DataType::Str)]);
        let committer = table.open_as(&record, &sorted_config(&["p"], &["b", "a"])).unwrap();
        let committer = Arc::new(Mutex::new(committer));
        let files = ["x", "y"].map(|p| {
            let rows = [["3", "k", p], ["1", "l", p], ["2", "k", p]];
            destination_file(&table, &committer, Some(p), &rows)
        });
        committer.lock().commit(&files).unwrap();

        let actions = table.commit(1).unwrap();
        for (add, p) in adds(&actions).into_iter().zip(["x", "y"]) {
            assert_eq!(add["partitionValues"], json!({"p": p}));
            assert_eq!(add["tags"], json!({"smeltr.sortOrder": r#"[["b"],["a"]]"#}));
            assert_eq!(texts_of(&table, add, "a"), ["2", "3", "1"]);
        }
    }

    /// The property names a column by its physical name, which a rename keeps.
    #[test]
    fn a_table_stays_sorted_by_a_column_that_is_renamed() {
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let mut mapped = new_schema(&record);
        let id = physical(&mapped, "b");
        let table = table_with(&record, &[], |a| {
            if let Some(p) = a.get_mut("protocol") {
                *p = json!({"minReaderVersion": 2, "minWriterVersion": 5});
            }
            if let Some(m) = a.get_mut("metaData") {
                m["schemaString"] = json!(mapped.to_json());
                m["configuration"] =
                    json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2"});
            }
        });
        let mut committer = table.open(&record, &[]).unwrap();
        assert_eq!(asked(&mut committer, &["b"]), ["sort_order_set"]);
        let property = json!([[id]]).to_string();
        assert_eq!(configuration(&committer)["smeltr.sortOrder"], property);

        let mut metadata = committer.snapshot.metadata.clone();
        mapped.fields[1].name = "c".into();
        metadata.schema_string = mapped.to_json();
        table.put(2, &[json!({"metaData": metadata})]);
        let renamed = st(&[("a", DataType::Str), ("c", DataType::Str)]);
        let mut committer = table.open(&renamed, &[]).unwrap();
        assert!(asked(&mut committer, &["c"]).is_empty(), "it has that order");

        let committer = Arc::new(Mutex::new(committer));
        let file = destination_file(&table, &committer, None, &[["1", "y"], ["2", "x"]]);
        committer.lock().commit(&[file]).unwrap();
        let actions = table.commit(3).unwrap();
        assert_eq!(adds(&actions)[0]["tags"], json!({"smeltr.sortOrder": property}));
        assert_eq!(texts_of(&table, adds(&actions)[0], &id), ["x", "y"]);
    }

    /// Files are tagged with the order they were written in. Once another writer changes the table's order, the files
    /// written after the next commit are sorted by the new one, and those written before still commit.
    #[test]
    fn a_sort_order_another_writer_sets_is_written_by_after_the_next_commit() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let mut committer = table.open(&record, &[]).unwrap();
        assert_eq!(asked(&mut committer, &["a"]), ["sort_order_set"]);
        let committer = Arc::new(Mutex::new(committer));
        let file = || destination_file(&table, &committer, None, &[["2", "x"], ["1", "y"]]);
        // Commits `files` as the file writer does, and returns what it logs.
        let commit = |files: &[DataFile]| {
            let mut held = committer.lock();
            held.commit(files).unwrap();
            asked(&mut held, &[])
        };
        let set = |order: &str| {
            let mut metadata = committer.lock().snapshot.metadata.clone();
            (metadata.configuration).insert("smeltr.sortOrder".into(), order.into());
            let version = committer.lock().snapshot.version + 1;
            table.put(version, &[json!({"metaData": metadata})]);
        };
        // The tag of the newest commit's file, and its rows' values of `b`.
        let newest = || {
            let actions = table.commit(committer.lock().snapshot.version).unwrap();
            let add = adds(&actions)[0].clone();
            (
                add["tags"]["smeltr.sortOrder"].clone(),
                texts_of(&table, &add, "b").concat(),
            )
        };
        let by_a = (json!(r#"[["a"]]"#), "yx".to_string());

        let before = file();
        set(r#"[["b"]]"#);
        assert!(commit(&[before]).is_empty());
        assert_eq!(newest(), by_a);
        assert!(commit(&[file()]).is_empty());
        assert_eq!(newest(), (json!(r#"[["b"]]"#), "xy".to_string()));

        // An order Smeltr cannot read is warned about once, and files are written on without one.
        for unreadable in ["b", r#"["b"]"#, r#"[["zone.id",1]]"#] {
            set(unreadable);
            assert_eq!(commit(&[file()]), ["files_not_sorted"], "{unreadable}");
            assert!(commit(&[file()]).is_empty(), "{unreadable}");
            assert_eq!(newest(), (Value::Null, "xy".to_string()), "{unreadable}");
        }

        set(r#"[["a"]]"#);
        assert!(commit(&[file()]).is_empty());
        assert!(commit(&[file()]).is_empty());
        assert_eq!(newest(), by_a);
    }

    #[test]
    fn a_table_is_not_sorted_by_a_column_that_holds_more_than_one_value() {
        let list = DataType::Array(Box::new(DataType::Str));
        let record = st(&[("a", DataType::Str), ("l", list), ("s", st(&[("a", DataType::Str)]))]);
        let sorts = |path: &str| {
            let table = table_with(&record, &[], |a| {
                if let Some(m) = a.get_mut("metaData") {
                    m["configuration"] = json!({ "smeltr.sortOrder": path });
                }
            });
            let mut committer = None;
            let said = crate::logs::said(|| committer = Some(table.open(&record, &[]).unwrap()));
            let warned = said.iter().any(|(_, _, name, _)| name == "files_not_sorted");
            (committer.unwrap().order.applied().is_some(), warned)
        };
        assert_eq!(sorts(r#"[["a"]]"#), (true, false));
        assert_eq!(sorts(r#"[["s","a"]]"#), (true, false));
        assert_eq!(sorts(r#"[["l"]]"#), (false, true));
        assert_eq!(sorts(r#"[["a"],["s"]]"#), (false, true));
        // A column that was dropped sorts nothing.
        assert_eq!(sorts(r#"[["a"],["dropped"]]"#), (true, false));
    }

    #[test]
    fn a_column_of_the_sort_order_takes_stats_past_the_indexed_ones() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str), ("c", DataType::Str)]);
        let mut committer = table.open_as(&record, &sorted_config(&[], &["c"])).unwrap();
        let mut metadata = committer.snapshot.metadata.clone();
        (metadata.configuration).insert("delta.dataSkippingNumIndexedCols".into(), "1".into());
        table.put(1, &[json!({"metaData": metadata})]);
        committer.advance().unwrap();
        let committer = Arc::new(Mutex::new(committer));

        let file = destination_file(&table, &committer, None, &[["1", "2", "3"]]);
        committer.lock().commit(&[file]).unwrap();

        let actions = table.commit(2).unwrap();
        let stats: Value = serde_json::from_str(adds(&actions)[0]["stats"].as_str().unwrap()).unwrap();
        assert_eq!(stats["nullCount"], json!({"a": 0, "c": 0}));
        assert_eq!(stats["maxValues"], json!({"a": "1", "c": "3"}));
    }

    /// Compaction reads the tags from the checkpoint. It merges the files that are in the table's order, and sorts the
    /// others by themselves.
    #[test]
    fn compaction_merges_sorted_files_and_sorts_the_others() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let committer = table.open_as(&record, &sorted_config(&[], &["a"])).unwrap();
        let committer = Arc::new(Mutex::new(committer));
        let mut files: Vec<DataFile> = [[["4"], ["1"]], [["5"], ["2"]]]
            .map(|rows| destination_file(&table, &committer, None, &rows))
            .into();
        let mut held = committer.lock();
        files.extend([["9", "6"], ["8", "7"]].map(|values| written(&table, &held, &values)));
        held.commit(&files).unwrap();

        let (replaced, added) = compacted(&table, &mut held);

        assert_eq!(replaced, 2);
        let mut rows: Vec<Vec<String>> = added.iter().map(|add| texts_of(&table, add, "a")).collect();
        rows.sort();
        assert_eq!(rows, [["1", "2", "4", "5"], ["6", "7", "8", "9"]]);
        for add in &added {
            assert_eq!(add["tags"], json!({"smeltr.sortOrder": r#"[["a"]]"#}));
        }
    }

    #[test]
    fn a_table_with_two_sort_columns_goes_on_a_curve_once_compaction_has_read_its_rows() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let committer = table.open_as(&record, &sorted_config(&[], &["a", "b"])).unwrap();
        let committer = Arc::new(Mutex::new(committer));
        let rng = &mut crate::fuzz::Rng::seeded(1);
        let mut values: Vec<[String; 2]> = Vec::new();
        // Commits two files, and returns their add actions.
        let mut two_files = |committer: &Arc<Mutex<DeltaCommitter>>| {
            let files = [(); 2].map(|()| {
                let rows: Vec<[String; 2]> = (0..800)
                    .map(|_| [(); 2].map(|()| format!("{:06}", rng.below(1_000_000))))
                    .collect();
                let texts: Vec<[&str; 2]> = rows.iter().map(|row| row.each_ref().map(String::as_str)).collect();
                let file = destination_file(&table, committer, None, &texts);
                values.extend(rows);
                file
            });
            let mut held = committer.lock();
            held.commit(&files).unwrap();
            adds(&table.commit(held.snapshot.version).unwrap())
                .into_iter()
                .cloned()
                .collect::<Vec<_>>()
        };
        let tagged = |add: &Value| add["tags"].get(sort::SORT_ORDER).is_some();
        let ranges = |committer: &DeltaCommitter| {
            let property = committer.snapshot.metadata.property("smeltr.sortRanges")?;
            Some(serde_json::from_str::<Value>(property).unwrap()["ranges"].clone())
        };

        // Until the table has ranges, its files are sorted by the columns in turn.
        assert!(two_files(&committer).iter().all(tagged));
        assert_eq!(ranges(&committer.lock()), None);
        let (replaced, added) = compacted(&table, &mut committer.lock());
        assert!(replaced == 1 && added.iter().all(tagged));

        committer.lock().ask(&["a".into(), "b".into()]);
        let first = ranges(&committer.lock()).expect("the run set the ranges");
        let order = committer.lock().order.clone();
        let on_curve =
            |add: &Value| sort::file_order(add, &order) == crate::io::compact::FileOrder::Table && !tagged(add);
        assert!(two_files(&committer).iter().all(on_curve));

        // The two on the curve are merged, and the one that is not is sorted.
        let (replaced, added) = compacted(&table, &mut committer.lock());
        assert!(
            replaced == 2 && added.len() == 2 && added.iter().all(on_curve),
            "{added:?}"
        );
        committer.lock().advance().unwrap();
        let (replaced, added) = compacted(&table, &mut committer.lock());
        assert!(replaced == 1 && added.len() == 1 && on_curve(&added[0]), "{added:?}");
        assert_eq!(added[0]["clusteringProvider"], sort::CLUSTERING_PROVIDER);
        committer.lock().advance().unwrap();
        assert_eq!(ranges(&committer.lock()), Some(first), "rows alike keep the ranges");
        let (a, b) = (texts_of(&table, &added[0], "a"), texts_of(&table, &added[0], "b"));
        let mut kept: Vec<[String; 2]> = a.into_iter().zip(b).map(|(a, b)| [a, b]).collect();
        kept.sort();
        values.sort();
        assert!(kept == values, "every row is kept");
    }

    #[test]
    fn of_workers_that_read_the_sort_ranges_at_once_only_those_with_other_values_add_to_the_first_ones_day() {
        let table = Table::new();
        let record = st(&[("a", DataType::I64), ("b", DataType::I64)]);
        let mut committer = table.open_as(&record, &sorted_config(&[], &["a", "b"])).unwrap();
        let order = committer.order.clone();
        let version = committer.snapshot.version;
        // Two workers with like files, and one with other values.
        let workers = [0, 0, 1_000_000].map(|from| {
            let mut maintainer = maintainer(&committer);
            maintainer.day = day_of_numbers(&order, from);
            let fit = maintainer.read().unwrap();
            (maintainer, fit)
        });
        for (mut maintainer, mut fit) in workers {
            maintainer.set_ranges(&mut fit, &order, Maintenance::Daily).unwrap();
            assert!(
                maintainer.day.is_empty(),
                "a day that is not added is not kept for the next"
            );
        }
        committer.advance().unwrap();
        assert_eq!(committer.snapshot.version, version + 2);
        let property = committer.snapshot.metadata.property("smeltr.sortRanges").unwrap();
        assert_eq!(rows_described(property), 10_000);
    }

    #[test]
    fn a_file_whose_tag_is_false_is_merged_into_one_without_a_tag() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let mut committer = table.open_as(&record, &sorted_config(&[], &["a"])).unwrap();
        let mut files = [["9", "1"], ["5", "6"]].map(|values| written(&table, &committer, &values));
        for file in &mut files {
            file.sort_order = Some(committer.order.clone());
        }
        committer.commit(&files).unwrap();

        let (replaced, added) = compacted(&table, &mut committer);

        assert_eq!((replaced, added.len()), (1, 1));
        assert!(added[0].get("tags").is_none());
        let mut rows = texts_of(&table, &added[0], "a");
        rows.sort();
        assert_eq!(rows, ["1", "5", "6", "9"]);
    }

    #[test]
    fn a_merge_keeps_each_rows_id_and_leaves_out_the_deleted_rows() {
        let record = st(&[("a", DataType::Str)]);
        let table = row_tracking_table(
            &record,
            json!({"delta.enableRowTracking": "true",
                   "delta.rowTracking.materializedRowIdColumnName": "_row_id",
                   "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version",
                   "smeltr.sortOrder": r#"[["a"]]"#}),
        );
        let mut committer = table.open(&record, &[]).unwrap();
        let mut files = [&["1", "4", "5"][..], &["2", "3"]].map(|values| written(&table, &committer, values));
        for file in &mut files {
            file.sort_order = Some(committer.order.clone());
        }
        committer.commit(&files).unwrap();
        // Another writer deletes the first file's second row, in a deletion vector file: a version, then the vector's
        // size, its magic number and bitmap, and a checksum.
        let mut vector = 1681511377u32.to_le_bytes().to_vec();
        (roaring::RoaringTreemap::from_iter([1]).serialize_into(&mut vector)).unwrap();
        let mut dv_file = vec![1];
        dv_file.extend((vector.len() as u32).to_be_bytes());
        dv_file.extend(&vector);
        dv_file.extend([0; 4]);
        (table.runtime)
            .block_on(table.store.inner.put(&Path::from("tbl/dv.bin"), dv_file.into()))
            .unwrap();
        let mut add = adds(&table.commit(1).unwrap())[0].clone();
        let remove = json!({"remove": {"path": add["path"], "dataChange": true, "deletionTimestamp": 1}});
        add["deletionVector"] = json!({"storageType": "p", "pathOrInlineDv": "s3://b/tbl/dv.bin", "offset": 1,
                                       "sizeInBytes": vector.len(), "cardinality": 1});
        table.put(2, &[remove, json!({"add": add})]);
        committer.advance().unwrap();

        let (replaced, added) = compacted(&table, &mut committer);

        assert_eq!((replaced, added.len()), (1, 1));
        assert_eq!(added[0]["tags"], json!({"smeltr.sortOrder": r#"[["a"]]"#}));
        assert_eq!(texts_of(&table, &added[0], "a"), ["1", "2", "3", "5"]);
        let rows = rows_of(&table, &added[0]);
        let ids = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
            rows.column_by_name("_row_id").unwrap(),
        );
        assert_eq!(ids.values().as_ref(), [10, 13, 14, 12]);
    }

    #[test]
    fn a_merge_takes_files_up_to_the_sorted_file_cluster_size_the_destination_sets() {
        for (sorted_file_cluster_bytes, merges) in [(None, 1), (Some(1), 2)] {
            let table = Table::new();
            let record = st(&[("a", DataType::Str)]);
            let committer = table.open_as(&record, &sorted_config(&[], &["a"])).unwrap();
            let committer = Arc::new(Mutex::new(committer));
            let mut rng = crate::fuzz::Rng::seeded(1);
            let files = [(); 4].map(|()| {
                let values: Vec<String> = (0..1000).map(|_| rng.next_u64().to_string()).collect();
                let rows: Vec<[&str; 1]> = values.iter().map(|v| [v.as_str()]).collect();
                destination_file(&table, &committer, None, &rows)
            });
            let mut held = committer.lock();
            held.commit(&files).unwrap();
            held.config.max_object_bytes = files[0].size_bytes as usize * 3 / 2;
            held.config.changes.sorted_file_cluster_bytes = sorted_file_cluster_bytes;

            let (replaced, added) = compacted(&table, &mut held);

            assert_eq!(replaced, merges, "{sorted_file_cluster_bytes:?}");
            assert!(added.iter().all(|add| texts_of(&table, add, "a").is_sorted()));
        }
    }

    #[test]
    fn a_sorted_file_cluster_is_merged_again_once_as_much_new_data_arrives() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let committer = table.open_as(&record, &sorted_config(&[], &["a"])).unwrap();
        let committer = Arc::new(Mutex::new(committer));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut new_file = || {
            let values: Vec<String> = (0..1000).map(|_| rng.next_u64().to_string()).collect();
            let rows: Vec<[&str; 1]> = values.iter().map(|v| [v.as_str()]).collect();
            destination_file(&table, &committer, None, &rows)
        };
        let batches: [Vec<DataFile>; 3] = std::array::from_fn(|_| (0..4).map(|_| new_file()).collect());
        let mut held = committer.lock();
        held.config.max_object_bytes = batches[0][0].size_bytes as usize * 3 / 2;
        // Each batch makes a cluster of about three files. The second is as large as the first, and is merged with it.
        let mut taken = Vec::new();
        for batch in &batches {
            held.commit(batch).unwrap();
            held.config.changes.sorted_file_cluster_bytes = Some(batch[0].size_bytes as usize * 40);
            let (replaced, added) = compacted(&table, &mut held);
            assert_eq!(replaced, 1);
            let rows: usize = added.iter().map(|add| texts_of(&table, add, "a").len()).sum();
            let texts: Vec<_> = added.iter().flat_map(|add| texts_of(&table, add, "a")).collect();
            assert!(
                added.len() > 1 && texts.is_sorted(),
                "in order from one file to the next"
            );
            taken.push(rows);
        }
        assert_eq!(taken, [4000, 8000, 4000]);
    }

    #[test]
    fn each_commit_to_a_table_that_keeps_in_commit_timestamps_comes_after_the_last() {
        let table = Table::new();
        let record = st(&[("a", DataType::Str)]);
        let first = table.open(&record, &[]).unwrap();
        assert_eq!(
            action(&table.commit(0).unwrap(), "commitInfo").get("inCommitTimestamp"),
            None
        );
        // Another writer enables the feature at a time ahead of this writer's clock.
        let ahead = now_millis() + 1_000_000_000;
        let mut meta = first.snapshot.metadata.clone();
        (meta.configuration).insert("delta.enableInCommitTimestamps".into(), "true".into());
        (meta.configuration).insert("delta.checkpointInterval".into(), "3".into());
        table.put(
            1,
            &[
                json!({"commitInfo": {"inCommitTimestamp": ahead}}),
                json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 7,
                                    "writerFeatures": ["inCommitTimestamp"]}}),
                json!({"metaData": meta}),
            ],
        );
        let first_action = |version: i64| {
            let actions = table.commit(version).unwrap();
            assert!(actions[0].get("commitInfo").is_some(), "{actions:?}");
            actions[0]["commitInfo"]["inCommitTimestamp"].clone()
        };

        let wider = st(&[("a", DataType::Str), ("b", DataType::I64)]);
        let mut committer = table.open(&wider, &[]).unwrap();
        assert_eq!(first_action(2), json!(ahead + 1));
        committer.commit(&[file(&committer, &[], &[], None)]).unwrap();
        assert_eq!(first_action(3), json!(ahead + 2));

        // Read from a checkpoint at its last version, the table still knows that commit's timestamp.
        checkpoint::write(&committer.log, &committer.snapshot, Compression::Snappy).unwrap();
        let mut again = table.open(&wider, &[]).unwrap();
        assert_eq!(again.snapshot.version, 3);
        again.commit(&[file(&again, &[], &[], None)]).unwrap();
        assert_eq!(first_action(4), json!(ahead + 3));
    }

    pub(super) fn str_col(pool: &mut BufferPool, vals: &[Option<&str>]) -> Column {
        let mut sb = StrBuilder::new(pool, VarType::Str, vals.len());
        sb.reserve(pool, vals.iter().flatten().map(|s| s.len()).sum());
        for v in vals {
            match v {
                Some(s) => sb.push(s.as_bytes()),
                None => sb.push_null(),
            }
        }
        sb.finish()
    }

    #[test]
    fn rows_partition_by_their_values_as_delta_writes_them() {
        let record = st(&[
            ("n", DataType::I64),
            ("host name", DataType::Str),
            ("ok", DataType::Bool),
            ("ts", DataType::DateTime),
        ]);
        let schema = new_schema(&record);
        let by = ["n", "host name", "ok", "ts"];
        let columns = partition_columns(&metadata(&schema, &[], &by), &schema).unwrap();
        let partitioner = DeltaPartitioner {
            defaults: vec![None; columns.len()],
            in_chunk: columns.iter().map(|c| vec![c.name.clone()]).collect(),
            columns: columns.clone(),
            unpartitioned_key_bytes: 0,
        };

        let mut pool = BufferPool::new();
        let mut n = Column::alloc(&mut pool, &DataType::I64, 2);
        n.i64_mut().unwrap().values.copy_from_slice(&[34, 0]);
        n.i64_mut().unwrap().validity.set_valid(1, false);
        let host = str_col(&mut pool, &[Some("a b/c%"), None]);
        let mut ok = Column::alloc(&mut pool, &DataType::Bool, 2);
        ok.bool_mut().unwrap().values[0] = 0b01;
        ok.bool_mut().unwrap().validity.set_valid(1, false);
        let mut ts = Column::alloc(&mut pool, &DataType::DateTime, 2);
        ts.datetime_mut()
            .unwrap()
            .values
            .copy_from_slice(&[SPEC_TIME + 123_456, 0]);
        ts.datetime_mut().unwrap().validity.set_valid(1, false);
        let file_schema = crate::io::parquet::Schema::new(&record).unwrap();
        let chunk = {
            let view = RecordView::from_named([("n", &n), ("host name", &host), ("ok", &ok), ("ts", &ts)]);
            Arc::new(Chunk::cut(&file_schema, &[(&view, &[0, 1])], 0, &mut pool))
        };
        for c in [n, host, ok, ts] {
            c.reclaim(&mut pool);
        }
        let row = |row| OwnedRecord {
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            ..Default::default()
        };
        let p = |name| physical(&schema, name);

        let full = partitioner.partition(&row(0)).unwrap();
        assert_eq!(
            full.path,
            [
                "n=34",
                "host+name=a+b%2Fc%25",
                "ok=true",
                "ts=2017-11-16T22%3A31%3A08.123456Z"
            ]
        );
        assert_eq!(
            full.values,
            [
                (p("n"), "34".to_string()),
                (p("host name"), "a b/c%".to_string()),
                (p("ok"), "true".to_string()),
                (p("ts"), "2017-11-16T22:31:08.123456Z".to_string()),
            ]
        );
        let nulls = partitioner.partition(&row(1)).unwrap();
        assert_eq!(
            nulls.path,
            [
                "n=__HIVE_DEFAULT_PARTITION__",
                "host+name=__HIVE_DEFAULT_PARTITION__",
                "ok=__HIVE_DEFAULT_PARTITION__",
                "ts=__HIVE_DEFAULT_PARTITION__"
            ]
        );
        assert!(nulls.values.iter().all(|(_, v)| v.is_empty()), "{:?}", nulls.values);

        let near_full = DeltaPartitioner {
            defaults: vec![None; columns.len()],
            in_chunk: columns.iter().map(|c| vec![c.name.clone()]).collect(),
            columns,
            unpartitioned_key_bytes: 1000,
        };
        let why = near_full.partition(&row(0)).unwrap_err();
        assert!(why.contains("past the 1024 a key may hold"), "{why}");

        let unpartitioned = DeltaPartitioner {
            columns: Vec::new(),
            in_chunk: Vec::new(),
            defaults: Vec::new(),
            unpartitioned_key_bytes: 0,
        }
        .partition(&OwnedRecord::default())
        .unwrap();
        assert_eq!(unpartitioned.path, Vec::<String>::new());
        assert_eq!(unpartitioned.values, Vec::<(String, String)>::new());
    }

    #[test]
    fn a_size_reads_as_delta_writes_one() {
        assert_eq!(size_bytes("104857600"), Some(104_857_600));
        assert_eq!(size_bytes("100mb"), Some(100 << 20));
        assert_eq!(size_bytes(" 1 GB "), Some(1 << 30));
        for nothing in ["", "0", "mb", "1tb", "-5", "1.5mb"] {
            assert_eq!(size_bytes(nothing), None, "{nothing:?}");
        }
    }

    #[test]
    fn an_add_path_is_a_uri_path() {
        assert_eq!(uri_path("h=a+b%2F c/x.parquet"), "h=a%2Bb%252F%20c/x.parquet");
        assert_eq!(uri_path("Az09.-_~/="), "Az09.-_~/=");
    }

    #[test]
    fn a_timestamp_is_iso_8601_in_utc_to_the_digits_asked() {
        assert_eq!(timestamp(SPEC_TIME + 123_456, 6), "2017-11-16T22:31:08.123456Z");
        assert_eq!(timestamp(SPEC_TIME + 123_456, 3), "2017-11-16T22:31:08.123Z");
        assert_eq!(timestamp(-1, 6), "1969-12-31T23:59:59.999999Z");
        assert_eq!(wall_clock(SPEC_TIME + 123_456, 6, ' '), "2017-11-16 22:31:08.123456");
    }

    /// A partition's empty value reads as null, so a row whose value is empty in a partition column that is not
    /// nullable is refused.
    #[test]
    fn an_empty_value_of_a_partition_column_that_is_not_nullable_is_refused() {
        let record = st(&[("host", DataType::Str)]);
        let mut schema = new_schema(&record);
        let columns = |schema: &StructType| partition_columns(&metadata(schema, &[], &["host"]), schema).unwrap();
        let partitioner = |columns: Vec<PartitionColumn>| DeltaPartitioner {
            defaults: vec![None],
            in_chunk: vec![vec!["host".to_string()]],
            columns,
            unpartitioned_key_bytes: 0,
        };
        let mut pool = BufferPool::new();
        let host = str_col(&mut pool, &[Some("a"), Some("")]);
        let file_schema = crate::io::parquet::Schema::new(&record).unwrap();
        let chunk = {
            let view = RecordView::from_named([("host", &host)]);
            Arc::new(Chunk::cut(&file_schema, &[(&view, &[0, 1])], 0, &mut pool))
        };
        host.reclaim(&mut pool);
        let row = |row| OwnedRecord {
            columns: Some(Columns {
                chunk: chunk.clone(),
                row,
            }),
            ..Default::default()
        };
        let nullable = partitioner(columns(&schema));
        assert_eq!(
            nullable.partition(&row(1)).unwrap().path,
            [format!("host={NULL_PARTITION}")]
        );

        schema.fields[0].nullable = false;
        let required = partitioner(columns(&schema));
        assert_eq!(required.partition(&row(0)).unwrap().path, ["host=a"]);
        assert_eq!(
            required.partition(&row(1)).unwrap_err(),
            "host is empty. Delta reads an empty partition value as null, which the table's column cannot hold."
        );
    }

    #[test]
    fn a_partition_value_is_written_as_its_columns_type() {
        assert_eq!(partition_text(&Literal::Double(0.1f32 as f64), &Kind::Float), "0.1");
        assert_eq!(partition_text(&Literal::Double(0.1), &Kind::Double), "0.1");
        assert_eq!(
            partition_text(&Literal::Double(f64::NEG_INFINITY), &Kind::Float),
            "-Infinity"
        );
        assert_eq!(
            partition_text(&Literal::Micros(SPEC_TIME), &Kind::Timestamp),
            "2017-11-16 22:31:08.000000"
        );
        assert_eq!(
            partition_text(&Literal::Micros(SPEC_TIME), &Kind::Timestamptz),
            "2017-11-16T22:31:08.000000Z"
        );
    }

    /// `{ts, host, msg, n, ok, http: {status}, tags: [str]}` and a footer of two rows of it, by physical names.
    fn stats_file() -> (StructType, Arc<ParquetMetaData>) {
        let record = st(&[
            ("ts", DataType::DateTime),
            ("host", DataType::Str),
            ("msg", DataType::Str),
            ("n", DataType::I64),
            ("ok", DataType::Bool),
            ("http", st(&[("status", DataType::I64)])),
            ("tags", DataType::Array(Box::new(DataType::Str))),
        ]);
        let schema = new_schema(&record);
        let p = |name| physical(&schema, name);
        let Type::Struct(http) = &schema.fields[5].data_type else {
            panic!("http is a struct")
        };
        let status = Field::new(physical(http, "status"), Arrow::Int64, true);
        let element = Arc::new(Field::new("element", Arrow::Utf8, true));
        let mut tags = ListBuilder::new(StringBuilder::new()).with_field(element.clone());
        tags.values().append_value("x");
        tags.append(true);
        tags.append(true);
        let fields = vec![
            Field::new(
                p("ts"),
                Arrow::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new(p("host"), Arrow::Utf8, true),
            Field::new(p("msg"), Arrow::Utf8, true),
            Field::new(p("n"), Arrow::Int64, true),
            Field::new(p("ok"), Arrow::Boolean, true),
            Field::new(p("http"), Arrow::Struct(Fields::from(vec![status.clone()])), true),
            Field::new(p("tags"), Arrow::List(element), true),
        ];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(vec![SPEC_TIME + 123_456, SPEC_TIME + 999]).with_timezone("UTC")),
            Arc::new(StringArray::from(vec!["b".to_string(), "a".repeat(40)])),
            Arc::new(StringArray::from(vec!["a".to_string(), "z".repeat(40)])),
            Arc::new(Int64Array::from(vec![Some(5), None])),
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(StructArray::new(
                Fields::from(vec![status]),
                vec![Arc::new(Int64Array::from(vec![200, 404])) as ArrayRef],
                None,
            )),
            Arc::new(tags.finish()),
        ];
        (schema, footer(fields, columns))
    }

    /// The statistics of `file`, in a table of `schema` and `metadata` ordered by `ordered`.
    fn stats_of(
        file: &ParquetMetaData,
        schema: &StructType,
        metadata: &Metadata,
        ordered: &[Vec<String>],
        rows: u64,
    ) -> Value {
        stats(file, schema, &stats_columns(schema, metadata, ordered), rows)
    }

    #[test]
    fn a_files_stats_hold_its_rows_null_counts_and_bounds_by_physical_names() {
        let (schema, file) = stats_file();
        let p = |name| physical(&schema, name);
        let Type::Struct(http) = &schema.fields[5].data_type else {
            panic!("http is a struct")
        };
        let status = physical(http, "status");

        let got = stats_of(&file, &schema, &metadata(&schema, &[], &[]), &[], 2);
        assert_eq!(
            got,
            json!({
                "numRecords": 2,
                "minValues": {
                    p("ts"): "2017-11-16T22:31:08.000Z",
                    p("host"): "a".repeat(32),
                    p("msg"): "a",
                    p("n"): 5,
                    p("http"): {status.clone(): 200},
                },
                "maxValues": {
                    p("ts"): "2017-11-16T22:31:08.123Z",
                    p("host"): "b",
                    p("msg"): format!("{}{{", "z".repeat(31)),
                    p("n"): 5,
                    p("http"): {status.clone(): 404},
                },
                "nullCount": {
                    p("ts"): 0,
                    p("host"): 0,
                    p("msg"): 0,
                    p("n"): 1,
                    p("ok"): 0,
                    p("http"): {status: 0},
                },
            })
        );
    }

    #[test]
    fn a_files_stats_have_bounds_for_exactly_the_types_that_has_bounds_names() {
        let at = TimestampMicrosecondArray::from(vec![SPEC_TIME]).with_timezone("UTC");
        let columns: Vec<(DataType, ArrayRef)> = vec![
            (DataType::Bool, Arc::new(BooleanArray::from(vec![true]))),
            (DataType::I64, Arc::new(Int64Array::from(vec![1]))),
            (DataType::Duration, Arc::new(Int64Array::from(vec![1]))),
            (DataType::F64, Arc::new(Float64Array::from(vec![1.5]))),
            (DataType::DateTime, Arc::new(at)),
            (DataType::Str, Arc::new(StringArray::from(vec!["a"]))),
            (DataType::Bytes, Arc::new(BinaryArray::from(vec![&b"a"[..]]))),
        ];
        for (ty, column) in columns {
            let schema = new_schema(&st(&[("c", ty.clone())]));
            let name = physical(&schema, "c");
            let file = footer(vec![Field::new(&name, column.data_type().clone(), true)], vec![column]);
            let stats = stats_of(&file, &schema, &metadata(&schema, &[], &[]), &[], 1);
            for bounds in ["minValues", "maxValues"] {
                let has = stats[bounds].get(&name).is_some();
                assert_eq!(has, schema::has_bounds(schema::primitive(&ty)), "{ty:?}: {stats}");
            }
        }
    }

    #[test]
    fn a_variants_stats_are_its_null_count_and_the_bounds_of_its_shredded_keys() {
        use crate::io::table::tests::{encoded, read_bounds, variant_file};

        let mut schema = new_schema(&st(&[("doc", DataType::Variant)]));
        schema.fields[0].data_type = Type::Primitive(schema::VARIANT.to_string());
        let name = physical(&schema, "doc");
        let field = Field::new(&name, crate::io::parquet::variant_group(), true);
        let rows = encoded(&[r#"{"n": 5, "s": "b"}"#, r#"{"n": 1, "s": "a"}"#]);
        let file = variant_file(field, &[], &rows, 100);

        let stats = stats_of(&file, &schema, &metadata(&schema, &[], &[]), &[], 2);

        assert_eq!(stats["nullCount"], json!({ &name: 0 }));
        let bounds = |of: &str| read_bounds(&checkpoint::z85(stats[of][&name].as_str().unwrap()).unwrap());
        let expected = |n: &str, s: &str| [("$['n']", n), ("$['s']", s)].map(|(k, v)| (k.to_string(), v.to_string()));
        assert_eq!(bounds("minValues"), expected("1", "\"a\"").into());
        assert_eq!(bounds("maxValues"), expected("5", "\"b\"").into());
    }

    #[test]
    fn a_long_strings_maximum_is_shortened_to_a_string_that_is_not_below_it() {
        let shortened = |text: &str, max| bound(&Kind::String, &crate::io::table::Bound::Bytes(text.into()), max);
        let long = "z".repeat(40);
        assert_eq!(shortened(&long, false), Some(json!("z".repeat(32))));
        assert_eq!(shortened(&long, true), Some(json!(format!("{}{{", "z".repeat(31)))));
        assert_eq!(shortened(&"z".repeat(32), true), Some(json!("z".repeat(32))));
        // The last character has none after it, so the one before it is raised.
        let last = format!("a{}", char::MAX.to_string().repeat(40));
        assert_eq!(shortened(&last, true), Some(json!("b")));
        assert_eq!(shortened(&char::MAX.to_string().repeat(40), true), None);
    }

    #[test]
    fn only_the_tables_indexed_columns_take_stats() {
        let (schema, file) = stats_file();
        let p = |name| physical(&schema, name);
        let meta = metadata(&schema, &[("delta.dataSkippingNumIndexedCols", "2")], &[]);
        let got = stats_of(&file, &schema, &meta, &[], 2);
        assert_eq!(got["nullCount"], json!({p("ts"): 0, p("host"): 0}));
        assert_eq!(
            got["minValues"],
            json!({p("ts"): "2017-11-16T22:31:08.000Z", p("host"): "a".repeat(32)})
        );
    }

    #[test]
    fn the_indexed_columns_are_the_tables_first_whatever_the_files_order() {
        let (mut schema, file) = stats_file();
        let p = |schema: &StructType, name| physical(schema, name);
        // The table's first column is one the file holds last, and its second one the file does not hold.
        let n = schema.fields.remove(3);
        schema.fields.insert(0, n);
        schema.fields.insert(
            1,
            StructField {
                name: "absent".into(),
                data_type: Type::Primitive("long".into()),
                nullable: true,
                metadata: Map::new(),
            },
        );
        let meta = metadata(&schema, &[("delta.dataSkippingNumIndexedCols", "3")], &[]);
        let got = stats_of(&file, &schema, &meta, &[], 2);
        assert_eq!(got["nullCount"], json!({p(&schema, "n"): 1, p(&schema, "ts"): 0}));
    }

    #[test]
    fn a_clustering_column_takes_stats_past_the_indexed_ones() {
        let (schema, file) = stats_file();
        let p = |name| physical(&schema, name);
        let meta = metadata(&schema, &[("delta.dataSkippingNumIndexedCols", "1")], &[]);
        let got = stats_of(&file, &schema, &meta, &[vec![p("n")]], 2);
        assert_eq!(got["nullCount"], json!({p("ts"): 0, p("n"): 1}));
    }

    #[test]
    fn a_partition_column_takes_no_stats_nor_an_indexed_place() {
        let (schema, file) = stats_file();
        let p = |name| physical(&schema, name);
        let meta = metadata(&schema, &[("delta.dataSkippingNumIndexedCols", "2")], &["host"]);
        let got = stats_of(&file, &schema, &meta, &[], 2);
        assert_eq!(got["nullCount"], json!({p("ts"): 0, p("msg"): 0}));
    }
}

#[cfg(test)]
#[path = "fuzz.rs"]
mod fuzz;
