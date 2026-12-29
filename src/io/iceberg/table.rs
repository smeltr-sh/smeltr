//! The Iceberg destination: the file destination writing the table's Parquet files, and the committer that records
//! them as the table's next snapshot.
//!
//! ```mermaid
//! sequenceDiagram
//!   participant D as destination start
//!   participant W as writer thread
//!   participant S as object store
//!   participant C as catalog
//!   D->>C: load the table, or create it from the record
//!   D->>C: add the record's new columns, before any file
//!   W->>S: data files, under data/
//!   W->>S: manifest, the parent's small manifests merged, manifest list
//!   W->>C: add-snapshot, asserting main is still the parent
//!   C-->>W: committed, 409: reload and commit again, or lost: look for it before the next commit
//! ```
//!
//! A table is written in S3, or a store that speaks its API, in Google Cloud Storage or in Azure Blob Storage, as its
//! location says. Storage is signed with what the destination names, else with what the catalog vends, renewed before
//! it expires, else with the host's credentials.

use crate::core::time::now_millis;
use crate::format::bytes_text::BytesForm;
use crate::sync::Mutex;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ::parquet::file::properties::{
    DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT, DEFAULT_PAGE_SIZE, DEFAULT_WRITE_BATCH_SIZE, EnabledStatistics,
    WriterProperties, WriterVersion,
};
use ::parquet::schema::types::ColumnPath;
use object_store::aws::AwsCredential;
use object_store::azure::AzureCredential;
use object_store::client::HttpRequestBody;
use object_store::gcp::GcpCredential;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use super::catalog::{Auth, Catalog, Loaded, Requirement, Signer, StorageCredential, Update};
use super::expiry::{Expiry, gc_enabled};
use super::manifest::{self, DataFileEntry, FileContent, ManifestFile, Metrics, Status};
use super::metadata::{
    FIRST_PARTITION_ID, FORMAT_VERSION, FORMAT_VERSIONS, Literal, MAIN, NestedField, PartitionField, PartitionSpec,
    Primitive, ROW_LINEAGE_VERSION, Schema, Snapshot, SnapshotRef, TableMetadata, Transform, Type, describe,
};
use super::puffin;
use super::read::{Files, REQUESTS_AT_ONCE, ReadFailure};
use super::schema::{NAME_MAPPING, name_mapping, parquet_annotations, table_schema, with_field_ids};
use super::sort;
use super::statistics;
use super::transform::{
    TablePartitioner, literal_of, murmur3_x86_32, partition_name, partition_path, partition_term, result_type,
};
use crate::core::column::DataType;
use crate::io::compact::longest_name;
use crate::io::files::{
    Ask, CommitError, Committer, DataFile, FileConfig, FileDestination, Layout, ParquetFormat, Partition, Refused,
    Retry, Tables, Target, Writes, wait_each,
};
use crate::io::gzip::{Inflating, Wrap};
use crate::io::objects::{self, Credentials, Location, Objects, RENEW_BEFORE, S3_SCHEMES, Signing, Store};
use crate::io::parquet;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{
    AwsSignIn, CatalogSignIn, Compression, DestinationConfig, IcebergDestinationConfig, IcebergTable, Records,
    S3Access, Tls, WrittenRecord,
};
use crate::io::sort::curve::Day;
use crate::io::sort::{Asked, SortOrder, log_asked};
use crate::io::table::{
    Listed, Maintain, Maintenance, NOT_CREATED, ROW_GROUPS, TableKey, log_commented, not_evolved, sweep,
};
use crate::io::vended::{self, Credential};
use crate::io::writers::{WriterId, Writers};
use crate::io::{IoError, ListedColumns};
use crate::memory_bank::{MemoryAccount, MemoryGrant};
use crate::plan::config::OtherKeys;

/// The keys a catalog vends S3 credentials under (Iceberg's S3FileIOProperties).
const ACCESS_KEY_ID: &str = "s3.access-key-id";
const SECRET_ACCESS_KEY: &str = "s3.secret-access-key";
const SESSION_TOKEN: &str = "s3.session-token";
const EXPIRES_AT_MS: &str = "s3.session-token-expires-at-ms";

/// The keys a catalog vends an Azure SAS token under, each followed by the account's address (Iceberg's
/// AzureProperties).
const SAS_TOKEN: &str = "adls.sas-token.";
const SAS_TOKEN_EXPIRES_AT_MS: &str = "adls.sas-token-expires-at-ms.";

/// The keys a catalog vends a Google Cloud OAuth token under (Iceberg's GCPProperties).
const OAUTH2_TOKEN: &str = "gcs.oauth2.token";
const OAUTH2_TOKEN_EXPIRES_AT: &str = "gcs.oauth2.token-expires-at";

/// How long vended credentials that name no expiry are kept before they are asked for again: an STS session's
/// shortest life is 15 minutes.
const UNDATED_LIFE: Duration = Duration::from_secs(15 * 60);

/// Returns why the table is refused: the record writes its `unknown` columns at `paths`, and `evolve schema` is off.
fn not_typed(paths: &[String]) -> String {
    format!(
        "the table's `unknown` columns the record writes: {}. `evolve schema` is off, so remove those fields from the \
         pipeline, give the columns a type in the table, or turn on `evolve schema`",
        paths.join(", ")
    )
}

/// Returns the destination `config` names, writing its default table and any other a row names, each opened when the
/// first row for it arrives, for that row's record type. `Err` when the catalog cannot be signed in to; a restart
/// tries again.
pub(crate) fn destination(
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    records: Option<&Records>,
    secrets: &HeldSecrets,
) -> Result<FileDestination, IoError> {
    let runtime = objects::runtime()?;
    // One sign-in for every table the destination opens.
    let signed_in = catalog(
        &config.table,
        "the iceberg destination",
        d.tls.as_ref(),
        d.stall_after,
        secrets,
        &runtime,
    )?;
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
            config.table.name = table.to_string();
            config.listed = listed.clone();
            config.comment = comment;
            target(&config, &d, &account, record, &secrets, &runtime, &signed_in)
        }
    };
    let tables = Tables {
        default: config.table.name.clone(),
        records: records.cloned().unwrap_or_default(),
        sort_order: config.sort_order.clone(),
        open: Box::new(open),
    };
    let files = FileConfig::new(d, config.file_interval, config.in_flight);
    Ok(FileDestination::new(
        "iceberg",
        &d.name,
        files,
        Writes::Tables(tables),
        runtime,
        account.clone(),
    ))
}

/// The table `config` names, through clients signed in as `signed_in` is. It is loaded, or created from `record` when
/// missing, and the record's new columns are added to it before any file is written. A rejection is a table the
/// destination cannot write as it is set up; any other error is transient.
fn target(
    config: &IcebergDestinationConfig,
    d: &DestinationConfig,
    account: &Arc<crate::memory_bank::MemoryAccount>,
    written: &WrittenRecord,
    secrets: &HeldSecrets,
    runtime: &Arc<tokio::runtime::Runtime>,
    signed_in: &Catalog,
) -> Result<Target, IoError> {
    let refused = |why: String| IoError::rejected(format!("iceberg table {}: {why}", config.table.name));
    let record = &written.record;
    let mut catalog = signed_in.another();
    let loaded = load_or_create(&mut catalog, &d.name, config, record)?;
    let (target, committer) = evolve(
        &mut catalog,
        &d.name,
        config,
        record,
        loaded,
        |catalog, loaded, schema| {
            let (tls, stall_after) = (d.tls.as_ref(), d.stall_after);
            let (_, store) = opened(&config.table, &loaded, signed_in, tls, stall_after, secrets, runtime)?;
            let objects = Objects {
                store: store.clone(),
                runtime: runtime.clone(),
                stall_after,
                memory: account.clone(),
            };
            let committer = IcebergCommitter::new(catalog, d, config, loaded, schema, objects).map_err(refused)?;
            assemble(config, record, committer, store)
        },
    )?;
    committer.lock().describe(&written.schemas);
    Ok(target)
}

/// The location of `table`, which the catalog `signed_in` is a client of gave as `loaded`, and the store it is in.
pub(super) fn opened(
    table: &IcebergTable,
    loaded: &Loaded,
    signed_in: &Catalog,
    tls: Option<&Tls>,
    stall_after: Duration,
    secrets: &HeldSecrets,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<(Location, Arc<dyn ObjectStore>), IoError> {
    let refused = |why: String| IoError::rejected(format!("iceberg table {}: {why}", table.name));
    let (location, data, meta) = places(&loaded.metadata).map_err(refused)?;
    let (access, credentials) = storage(table, &loaded.config, &loaded.storage_credentials, &data, &meta, || {
        Ok(signed_in.another())
    })?;
    let grant = credentials.map(|credentials| objects::CatalogGrant {
        credentials,
        access_point: None,
    });
    let store = location.open(&access, grant, tls, stall_after, secrets, runtime)?;
    Ok((location, store))
}

/// The table `committer` commits to, `record`'s rows written into `store`, and the committer the two share.
fn assemble(
    config: &IcebergDestinationConfig,
    record: &DataType,
    committer: IcebergCommitter,
    store: Arc<dyn ObjectStore>,
) -> Result<(Target, Arc<Mutex<IcebergCommitter>>), IoError> {
    let refused = |why: String| IoError::rejected(format!("iceberg table {}: {why}", config.table.name));
    let settings = WriteSettings::of(&committer.fit.metadata.properties, config);
    let committer = Arc::new(Mutex::new(committer));
    let layout = layout(&committer, record, config).map_err(refused)?;
    let ask: Ask = Box::new({
        let (table, config) = (committer.clone(), config.clone());
        move |listed, format| {
            let mut held = table.lock();
            held.ask(listed);
            let options = WriteSettings::of(&held.fit.metadata.properties, &config).options;
            format.set_options(options, Some(held.fit.order.clone()));
        }
    });
    let files = Box::new(committer.clone());
    let target = Target::new(layout, store, files, settings.file_bytes).asking(ask);
    Ok((target, committer))
}

/// Returns how `record`'s rows become files of the table, as it was last read.
fn layout(
    table: &Arc<Mutex<IcebergCommitter>>,
    record: &DataType,
    config: &IcebergDestinationConfig,
) -> Result<Layout, String> {
    let held = table.lock();
    let partitioner = TablePartitioner::new(&held.fit.spec, &held.fit.schema)?.reading(record, &config.other_keys);
    let options = WriteSettings::of(&held.fit.metadata.properties, config).options;
    drop(held);
    let format = match config.other_keys {
        OtherKeys::Each => {
            let (table, config, route) = (table.clone(), config.clone(), record.clone());
            let widen = move |_: usize, widened: &DataType| table.lock().widen(&config, &route, widened);
            ParquetFormat::widening(&[record], Box::new(widen), options)
        }
        _ => {
            let schema = parquet::Schema::route(record).and_then(|s| s.with_other_keys(&config.other_keys));
            ParquetFormat::new(vec![table.lock().file_schema(schema?)?], options)
        }
    };
    Ok(Layout {
        format: Arc::new(format),
        partitioner: Arc::new(partitioner),
    })
}

/// A client of the catalog `table` is in, signed in as it says for `owner`, each of its calls bounded by half of
/// `stall_after`. An AWS signature is made on `runtime`.
pub(super) fn catalog(
    table: &IcebergTable,
    owner: &str,
    tls: Option<&Tls>,
    stall_after: Duration,
    secrets: &HeldSecrets,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Result<Catalog, IoError> {
    let auth = match &table.sign_in {
        CatalogSignIn::None => Auth::None,
        CatalogSignIn::Bearer(token) => Auth::Bearer(crate::io::held(secrets, token, owner, "token")?),
        CatalogSignIn::ClientCredentials {
            token_url,
            client_id,
            client_secret,
            scope,
        } => Auth::ClientCredentials {
            token_url: token_url.clone(),
            client_id: client_id.clone(),
            client_secret: crate::io::held(secrets, client_secret, owner, "client secret")?,
            scope: scope.clone(),
        },
        CatalogSignIn::SigV4 { signing_name } => {
            let mut access = table.storage.clone().unwrap_or_default();
            // A signature for another region than the catalog's is refused, whatever region storage is in.
            if let Some(region) = signing_region(&table.catalog) {
                access.region = Some(region);
            }
            Auth::Signed(Arc::new(AwsSigner {
                service: objects::Aws::new(&access, tls, secrets, runtime)?.service(signing_name),
                runtime: runtime.clone(),
                within: stall_after / 2,
            }))
        }
    };
    let agent = crate::io::http::agent(crate::io::http::agent_config(tls, secrets)?);
    Ok(Catalog::new(
        table.catalog.clone(),
        table.warehouse.clone(),
        auth,
        agent,
        stall_after,
    ))
}

/// The region an AWS service's own address names: `eu-west-1` for `https://glue.eu-west-1.amazonaws.com/iceberg`,
/// `us-gov-west-1` for `glue-fips.us-gov-west-1.amazonaws.com`. `None` for any other address.
pub(crate) fn signing_region(url: &str) -> Option<String> {
    let host = reqwest::Url::parse(url.trim()).ok()?.host_str()?.to_ascii_lowercase();
    let labels: Vec<&str> = host.split('.').collect();
    let aws = labels.iter().position(|l| *l == "amazonaws")?;
    let region = labels.get(aws.checked_sub(1)?)?;
    // A region is letters, then a number: `us-east-1`, `us-gov-west-1`.
    (aws >= 2 && region.contains('-') && region.ends_with(|c: char| c.is_ascii_digit())).then(|| region.to_string())
}

/// Signs catalog calls as AWS signs calls to its own services, `glue` or `s3tables`.
struct AwsSigner {
    service: objects::AwsService,
    runtime: Arc<tokio::runtime::Runtime>,
    /// How long a signature may take, credentials fetched from the host or STS included: a catalog call's budget.
    within: Duration,
}

impl Signer for AwsSigner {
    fn sign(&self, method: &str, url: &str, body: &[u8]) -> Result<Vec<(String, String)>, String> {
        let mut request = http::Request::builder()
            .method(method)
            .uri(url)
            .body(HttpRequestBody::from(body.to_vec()))
            .map_err(|e| e.to_string())?;
        // Called from the writer's thread and from a renewal on the runtime's blocking pool, never from a task.
        self.runtime
            .handle()
            // The timer is made on the runtime, which its clock belongs to.
            .block_on(async { tokio::time::timeout(self.within, self.service.sign(&mut request)).await })
            .map_err(|_| format!("no AWS credentials to sign with after {:?}", self.within))??;
        Ok(request
            .headers()
            .iter()
            .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_string())))
            .collect())
    }
}

/// The table, created from `record` when missing. Err when it does not fit (`fits`).
fn load_or_create(
    catalog: &mut Catalog,
    subject: &str,
    config: &IcebergDestinationConfig,
    record: &DataType,
) -> Result<Loaded, IoError> {
    let refused = |why: String| IoError::rejected(format!("iceberg table {}: {why}", config.table.name));
    let loaded = match catalog.load_table(&config.table.namespace, &config.table.name)? {
        Some(loaded) => loaded,
        None if config.changes.auto_create => create(catalog, subject, config, record)?,
        None => return Err(refused(NOT_CREATED.into())),
    };
    fits(&loaded.metadata, config).map_err(refused)?;
    Ok(loaded)
}

/// Err when smeltr supports no table like `table`, which `named` names: of a format version it does not know, or
/// encrypted. `done` is what its caller does with a table, "read" or "written".
pub(super) fn supported(table: &TableMetadata, named: &IcebergTable, done: &str) -> Result<(), String> {
    // A version 1 table upgrades in place, no file rewritten.
    if table.format_version == 1 {
        return Err(format!(
            "it is of format version 1, and versions {FORMAT_VERSION} and {ROW_LINEAGE_VERSION} are {done}; upgrade it \
             in place in Spark with ALTER TABLE {}.{} SET TBLPROPERTIES ('format-version'='{FORMAT_VERSION}')",
            named.namespace.join("."),
            named.name
        ));
    }
    if !FORMAT_VERSIONS.contains(&table.format_version) {
        return Err(format!(
            "it is of format version {}, and versions {FORMAT_VERSION} and {ROW_LINEAGE_VERSION} are {done}",
            table.format_version
        ));
    }
    // An encrypted table's manifests carry key metadata, which smeltr neither makes, keeps nor reads.
    let keys = table.other.get("encryption-keys").and_then(|k| k.as_array());
    if table.properties.contains_key("encryption.key-id") || keys.is_some_and(|k| !k.is_empty()) {
        return Err(format!("it is encrypted, and an encrypted table is not {done}"));
    }
    Ok(())
}

/// Err when this writer cannot write the table `table` describes: it is not `supported`, or is partitioned by a
/// transform of several columns.
fn fits(table: &TableMetadata, config: &IcebergDestinationConfig) -> Result<(), String> {
    supported(table, &config.table, "written")?;
    // A version 3 transform of several columns has no source column of its own to partition by.
    let spec = table.spec().into_iter().flat_map(|s| &s.fields);
    if let Some(field) = spec
        .into_iter()
        .find(|f| f.source_ids.as_ref().is_some_and(|ids| ids.len() > 1))
    {
        return Err(format!(
            "its partition field {} is a transform of several columns, and only a transform of one column is written",
            field.name
        ));
    }
    Ok(())
}

/// How the table asks its data files written, as its `write.*` properties say; what they leave unsaid is the
/// destination's config, or Iceberg's own default where the config has no say.
struct WriteSettings {
    options: WriterProperties,
    /// How many of a file's first rows the shredded keys are chosen from; `None` when variants are written whole.
    shred_by: Option<usize>,
    row_groups: parquet::RowGroups,
    file_bytes: usize,
}

/// Iceberg's default for `write.parquet.bloom-filter-fpp.column.*`, used when a table sets none
/// (https://iceberg.apache.org/docs/latest/configuration/#write-properties).
const BLOOM_FILTER_FPP: f64 = 0.01;

/// Iceberg's default for `write.parquet.bloom-filter-max-bytes`, used when a table sets none
/// (https://iceberg.apache.org/docs/latest/configuration/#write-properties).
const BLOOM_FILTER_MAX_BYTES: usize = 1 << 20;

/// The most columns whose distinct values a data file sketches. Each costs the file's writer up to
/// [`crate::io::sketch::SKETCH_BYTES`] of memory while the file is open, and adds a blob to the table's statistics at
/// each commit.
const SKETCHED_COLUMNS: usize = 100;

/// Iceberg's default for `write.parquet.dict-size-bytes`, used when a table sets none
/// (https://iceberg.apache.org/docs/latest/configuration/#write-properties).
const DICT_SIZE_BYTES: usize = 2 << 20;

const FORMAT: &str = "write.format.default";
const CODEC: &str = "write.parquet.compression-codec";
const LEVEL: &str = "write.parquet.compression-level";
const BLOOM_FILTER: &str = "write.parquet.bloom-filter-enabled.column.";
const DICTIONARY: &str = "write.parquet.dict-encoding-enabled.column.";
const STATISTICS: &str = "write.parquet.stats-enabled.column.";
const DELETE_AFTER_COMMIT: &str = "write.metadata.delete-after-commit.enabled";

impl WriteSettings {
    fn of(properties: &BTreeMap<String, String>, config: &IcebergDestinationConfig) -> WriteSettings {
        let property = |key: &str| properties.get(key).map(String::as_str);
        let positive = |key: &str| property(key).and_then(|v| v.parse::<usize>().ok()).filter(|&n| n > 0);
        let path = |column: &str| ColumnPath::new(column.split('.').map(str::to_string).collect());
        let codec = parquet::codec(property(CODEC), config.compression).unwrap_or(config.compression);
        let max_bytes = positive("write.parquet.bloom-filter-max-bytes").unwrap_or(BLOOM_FILTER_MAX_BYTES);
        let row_group_bytes = positive("write.parquet.row-group-size-bytes").unwrap_or(ROW_GROUPS.bytes);
        let level = property(LEVEL).and_then(|v| v.parse().ok());
        let page_bytes = positive("write.parquet.page-size-bytes").unwrap_or(DEFAULT_PAGE_SIZE);
        let dictionary_bytes = positive("write.parquet.dict-size-bytes").unwrap_or(DICT_SIZE_BYTES);
        let page_rows = positive("write.parquet.page-row-limit").unwrap_or(DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT);
        let version = match property("write.parquet.page-version") {
            Some(v) if v.eq_ignore_ascii_case("v2") => WriterVersion::PARQUET_2_0,
            _ => WriterVersion::PARQUET_1_0,
        };
        let mut options = parquet::properties(codec, level)
            .set_statistics_truncate_length(manifest::statistics_length(properties))
            // Neither a page nor a dictionary is larger than its row group, and zstd's memory is counted for the larger
            // of the two.
            .set_data_page_size_limit(page_bytes.min(row_group_bytes))
            .set_data_page_row_count_limit(page_rows)
            // The writer ends a page only between the batches in which it writes a column.
            .set_write_batch_size(page_rows.min(DEFAULT_WRITE_BATCH_SIZE))
            .set_dictionary_page_size_limit(dictionary_bytes.min(row_group_bytes))
            .set_writer_version(version);
        for (key, value) in properties {
            let on = value.eq_ignore_ascii_case("true");
            if let Some(column) = key.strip_prefix(BLOOM_FILTER).filter(|_| on) {
                let fpp = property(&format!("write.parquet.bloom-filter-fpp.column.{column}"))
                    .and_then(|v| v.parse::<f64>().ok())
                    .filter(|p| *p > 0.0 && *p < 1.0)
                    .unwrap_or(BLOOM_FILTER_FPP);
                let ndv = positive(&format!("write.parquet.bloom-filter-ndv.column.{column}"));
                options = options
                    .set_column_bloom_filter_enabled(path(column), true)
                    .set_column_bloom_filter_fpp(path(column), fpp)
                    .set_column_bloom_filter_max_ndv(path(column), bloom_ndv(ndv, fpp, max_bytes));
            } else if let Some(column) = key.strip_prefix(DICTIONARY) {
                options = options.set_column_dictionary_enabled(path(column), on);
            } else if let Some(column) = key.strip_prefix(STATISTICS).filter(|_| !on) {
                options = options.set_column_statistics_enabled(path(column), EnabledStatistics::None);
            }
        }
        WriteSettings {
            options: options.build(),
            shred_by: property("write.parquet.shred-variants")
                .filter(|v| v.eq_ignore_ascii_case("true"))
                .map(|_| positive("write.parquet.variant-inference-buffer-size").unwrap_or(parquet::SHRED_BY_ROWS)),
            row_groups: parquet::RowGroups {
                bytes: row_group_bytes,
                uncompressed: property("write.parquet.row-group-size-track-uncompressed")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")),
            },
            file_bytes: positive("write.target-file-size-bytes").unwrap_or(config.max_object_bytes),
        }
    }
}

/// Returns the distinct values a bloom filter at `fpp` is sized for: `asked`, or as many as fit in `max_bytes`,
/// whichever is fewer, as Iceberg caps a filter at `write.parquet.bloom-filter-max-bytes`. The parquet crate gives a
/// filter for `ndv` values -ndv / ln(1 - fpp^(1/8)) bytes, rounded up to a power of two and never under 32
/// (`Sbbf::new_with_ndv_fpp`); so the cap is the largest power of two within `max_bytes`, and the values are those that
/// fill it. A `max_bytes` under 32 still gets a filter of 32 bytes.
fn bloom_ndv(asked: Option<usize>, fpp: f64, max_bytes: usize) -> u64 {
    let cap = 1usize << max_bytes.ilog2();
    // `fpp` is in (0, 1), so the product is finite and positive; `as` rounds it down, and a cap that is a power of two
    // is exact as a float.
    let fits = (cap as f64 * -(1.0 - fpp.powf(1.0 / 8.0)).ln()) as u64;
    asked.map_or(fits, |n| (n as u64).min(fits))
}

/// The name Iceberg gives `codec`: librdkafka's, but for none.
fn codec_name(codec: Compression) -> &'static str {
    match codec {
        Compression::None => "uncompressed",
        codec => codec.as_property(),
    }
}

/// Returns the properties that ask for a bloom filter on each of `columns`.
fn filters_on(columns: &[String]) -> BTreeMap<String, String> {
    (columns.iter())
        .map(|column| (format!("{BLOOM_FILTER}{column}"), "true".to_string()))
        .collect()
}

/// Of the properties that ask for a bloom filter on each of `columns`, those `table` does not set.
fn missing_filters(table: &TableMetadata, columns: &[String]) -> BTreeMap<String, String> {
    (filters_on(columns).into_iter())
        .filter(|(key, _)| !table.properties.contains_key(key))
        .collect()
}

/// Creates the table with the record as its schema and `partitionBy` as its spec. A table another writer created
/// first is loaded instead.
fn create(
    catalog: &mut Catalog,
    subject: &str,
    config: &IcebergDestinationConfig,
    record: &DataType,
) -> Result<Loaded, IoError> {
    let refused = |why: String| IoError::rejected(format!("creating the iceberg table {}: {why}", config.table.name));
    let fresh = table_schema(record, &config.other_keys, None, 0, config.format_version).map_err(refused)?;
    let spec = spec_of(&config.partition_by, &fresh.schema).map_err(refused)?;
    // The rows that name the order may have a column that `record` lacks. The table is then created unsorted.
    let order = (config.listed.sort_order.as_ref()).and_then(|columns| sort::ascending(columns, &fresh.schema).ok());
    let mut properties = filters_on(&config.listed.bloom_filters);
    properties.extend([
        ("format-version".to_string(), config.format_version.to_string()),
        (FORMAT.to_string(), "parquet".to_string()),
        // So that every writer after this one writes as it does.
        (CODEC.to_string(), codec_name(config.compression).to_string()),
        // So that the catalog deletes the metadata files a commit leaves behind beyond the ones the table keeps.
        (DELETE_AFTER_COMMIT.to_string(), "true".to_string()),
    ]);
    // lz4 takes no level, but its codec carries 0. Writing that 0 would turn compression off if the table's codec later
    // became gzip.
    let level = config.compression.level().filter(|&level| level > 0);
    properties.extend(level.map(|level| (LEVEL.to_string(), level.to_string())));
    let created = catalog.create_table(
        &config.table.namespace,
        &config.table.name,
        &fresh.schema,
        &spec,
        order.as_ref(),
        &properties,
    )?;
    tracing::info!(name: "table_created", target: "destinations", destination = subject, table = %config.table.name, partition_by = config.partition_by.len(), "an Iceberg table was created with the pipeline's record as its schema");
    Ok(created)
}

/// Why a table created for `record` could not take `partitionBy` as its spec; `None` when it could. Compile asks for
/// it, so a save is refused whenever a creation would be. `None` too when the record makes no table at all, which
/// compile reports on its own.
pub(crate) fn partition_refusal(config: &IcebergDestinationConfig, record: &DataType) -> Option<String> {
    let fresh = table_schema(record, &config.other_keys, None, 0, config.format_version).ok()?;
    spec_of(&config.partition_by, &fresh.schema).err()
}

/// The partition spec `terms` make over `schema`, its fields numbered from [`FIRST_PARTITION_ID`]. Err when a term
/// names no primitive column of `schema`, or its transform cannot be applied to that column.
fn spec_of(terms: &[String], schema: &Schema) -> Result<PartitionSpec, String> {
    let fields = terms
        .iter()
        .zip(FIRST_PARTITION_ID..)
        .map(|(term, field_id)| {
            let (transform, path) = partition_term(term)?;
            let source = column_id(&schema.fields, &path)
                .ok_or_else(|| format!("`partition by` names {}, which the record lacks", path.join(".")))?;
            let Some(Type::Primitive(source_type)) = schema.field(source).map(|f| &f.field_type) else {
                return Err(format!(
                    "`partition by` term {term:?}: {} is no primitive column",
                    path.join(".")
                ));
            };
            result_type(&transform, source_type).map_err(|e| format!("`partition by` term {term:?}: {e}"))?;
            Ok(PartitionField {
                name: partition_name(&transform, &path),
                transform,
                source_id: source,
                source_ids: None,
                field_id,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(PartitionSpec { spec_id: 0, fields })
}

/// The id of the column at `path` among `fields`, through structs.
pub(super) fn column_id(fields: &[NestedField], path: &[String]) -> Option<i32> {
    let (first, rest) = path.split_first()?;
    let field = fields.iter().find(|f| &f.name == first)?;
    match (rest.is_empty(), &field.field_type) {
        (true, _) => Some(field.id),
        (false, Type::Struct(s)) => column_id(&s.fields, rest),
        (false, _) => None,
    }
}

const RESPECIFIED: &str = "another writer changed the table's partition spec";
const DROPPED: &str = "the table was dropped";
const REPLACED: &str =
    "the table was replaced by another table with the same name; the destination is opening the new table";

/// Adds the record's new columns to the table, and gives its `unknown` columns the record's types, so every file is
/// written with ids that the table has. Returns what `build` makes of the table and its schema for the record. Before
/// the table is changed, `build` is called for the table as the change would leave it. A table that `build` refuses is
/// left unchanged. Err when `build` refuses the table, when the table has a column of another type than the record's or
/// keeps changing, or when the catalog refuses the columns or cannot be reached.
fn evolve<T>(
    catalog: &mut Catalog,
    subject: &str,
    config: &IcebergDestinationConfig,
    record: &DataType,
    loaded: Loaded,
    build: impl Fn(Catalog, Loaded, Schema) -> Result<T, IoError>,
) -> Result<T, IoError> {
    let refused = |why: String| IoError::rejected(format!("iceberg table {}: {why}", config.table.name));
    let failed = |why: String| IoError::transient(format!("iceberg table {}: {why}", config.table.name));
    let mut retry = Retry::new(Instant::now(), catalog.stall_after());
    let mut landed = false;
    let mut read = Ok(loaded);
    loop {
        let mut loaded = match read {
            Ok(loaded) => loaded,
            // Another writer changed the table, or the change's answer was lost: the table as it is now says which.
            Err(error) => {
                let changing = format!(
                    "iceberg table {}: changing the schema for the record",
                    config.table.name
                );
                retry.again(error).map_err(|e| e.prefixed(&changing))?;
                // A refusal of this read is about the table, not about the record.
                read = load(catalog, &config.table).map_err(|e| CommitError::Transient(e.to_string()));
                continue;
            }
        };
        let table = &loaded.metadata;
        let current = table.schema();
        let mut evolution = table_schema(
            record,
            &config.other_keys,
            current,
            table.last_column_id,
            table.format_version,
        )
        .map_err(refused)?;
        if evolution.changed.is_empty() && evolution.typed.is_empty() {
            return build(catalog.clone(), loaded, evolution.schema);
        }
        if !config.changes.evolve_schema && !evolution.changed.is_empty() {
            return Err(refused(not_evolved(&evolution.changed)));
        }
        if !config.changes.evolve_schema {
            return Err(refused(not_typed(&evolution.typed)));
        }
        if landed {
            return Err(failed(
                "the catalog accepted the record's columns, but the table it sent back does not have them".into(),
            ));
        }
        evolution.schema.schema_id = table.next_schema_id();
        let mut planned = loaded.clone();
        planned.metadata.current_schema_id = evolution.schema.schema_id;
        planned.metadata.schemas.push(evolution.schema.clone());
        build(catalog.clone(), planned, evolution.schema.clone())?;
        let mut requirements = vec![
            Requirement::TableUuid(table.table_uuid.clone()),
            Requirement::LastAssignedFieldId(table.last_column_id),
        ];
        if let Some(current) = current {
            requirements.push(Requirement::CurrentSchemaId(current.schema_id));
        }
        let mapping = name_mapping(&table.properties, &evolution, table.last_column_id, &config.table.name);
        let mut updates = vec![
            Update::AddSchema {
                schema: evolution.schema,
                last_column_id: evolution.last_column_id,
            },
            Update::SetCurrentSchema(-1),
        ];
        updates.extend(mapping.map(|m| Update::SetProperties(BTreeMap::from([(NAME_MAPPING.to_string(), m)]))));
        let committed = catalog.commit(&config.table.namespace, &config.table.name, &requirements, &updates);
        read = committed.map(|committed| {
            tracing::info!(name: "schema_evolved", target: "destinations", destination = subject, table = %config.table.name, schema_id = committed.metadata.current_schema_id, "an Iceberg table's schema changed to take the route's record");
            loaded.metadata = committed.metadata;
            loaded.metadata_location = Some(committed.metadata_location);
            landed = true;
            loaded
        });
    }
}

/// The type of each partition field's values, and its transform, in the spec's order. A `void` field's source may
/// be a column since dropped from `schema`, whose type is then taken from the table's `earlier` schemas.
fn partition_types(
    spec: &PartitionSpec,
    schema: &Schema,
    earlier: &[Schema],
) -> Result<Vec<(Primitive, Transform)>, String> {
    spec.fields
        .iter()
        .map(|field| {
            let mut source = schema.field(field.source_id);
            // A void field never reads its source, so dropping that column leaves the field standing.
            if source.is_none() && field.transform == Transform::Void {
                source = earlier.iter().find_map(|s| s.field(field.source_id));
            }
            match source.map(|f| &f.field_type) {
                Some(Type::Primitive(source)) => Ok((result_type(&field.transform, source)?, field.transform.clone())),
                _ => Err(format!("the partition field {} has no primitive source", field.name)),
            }
        })
        .collect()
}

/// Where the table's storage is and what signs for it: what the destination names wins, then what the catalog says
/// for the table, then the host's. Err when the catalog vends credentials but none holds both `data`, where data
/// files go, and `meta`, where manifests go. `renewing` makes the catalog client that renews vended credentials,
/// asked only when the catalog vends them.
fn storage(
    table: &IcebergTable,
    table_config: &BTreeMap<String, String>,
    vended: &[StorageCredential],
    data: &Location,
    meta: &Location,
    renewing: impl FnOnce() -> Result<Catalog, IoError>,
) -> Result<(S3Access, Option<Credentials>), IoError> {
    let mut access = table.storage.clone().unwrap_or(S3Access {
        region: None,
        endpoint: None,
        auth_endpoint: None,
        sign_in: AwsSignIn::Host,
    });
    if access.endpoint.is_none()
        && matches!(data.store, Store::S3(_))
        && let Some(endpoint) = table_config.get("s3.endpoint")
    {
        // The catalog names this endpoint, not the admin, so plain HTTP off this host was never chosen.
        if crate::config_file::plain_off_this_host(endpoint) {
            return Err(IoError::transient(format!(
                "the catalog places the table's storage at {endpoint}, plain HTTP off this host"
            )));
        }
        access.endpoint = Some(endpoint.clone());
    }
    if access.region.is_none() {
        // A table is in its catalog's region unless the catalog says otherwise.
        access.region = ["client.region", "s3.region"]
            .iter()
            .find_map(|k| table_config.get(*k).cloned())
            .or_else(|| signing_region(&table.catalog));
    }
    if !matches!(access.sign_in, AwsSignIn::Host) {
        return Ok((access, None));
    }
    let (data, meta) = (data.clone(), meta.clone());
    let Some(first) = vended_credential(vended, table_config, &data, &meta)
        .map_err(|why| IoError::transient(format!("iceberg table {}: {why}", table.name)))?
    else {
        return Ok((access, None));
    };
    // The renewing catalog client is its own: a put may need fresh credentials while the committer waits on the
    // catalog.
    let catalog = Mutex::new(renewing()?);
    let (namespace, table) = (table.namespace.clone(), table.name.clone());
    let renew = move || {
        let mut catalog = catalog.lock();
        let found = match catalog.credentials(&namespace, &table).map_err(|e| e.to_string())? {
            Some(vended) if !vended.is_empty() => vended_credential(&vended, &BTreeMap::new(), &data, &meta)?,
            _ => {
                let loaded = catalog
                    .load_table(&namespace, &table)
                    .map_err(|e| e.to_string())?
                    .ok_or("the table is gone")?;
                vended_credential(&loaded.storage_credentials, &loaded.config, &data, &meta)?
            }
        };
        found.ok_or_else(|| "the catalog vended no credentials for the table's storage".to_string())
    };
    Ok((access, Some(vended::vended("the catalog".to_string(), first, renew))))
}

/// Returns the credentials the catalog vended for the table's `data` and `meta` locations, and when to renew them: from
/// the entry whose prefix is the longest that holds both (`s3`, `s3a` and `s3n` count as one), else from the table's
/// config when it vended none. `None` when it vended no keys; `Err` when it vended credentials and none holds both.
fn vended_credential(
    vended: &[StorageCredential],
    table_config: &BTreeMap<String, String>,
    data: &Location,
    meta: &Location,
) -> Result<Option<(Credential, SystemTime)>, String> {
    let within = |location: &Location| format!("{}/", s3_scheme(&location.uri("")).trim_end_matches('/'));
    let (data_within, meta_within) = (within(data), within(meta));
    let holding = vended
        .iter()
        .filter(|c| {
            let prefix = s3_scheme(&c.prefix);
            data_within.starts_with(&prefix) && meta_within.starts_with(&prefix)
        })
        .max_by_key(|c| c.prefix.len());
    let properties = match holding {
        Some(c) => &c.config,
        None if vended.is_empty() => table_config,
        None => {
            return Err(format!(
                "the catalog vended no single credential for both the table's data location {} and its metadata \
                 location {}",
                data.uri(""),
                meta.uri("")
            ));
        }
    };
    let (credential, expires_at_ms) = match &data.store {
        Store::S3(_) => {
            let (Some(key_id), Some(secret_key)) = (properties.get(ACCESS_KEY_ID), properties.get(SECRET_ACCESS_KEY))
            else {
                return Ok(None);
            };
            let credential = AwsCredential {
                key_id: key_id.clone(),
                secret_key: secret_key.clone(),
                token: properties.get(SESSION_TOKEN).cloned(),
            };
            (Credential::Aws(Arc::new(credential)), EXPIRES_AT_MS.to_string())
        }
        // Keyed by the account's address, as Iceberg's ADLSFileIO looks them up.
        Store::Azure { host, .. } => {
            let Some(token) = properties.get(&format!("{SAS_TOKEN}{host}")) else {
                return Ok(None);
            };
            let pairs =
                object_store::azure::split_sas(token).map_err(|e| format!("the SAS token the catalog vended: {e}"))?;
            let credential = Credential::Azure(Arc::new(AzureCredential::SASToken(pairs)));
            (credential, format!("{SAS_TOKEN_EXPIRES_AT_MS}{host}"))
        }
        Store::Gcs(_) => {
            let Some(token) = properties.get(OAUTH2_TOKEN) else {
                return Ok(None);
            };
            let credential = GcpCredential { bearer: token.clone() };
            (
                Credential::Gcp(Arc::new(credential)),
                OAUTH2_TOKEN_EXPIRES_AT.to_string(),
            )
        }
    };
    let expires = properties
        .get(&expires_at_ms)
        .and_then(|ms| ms.parse::<u64>().ok())
        .map(|ms| UNIX_EPOCH + Duration::from_millis(ms))
        .unwrap_or_else(|| SystemTime::now() + RENEW_BEFORE + UNDATED_LIFE);
    Ok(Some((credential, expires)))
}

/// `uri` with an S3 scheme written `s3`.
fn s3_scheme(uri: &str) -> String {
    match uri.split_once("://") {
        Some((scheme, rest)) if S3_SCHEMES.contains(&scheme) => format!("s3://{rest}"),
        _ => uri.to_string(),
    }
}

/// Returns the table's location, the folder for its data files, and the folder for its manifests and manifest lists.
/// Each folder is under the location unless a table property says otherwise.
fn places(table: &TableMetadata) -> Result<(Location, Location, Location), String> {
    let location = Location::parse(&table.location)?;
    let data = within(&location, table, "write.data.path", "data")?;
    let meta = within(&location, table, "write.metadata.path", "metadata")?;
    Ok((location, data, meta))
}

/// Returns where the table keeps one kind of file: the location `property` names, else `default` under the table's
/// `location`.
fn within(location: &Location, table: &TableMetadata, property: &str, default: &str) -> Result<Location, String> {
    let Some(uri) = table.properties.get(property) else {
        return Ok(location.join(default));
    };
    let place = Location::parse(uri)?;
    if place.store != location.store {
        return Err(format!(
            "its {property} {uri:?} is in another store than its location, {:?}",
            location.uri("")
        ));
    }
    Ok(place)
}

/// Records closed files as the table's next snapshot: a manifest of them, and a manifest list of it and the parent's
/// manifests, the small ones merged as the table's settings say.
struct IcebergCommitter {
    catalog: Catalog,
    /// The destination, as its author named it, for its lines.
    subject: String,
    /// This worker's id in the table, which the name of each data file has when this worker maintains the table.
    writer: WriterId,
    /// The table as last loaded or committed, and how files are written to it. Its uuid is the one the destination
    /// started on. A table of the same name with another uuid replaced the first table, and the files do not carry the
    /// new table's ids.
    fit: Fit,
    /// The files of the last commit. If it failed, the next try commits them as the same snapshot.
    added: Option<Added>,
    /// The table as this worker may maintain it (`TableChanges::maintain_table`), listed for this worker's maintenance.
    /// None when this worker does not maintain the table.
    maintained: Option<Listed>,
    /// The destination's config: the table's namespace and name, and how compaction writes the table's files when the
    /// table does not say.
    config: IcebergDestinationConfig,
}

/// A table this writer may write. The code that writes its manifests and snapshots reads this. Its metadata passed `fits`
/// when it was read from the catalog. The catalog's answer to a commit replaces the metadata without that check, and the
/// next read checks it again.
struct Fit {
    objects: Objects,
    /// The table's location.
    location: Location,
    /// Where data files go.
    data: Location,
    /// The hash data files' keys start with under `data`, when the table asks for one.
    hashed: Option<Hashed>,
    /// Where manifests and manifest lists go.
    meta: Location,
    /// The table as read, or as committed since.
    metadata: TableMetadata,
    /// Where the catalog keeps `metadata`; `None` for a table staged and not yet committed.
    metadata_location: Option<String>,
    /// The schema files are written with.
    schema: Schema,
    /// The spec files are partitioned by.
    spec: PartitionSpec,
    /// How much of each column's statistics its files' entries carry, as the table set it when `schema` or `spec` was
    /// last taken.
    metrics: Metrics,
    /// The sort order files are written in.
    order: SortOrder,
}

/// The files that a snapshot adds, with their manifest written. Every try to commit them uses this manifest and its
/// snapshot id, so a commit whose answer was lost is found in the table by the id.
struct Added {
    snapshot_id: i64,
    /// The files' entries in `manifest`, in order, without their column statistics.
    entries: Vec<DataFileEntry>,
    manifest: ManifestFile,
}

/// A snapshot's statistics, its file written.
struct Statistics {
    /// The entry that names the file, which the snapshot's commit sets.
    entry: serde_json::Value,
    /// The entries the same commit removes (`statistics::Next::removed`).
    removed: Vec<statistics::Entry>,
    /// Why each listed file it lacks could not be read (`statistics::Next::failures`).
    failures: Vec<ReadFailure>,
}

/// Data files' keys start with a hash of their names. An object store scales by how keys start, and a new partition's
/// files then start as the others' do.
struct Hashed {
    /// Whether the partition's folders follow the hash.
    partitioned: bool,
}

/// Maintains a table for this worker: another writer of the table, with a catalog client of its own, that reads the
/// table again at the start of each run.
struct IcebergMaintainer {
    catalog: Catalog,
    subject: String,
    /// The writers of the files that this worker has read of the table.
    writers: Writers,
    objects: Objects,
    config: IcebergDestinationConfig,
    /// The new files that compaction has read since it last checked the table's ranges.
    day: Day,
}

/// Returns the table's default spec. Err when files written with `schema` cannot be partitioned by it.
fn default_spec(metadata: &TableMetadata, schema: &Schema) -> Result<PartitionSpec, String> {
    let spec = metadata.spec().ok_or("the table has no default partition spec")?;
    partition_types(spec, schema, &metadata.schemas)?;
    Ok(spec.clone())
}

fn property_on(metadata: &TableMetadata, key: &str, default: bool) -> bool {
    (metadata.properties.get(key)).map_or(default, |v| v.eq_ignore_ascii_case("true"))
}

/// The longest name a data file takes under the table's data location, after any hash: a partition's digest
/// folder, then the file.
fn longest_data_name(order: &SortOrder) -> usize {
    "partition-".len() + 32 + 1 + longest_name(order) + ".parquet".len()
}

/// The longest name a manifest or manifest list takes under the table's metadata location: a snapshot's list, whose
/// snapshot id is never negative.
const LONGEST_META_NAME: usize = "snap-".len() + "9223372036854775807".len() + "-1-".len() + 32 + ".avro".len();

impl Committer for IcebergCommitter {
    fn file_path(&self, partition: &Partition, id: &str) -> String {
        let folder = match self.fit.hashed {
            Some(Hashed { partitioned: false }) => String::new(),
            _ => partition.path.join("/"),
        };
        let id = self.writer.data_name(self.config.changes.maintain_table, id);
        let file = format!("{id}.parquet");
        let key = if folder.is_empty() {
            self.fit.data_key(&file)
        } else {
            self.fit.data_key(&format!("{folder}/{file}"))
        };
        if key.len() <= objects::MAX_KEY_BYTES {
            return key;
        }
        // A reader takes a file's partition from its manifest entry, never from its path. A partition too long to
        // name in a key goes under its digest, its files still together.
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, folder.as_bytes());
        let hex = BytesForm::Hex.text(&digest.as_ref()[..16]);
        self.fit.data_key(&format!("partition-{hex}/{file}"))
    }

    fn commit(&mut self, files: &[DataFile]) -> Result<(), CommitError> {
        if files.is_empty() {
            return Ok(());
        }
        // Written before the table is read, so that another writer has less time to commit first. The files of an
        // abandoned try come again under other paths.
        let paths = files.iter().map(|f| self.fit.location.at(&f.path));
        let added = match self.added.take() {
            Some(added) if (added.entries.iter()).map(|e| &e.file_path).cloned().eq(paths) => added,
            _ => self.fit.add(files).map_err(CommitError::Transient)?,
        };
        let committed = self.commit_added(&added, files);
        self.added = Some(added);
        committed
    }
}

impl Maintain for IcebergMaintainer {
    fn maintain(&mut self, maintenance: Maintenance, memory: &Arc<MemoryAccount>) {
        // An Iceberg table has nothing to do so often.
        if maintenance == Maintenance::EveryMinute {
            return;
        }
        self.objects.memory = memory.clone();
        let mut fit = match self.read() {
            Ok(fit) => fit,
            Err(why) => {
                tracing::warn!(name: "table_not_maintained", target: "destinations", destination = %self.subject, table = %self.config.table.name, error = %why, "the table could not be read for its maintenance: the worker tries again in an hour");
                return;
            }
        };
        if let Err(why) = self.expire(&mut fit) {
            tracing::warn!(name: "snapshots_not_expired", target: "destinations", destination = %self.subject, table = %self.config.table.name, error = %why, "the table's snapshots could not all be expired: the worker tries again in an hour");
        }
        // Before the orphan files, because it reads which workers wrote the table's files.
        if let Err(why) = self.compact(&mut fit, maintenance) {
            tracing::warn!(name: "files_not_compacted", target: "destinations", destination = %self.subject, table = %self.config.table.name, error = %why, "the table's files could not all be compacted");
        }
        if maintenance == Maintenance::Daily
            && self.writers.caretaker()
            && gc_enabled(&fit.metadata)
            && let Err(why) = fit.sweep(SystemTime::now() - ORPHAN_AGE)
        {
            tracing::warn!(name: "orphan_files_left", target: "destinations", destination = %self.subject, table = %self.config.table.name, error = %why, "the table's orphan files could not all be removed: the worker tries again in a day");
        }
    }
}

impl IcebergCommitter {
    /// The committer of the table in `loaded`, whose files are written with `schema`. Err when the table does
    /// not fit (`Fit::of`).
    fn new(
        catalog: Catalog,
        d: &DestinationConfig,
        config: &IcebergDestinationConfig,
        loaded: Loaded,
        schema: Schema,
        objects: Objects,
    ) -> Result<IcebergCommitter, String> {
        let deleting = property_on(&loaded.metadata, DELETE_AFTER_COMMIT, false);
        let fit = Fit::of(objects, loaded, schema, config)?;
        if config.changes.maintain_table && !deleting {
            tracing::info!(name: "metadata_files_kept", target: "destinations", destination = %d.name, table = %config.table.name, "the table's old metadata files stay in storage, as it does not set write.metadata.delete-after-commit.enabled to true");
        }
        let format = fit.metadata.properties.get(FORMAT);
        if let Some(format) = format.filter(|f| !f.eq_ignore_ascii_case("parquet")) {
            tracing::warn!(name: "format_not_written", target: "destinations", destination = %d.name, table = %config.table.name, format, "the table's write.format.default asks for a file format Smeltr does not write, so Smeltr writes Parquet files");
        }
        let named = fit.metadata.properties.get(CODEC).map(String::as_str);
        if parquet::codec(named, config.compression).is_none() {
            tracing::warn!(name: "codec_not_written", target: "destinations", destination = %d.name, table = %config.table.name, codec = named, "the table asks for a codec Smeltr does not write, so Smeltr uses the destination's codec");
        }
        let key = TableKey {
            destination: d.name.clone(),
            place: fit.location.uri(""),
        };
        let mut committer = IcebergCommitter {
            catalog,
            subject: d.name.clone(),
            writer: WriterId::of(&key),
            fit,
            added: None,
            maintained: None,
            config: config.clone(),
        };
        if config.changes.maintain_table {
            committer.maintained = Some(Listed::new(key, Box::new(committer.maintainer())));
        }
        Ok(committer)
    }

    /// The table's maintainer for this worker.
    fn maintainer(&self) -> IcebergMaintainer {
        IcebergMaintainer {
            catalog: self.catalog.another(),
            subject: self.subject.clone(),
            writers: Writers::seen_by(self.writer.clone()),
            objects: self.fit.objects.clone(),
            config: self.config.clone(),
            day: Day::default(),
        }
    }

    /// The field ids of the columns whose distinct values each data file sketches: the first [`SKETCHED_COLUMNS`]
    /// top-level ones of a type `io::sketch` sketches, and none with `countDistinctValues` off.
    fn sketched(&self) -> Vec<i32> {
        if !self.config.count_distinct_values {
            return Vec::new();
        }
        (self.fit.schema.fields.iter())
            .filter(|field| matches!(&field.field_type, Type::Primitive(ty) if ty.is_comparable()))
            .map(|field| field.id)
            .take(SKETCHED_COLUMNS)
            .collect()
    }

    /// `schema`, its files carrying the table's field ids, the table's columns it lacks taking their write defaults.
    fn file_schema(&self, schema: parquet::Schema) -> Result<parquet::Schema, String> {
        let (written, defaults) = with_field_ids(schema.named(), &self.fit.schema)?;
        let settings = WriteSettings::of(&self.fit.metadata.properties, &self.config);
        (schema.with_written(written).with_defaults(defaults))
            .with_annotations(parquet_annotations(&self.fit.schema))
            .with_shredding(self.fit.shredding(&settings))
            .with_row_groups(settings.row_groups)
            .with_sketched(self.sketched())
            .with_sorted(&self.fit.order)
    }

    /// The schema that files of `record` widened by its keys (`OtherKeys::Each`) are written with, once the table has a
    /// column for each key. Err with `Refused::Row` when the table cannot take a key's column, or its catalog refuses to
    /// add it. Err with `Refused::Unfit` when the table is gone, replaced, or no longer fits (`fits`), or when another
    /// writer changed its partition spec. Err with `Refused::Waits` when the table cannot be read or changed yet.
    fn widen(
        &mut self,
        config: &IcebergDestinationConfig,
        record: &DataType,
        widened: &DataType,
    ) -> Result<parquet::Schema, Refused> {
        let schema = parquet::Schema::route(record)?.with_keys(widened)?;
        let loaded = self.load().map_err(|e| match e {
            CommitError::Unfit(why) => Refused::Unfit(why),
            e => Refused::Waits(e.to_string()),
        })?;
        if loaded.metadata.default_spec_id != self.fit.spec.spec_id {
            return Err(Refused::Unfit(RESPECIFIED.into()));
        }
        let fit = &mut self.fit;
        let build = |_, loaded: Loaded, table: Schema| {
            partition_types(&fit.spec, &table, &loaded.metadata.schemas).map_err(IoError::rejected)?;
            Ok((loaded, table))
        };
        let (loaded, table) = evolve(&mut self.catalog, &self.subject, config, widened, loaded, build)?;
        // The files open now have the ids of the table this one replaced.
        if loaded.metadata.table_uuid != fit.metadata.table_uuid {
            return Err(Refused::Unfit(REPLACED.into()));
        }
        fit.metadata = loaded.metadata;
        fit.metadata_location = loaded.metadata_location;
        fit.metrics = Metrics::of(&fit.metadata.properties, &table, &self.config.table.name);
        fit.order = sort::order(&fit.metadata, fit.order.id, &table, &self.config.table.name);
        fit.schema = table;
        Ok(self.file_schema(schema)?)
    }

    /// Gives the table the comment its rows give it, and each column the description `schemas` give its field, when
    /// `evolve schema` lets the destination change the table. A comment that is already there stays.
    fn describe(&mut self, schemas: &[Arc<crate::schema::Schema>]) {
        if !self.config.changes.evolve_schema {
            return;
        }
        let mut schema = self.fit.schema.clone();
        let described = describe(&mut schema.fields, "", schemas);
        let comment = self.config.comment.clone();
        let current = schema.schema_id;
        let commented = self.change(|table| {
            // If another writer has changed the schema since, the comments wait until the table is next opened.
            if table.current_schema_id != current {
                return None;
            }
            let mut updates = Vec::new();
            if let Some(comment) = &comment
                && table.properties.get("comment").is_none_or(String::is_empty)
            {
                updates.push(Update::SetProperties(BTreeMap::from([(
                    "comment".to_string(),
                    comment.clone(),
                )])));
            }
            if described {
                let like =
                    |s: &&Schema| s.fields == schema.fields && s.identifier_field_ids == schema.identifier_field_ids;
                // A comment cleared and then given again can make a schema the table already has. A catalog may refuse
                // to add it again, so make that one current.
                match table.schemas.iter().find(like) {
                    Some(had) => updates.push(Update::SetCurrentSchema(had.schema_id)),
                    None => {
                        schema.schema_id = table.next_schema_id();
                        updates.push(Update::AddSchema {
                            schema: schema.clone(),
                            last_column_id: table.last_column_id,
                        });
                        updates.push(Update::SetCurrentSchema(-1));
                    }
                }
            }
            (!updates.is_empty()).then(|| (vec![Requirement::CurrentSchemaId(current)], updates))
        });
        // So that the snapshots of the files written from now on name the schema the table now has.
        if let (Ok(true), Some(schema)) = (&commented, self.fit.metadata.schema()) {
            self.fit.schema = schema.clone();
        }
        log_commented(&self.subject, &self.config.table.name, commented);
    }

    /// Asks the table for the bloom filters and the sort order of `listed`. Both only speed a reader up, so when one
    /// cannot be added, files are written without it and a warning says so.
    fn ask(&mut self, listed: &ListedColumns) {
        if let Err(why) = self.add_filters(&listed.bloom_filters) {
            let properties = missing_filters(&self.fit.metadata, &listed.bloom_filters);
            tracing::warn!(name: "bloom_filters_not_added", target: "destinations", destination = %self.subject, table = %self.config.table.name, properties = ?properties.keys(), error = %why, "bloom filters could not be added to an Iceberg table, so its new files are written without them; the destination tries again when it next opens the table");
        }
        let columns = listed.sort_order.as_deref().unwrap_or_default();
        let asked = self.add_sort_order(columns);
        log_asked(&self.subject, &self.config.table.name, columns, asked);
        self.take_order();
    }

    /// Sorts the files written from now on by the table's default sort order.
    fn take_order(&mut self) {
        let fit = &mut self.fit;
        let id = sort::default_id(&fit.metadata);
        // An order that has not changed is not read again, so a warning that it cannot be applied comes once.
        fit.order = match id == fit.order.id {
            true => sort::with_ranges(fit.order.clone(), &fit.metadata),
            false => sort::order(&fit.metadata, id, &fit.schema, &self.config.table.name),
        };
    }

    /// Adds a bloom filter on each of `columns`, when `evolve schema` lets the destination change the table. A column
    /// whose property the table already sets keeps it, on or off.
    fn add_filters(&mut self, columns: &[String]) -> Result<(), String> {
        if !self.config.changes.evolve_schema {
            return Ok(());
        }
        let mut filters = BTreeMap::new();
        let added = self.change(|table| {
            filters = missing_filters(table, columns);
            (!filters.is_empty()).then(|| (Vec::new(), vec![Update::SetProperties(filters.clone())]))
        })?;
        if added {
            tracing::info!(name: "bloom_filters_added", target: "destinations", destination = %self.subject, table = %self.config.table.name, properties = ?filters.keys(), "an Iceberg table's new files carry the bloom filters its rows name");
        }
        Ok(())
    }

    /// Sorts the table by `columns`, when `evolve schema` lets the destination change the table and it never had a sort
    /// order. Any other table stays as it is.
    fn add_sort_order(&mut self, columns: &[String]) -> Result<Asked, String> {
        if columns.is_empty() {
            return Ok(Asked::Had);
        }
        let evolves = self.config.changes.evolve_schema;
        let order = sort::ascending(columns, &self.fit.schema)?;
        let set = self.change(|table| {
            (evolves && !sort::was_given(table)).then(|| {
                // So that of two workers that give the table an order, the first to commit does.
                let first = vec![Requirement::DefaultSortOrderId(sort::default_id(table))];
                let updates = vec![Update::AddSortOrder(order.clone()), Update::SetDefaultSortOrder(-1)];
                (first, updates)
            })
        })?;
        Ok(match set {
            true => Asked::Set,
            false if sort::is_default(&self.fit.metadata, &order) => Asked::Had,
            false => Asked::Kept,
        })
    }

    /// Commits the updates that `needed` returns for the table as it is now, with what they require of it. Returns
    /// whether it did: false when `needed` returns none. A table that needs none as last read is not read again.
    fn change(
        &mut self,
        mut needed: impl FnMut(&TableMetadata) -> Option<(Vec<Requirement>, Vec<Update>)>,
    ) -> Result<bool, String> {
        if needed(&self.fit.metadata).is_none() {
            return Ok(false);
        }
        let changed = Retry::run(self.catalog.stall_after(), || {
            // Another writer may have changed the table since it was last read, or an answer was lost.
            self.reload()?;
            let Some((mut requirements, updates)) = needed(&self.fit.metadata) else {
                return Ok(false);
            };
            requirements.push(Requirement::TableUuid(self.fit.metadata.table_uuid.clone()));
            let table = &self.config.table;
            let committed = (self.catalog).commit(&table.namespace, &table.name, &requirements, &updates)?;
            self.fit.metadata = committed.metadata;
            self.fit.metadata_location = Some(committed.metadata_location);
            Ok(true)
        })?;
        Ok(changed)
    }

    /// Commits `added`, whose data files are `files`, on the table's newest snapshot, unless an earlier try did.
    fn commit_added(&mut self, added: &Added, files: &[DataFile]) -> Result<(), CommitError> {
        // Judged before the table is read again: a table holds files of its earlier specs, so files of a spec that was
        // just replaced still commit. Rows written after the table is opened again go by its current default spec.
        let respecified = self.fit.metadata.default_spec_id != self.fit.spec.spec_id;
        // Other writers may have committed since the table was last read, and a commit lands only on its newest
        // snapshot.
        self.reload()?;
        if self.landed(added) {
            tracing::debug!(name: "commit_found", target: "destinations", destination = %self.subject, table = %self.config.table.name, "a commit whose answer was lost had landed");
            return Ok(());
        }
        if respecified {
            return Err(CommitError::Unfit(RESPECIFIED.into()));
        }
        let (fit, subject, config) = (&self.fit, &self.subject, &self.config);
        // Side by side, because neither needs the other, and each round trip gives another writer time to commit.
        let (snapshot, statistics) = std::thread::scope(|scope| {
            let snapshot = (std::thread::Builder::new().spawn_scoped(scope, || fit.append(added)))
                .map_err(|e| format!("a thread could not be started: {e}"))?;
            let statistics = fit.statistics(subject, config, added.snapshot_id, files);
            let snapshot = snapshot.join().expect("a snapshot is written or refused")?;
            Ok((snapshot, statistics))
        })
        .map_err(CommitError::Transient)?;
        match (self.fit).commit_snapshot(&mut self.catalog, &self.subject, &self.config, snapshot, statistics) {
            Err(CommitError::Unknown(why)) => {
                if self.reload().is_ok() && self.landed(added) {
                    return Ok(());
                }
                Err(CommitError::Unknown(format!(
                    "the commit's answer was lost, and the table is checked before committing again: {why}"
                )))
            }
            // The catalog refused the commit, but the files still fit the table.
            Err(CommitError::Unfit(why)) => Err(CommitError::Transient(why)),
            landed_or_not => landed_or_not,
        }
    }

    /// Whether the table as last read has the snapshot of `added`.
    fn landed(&self, added: &Added) -> bool {
        (self.fit.metadata.snapshots.iter()).any(|s| s.snapshot_id == added.snapshot_id)
    }

    /// Returns the table as it is now. Err with `CommitError::Unfit` when the table is gone, replaced, or no longer
    /// fits (`fits`). No commit gets past any of these. A refusal to read the table may pass, as while its catalog
    /// is starting.
    fn load(&mut self) -> Result<Loaded, CommitError> {
        let table = &self.config.table;
        let loaded = (self.catalog.load_table(&table.namespace, &table.name))
            .map_err(|e| CommitError::Transient(e.to_string()))?
            .ok_or_else(|| CommitError::Unfit(DROPPED.into()))?;
        if loaded.metadata.table_uuid != self.fit.metadata.table_uuid {
            return Err(CommitError::Unfit(REPLACED.into()));
        }
        fits(&loaded.metadata, &self.config).map_err(CommitError::Unfit)?;
        Ok(loaded)
    }

    /// Reads the table again (`load`).
    fn reload(&mut self) -> Result<(), CommitError> {
        let loaded = self.load()?;
        self.fit.metadata = loaded.metadata;
        self.fit.metadata_location = loaded.metadata_location;
        Ok(())
    }
}

impl IcebergMaintainer {
    /// The table as it is now, its files written with its current schema. Err when it is gone, or does not fit.
    fn read(&mut self) -> Result<Fit, String> {
        let loaded = load(&mut self.catalog, &self.config.table)?;
        let schema = (loaded.metadata.schema())
            .ok_or("the table has no current schema")?
            .clone();
        Fit::of(self.objects.clone(), loaded, schema, &self.config)
    }

    /// Removes the snapshots and refs the table's retention policy lets go; the files only they used are left to
    /// orphan-file removal. This is maintenance: when another writer commits first, it is left to the next hour's run.
    fn expire(&mut self, fit: &mut Fit) -> Result<(), String> {
        let Some(expiry) = Expiry::of(&fit.metadata, now_millis()) else {
            return Ok(());
        };
        // Retention was judged on every ref: each must still point where it did, or a catalog may drop one moved onto
        // a snapshot this removes.
        let mut requirements = vec![Requirement::TableUuid(fit.metadata.table_uuid.clone())];
        for (name, r) in &fit.metadata.refs {
            requirements.push(Requirement::RefSnapshotId {
                r#ref: name.clone(),
                snapshot_id: Some(r.snapshot_id),
            });
        }
        let updates: Vec<Update> = (expiry.refs.iter().map(|name| Update::RemoveSnapshotRef(name.clone())))
            .chain([Update::RemoveSnapshots(expiry.snapshots.clone())])
            .collect();
        let committed = match self.catalog.commit(
            &self.config.table.namespace,
            &self.config.table.name,
            &requirements,
            &updates,
        ) {
            Ok(committed) => committed,
            Err(CommitError::Conflict) => return Ok(()),
            Err(e) => return Err(e.to_string()),
        };
        fit.metadata = committed.metadata;
        fit.metadata_location = Some(committed.metadata_location);
        Ok(())
    }
}

impl Fit {
    /// The table in `loaded`, with its files written with `schema` into `objects`. Err when the table does not fit
    /// (`fits`), its spec cannot be followed, or its files are not in one store or have no room for their names.
    fn of(objects: Objects, loaded: Loaded, schema: Schema, config: &IcebergDestinationConfig) -> Result<Fit, String> {
        let Loaded {
            metadata,
            metadata_location,
            ..
        } = loaded;
        fits(&metadata, config)?;
        let spec = default_spec(&metadata, &schema)?;
        let (location, data, meta) = places(&metadata)?;
        let hashed = property_on(&metadata, "write.object-storage.enabled", false).then(|| Hashed {
            partitioned: property_on(&metadata, "write.object-storage.partitioned-paths", true),
        });
        let hash_bytes = hashed.as_ref().map_or(0, |_| "0000/0000/0000/00000000/".len());
        let order = sort::order(&metadata, sort::default_id(&metadata), &schema, &config.table.name);
        // Every file would be refused by the store, and its write retried until the destination stalls.
        for (place, what, longest) in [
            (&data, "data", hash_bytes + longest_data_name(&order)),
            (&meta, "manifest", LONGEST_META_NAME),
        ] {
            if place.key("").len() + 1 + longest > objects::MAX_KEY_BYTES {
                return Err(format!(
                    "the table keeps its {what} files under {:?}, which leaves no room for a file's name in the {} \
                     bytes of an object's key",
                    place.uri(""),
                    objects::MAX_KEY_BYTES
                ));
            }
        }
        let metrics = Metrics::of(&metadata.properties, &schema, &config.table.name);
        Ok(Fit {
            objects,
            location,
            data,
            hashed,
            meta,
            metadata,
            metadata_location,
            schema,
            spec,
            metrics,
            order,
        })
    }

    /// The key of the data file `name`, behind its hash when the table asks for one: the last 20 bits of its Murmur3
    /// hash, as Iceberg's own writer spells them.
    fn data_key(&self, name: &str) -> String {
        let Some(Hashed { partitioned }) = self.hashed else {
            return self.data.key(name);
        };
        let bits = format!("{:032b}", murmur3_x86_32(name.as_bytes()));
        let (a, b, c, d) = (&bits[12..16], &bits[16..20], &bits[20..24], &bits[24..]);
        let end = if partitioned { '/' } else { '-' };
        self.data.key(&format!("{a}/{b}/{c}/{d}{end}{name}"))
    }

    /// How files written as `settings` say hold their variants shredded.
    fn shredding(&self, settings: &WriteSettings) -> Option<parquet::Shredding> {
        let rows = settings.shred_by?;
        Some(parquet::Shredding::within(
            rows,
            &settings.options,
            &self.objects.memory,
        ))
    }

    /// Deletes the files under the table's data and metadata locations that were last written before `before` and that
    /// its metadata does not reach, and returns how many it deleted.
    fn sweep(&self, before: SystemTime) -> Result<usize, String> {
        let mut held = self.objects.memory.grant();
        let reachable = self.reachable(&mut held)?;
        let places = [
            self.location.key_of(&self.data.uri(""))?,
            self.location.key_of(&self.meta.uri(""))?,
        ];
        sweep(&self.objects, &places, |p| reachable.contains(p), before)
    }

    /// The keys of the files the table's metadata reaches, whose memory `held` counts: its own metadata file, its
    /// metadata log, statistics, snapshots' manifest lists, their manifests, and the files those list as not deleted.
    /// Err when the catalog did not say where the table's metadata is.
    fn reachable(&self, held: &mut MemoryGrant) -> Result<HashSet<Path>, String> {
        let mut reachable = HashSet::new();
        // Whether `uri` was newly reached. A file the table names in another store ends the sweep with an error: the
        // store may be this one written another way, and this store's files would then look unreached.
        let mut reach = |uri: &str, held: &mut MemoryGrant| {
            let new = reachable.insert(self.location.key_of(uri)?);
            if new {
                held.take_more(uri.len())?;
            }
            Ok::<_, String>(new)
        };
        let other = |key: &str, field: &'static str| {
            let entries = self.metadata.other.get(key).and_then(|v| v.as_array());
            entries
                .into_iter()
                .flatten()
                .filter_map(move |e| e.get(field)?.as_str())
        };
        // Reaching the current metadata file keeps the sweep from deleting the file the catalog reads the table from.
        let unknown = "Smeltr skipped orphan removal because the catalog didn’t return the location of the table’s current metadata file.";
        reach(self.metadata_location.as_deref().ok_or(unknown)?, held)?;
        for uri in other("metadata-log", "metadata-file")
            .chain(other("statistics", "statistics-path"))
            .chain(other("partition-statistics", "statistics-path"))
        {
            reach(uri, held)?;
        }
        for snapshot in &self.metadata.snapshots {
            reach(&snapshot.manifest_list, held)?;
            let mut list = self.objects.memory.grant();
            for m in manifest::read_manifest_list(&self.get(&snapshot.manifest_list, &mut list)?)? {
                // A manifest more than one snapshot lists is read once.
                if !reach(&m.manifest_path, held)? {
                    continue;
                }
                let mut read = self.objects.memory.grant();
                let entries = manifest::read_manifest(&self.get(&m.manifest_path, &mut read)?, &m)?;
                for e in entries.iter().filter(|e| e.status != Status::Deleted) {
                    reach(&e.file_path, held)?;
                }
            }
        }
        Ok(reachable)
    }

    /// The statistics of snapshot `snapshot_id` (`Fit::write_statistics`), for every snapshot the destination commits:
    /// its entry is then on the current snapshot, which no expiry removes. `None` in three cases: `countDistinctValues`
    /// is off; the table lists no statistics file and `files` carry no sketch; or the file could not be written. The
    /// snapshot then commits without statistics, and readers go by the table's newest entry.
    fn statistics(
        &self,
        subject: &str,
        config: &IcebergDestinationConfig,
        snapshot_id: i64,
        files: &[DataFile],
    ) -> Option<Statistics> {
        if !config.count_distinct_values {
            return None;
        }
        let written = self.write_statistics(snapshot_id, files);
        let statistics = written.unwrap_or_else(|why| {
            tracing::warn!(name: "statistics_not_written", target: "destinations", destination = subject, table = %config.table.name, error = %why, "the commit's distinct-value counts could not be added to the table's: the commit goes on without them");
            None
        })?;
        for failure in &statistics.failures {
            match failure {
                ReadFailure::Lost(why) => {
                    tracing::warn!(name: "statistics_dropped", target: "destinations", destination = subject, table = %config.table.name, error = %why, "recompute the table's statistics with a query engine, in Trino with ANALYZE: a statistics file is missing or damaged, so the distinct-value counts are too low");
                }
                ReadFailure::Later(why) => {
                    tracing::warn!(name: "statistics_not_read", target: "destinations", destination = subject, table = %config.table.name, error = %why, "a statistics file of the table could not be read, so the distinct-value counts are too low until a later commit reads it");
                }
            }
        }
        if statistics::uncounted_rows(&self.metadata, self.metadata.current_snapshot().map(|s| s.snapshot_id)) {
            tracing::warn!(name: "statistics_incomplete", target: "destinations", destination = subject, table = %config.table.name, "recompute the table's statistics with a query engine, in Trino with ANALYZE: the table may hold rows that its distinct-value counts do not include");
        }
        Some(statistics)
    }

    /// Writes the statistics file of snapshot `snapshot_id`, which adds `files` (`statistics::next`). `None` when there
    /// is nothing to count: the files carry no sketch and the table lists no statistics file. Err when the file cannot
    /// be written, or when the files carry no sketch and no listed file can be read.
    fn write_statistics(&self, snapshot_id: i64, files: &[DataFile]) -> Result<Option<Statistics>, String> {
        let mut grant = self.objects.memory.grant();
        let next = statistics::next(
            &self.metadata,
            self.metadata.current_snapshot().map(|s| s.snapshot_id),
            |path| self.get(path, &mut grant),
            statistics::of_files(files),
            (snapshot_id, self.metadata.last_sequence_number + 1),
        );
        if next.blobs.is_empty() {
            return next.failures.into_iter().next().map_or(Ok(None), |why| Err(why.into()));
        }
        let file = puffin::write(next.blobs);
        let name = format!("{}.stats", objects::object_id());
        let entry = statistics::entry(snapshot_id, &self.meta.uri(&name), &file);
        self.put(&self.meta.key(&name), file.bytes)?;
        Ok(Some(Statistics {
            entry,
            removed: next.removed,
            failures: next.failures,
        }))
    }

    /// Commits `snapshot` through `catalog` as the main branch's head, on its parent, in the table `config` names,
    /// with `statistics` in place of the entries it counts.
    fn commit_snapshot(
        &mut self,
        catalog: &mut Catalog,
        subject: &str,
        config: &IcebergDestinationConfig,
        snapshot: Snapshot,
        statistics: Option<Statistics>,
    ) -> Result<(), CommitError> {
        let id = snapshot.snapshot_id;
        let requirements = [
            Requirement::TableUuid(self.metadata.table_uuid.clone()),
            Requirement::RefSnapshotId {
                r#ref: MAIN.to_string(),
                snapshot_id: snapshot.parent_snapshot_id,
            },
        ];
        let (entry, removed) = statistics.map_or((None, Vec::new()), |s| (Some(s.entry), s.removed));
        let updates: Vec<Update> = [
            Update::AddSnapshot(snapshot),
            Update::SetSnapshotRef {
                name: MAIN.to_string(),
                reference: SnapshotRef {
                    snapshot_id: id,
                    kind: "branch".to_string(),
                    ..self.metadata.refs.get(MAIN).cloned().unwrap_or_default()
                },
            },
        ]
        .into_iter()
        .chain(entry.map(Update::SetStatistics))
        .chain(removed.iter().map(|entry| Update::RemoveStatistics(entry.snapshot_id)))
        .collect();
        let committed = catalog.commit(&config.table.namespace, &config.table.name, &requirements, &updates)?;
        self.metadata = committed.metadata;
        let read_at = self.metadata_location.replace(committed.metadata_location);
        if !removed.is_empty()
            && let Err(why) = self.restore_unread(catalog, config, read_at.as_deref(), &removed)
        {
            tracing::warn!(name: "statistics_lost", target: "destinations", destination = subject, table = %config.table.name, error = %why, "if the table's statistics were recomputed at about the time of this warning, recompute them again: this commit may have removed them");
        }
        Ok(())
    }

    /// Sets again each statistics entry the last commit removed without reading: one another writer set on a snapshot
    /// of an entry in `removed`, after the table was read at `read_at`. The next commit counts it. The snapshot's
    /// requirement does not catch such a writer, as it moves no ref.
    fn restore_unread(
        &mut self,
        catalog: &mut Catalog,
        config: &IcebergDestinationConfig,
        read_at: Option<&str>,
        removed: &[statistics::Entry],
    ) -> Result<(), String> {
        let log = self.metadata.other.get("metadata-log").and_then(|log| log.as_array());
        let replaced = log.and_then(|log| log.last()?.get("metadata-file")?.as_str());
        let Some(replaced) = replaced.filter(|&replaced| Some(replaced) != read_at) else {
            return Ok(());
        };
        let mut held = self.objects.memory.grant();
        let bytes = self.get(replaced, &mut held)?;
        let parsed = match bytes.starts_with(&GZIP_MAGIC) {
            true => serde_json::from_reader(Inflating::new(&bytes[..], Wrap::Gzip)),
            false => serde_json::from_slice(&bytes),
        };
        let replaced: TableMetadata = parsed.map_err(|e| format!("{replaced}: {e}"))?;
        let unread = statistics::unread(&replaced, removed);
        if unread.is_empty() {
            return Ok(());
        }
        let updates: Vec<Update> = (unread.into_iter().cloned().map(Update::SetStatistics)).collect();
        self.set(catalog, config, &updates)
    }

    /// Commits `updates`. Pass only updates that do no harm when committed twice, because this tries again when a
    /// commit's answer was lost.
    fn set(
        &mut self,
        catalog: &mut Catalog,
        config: &IcebergDestinationConfig,
        updates: &[Update],
    ) -> Result<(), String> {
        let requirements = [Requirement::TableUuid(self.metadata.table_uuid.clone())];
        let committed = Retry::run(catalog.stall_after(), || {
            catalog.commit(&config.table.namespace, &config.table.name, &requirements, updates)
        })?;
        self.metadata = committed.metadata;
        self.metadata_location = Some(committed.metadata_location);
        Ok(())
    }

    /// Writes the manifest of `files`, for a snapshot with a new id to add.
    fn add(&self, files: &[DataFile]) -> Result<Added, String> {
        let snapshot_id = snapshot_id();
        let entries = (files.iter().map(|file| self.entry(snapshot_id, file))).collect::<Result<Vec<_>, String>>()?;
        Ok(Added {
            snapshot_id,
            manifest: self.put_manifest(&self.spec, snapshot_id, &entries)?,
            entries: entries.into_iter().map(DataFileEntry::without_stats).collect(),
        })
    }

    /// The snapshot that adds `added` to the table's current snapshot, with its manifest list written.
    fn append(&self, added: &Added) -> Result<Snapshot, String> {
        let mut manifests = vec![added.manifest.clone()];
        if let Some(parent) = self.metadata.current_snapshot() {
            manifests.extend(self.carried(parent, added.snapshot_id)?);
        }
        let summary = self.summary("append", &self.spec, &added.entries, &[])?;
        self.snapshot_of(added.snapshot_id, manifests, summary)
    }

    /// The snapshot `snapshot_id` of `manifests`, on the table's current one: its manifest list written, and the row ids
    /// of the files they add assigned.
    fn snapshot_of(
        &self,
        snapshot_id: i64,
        mut manifests: Vec<ManifestFile>,
        summary: BTreeMap<String, String>,
    ) -> Result<Snapshot, String> {
        let parent = self.metadata.current_snapshot();
        let sequence_number = self.metadata.last_sequence_number + 1;
        // Taken from the table as loaded for this attempt: a commit made again assigns row ids again.
        let first_row_id = self.metadata.next_row_id();
        let added_rows = first_row_id.map(|first| manifest::assign_row_ids(&mut manifests, first));
        let list = manifest::write_manifest_list(
            self.metadata.format_version,
            snapshot_id,
            parent.map(|p| p.snapshot_id),
            sequence_number,
            &manifests,
        )?;
        let list_name = format!("snap-{snapshot_id}-1-{}.avro", objects::object_id());
        self.put(&self.meta.key(&list_name), list)?;
        Ok(Snapshot {
            snapshot_id,
            parent_snapshot_id: parent.map(|p| p.snapshot_id),
            sequence_number,
            timestamp_ms: now_millis(),
            manifest_list: self.meta.uri(&list_name),
            summary,
            schema_id: Some(self.schema.schema_id),
            first_row_id,
            added_rows,
        })
    }

    /// The summary of a snapshot that adds the files `added` to the current one and removes `removed`, all partitioned
    /// by `spec`: what the snapshot changes, and the table's totals after it where the current snapshot's summary has
    /// them. It counts the changes in each partition too, unless it changes more partitions than the table's
    /// `write.summary.partition-limit`.
    fn summary(
        &self,
        operation: &str,
        spec: &PartitionSpec,
        added: &[DataFileEntry],
        removed: &[DataFileEntry],
    ) -> Result<BTreeMap<String, String>, String> {
        let types = partition_types(spec, &self.schema, &self.metadata.schemas)?;
        let mut partitions: BTreeMap<String, (Vec<_>, Vec<_>)> = BTreeMap::new();
        let path = |e: &DataFileEntry| partition_path(spec, &types, &e.partition);
        for e in added {
            partitions.entry(path(e)).or_default().0.push(e);
        }
        for e in removed {
            partitions.entry(path(e)).or_default().1.push(e);
        }
        let all = changes(&Vec::from_iter(added), &Vec::from_iter(removed));
        let mut summary: BTreeMap<_, _> = all
            .iter()
            .map(|(key, count)| (key.to_string(), count.to_string()))
            .collect();
        summary.insert("operation".to_string(), operation.to_string());
        summary.insert("changed-partition-count".to_string(), partitions.len().to_string());
        let limit = self.metadata.properties.get("write.summary.partition-limit");
        let limit: usize = limit.and_then(|v| v.parse().ok()).unwrap_or(0);
        if partitions.len() <= limit {
            summary.insert("partition-summaries-included".to_string(), "true".to_string());
            for (path, (added, removed)) in partitions.iter().filter(|(path, _)| !path.is_empty()) {
                let counts: Vec<_> = (changes(added, removed).iter())
                    .map(|(key, n)| format!("{key}={n}"))
                    .collect();
                summary.insert(format!("partitions.{path}"), counts.join(","));
            }
        }
        let count = |key| (all.iter().find(|(k, _)| *k == key)).map_or(0, |(_, count)| *count);
        let totals = [
            (
                "total-data-files",
                count("added-data-files") - count("deleted-data-files"),
            ),
            ("total-records", count("added-records") - count("deleted-records")),
            (
                "total-files-size",
                count("added-files-size") - count("removed-files-size"),
            ),
            ("total-delete-files", -count("removed-delete-files")),
            ("total-position-deletes", -count("removed-position-deletes")),
            ("total-equality-deletes", 0),
        ];
        for (key, change) in totals {
            // A first snapshot's totals start from none.
            let before = match self.metadata.current_snapshot() {
                None => Some(0),
                Some(parent) => parent.summary.get(key).and_then(|v| v.parse::<i64>().ok()),
            };
            if let Some(before) = before {
                summary.insert(key.to_string(), (before + change).to_string());
            }
        }
        Ok(summary)
    }

    /// `file`'s manifest entry, its partition values read back from its partition's text.
    fn entry(&self, snapshot_id: i64, file: &DataFile) -> Result<DataFileEntry, String> {
        let types = partition_types(&self.spec, &self.schema, &self.metadata.schemas)?;
        if file.partition.values.len() != types.len() {
            return Err(format!(
                "{} has {} partition values, and the spec {}",
                file.path,
                file.partition.values.len(),
                types.len()
            ));
        }
        let partition = types
            .iter()
            .zip(&file.partition.values)
            .map(|((result, transform), (_, text))| literal_of(result, transform, text))
            .collect::<Result<Vec<_>, String>>()?;
        Ok(self.entry_in(snapshot_id, file, partition))
    }

    /// `file`'s manifest entry, in `partition`.
    fn entry_in(&self, snapshot_id: i64, file: &DataFile, partition: Vec<Option<Literal>>) -> DataFileEntry {
        let stats = file
            .metadata
            .as_deref()
            .map(|metadata| manifest::stats(metadata, &self.schema, &self.metrics))
            .unwrap_or_default();
        let mut entry = DataFileEntry::added(
            snapshot_id,
            self.location.at(&file.path),
            partition,
            file.record_count as i64,
            file.size_bytes as i64,
            stats,
        );
        entry.sort_order_id = file.sort_order.as_ref().and_then(SortOrder::declared_id);
        entry
    }

    /// Writes a manifest of `entries`, partitioned by `spec`, and gives its list entry.
    fn put_manifest(
        &self,
        spec: &PartitionSpec,
        snapshot_id: i64,
        entries: &[DataFileEntry],
    ) -> Result<ManifestFile, String> {
        let (listed, file) = self.manifest(spec, snapshot_id, entries)?;
        self.put_each(&[file])?;
        Ok(listed)
    }

    /// The list entry of a manifest of `entries`, partitioned by `spec`, and its file for [`Fit::put_each`] to write.
    fn manifest(
        &self,
        spec: &PartitionSpec,
        snapshot_id: i64,
        entries: &[DataFileEntry],
    ) -> Result<(ManifestFile, (String, PutPayload)), String> {
        let types = partition_types(spec, &self.schema, &self.metadata.schemas)?;
        let types: Vec<Primitive> = types.into_iter().map(|(ty, _)| ty).collect();
        let bytes = manifest::write_manifest(self.metadata.format_version, &self.schema, spec, &types, entries)?;
        let length = bytes.len() as u64;
        let name = format!("{}-m0.avro", objects::object_id());
        let uri = self.meta.uri(&name);
        let listed = manifest::summarize(uri, length, &self.schema, spec, snapshot_id, entries);
        Ok((listed, (self.meta.key(&name), bytes.into())))
    }

    /// The parent's manifests as the new snapshot lists them: small ones merged once there are enough of them, each
    /// group into one, and the rest as they are. A group that cannot be merged now stays as it was: merging is maintenance,
    /// and no reason to hold rows back.
    fn carried(&self, parent: &Snapshot, snapshot_id: i64) -> Result<Vec<ManifestFile>, String> {
        let mut held = self.objects.memory.grant();
        let mut list = manifest::read_manifest_list(&self.get(&parent.manifest_list, &mut held)?)?;
        held.take_more(size_of_val(list.as_slice()))?;
        // A list written before format version 2 may lack counts a version 2 list must carry: they are counted from
        // the manifest itself.
        for m in &mut list {
            let files = [m.added_files_count, m.existing_files_count, m.deleted_files_count];
            let rows = [m.added_rows_count, m.existing_rows_count, m.deleted_rows_count];
            if files.contains(&None) || rows.contains(&None) {
                let mut manifest = self.objects.memory.grant();
                let entries = manifest::read_manifest(&self.get(&m.manifest_path, &mut manifest)?, m)?;
                manifest::fill_counts(m, &entries);
            }
        }
        let property = |key: &str| self.metadata.properties.get(key);
        if property("commit.manifest-merge.enabled").is_some_and(|v| v.eq_ignore_ascii_case("false")) {
            return Ok(list);
        }
        let target = property("commit.manifest.target-size-bytes")
            .and_then(|v| v.parse().ok())
            .unwrap_or(manifest::TARGET_SIZE_BYTES);
        let min_count = property("commit.manifest.min-count-to-merge")
            .and_then(|v| v.parse().ok())
            .unwrap_or(manifest::MIN_COUNT_TO_MERGE);
        let mut merged_away = vec![false; list.len()];
        let mut carried = Vec::new();
        for group in manifest::merge_plan(&list, target, min_count) {
            if let Ok(merged) = self.merge(&list, &group, snapshot_id) {
                carried.push(merged);
                for i in group {
                    merged_away[i] = true;
                }
            }
        }
        carried.extend(
            list.into_iter()
                .zip(merged_away)
                .filter(|(_, away)| !away)
                .map(|(manifest, _)| manifest),
        );
        Ok(carried)
    }

    /// The table's partition spec `id`.
    fn spec_by_id(&self, id: i32) -> Result<&PartitionSpec, String> {
        (self.metadata.partition_specs.iter())
            .find(|s| s.spec_id == id)
            .ok_or_else(|| format!("the table has no partition spec {id}"))
    }

    /// The manifests `group` names in `list`, rewritten as one.
    fn merge(&self, list: &[ManifestFile], group: &[usize], snapshot_id: i64) -> Result<ManifestFile, String> {
        let spec = self.spec_by_id(list[group[0]].partition_spec_id)?;
        let (mut entries, mut held) = (Vec::new(), self.objects.memory.grant());
        let read = (self.files()).get_each(group.iter().map(|&i| list[i].manifest_path.as_str()), &mut held)?;
        for (bytes, &i) in read.into_iter().zip(group) {
            let read = manifest::read_manifest(&bytes, &list[i])?;
            // The entries' own size. The manifest's bytes, still counted after they are let go, stand in for the
            // strings the entries copied from them.
            held.take_more(size_of_val(read.as_slice()))?;
            entries.extend(read);
        }
        self.put_manifest(spec, snapshot_id, &manifest::merge(entries, snapshot_id))
    }

    fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), String> {
        self.put_each(&[(key.to_string(), bytes.into())])
    }

    /// Writes `files`, each a key and its bytes, up to [`REQUESTS_AT_ONCE`] at once.
    fn put_each(&self, files: &[(String, PutPayload)]) -> Result<(), String> {
        for files in files.chunks(REQUESTS_AT_ONCE) {
            let puts = files.iter().map(|(key, bytes)| async move {
                let path = Path::parse(key).map_err(|e| format!("{key:?} is no path: {e}"))?;
                let put = self.objects.store.put(&path, bytes.clone()).await;
                put.map_err(|e| e.to_string())
            });
            let written = wait_each(&self.objects.runtime, self.objects.stall_after, puts);
            for ((key, _), written) in files.iter().zip(written) {
                written.map_err(|e| format!("writing {key}: {e}"))?;
            }
        }
        Ok(())
    }

    /// The table's files, to read.
    fn files(&self) -> Files<'_> {
        Files {
            objects: &self.objects,
            location: &self.location,
        }
    }

    /// See [`Files::get`].
    fn get(&self, uri: &str, held: &mut MemoryGrant) -> Result<Vec<u8>, ReadFailure> {
        self.files().get(uri, held)
    }
}

/// `table`, as its catalog has it now. Err when it is gone.
pub(super) fn load(catalog: &mut Catalog, table: &IcebergTable) -> Result<Loaded, IoError> {
    (catalog.load_table(&table.namespace, &table.name))?.ok_or_else(|| IoError::rejected(DROPPED))
}

/// How old a file nothing reaches must be before orphan-file removal deletes it: Iceberg's default, as a younger one
/// may belong to a commit still being made (https://iceberg.apache.org/docs/latest/maintenance/#delete-orphan-files).
const ORPHAN_AGE: Duration = Duration::from_secs(3 * 24 * 60 * 60);

/// What a gzip file begins with: a table may have its metadata files compressed (`write.metadata.compression-codec`).
const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

/// A new snapshot's id: random, positive, as Iceberg's own writers make them.
fn snapshot_id() -> i64 {
    let bytes: [u8; 8] = crate::crypto::random_bytes(8).try_into().expect("asked for 8 bytes");
    (i64::from_le_bytes(bytes) & i64::MAX).max(1)
}

/// What a snapshot that adds the files `added` and removes `removed` counts in its summary, by key; a count of zero is
/// left out.
fn changes(added: &[&DataFileEntry], removed: &[&DataFileEntry]) -> Vec<(&'static str, i64)> {
    let (data, deletes): (Vec<_>, Vec<_>) = removed.iter().partition(|e| e.content == FileContent::Data);
    let records = |files: &[&DataFileEntry]| files.iter().map(|e| e.record_count).sum();
    // A deletion vector's own size: its file may hold other data files' vectors too.
    let size_of = |e: &&DataFileEntry| e.content_size_in_bytes.unwrap_or(e.file_size_in_bytes);
    let size = |files: &[&DataFileEntry]| files.iter().map(size_of).sum();
    let mut changes = vec![
        ("added-data-files", added.len() as i64),
        ("deleted-data-files", data.len() as i64),
        ("removed-delete-files", deletes.len() as i64),
        ("added-records", records(added)),
        ("deleted-records", records(&data)),
        ("removed-position-deletes", records(&deletes)),
        ("added-files-size", size(added)),
        ("removed-files-size", size(removed)),
    ];
    changes.retain(|&(_, count)| count > 0);
    changes
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    use object_store::ObjectMeta;
    use object_store::memory::InMemory;
    use serde_json::{Value, json};

    use crate::io::settings::{SecretRef, TableChanges};

    use super::*;
    use crate::io::files::Partition;
    use crate::io::iceberg::manifest::Status;
    use crate::io::settings::{AccessKey, Compression};
    use crate::io::writers::tests::{lowest_writer, named_by};

    /// What goes wrong with the fake catalog's next commit.
    #[derive(Clone, Copy, Debug, PartialEq)]
    pub(super) enum Fault {
        /// The commit lands and its answer is a 503.
        Lost,
        /// The answer is a 503, and the commit lands before the next commit is answered, if its requirements still
        /// hold.
        Late,
        /// The answer is a 503, and the commit never lands.
        Dropped,
        /// The answer is a 409, as when another writer's commit came first, and the commit never lands.
        Refused,
        /// The answer is a 403, and the commit never lands.
        Denied,
        /// The answer is a 429, the commit never lands, and the next read of the table is answered with a 503.
        Down,
        /// The commit is answered as landed, with the table as it was before.
        Ignored,
        /// The answer is a 409: another writer moved the table to Google Cloud Storage first.
        Moved,
        /// The answer is a 409: the table was dropped first.
        Gone,
        /// The answer is a 409: the table was dropped first, and created again under its name.
        Replaced,
    }

    /// The uuid of a table created in place of the first.
    const OTHER_UUID: &str = "00000000-0000-4000-8000-000000000002";

    #[derive(Default)]
    pub(super) struct Fake {
        pub(super) table: Option<TableMetadata>,
        pub(super) faults: Vec<Fault>,
        pub(super) commits: usize,
        /// Whether the next read of the table is answered with a 503.
        unread: bool,
        /// A `Late` commit, landed before the next commit is answered when its requirements still hold.
        late: Option<Value>,
        /// The `Authorization` header of each call for the table.
        pub(super) signed: Vec<String>,
        /// The body of each call for a token.
        pub(super) token_asks: Vec<String>,
        /// The request line of each call for the catalog's config.
        pub(super) configs: Vec<String>,
        /// Where a created table is. Empty is `s3://bucket/wh/t`.
        pub(super) location: String,
        /// How far back each snapshot added is dated, as if it were committed that long ago.
        pub(super) backdate_ms: i64,
        /// Where the table's metadata is written, a file for each commit, with its log. `None` writes none.
        pub(super) metadata_files: Option<Arc<InMemory>>,
        /// Whether those files are compressed with gzip.
        pub(super) compressed: bool,
        /// An update another writer commits after a snapshot's commit was sent, and before it lands. That snapshot's
        /// commit takes none of `faults`.
        pub(super) meanwhile: Option<Value>,
    }

    impl Fake {
        /// Where a created table is.
        pub(super) fn location(&self) -> &str {
            match self.location.as_str() {
                "" => "s3://bucket/wh/t",
                named => named,
            }
        }

        /// Where the table's metadata is after its commits so far.
        fn metadata_location(&self) -> String {
            let version = match self.metadata_files {
                Some(_) => self.commits.to_string(),
                None => String::new(),
            };
            format!("{}/metadata/v{version}.json", self.location())
        }

        /// Writes the table's metadata where a catalog does, before a commit replaces it, and logs it.
        fn log_metadata(&mut self) {
            let replaced = self.metadata_location();
            if let Some(store) = &self.metadata_files {
                let table = self.table.as_mut().unwrap();
                let mut bytes = serde_json::to_vec(table).unwrap();
                if self.compressed {
                    bytes = crate::io::gzip::gzip(&bytes, crate::io::settings::IgzipLevel::new(1).unwrap());
                }
                let key = Location::parse(&replaced).unwrap().key("");
                super::compact::tests::put(store, key.trim_end_matches('/'), bytes);
                let log = table.other.entry("metadata-log".into()).or_insert_with(|| json!([]));
                let entry = json!({"metadata-file": replaced, "timestamp-ms": 0});
                log.as_array_mut().unwrap().push(entry);
            }
        }
    }

    /// A REST catalog on 127.0.0.1 holding one table, under whatever namespace and name it is asked for, in the fake's
    /// location. It hands out the token `fake-token` for any client credentials.
    pub(super) fn serve(fake: Arc<Mutex<Fake>>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut reader = BufReader::new(conn.unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let mut length = 0;
                let mut authorization = String::new();
                loop {
                    let mut header = String::new();
                    reader.read_line(&mut header).unwrap();
                    let header = header.trim_end();
                    if header.is_empty() {
                        break;
                    }
                    let lower = header.to_ascii_lowercase();
                    if let Some(v) = lower.strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                    if lower.starts_with("authorization:") {
                        authorization = header["authorization:".len()..].trim().to_string();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let (status, answer) = {
                    let mut fake = fake.lock();
                    if line.starts_with("POST /v1/oauth/tokens ") {
                        fake.token_asks.push(String::from_utf8_lossy(&body).into_owned());
                        (
                            200,
                            json!({"access_token": "fake-token", "token_type": "bearer", "expires_in": 3600}),
                        )
                    } else {
                        if line.contains("/tables") {
                            fake.signed.push(authorization);
                        }
                        if line.starts_with("GET /v1/config") {
                            fake.configs.push(line.trim_end().to_string());
                        }
                        let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                        answer(&mut fake, line.trim_end(), body)
                    }
                };
                let answer = answer.to_string();
                write!(
                    reader.into_inner(),
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                     Connection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .unwrap();
            }
        });
        url
    }

    fn answer(fake: &mut Fake, line: &str, body: Value) -> (u16, Value) {
        let location = fake.location().to_string();
        let loaded = |at: String, table: &TableMetadata| json!({"metadata-location": at, "metadata": table});
        let mut words = line.split(' ');
        let method = words.next().unwrap_or_default();
        let path = words.next().unwrap_or_default();
        let path = path.split('?').next().unwrap_or_default();
        // Any namespace and table name the one table.
        let shape: Vec<&str> = (path.split('/').enumerate())
            .map(|(i, part)| if i == 3 || i == 5 { "*" } else { part })
            .collect();
        match (method, shape.join("/").as_str()) {
            ("GET", "/v1/config") => (200, json!({})),
            ("GET", "/v1/namespaces/*/tables/*") if std::mem::take(&mut fake.unread) => (503, json!({})),
            ("GET", "/v1/namespaces/*/tables/*") => match &fake.table {
                Some(table) => (200, loaded(fake.metadata_location(), table)),
                None => (
                    404,
                    json!({"error": {"message": "no such table", "type": "NoSuchTableException", "code": 404}}),
                ),
            },
            ("POST", "/v1/namespaces/*/tables") => {
                let schema: Schema = serde_json::from_value(body["schema"].clone()).unwrap();
                let mut spec: PartitionSpec = serde_json::from_value(body["partition-spec"].clone()).unwrap();
                spec.spec_id = 0;
                let order = match &body["write-order"] {
                    Value::Null => json!({"order-id": 0, "fields": []}),
                    order => order.clone(),
                };
                let format_version = (body["properties"]["format-version"].as_str().unwrap().parse()).unwrap();
                let table = TableMetadata {
                    next_row_id: (format_version >= ROW_LINEAGE_VERSION).then_some(0),
                    format_version,
                    table_uuid: super::lake::TABLE_UUID.into(),
                    location: location.clone(),
                    last_sequence_number: 0,
                    last_column_id: max_id(&serde_json::to_value(&schema).unwrap()),
                    current_schema_id: schema.schema_id,
                    schemas: vec![schema],
                    default_spec_id: 0,
                    last_partition_id: spec.fields.iter().map(|f| f.field_id).max().unwrap_or(999),
                    partition_specs: vec![spec],
                    properties: serde_json::from_value(body["properties"].clone()).unwrap(),
                    current_snapshot_id: None,
                    snapshots: Vec::new(),
                    refs: BTreeMap::new(),
                    // Fields a catalog keeps that smeltr's writer does not read. A reader that follows the spec
                    // needs them to take the table.
                    other: BTreeMap::from([
                        ("last-updated-ms".into(), json!(0)),
                        ("sort-orders".into(), json!([order])),
                        ("default-sort-order-id".into(), order["order-id"].clone()),
                    ]),
                };
                fake.table = Some(table.clone());
                (200, loaded(fake.metadata_location(), &table))
            }
            ("POST", "/v1/namespaces/*/tables/*") => {
                let backdate_ms = fake.backdate_ms;
                if let Some(late) = fake.late.take() {
                    let table = fake.table.as_mut().unwrap();
                    if late["requirements"].as_array().unwrap().iter().all(|r| holds(table, r)) {
                        for update in late["updates"].as_array().unwrap() {
                            apply(table, update, backdate_ms);
                        }
                        fake.commits += 1;
                    }
                }
                if fake.faults.first() == Some(&Fault::Late) {
                    fake.faults.remove(0);
                    fake.late = Some(body);
                    return (503, json!({}));
                }
                let adds_snapshot = |body: &Value| body["updates"][0]["action"] == "add-snapshot";
                let meanwhile = fake.meanwhile.take_if(|_| adds_snapshot(&body));
                if let Some(update) = &meanwhile {
                    fake.log_metadata();
                    apply(fake.table.as_mut().unwrap(), update, 0);
                    fake.commits += 1;
                }
                let fault = if fake.faults.is_empty() || meanwhile.is_some() {
                    None
                } else {
                    Some(fake.faults.remove(0))
                };
                match fault {
                    Some(Fault::Dropped) => return (503, json!({})),
                    Some(Fault::Down) => {
                        fake.unread = true;
                        return (429, json!({}));
                    }
                    Some(Fault::Refused) => return (409, json!({"error": {"message": "another commit came first"}})),
                    Some(Fault::Replaced) => {
                        fake.table.as_mut().unwrap().table_uuid = OTHER_UUID.into();
                        return (409, json!({"error": {"message": "another commit came first"}}));
                    }
                    Some(Fault::Gone) => {
                        fake.table = None;
                        return (409, json!({"error": {"message": "another commit came first"}}));
                    }
                    Some(Fault::Moved) => {
                        fake.table.as_mut().unwrap().location = "gs://bucket/moved".into();
                        return (409, json!({"error": {"message": "another commit came first"}}));
                    }
                    Some(Fault::Denied) => return (403, json!({"error": {"message": "not allowed"}})),
                    Some(Fault::Ignored) => {
                        return (200, loaded(fake.metadata_location(), fake.table.as_ref().unwrap()));
                    }
                    _ => {}
                }
                let table = fake.table.as_ref().unwrap();
                for requirement in body["requirements"].as_array().unwrap() {
                    if !holds(table, requirement) {
                        return (409, json!({"error": {"message": "requirement failed"}}));
                    }
                }
                let updates = body["updates"].as_array().unwrap();
                // As Iceberg's `TableMetadata.addSnapshot` refuses one.
                if table.format_version >= ROW_LINEAGE_VERSION
                    && (updates.iter())
                        .any(|u| u["action"] == "add-snapshot" && u["snapshot"]["first-row-id"].is_null())
                {
                    let message = "Cannot add a snapshot: first-row-id is null";
                    return (400, json!({"error": {"message": message}}));
                }
                // As Iceberg's `TableMetadata.Builder` takes a schema that the table already has: it adds none, and
                // then refuses to make the last added one current.
                if (updates.iter().filter(|u| u["action"] == "add-schema"))
                    .any(|u| table.schemas.iter().any(|s| json!(s.fields) == u["schema"]["fields"]))
                {
                    let message = "Cannot set last added schema: no schema has been added";
                    return (400, json!({"error": {"message": message}}));
                }
                fake.log_metadata();
                let table = fake.table.as_mut().unwrap();
                for update in updates {
                    apply(table, update, backdate_ms);
                }
                fake.commits += 1;
                match fault {
                    Some(Fault::Lost) => (503, json!({})),
                    _ => (200, loaded(fake.metadata_location(), fake.table.as_ref().unwrap())),
                }
            }
            _ => (404, json!({})),
        }
    }

    fn max_id(value: &Value) -> i32 {
        match value {
            Value::Object(map) => map
                .iter()
                .map(|(k, v)| match (k.as_str(), v.as_i64()) {
                    ("id" | "element-id" | "key-id" | "value-id", Some(id)) => id as i32,
                    _ => max_id(v),
                })
                .max()
                .unwrap_or(0),
            Value::Array(values) => values.iter().map(max_id).max().unwrap_or(0),
            _ => 0,
        }
    }

    fn holds(table: &TableMetadata, requirement: &Value) -> bool {
        match requirement["type"].as_str().unwrap() {
            "assert-table-uuid" => requirement["uuid"] == table.table_uuid.as_str(),
            "assert-ref-snapshot-id" => {
                let name = requirement["ref"].as_str().unwrap();
                requirement["snapshot-id"].as_i64() == table.refs.get(name).map(|r| r.snapshot_id)
            }
            "assert-current-schema-id" => requirement["current-schema-id"] == table.current_schema_id,
            "assert-default-sort-order-id" => {
                requirement["default-sort-order-id"] == table.other["default-sort-order-id"]
            }
            "assert-last-assigned-field-id" => requirement["last-assigned-field-id"] == table.last_column_id,
            other => panic!("unknown requirement {other}"),
        }
    }

    fn apply(table: &mut TableMetadata, update: &Value, backdate_ms: i64) {
        match update["action"].as_str().unwrap() {
            "add-schema" => {
                let added: Schema = serde_json::from_value(update["schema"].clone()).unwrap();
                table.schemas.push(added);
                table.last_column_id = update["last-column-id"].as_i64().unwrap() as i32;
            }
            "set-current-schema" => {
                table.current_schema_id = match update["schema-id"].as_i64().unwrap() {
                    -1 => table.schemas.last().unwrap().schema_id,
                    id => {
                        table
                            .schemas
                            .iter()
                            .find(|s| i64::from(s.schema_id) == id)
                            .unwrap()
                            .schema_id
                    }
                };
            }
            "add-snapshot" => {
                let mut snapshot: Snapshot = serde_json::from_value(update["snapshot"].clone()).unwrap();
                snapshot.timestamp_ms -= backdate_ms;
                assert_eq!(snapshot.sequence_number, table.last_sequence_number + 1);
                table.last_sequence_number = snapshot.sequence_number;
                // As a catalog does: a snapshot takes its row ids from the table's next.
                if let Some(next) = table.next_row_id() {
                    assert_eq!(snapshot.first_row_id, Some(next), "a snapshot's first row id");
                    table.next_row_id = Some(next + snapshot.added_rows.expect("a version 3 snapshot's added rows"));
                }
                table.snapshots.push(snapshot);
            }
            "add-sort-order" => {
                let orders = table.other.get_mut("sort-orders").and_then(Value::as_array_mut);
                orders.unwrap().push(update["sort-order"].clone());
            }
            "set-default-sort-order" => {
                assert_eq!(update["sort-order-id"], -1);
                let added = table.other["sort-orders"].as_array().unwrap().last().unwrap()["order-id"].clone();
                table.other.insert("default-sort-order-id".into(), added);
            }
            "set-properties" => {
                let updates: BTreeMap<String, String> = serde_json::from_value(update["updates"].clone()).unwrap();
                table.properties.extend(updates);
            }
            "set-snapshot-ref" => {
                let main: SnapshotRef = serde_json::from_value(update.clone()).unwrap();
                table.current_snapshot_id = Some(main.snapshot_id);
                table.refs.insert(MAIN.into(), main);
            }
            "remove-snapshots" => {
                let ids: Vec<i64> = serde_json::from_value(update["snapshot-ids"].clone()).unwrap();
                table.snapshots.retain(|s| !ids.contains(&s.snapshot_id));
                // As Polaris 1.9.1 does: a removed snapshot's statistics entry goes with it.
                if let Some(entries) = table.other.get_mut("statistics").and_then(Value::as_array_mut) {
                    entries.retain(|e| !ids.iter().any(|id| e["snapshot-id"] == *id));
                }
            }
            "remove-snapshot-ref" => {
                table.refs.remove(update["ref-name"].as_str().unwrap());
            }
            // As a catalog does: the entry replaces the one its snapshot has.
            "set-statistics" => {
                let entry = update["statistics"].clone();
                let entries = table.other.entry("statistics".into()).or_insert_with(|| json!([]));
                let entries = entries.as_array_mut().unwrap();
                entries.retain(|e| e["snapshot-id"] != entry["snapshot-id"]);
                entries.push(entry);
            }
            "remove-statistics" => {
                let entries = table.other.get_mut("statistics").and_then(Value::as_array_mut);
                entries.unwrap().retain(|e| e["snapshot-id"] != update["snapshot-id"]);
            }
            other => panic!("unknown update {other}"),
        }
    }

    pub(super) fn st(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect(), false)
    }

    #[test]
    fn a_table_says_how_its_files_are_written_and_the_config_says_the_rest() {
        let config = config("http://catalog", &[]);
        let of = |properties: &[(&str, &str)]| {
            WriteSettings::of(
                &properties.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                &config,
            )
        };
        let (host, id) = (
            ColumnPath::from(vec!["http".into(), "host".into()]),
            ColumnPath::from("id"),
        );
        let own = WriterProperties::from(config.compression);

        let unsaid = of(&[]);
        assert_eq!(
            (unsaid.row_groups.bytes, unsaid.file_bytes),
            (ROW_GROUPS.bytes, config.max_object_bytes)
        );
        assert!(!unsaid.row_groups.uncompressed);
        let unsaid = unsaid.options;
        assert_eq!(unsaid.compression(&id), own.compression(&id));
        assert_eq!(unsaid.data_page_size_limit(), 1 << 20);
        assert_eq!(unsaid.data_page_row_count_limit(), 20_000);
        assert_eq!(unsaid.dictionary_page_size_limit(), 2 << 20);
        assert_eq!(unsaid.writer_version(), WriterVersion::PARQUET_1_0);
        assert!(unsaid.dictionary_enabled(&id));
        assert_eq!(unsaid.statistics_enabled(&id), EnabledStatistics::Page);
        assert_eq!(unsaid.bloom_filter_properties(&id), None);

        let said = of(&[
            (CODEC, "ZSTD"),
            (LEVEL, "7"),
            ("write.parquet.row-group-size-bytes", "8388608"),
            ("write.parquet.row-group-size-track-uncompressed", "True"),
            ("write.target-file-size-bytes", "268435456"),
            ("write.parquet.page-size-bytes", "65536"),
            ("write.parquet.page-row-limit", "500"),
            ("write.parquet.page-version", "v2"),
            ("write.parquet.dict-size-bytes", "4096"),
            ("write.parquet.dict-encoding-enabled.column.http.host", "false"),
            ("write.parquet.stats-enabled.column.http.host", "false"),
            ("write.parquet.dict-encoding-enabled.column.id", "true"),
            ("write.parquet.stats-enabled.column.id", "true"),
            ("write.parquet.bloom-filter-enabled.column.http.host", "true"),
            ("write.parquet.bloom-filter-fpp.column.http.host", "0.05"),
            ("write.parquet.bloom-filter-ndv.column.http.host", "100"),
            ("write.parquet.bloom-filter-max-bytes", "4096"),
            ("write.parquet.bloom-filter-enabled.column.id", "true"),
            ("write.parquet.bloom-filter-enabled.column.off", "false"),
        ]);
        assert_eq!((said.row_groups.bytes, said.file_bytes), (8 << 20, 256 << 20));
        assert!(said.row_groups.uncompressed);
        let said = said.options;
        let zstd = ::parquet::basic::ZstdLevel::try_new(7).unwrap();
        assert_eq!(said.compression(&id), ::parquet::basic::Compression::ZSTD(zstd));
        assert_eq!(said.data_page_size_limit(), 64 << 10);
        assert_eq!(said.data_page_row_count_limit(), 500);
        assert_eq!(said.write_batch_size(), 500);
        assert_eq!(said.dictionary_page_size_limit(), 4096);
        assert_eq!(said.writer_version(), WriterVersion::PARQUET_2_0);
        assert_eq!(said.statistics_truncate_length(), Some(64));
        assert_eq!(
            (said.dictionary_enabled(&host), said.dictionary_enabled(&id)),
            (false, true)
        );
        assert_eq!(said.statistics_enabled(&host), EnabledStatistics::None);
        assert_eq!(said.statistics_enabled(&id), EnabledStatistics::Page);
        let bloom = |column| said.bloom_filter_properties(column).map(|b| (b.fpp(), b.ndv()));
        assert_eq!(bloom(&host), Some((0.05, 100)));
        let most = bloom_ndv(None, BLOOM_FILTER_FPP, 4096);
        assert_eq!(bloom(&id), Some((BLOOM_FILTER_FPP, most)));
        assert_eq!(bloom(&ColumnPath::from("off")), None);

        // A page or dictionary size past the row group's size is cut to the row group's size. A value that does not
        // parse takes Iceberg's default.
        let odd = of(&[
            ("write.parquet.row-group-size-bytes", "4096"),
            ("write.parquet.page-size-bytes", "1099511627776"),
            ("write.parquet.page-row-limit", "0"),
            ("write.parquet.page-version", "v9"),
            ("write.parquet.dict-size-bytes", "1099511627776"),
            (CODEC, "brotli"),
        ])
        .options;
        assert_eq!(odd.data_page_size_limit(), 4096);
        assert_eq!(odd.data_page_row_count_limit(), 20_000);
        assert_eq!(odd.dictionary_page_size_limit(), 4096);
        assert_eq!(odd.writer_version(), WriterVersion::PARQUET_1_0);
        assert_eq!(odd.compression(&id), own.compression(&id));
    }

    pub(super) fn config(url: &str, partition_by: &[&str]) -> IcebergDestinationConfig {
        IcebergDestinationConfig {
            other_keys: Default::default(),
            changes: TableChanges::ALL,
            table: IcebergTable {
                catalog: url.to_string(),
                warehouse: None,
                sign_in: CatalogSignIn::None,
                namespace: vec!["ns".into()],
                name: "t".into(),
                storage: None,
            },
            partition_by: partition_by.iter().map(|t| t.to_string()).collect(),
            sort_order: Vec::new(),
            format_version: FORMAT_VERSION,
            compression: Compression::Zstd(3),
            in_flight: 2,
            max_object_bytes: 1 << 20,
            file_interval: Duration::from_secs(60),
            count_distinct_values: true,
            listed: ListedColumns::default(),
            comment: None,
        }
    }

    /// `config` as destination `d`, with a 16 MiB buffer and a 10-second stall.
    fn destination(config: &IcebergDestinationConfig) -> DestinationConfig {
        DestinationConfig {
            refused: Default::default(),
            id: crate::core::id::DestId::new(0),
            name: "d".into(),
            kind: crate::io::settings::DestinationKind::Iceberg(config.clone()),
            on_reject: crate::plan::config::Answer::Block,
            tls: None,
            stall_after: Duration::from_secs(10),
        }
    }

    pub(super) fn client(url: &str) -> Catalog {
        // The environment's proxy would carry a loopback call away.
        let agent = ureq::Agent::config_builder().proxy(None).build().new_agent();
        Catalog::new(url.to_string(), None, Auth::None, agent, Duration::from_secs(10))
    }

    /// Returns the fake catalog's table and its schema for `record`. The table gets `record`'s new columns, and is
    /// created when missing.
    pub(super) fn open(
        catalog: &mut Catalog,
        subject: &str,
        config: &IcebergDestinationConfig,
        record: &DataType,
    ) -> Result<(Loaded, Schema), IoError> {
        let loaded = load_or_create(catalog, subject, config, record)?;
        evolve(catalog, subject, config, record, loaded, |_, loaded, schema| {
            Ok((loaded, schema))
        })
    }

    /// A committer on the fake catalog's table, opened for `record`, writing into `store`.
    pub(super) fn committer(
        url: &str,
        config: &IcebergDestinationConfig,
        record: &DataType,
        store: &Arc<InMemory>,
    ) -> IcebergCommitter {
        let mut catalog = client(url);
        let (loaded, schema) = open(&mut catalog, "d", config, record).unwrap();
        IcebergCommitter::new(
            catalog,
            &destination(config),
            config,
            loaded,
            schema,
            Objects {
                store: store.clone(),
                runtime: objects::runtime().unwrap(),
                stall_after: Duration::from_secs(10),
                memory: crate::memory_bank::ample(),
            },
        )
        .unwrap()
    }

    impl IcebergCommitter {
        /// Opens the table again for files of the same schema.
        pub(super) fn reopen(&mut self) -> Result<(), String> {
            let loaded = load(&mut self.catalog, &self.config.table)?;
            fits(&loaded.metadata, &self.config)?;
            let (catalog, d) = (self.catalog.another(), destination(&self.config));
            let (schema, objects) = (self.fit.schema.clone(), self.fit.objects.clone());
            *self = IcebergCommitter::new(catalog, &d, &self.config.clone(), loaded, schema, objects)?;
            Ok(())
        }
    }

    fn file(committer: &IcebergCommitter, values: &[(&str, &str)], rows: u64) -> DataFile {
        let partition = Partition {
            table: None,
            part: 0,
            path: values.iter().map(|(n, v)| format!("{n}={v}")).collect(),
            values: values.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect(),
        };
        DataFile {
            path: committer.file_path(&partition, &crate::io::writers::file_id()),
            partition,
            size_bytes: 100,
            record_count: rows,
            metadata: None,
            sketches: Vec::new(),
            sort_order: Some(committer.fit.order.clone()).filter(|order| order.applied().is_some()),
        }
    }

    /// Compacts the table `committer` writes, as this worker's maintainer of it does, and reads it again.
    pub(in crate::io::iceberg) fn compaction(
        committer: &mut IcebergCommitter,
        maintenance: Maintenance,
    ) -> Result<usize, String> {
        let mut maintainer = committer.maintainer();
        let mut fit = maintainer.read()?;
        let compacted = maintainer.compact(&mut fit, maintenance);
        committer.reload().unwrap();
        compacted
    }

    /// The data files the table's current snapshot holds, by path, with their status in the manifest naming them.
    pub(super) fn live_files(committer: &IcebergCommitter) -> Vec<DataFileEntry> {
        let snapshot = committer.fit.metadata.current_snapshot().unwrap();
        let list = manifest::read_manifest_list(
            &committer
                .fit
                .get(&snapshot.manifest_list, &mut committer.fit.objects.memory.grant())
                .unwrap(),
        )
        .unwrap();
        list.iter()
            .flat_map(|m| {
                manifest::read_manifest(
                    &committer
                        .fit
                        .get(&m.manifest_path, &mut committer.fit.objects.memory.grant())
                        .unwrap(),
                    m,
                )
                .unwrap()
            })
            .filter(|e| e.status != Status::Deleted)
            .collect()
    }

    #[test]
    fn a_table_whose_files_could_not_be_named_in_a_key_is_refused() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let mut catalog = client(&url);
        let (loaded, schema) = open(&mut catalog, "d", &config, &st(&[("a", DataType::Str)])).unwrap();
        let unsorted = SortOrder::default();
        // A location whose key leaves a name exactly the room it needs, or a byte less.
        let at = |property: &str, hashed: bool, short: usize| {
            let mut metadata = loaded.metadata.clone();
            // The key is the bucket's own, after `s3://bucket/`; its name follows a `/`.
            let longest = match property {
                "write.data.path" if hashed => "0000/0000/0000/00000000/".len() + longest_data_name(&unsorted),
                "write.data.path" => longest_data_name(&unsorted),
                _ => LONGEST_META_NAME,
            };
            (metadata.properties).insert("write.object-storage.enabled".into(), hashed.to_string());
            let key = "k".repeat(objects::MAX_KEY_BYTES - 1 - longest + short);
            metadata
                .properties
                .insert(property.into(), format!("s3://bucket/{key}"));
            let store = Arc::new(InMemory::new());
            IcebergCommitter::new(
                client(&url),
                &destination(&config),
                &config,
                Loaded {
                    metadata,
                    ..loaded.clone()
                },
                schema.clone(),
                Objects {
                    store,
                    runtime: objects::runtime().unwrap(),
                    stall_after: Duration::from_secs(10),
                    memory: crate::memory_bank::ample(),
                },
            )
        };
        for (property, hashed) in [
            ("write.data.path", false),
            ("write.data.path", true),
            ("write.metadata.path", false),
        ] {
            assert!(at(property, hashed, 0).is_ok(), "{property} with a name's room");
            let Err(e) = at(property, hashed, 1) else {
                panic!("{property} a byte short of a name's room is refused");
            };
            assert!(e.contains("no room"), "{e}");
        }
    }

    #[test]
    fn a_table_that_asks_for_object_storage_paths_has_its_files_behind_a_hash() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        // This destination's files carry no writer's id, so their hashes are known.
        let mut config = config(&url, &["host"]);
        config.changes.maintain_table = false;
        let open = |properties: &[(&str, &str)]| {
            if let Some(table) = &mut fake.lock().table {
                table.properties = (properties.iter().map(|(k, v)| (k.to_string(), v.to_string()))).collect();
            }
            let record = st(&[("host", DataType::Str)]);
            committer(&url, &config, &record, &Arc::new(InMemory::new()))
        };
        let path = |committer: &IcebergCommitter, host: &str| {
            committer.file_path(&file(committer, &[("host", host)], 1).partition, "f")
        };
        let enabled = ("write.object-storage.enabled", "true");
        let bare = ("write.object-storage.partitioned-paths", "false");
        open(&[]);

        // The hash Iceberg's own tests expect of this name.
        let hashed = open(&[enabled]);
        assert_eq!(hashed.fit.data_key("a"), "wh/t/data/0101/0110/1001/10110010/a");
        assert_eq!(path(&hashed, "a"), hashed.fit.data_key("host=a/f.parquet"));
        // A partition too long to name in a key.
        let long = path(&hashed, &"h".repeat(objects::MAX_KEY_BYTES));
        assert_eq!(long, hashed.fit.data_key(&long[long.find("partition-").unwrap()..]));

        let unpartitioned = open(&[enabled, bare]);
        assert_eq!(unpartitioned.fit.data_key("a"), "wh/t/data/0101/0110/1001/10110010-a");
        assert_eq!(path(&unpartitioned, "a"), unpartitioned.fit.data_key("f.parquet"));

        assert_eq!(path(&open(&[bare]), "a"), "wh/t/data/host=a/f.parquet");
    }

    #[test]
    fn a_missing_table_is_created_from_the_record_and_partitioned_as_configured() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str), ("ts", DataType::DateTime)]);
        let committer = committer(
            &url,
            &config(&url, &["host", "day(ts)"]),
            &record,
            &Arc::new(InMemory::new()),
        );

        let table = fake.lock().table.clone().unwrap();
        assert_eq!(table.properties.get("format-version").map(String::as_str), Some("2"));
        assert_eq!(
            table.properties.get(DELETE_AFTER_COMMIT).map(String::as_str),
            Some("true")
        );
        let spec = table.spec().unwrap();
        let fields: Vec<_> = spec
            .fields
            .iter()
            .map(|f| (f.name.as_str(), &f.transform, f.source_id, f.field_id))
            .collect();
        assert_eq!(
            fields,
            [
                ("host", &Transform::Identity, 1, 1000),
                ("ts_day", &Transform::Day, 2, 1001)
            ]
        );
        assert_eq!(committer.fit.schema, *table.schema().unwrap());
        let partition = file(&committer, &[("host", "a"), ("ts_day", "2026-10-11")], 1).partition;
        let path = committer.file_path(&partition, &crate::io::writers::file_id());
        assert!(
            path.starts_with("wh/t/data/host=a/ts_day=2026-10-11/") && path.ends_with(".parquet"),
            "{path}"
        );
        assert!(named_by(&committer.writer, &path));
    }

    #[test]
    fn a_created_table_asks_for_the_destination_s_codec_and_level() {
        use crate::io::settings::GzipLevel;
        for (compression, codec, level) in [
            (Compression::Zstd(1), "zstd", Some("1")),
            (Compression::Zstd(19), "zstd", Some("19")),
            (Compression::Gzip(GzipLevel::Zlib(6)), "gzip", Some("6")),
            (Compression::Lz4(0), "lz4", None),
            (Compression::Snappy, "snappy", None),
            (Compression::None, "uncompressed", None),
        ] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let config = IcebergDestinationConfig {
                compression,
                ..config(&url, &[])
            };
            committer(
                &url,
                &config,
                &st(&[("host", DataType::Str)]),
                &Arc::new(InMemory::new()),
            );

            let properties = fake.lock().table.clone().unwrap().properties;
            assert_eq!(properties.get(CODEC).map(String::as_str), Some(codec));
            assert_eq!(properties.get(LEVEL).map(String::as_str), level, "{codec}");
        }
    }

    #[test]
    fn a_table_created_at_format_version_3_tracks_rows_and_holds_a_variant_as_one() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str), ("doc", DataType::Variant)]);
        let config = IcebergDestinationConfig {
            format_version: 3,
            ..config(&url, &["host"])
        };
        let mut committer = committer(&url, &config, &record, &store);
        committer.commit(&[file(&committer, &[("host", "a")], 3)]).unwrap();

        let table = fake.lock().table.clone().unwrap();
        assert_eq!(table.properties.get("format-version").map(String::as_str), Some("3"));
        let doc = table.schema().unwrap().fields[1].field_type.clone();
        assert_eq!(doc, Type::Primitive(Primitive::Other("variant".into())));
        let rows: Vec<_> = table.snapshots.iter().map(|s| (s.first_row_id, s.added_rows)).collect();
        assert_eq!(rows, [(Some(0), Some(3))]);
    }

    #[test]
    fn an_existing_table_keeps_its_format_version_under_a_destination_that_names_another() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str), ("doc", DataType::Variant)]);
        for (format_version, files) in [(2, 1), (3, 2)] {
            let config = IcebergDestinationConfig {
                format_version,
                ..config(&url, &[])
            };
            let mut committer = committer(&url, &config, &record, &store);
            committer.commit(&[file(&committer, &[], 1)]).unwrap();
            let table = fake.lock().table.clone().unwrap();
            assert_eq!((table.format_version, table.snapshots.len()), (2, files));
        }
    }

    /// In a version 2 table a variant is text, which a partition takes. From version 3 it is a variant, which no
    /// partition takes.
    #[test]
    fn a_created_table_is_partitioned_by_a_variant_only_at_format_version_2() {
        let record = st(&[("doc", DataType::Variant)]);
        let refusal = |format_version| {
            let config = IcebergDestinationConfig {
                format_version,
                ..config("http://catalog", &["doc"])
            };
            partition_refusal(&config, &record)
        };
        assert_eq!(refusal(2), None);
        let why = refusal(3).expect("a variant is no partition's source");
        assert!(why.contains("cannot be applied to a variant column"), "{why}");
    }

    #[test]
    fn a_record_that_gains_a_field_adds_its_column_before_any_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
        let wider = committer(
            &url,
            &config,
            &st(&[("a", DataType::Str), ("b", DataType::I64)]),
            &store,
        );

        let table = fake.lock().table.clone().unwrap();
        assert_eq!(table.schemas.len(), 2);
        assert_eq!(table.last_column_id, 2);
        assert_eq!(wider.fit.schema.schema_id, 1);
        assert_eq!(
            wider
                .fit
                .schema
                .fields
                .iter()
                .map(|f| (f.id, f.name.as_str()))
                .collect::<Vec<_>>(),
            [(1, "a"), (2, "b")]
        );

        let mut catalog = client(&url);
        let Err(e) = open(&mut catalog, "d", &config, &st(&[("a", DataType::I64)])) else {
            panic!("a column of another type must be refused");
        };
        assert!(e.message.contains('a'), "{e}");
    }

    /// A created table asks for the bloom filters its first rows name, whether or not its schema may change. A later
    /// one is added beside them where it may, and a property the table sets is kept, `false` too.
    #[test]
    fn a_table_gains_the_bloom_filters_rows_name_and_keeps_what_it_sets() {
        let record = st(&[
            ("a", DataType::Str),
            ("b", DataType::Str),
            ("c", DataType::Str),
            ("source", st(&[("ip", DataType::Str)])),
        ]);
        let columns = |names: &[&str]| ListedColumns {
            bloom_filters: names.iter().map(|n| n.to_string()).collect(),
            sort_order: None,
        };
        for evolve_schema in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let store = Arc::new(InMemory::new());
            let asked = |fake: &Mutex<Fake>| -> Vec<(String, String)> {
                let properties = fake.lock().table.clone().unwrap().properties;
                (properties.iter())
                    .filter_map(|(k, v)| Some((k.strip_prefix(BLOOM_FILTER)?.to_string(), v.clone())))
                    .collect()
            };
            let pairs = |set: &[(&str, &str)]| -> Vec<(String, String)> {
                set.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
            };
            let config = IcebergDestinationConfig {
                listed: columns(&["a", "source.ip"]),
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                ..config(&url, &[])
            };
            let mut open = committer(&url, &config, &record, &store);
            let created = pairs(&[("a", "true"), ("source.ip", "true")]);
            assert_eq!(asked(&fake), created);

            // Another writer turns one off after the destination last read the table.
            let off = (format!("{BLOOM_FILTER}b"), "false".to_string());
            fake.lock().table.as_mut().unwrap().properties.extend([off]);
            let commits = fake.lock().commits;
            open.ask(&columns(&["a", "b"]));
            assert_eq!(fake.lock().commits, commits, "nothing to add");
            open.ask(&columns(&["a", "b", "c"]));
            let (now, added) = match evolve_schema {
                true => (
                    pairs(&[("a", "true"), ("b", "false"), ("c", "true"), ("source.ip", "true")]),
                    1,
                ),
                false => (pairs(&[("a", "true"), ("b", "false"), ("source.ip", "true")]), 0),
            };
            assert_eq!(asked(&fake), now);
            assert_eq!(fake.lock().commits, commits + added);

            // The table still takes files, and a table already there is not given the list a creation takes.
            open.commit(&[file(&open, &[], 1)]).unwrap();
            let config = IcebergDestinationConfig {
                listed: columns(&["b"]),
                ..config
            };
            committer(&url, &config, &record, &store);
            assert_eq!(asked(&fake), now);
        }
    }

    /// Gives an open table's columns the comments of `schemas`, and returns the names of the events it logs.
    fn described(table: &mut IcebergCommitter, schemas: &[Arc<crate::schema::Schema>]) -> Vec<String> {
        let said = crate::logs::said(|| table.describe(schemas));
        said.into_iter().map(|(_, _, name, _)| name).collect()
    }

    /// The comment of each of the table's columns that has one, by its path.
    fn comments_of(fake: &Mutex<Fake>) -> Vec<(String, String)> {
        fn of(fields: &[NestedField], path: &str, out: &mut Vec<(String, String)>) {
            for f in fields {
                let path = parquet::at(path, &f.name);
                out.extend(f.doc.clone().map(|doc| (path.clone(), doc)));
                match &f.field_type {
                    Type::Struct(s) => of(&s.fields, &path, out),
                    Type::List(l) => {
                        if let Type::Struct(s) = &*l.element {
                            of(&s.fields, &path, out)
                        }
                    }
                    _ => {}
                }
            }
        }
        let mut out = Vec::new();
        of(
            &fake.lock().table.as_ref().unwrap().schema().unwrap().fields,
            "",
            &mut out,
        );
        out
    }

    /// Every column without a comment takes its field's description in one commit, nested ones too. A comment the table
    /// has is kept, one that was cleared is given again at the next opening, and `evolve schema` off gives none.
    #[test]
    fn a_tables_columns_take_the_descriptions_of_their_fields_as_comments() {
        let users = DataType::Array(Box::new(st(&[("name", DataType::Str)])));
        let record = st(&[
            ("a", DataType::Str),
            ("kept", DataType::Str),
            ("own", DataType::Str),
            ("source", st(&[("ip", DataType::Str)])),
            ("users", users),
        ]);
        let long = "é".repeat(300);
        let schemas = [crate::schema::tests::describing(&[
            ("a", "str", "two\n  lines"),
            ("kept", "str", "not this"),
            ("source.ip", "str", &long),
            ("users", "array<{...}>", "who"),
            ("users.name", "str", "a name"),
        ])];
        for evolve_schema in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let store = Arc::new(InMemory::new());
            let config = IcebergDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                ..config(&url, &[])
            };
            committer(&url, &config, &record, &store);
            // As an engine sets or clears a column's comment: in a schema it adds.
            let doc = |at: usize, doc: Option<&str>| {
                let mut fake = fake.lock();
                let table = fake.table.as_mut().unwrap();
                let mut schema = table.schema().unwrap().clone();
                schema.fields[at].doc = doc.map(str::to_string);
                schema.schema_id = table.next_schema_id();
                table.current_schema_id = schema.schema_id;
                table.schemas.push(schema);
            };
            doc(1, Some("an analyst's"));
            let mut table = committer(&url, &config, &record, &store);
            let commits = fake.lock().commits;
            if !evolve_schema {
                assert!(described(&mut table, &schemas).is_empty());
                assert_eq!(comments_of(&fake).len(), 1);
                assert_eq!(fake.lock().commits, commits);
                continue;
            }
            assert_eq!(described(&mut table, &schemas), ["comments_added"]);
            let expected = [
                ("a", "two lines"),
                ("kept", "an analyst's"),
                ("source.ip", &long),
                ("users", "who"),
                ("users.name", "a name"),
            ]
            .map(|(path, doc)| (path.to_string(), doc.to_string()));
            assert_eq!(comments_of(&fake), expected);
            assert_eq!(fake.lock().commits, commits + 1);
            assert!(described(&mut table, &schemas).is_empty(), "nothing to add");
            assert_eq!(fake.lock().commits, commits + 1);

            table.commit(&[file(&table, &[], 1)]).unwrap();
            let read = fake.lock().table.clone().unwrap();
            let snapshot = read.current_snapshot().unwrap();
            assert_eq!(snapshot.schema_id, Some(read.current_schema_id));

            doc(0, None);
            let mut again = committer(&url, &config, &record, &store);
            assert_eq!(described(&mut again, &schemas), ["comments_added"]);
            assert_eq!(comments_of(&fake), expected);
        }
    }

    /// The table's `comment` property.
    fn comment_of(fake: &Mutex<Fake>) -> Option<String> {
        fake.lock().table.as_ref().unwrap().properties.get("comment").cloned()
    }

    /// With `evolve schema` on, a table with no comment, or an empty one, takes its rows' comment in the commit that
    /// gives its columns theirs. A comment that is already there stays.
    #[test]
    fn a_table_takes_the_comment_of_its_rows() {
        let schemas = [crate::schema::tests::describing(&[("a", "str", "of a")])];
        for evolve_schema in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let store = Arc::new(InMemory::new());
            let config = IcebergDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                comment: Some("Logins".into()),
                ..config(&url, &[])
            };
            let mut table = committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
            let commits = fake.lock().commits;
            if !evolve_schema {
                assert!(described(&mut table, &schemas).is_empty());
                assert_eq!(comment_of(&fake), None);
                continue;
            }
            assert_eq!(described(&mut table, &schemas), ["comments_added"]);
            assert_eq!(comment_of(&fake).as_deref(), Some("Logins"));
            assert_eq!(comments_of(&fake), [("a".to_string(), "of a".to_string())]);
            assert_eq!(fake.lock().commits, commits + 1, "one commit for both");
            assert!(described(&mut table, &schemas).is_empty(), "nothing to add");

            // Another writer empties the comment, then sets its own. The table is opened again to read each.
            for (theirs, events, now) in [
                ("", &["comments_added"][..], "Logins"),
                ("an analyst's", &[], "an analyst's"),
            ] {
                let property = ("comment".to_string(), theirs.to_string());
                fake.lock().table.as_mut().unwrap().properties.extend([property]);
                let mut table = committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
                assert_eq!(described(&mut table, &[]), events);
                assert_eq!(comment_of(&fake).as_deref(), Some(now));
            }
        }
    }

    /// Records are written whether or not the catalog takes the comments, and a comment lost to a conflict is given in
    /// the next try.
    #[test]
    fn a_table_whose_comments_the_catalog_refuses_is_still_written() {
        let schemas = [crate::schema::tests::describing(&[("a", "str", "of a")])];
        for (fault, event) in [
            (Fault::Denied, "comments_not_added"),
            (Fault::Refused, "comments_added"),
            (Fault::Down, "comments_added"),
        ] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let store = Arc::new(InMemory::new());
            let mut table = committer(&url, &config(&url, &[]), &st(&[("a", DataType::Str)]), &store);
            fake.lock().faults.push(fault);
            assert_eq!(described(&mut table, &schemas), [event]);
            table.commit(&[file(&table, &[], 1)]).unwrap();
            assert_eq!(live_files(&table).len(), 1);
        }
    }

    /// Asks an open table for `listed`, and returns the names of the events it logs.
    fn asked(table: &mut IcebergCommitter, listed: &ListedColumns) -> Vec<String> {
        let said = crate::logs::said(|| table.ask(listed));
        for (_, _, name, fields) in &said {
            // A line about filters names the properties that ask for them.
            let properties = fields
                .iter()
                .find(|(field, _)| field == "properties")
                .map(|(_, v)| v.clone());
            let filters: Vec<_> = listed
                .bloom_filters
                .iter()
                .map(|c| format!("{BLOOM_FILTER}{c}"))
                .collect();
            let expected = name.starts_with("bloom_filters").then(|| format!("{filters:?}"));
            assert_eq!(properties, expected, "{name}");
        }
        said.into_iter().map(|(_, _, name, _)| name.to_string()).collect()
    }

    fn sorted_by(columns: &[&str]) -> ListedColumns {
        ListedColumns {
            bloom_filters: Vec::new(),
            sort_order: Some(columns.iter().map(|c| c.to_string()).collect()),
        }
    }

    /// The names of the columns the fake's table is sorted by.
    fn order_of(fake: &Mutex<Fake>) -> Vec<String> {
        let table = fake.lock().table.clone().unwrap();
        let order = sort::order(&table, sort::default_id(&table), table.schema().unwrap(), "t");
        order.keys.iter().map(|key| key.names.join(".")).collect()
    }

    /// Both are asked for past a conflict and a lost answer, and files are written without one the catalog denies.
    #[test]
    fn what_rows_list_is_added_past_a_conflict_or_an_outage_and_files_are_written_without_what_the_catalog_denies() {
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let filtered_by_a = ListedColumns {
            bloom_filters: vec!["a".into()],
            sort_order: None,
        };
        for (listed, added, denied) in [
            (filtered_by_a, "bloom_filters_added", "bloom_filters_not_added"),
            (sorted_by(&["a"]), "sort_order_set", "sort_order_not_set"),
        ] {
            for (fault, event) in [
                (Fault::Refused, Some(added)),
                (Fault::Down, Some(added)),
                (Fault::Lost, None),
                (Fault::Denied, Some(denied)),
            ] {
                let fake = Arc::new(Mutex::new(Fake::default()));
                let url = serve(fake.clone());
                let config = config(&url, &[]);
                let mut table = committer(&url, &config, &record, &Arc::new(InMemory::new()));
                fake.lock().faults = vec![fault];
                assert_eq!(asked(&mut table, &listed), Vec::from_iter(event));
                let holds = {
                    let table = fake.lock().table.clone().unwrap();
                    sort::was_given(&table) || table.properties.contains_key(&format!("{BLOOM_FILTER}a"))
                };
                assert_eq!(holds, event != Some(denied), "{listed:?}");
                if holds {
                    // With the table gone, a catalog that was asked would answer with a refusal.
                    let gone = fake.lock().table.take();
                    assert!(asked(&mut table, &listed).is_empty(), "the table has {listed:?}");
                    fake.lock().table = gone;
                }
                let files = [file(&table, &[], 1)];
                table.commit(&files).unwrap();
            }
        }
    }

    /// A created table is sorted from its first file by what its first rows name, whether or not it may change later. One
    /// already there is given an order only where it may change and never had one, and keeps any other.
    #[test]
    fn a_table_that_never_had_a_sort_order_takes_the_first_its_rows_name() {
        let record = st(&[("a", DataType::Str), ("source", st(&[("ip", DataType::Str)]))]);
        for evolve_schema in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let store = Arc::new(InMemory::new());
            let unsorted = IcebergDestinationConfig {
                changes: TableChanges {
                    evolve_schema,
                    ..TableChanges::ALL
                },
                ..config(&url, &[])
            };
            let config = IcebergDestinationConfig {
                listed: sorted_by(&["source.ip", "a"]),
                ..unsorted.clone()
            };
            let mut created = committer(&url, &config, &record, &store);
            assert_eq!(order_of(&fake), ["source.ip", "a"]);
            created.commit(&[file(&created, &[], 1)]).unwrap();
            assert_eq!(live_files(&created)[0].sort_order_id, Some(1));
            let commits = fake.lock().commits;
            assert!(asked(&mut created, &config.listed).is_empty(), "it has that order");
            assert_eq!(asked(&mut created, &sorted_by(&["a"])), ["sort_order_kept"]);
            assert_eq!(fake.lock().commits, commits);

            fake.lock().table = None;
            let mut open = committer(&url, &unsorted, &record, &store);
            assert!(order_of(&fake).is_empty());
            let (event, order): (_, &[&str]) = match evolve_schema {
                true => ("sort_order_set", &["a"]),
                false => ("sort_order_kept", &[]),
            };
            let before = file(&open, &[], 1);
            assert_eq!(asked(&mut open, &sorted_by(&["a"])), [event]);
            assert_eq!(order_of(&fake), order);
            if evolve_schema {
                // A file written before the order was set commits, and is not marked as sorted.
                open.commit(&[file(&open, &[], 1), before]).unwrap();
                let mut marks: Vec<_> = live_files(&open).iter().map(|f| f.sort_order_id).collect();
                marks.sort();
                assert_eq!(marks, [None, Some(1)]);

                // Someone removes the order: it stays removed.
                fake.lock()
                    .table
                    .as_mut()
                    .unwrap()
                    .other
                    .insert("default-sort-order-id".into(), json!(0));
                open.reopen().unwrap();
                assert_eq!(asked(&mut open, &sorted_by(&["a"])), ["sort_order_kept"]);
                assert!(order_of(&fake).is_empty());
            }
        }
    }

    #[test]
    fn a_codec_smeltr_lacks_is_warned_about_as_the_table_opens_and_not_after_each_commit() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let record = st(&[("a", DataType::Str)]);
        let open = || committer(&url, &config, &record, &Arc::new(InMemory::new()));
        drop(open());
        let codec = (CODEC.to_string(), "brotli".to_string());
        fake.lock().table.as_mut().unwrap().properties.extend([codec]);
        let mut table = None;
        let said = crate::logs::said(|| table = Some(open()));
        assert_eq!(
            said.iter()
                .filter(|(_, _, name, _)| *name == "codec_not_written")
                .count(),
            1
        );
        let properties = &table.unwrap().fit.metadata.properties;
        let said = crate::logs::said(|| drop(WriteSettings::of(properties, &config)));
        assert!(said.is_empty());
    }

    /// The order may come from rows of another record type than the one the table is created for.
    #[test]
    fn a_table_whose_record_lacks_a_column_of_the_sort_order_is_created_unsorted() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            listed: sorted_by(&["a", "b"]),
            ..config(&url, &[])
        };
        let mut table = committer(&url, &config, &st(&[("a", DataType::Str)]), &Arc::new(InMemory::new()));
        assert_eq!(asked(&mut table, &config.listed), ["sort_order_not_set"]);
        assert!(order_of(&fake).is_empty());
        let files = [file(&table, &[], 1)];
        table.commit(&files).unwrap();
    }

    /// Two workers that open one table name different orders: the first to commit gives it, and the other keeps that.
    #[test]
    fn of_two_workers_that_give_a_table_a_sort_order_the_first_does() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let record = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let tables = [(); 2].map(|_| committer(&url, &config, &record, &store));
        let events: Vec<Vec<String>> = std::thread::scope(|scope| {
            let asks: Vec<_> = (tables.into_iter().zip(["a", "b"]))
                .map(|(mut table, column)| scope.spawn(move || asked(&mut table, &sorted_by(&[column]))))
                .collect();
            asks.into_iter().map(|ask| ask.join().unwrap()).collect()
        });
        assert_eq!(fake.lock().commits, 1);
        let given = if events[0] == ["sort_order_set"] { 0 } else { 1 };
        assert_eq!(events[given], ["sort_order_set"]);
        assert_eq!(events[1 - given], ["sort_order_kept"]);
        assert_eq!(order_of(&fake), [["a", "b"][given]]);
    }

    #[test]
    fn a_table_it_may_not_change_is_refused_before_anything_is_committed() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let fixed = |auto_create, evolve_schema| IcebergDestinationConfig {
            changes: TableChanges {
                auto_create,
                evolve_schema,
                ..TableChanges::ALL
            },
            ..config.clone()
        };
        let record = st(&[("a", DataType::Str)]);
        let Err(e) = open(&mut client(&url), "d", &fixed(false, true), &record) else {
            panic!("a missing table must be refused with auto-create off");
        };
        assert!(e.is_rejection() && e.message.contains("`auto-create` is off"), "{e}");
        assert!(fake.lock().table.is_none(), "no table is created");

        committer(&url, &config, &record, &store);
        let wider = st(&[("a", DataType::Str), ("b", DataType::I64), ("c", DataType::Bool)]);
        let Err(e) = open(&mut client(&url), "d", &fixed(true, false), &wider) else {
            panic!("a record the table lacks columns of must be refused with evolve schema off");
        };
        assert!(
            e.is_rejection() && e.message.contains("has no columns for: b, c."),
            "{e}"
        );
        assert_eq!(
            fake.lock().table.as_ref().unwrap().schemas.len(),
            1,
            "no column is added"
        );
        // A record the table holds every column of is written as before.
        committer(&url, &fixed(false, false), &record, &store);
    }

    #[test]
    fn a_table_that_cannot_be_written_is_refused_before_anything_is_committed() {
        let refused = |change: fn(&mut Fake), why: &str| {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let mut config = config(&url, &["p"]);
            let record = st(&[("p", DataType::Str), ("a", DataType::Str)]);
            open(&mut client(&url), "d", &config, &record).unwrap();
            change(&mut fake.lock());

            let mut secrets = HeldSecrets::default();
            secrets.set_stored([
                ("id".to_string(), 1, "AKIDEXAMPLE".to_string()),
                ("secret".to_string(), 1, "s".to_string()),
            ]);
            let key = |name: &str| SecretRef::LeaderStored {
                name: name.into(),
                version: 1,
            };
            config.table.storage = Some(S3Access {
                region: Some("us-east-1".into()),
                sign_in: AwsSignIn::Key(AccessKey {
                    id: key("id"),
                    secret: key("secret"),
                }),
                ..S3Access::default()
            });
            // The record leaves out the partition column and has a column that the table lacks.
            let refused = target(
                &config,
                &destination(&config),
                &crate::memory_bank::ample(),
                &st(&[("a", DataType::Str), ("b", DataType::Str)]).into(),
                &secrets,
                &objects::runtime().unwrap(),
                &client(&url),
            )
            .err();
            assert_eq!(fake.lock().commits, 0, "a refused table gained a commit: {why}");
            let e = refused.expect("the table is refused");
            assert!(e.is_rejection() && e.message.contains(why), "{e}");
        };
        fn decimal(fake: &mut Fake) -> &mut NestedField {
            let p = &mut fake.table.as_mut().unwrap().schemas[0].fields[0];
            p.field_type = Type::Primitive(Primitive::Other("decimal(9,2)".into()));
            p
        }
        refused(
            |fake| {
                decimal(fake);
            },
            "cannot be applied to a decimal(9,2) column",
        );
        refused(
            |fake| {
                decimal(fake).other.insert("write-default".into(), json!("abc"));
                fake.table.as_mut().unwrap().partition_specs[0].fields.clear();
            },
            "which is not of type decimal(9,2)",
        );
        refused(
            |fake| {
                let table = fake.table.as_mut().unwrap();
                (table.properties).insert("write.data.path".into(), "s3://elsewhere/data".into());
            },
            "is in another store than its location",
        );
        // Smeltr does not use an AWS access key for a table in Google Cloud Storage.
        let gcs = "take out the access key";
        refused(
            |fake| fake.table.as_mut().unwrap().location = "gs://bucket/wh/t".into(),
            gcs,
        );
        refused(|fake| fake.faults.push(Fault::Moved), gcs);
    }

    #[test]
    fn an_unknown_column_the_record_writes_takes_its_type_where_the_schema_may_change() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        committer(&url, &config, &st(&[("a", DataType::Str)]), &Arc::new(InMemory::new()));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.last_column_id = 2;
            table.schemas[0].fields.push(NestedField {
                id: 2,
                name: "u".into(),
                required: false,
                field_type: Type::Primitive(Primitive::Other("unknown".into())),
                doc: None,
                other: Default::default(),
            });
        }
        let record = st(&[("a", DataType::Str), ("u", DataType::I64)]);
        let fixed = IcebergDestinationConfig {
            changes: TableChanges {
                auto_create: true,
                evolve_schema: false,
                ..TableChanges::ALL
            },
            ..config.clone()
        };
        let Err(e) = open(&mut client(&url), "d", &fixed, &record) else {
            panic!("an unknown column the record writes must be refused with evolve schema off");
        };
        assert!(
            e.message
                .contains("the table's `unknown` columns the record writes: u."),
            "{e}"
        );
        assert_eq!(fake.lock().table.as_ref().unwrap().schemas.len(), 1);

        open(&mut client(&url), "d", &config, &record).unwrap();
        let table = fake.lock().table.clone().unwrap();
        let u = table.schema().unwrap().fields.iter().find(|f| f.name == "u").cloned();
        assert_eq!(
            u.map(|f| (f.id, f.field_type)),
            Some((2, Type::Primitive(Primitive::Long)))
        );
        assert_eq!(table.last_column_id, 2);
    }

    #[test]
    fn a_column_added_joins_the_tables_name_mapping() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let store = Arc::new(InMemory::new());
        committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
        committer(
            &url,
            &config,
            &st(&[("a", DataType::Str), ("b", DataType::Str)]),
            &store,
        );
        let table = fake.lock().table.clone().unwrap();
        assert_eq!(
            table.properties.get(NAME_MAPPING),
            None,
            "a table with no mapping gets none"
        );

        let mapping = r#"[{"field-id":1,"names":["a"]}]"#;
        fake.lock()
            .table
            .as_mut()
            .unwrap()
            .properties
            .insert(NAME_MAPPING.into(), mapping.into());
        let record = st(&[("a", DataType::Str), ("b", DataType::Str), ("c", DataType::Str)]);
        committer(&url, &config, &record, &store);
        let table = fake.lock().table.clone().unwrap();
        assert_eq!(
            table.properties.get(NAME_MAPPING).map(String::as_str),
            Some(r#"[{"names":["a"],"field-id":1},{"names":["c"],"field-id":3}]"#),
            "`b` was added before the table had a mapping, and is not in it"
        );
    }

    #[test]
    fn a_new_key_is_refused_where_the_schema_may_not_change() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            changes: TableChanges {
                auto_create: true,
                evolve_schema: false,
                ..TableChanges::ALL
            },
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &Arc::new(InMemory::new()));

        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let why = String::from(committer.widen(&config, &route, &widened).unwrap_err());
        assert!(why.contains("has no columns for: k."), "{why}");
        assert_eq!(fake.lock().table.as_ref().unwrap().schemas.len(), 1);
    }

    #[test]
    fn a_key_written_in_a_column_of_its_own_adds_the_column_as_it_arrives() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &store);
        assert_eq!(committer.fit.schema.fields.len(), 1, "no key has arrived");

        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let schema = committer.widen(&config, &route, &widened).unwrap();
        let table = fake.lock().table.clone().unwrap();
        let k = table.schema().unwrap().fields.iter().find(|f| f.name == "k").cloned();
        assert_eq!(
            k.map(|f| (f.id, f.field_type)),
            Some((2, Type::Primitive(Primitive::String)))
        );
        assert_eq!(committer.fit.schema.schema_id, table.current_schema_id);
        let field = schema.written().field_with_name("k").unwrap();
        assert_eq!(field.metadata().get("PARQUET:field_id").map(String::as_str), Some("2"));
        let writer = parquet::FileWriter::open(&schema, &config.compression.into());
        assert_eq!(
            writer.codec_bytes(),
            2 * crate::io::sketch::SKETCH_BYTES,
            "its files sketch the key's column too"
        );
        // Widened again by the same key, the table already holds its column and no schema is added.
        committer.widen(&config, &route, &widened).unwrap();
        assert_eq!(fake.lock().table.as_ref().unwrap().schemas.len(), 2);
    }

    #[test]
    fn a_new_key_adds_no_column_once_another_writer_changes_the_partition_spec() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &Arc::new(InMemory::new()));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let mut spec = table.partition_specs[0].clone();
            spec.spec_id += 1;
            spec.fields.push(PartitionField {
                name: "a_zorder".into(),
                transform: Transform::Other("zorder".into()),
                source_id: 1,
                source_ids: None,
                field_id: 1000,
            });
            table.default_spec_id = spec.spec_id;
            table.partition_specs.push(spec);
        }

        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Unfit(why) if why.contains("partition spec")),
            "{refused:?}"
        );
        assert_eq!(fake.lock().table.as_ref().unwrap().schemas.len(), 1);
        let why = committer.reopen().unwrap_err();
        assert!(why.contains("the transform zorder cannot be applied"), "{why}");
    }

    /// A catalog that cannot be reached says nothing about the record. Its key gets a column once the catalog answers.
    #[test]
    fn a_key_whose_column_the_catalog_refuses_is_refused_and_one_it_cannot_add_yet_waits() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &Arc::new(InMemory::new()));
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);

        fake.lock().faults.push(Fault::Denied);
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Row(why) if why.contains("not allowed")),
            "{refused:?}"
        );
        let agent = ureq::Agent::config_builder().proxy(None).build().new_agent();
        committer.catalog = Catalog::new(url, None, Auth::None, agent, Duration::from_secs(1));
        fake.lock().faults = vec![Fault::Dropped; 10_000];
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert!(matches!(&refused, Refused::Waits(_)), "{refused:?}");
        fake.lock().faults.clear();
        let table = fake.lock().table.clone();
        fake.lock().faults.push(Fault::Gone);
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Waits(why) if why.contains(DROPPED)),
            "dropped while its column is added, the row waits, and the next try finds it gone: {refused:?}"
        );
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert_eq!(refused, Refused::Unfit(DROPPED.into()));

        fake.lock().table = table;
        fake.lock().faults.push(Fault::Down);
        committer.widen(&config, &route, &widened).unwrap();
        assert_eq!(fake.lock().table.as_ref().unwrap().schemas.len(), 2);
    }

    /// Files open for the table replaced have its field ids, which name other columns of the new table.
    #[test]
    fn a_committer_does_not_take_on_a_table_that_replaced_its_own_while_a_column_is_added() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &Arc::new(InMemory::new()));
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        fake.lock().faults.push(Fault::Replaced);
        for replaced in ["while its column is added", "before that"] {
            let refused = committer.widen(&config, &route, &widened).unwrap_err();
            assert!(
                matches!(&refused, Refused::Unfit(why) if why == REPLACED),
                "{replaced}: {refused:?}"
            );
        }
        let refused = committer.commit(&[file(&committer, &[], 1)]).unwrap_err();
        assert!(
            matches!(&refused, CommitError::Unfit(why) if why == REPLACED),
            "{refused:?}"
        );
        assert!(fake.lock().table.as_ref().unwrap().snapshots.is_empty());
    }

    /// The new table has the record's column under another id. The destination opens it without a restart, and writes
    /// each row once.
    #[test]
    fn a_table_dropped_or_replaced_while_a_destination_writes_to_it_is_opened_again() {
        use crate::io::{OwnedRecord, RecordOf};
        let record = st(&[("a", DataType::Str)]);
        for replaced in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let config = config(&url, &[]);
            let (store, opened) = (Arc::new(InMemory::new()), Arc::new(Mutex::new(0)));
            let open = {
                let (url, config, record) = (url.clone(), config.clone(), record.clone());
                let (store, opened) = (store.clone(), opened.clone());
                move |_: &str, _: &WrittenRecord, _: &ListedColumns, _: Option<String>| {
                    *opened.lock() += 1;
                    let committer = committer(&url, &config, &record, &store);
                    Ok(assemble(&config, &record, committer, store.clone())?.0)
                }
            };
            let tables = Tables {
                default: config.table.name.clone(),
                records: Records::from([(RecordOf::Route(0), record.clone().into())]),
                sort_order: Vec::new(),
                open: Box::new(open),
            };
            let dest = FileDestination::new(
                "iceberg",
                "d",
                FileConfig::new(&destination(&config), Duration::from_millis(100), 1),
                Writes::Tables(tables),
                objects::runtime().unwrap(),
                crate::memory_bank::ample(),
            );
            let schema = parquet::Schema::route(&record).unwrap();
            let text = Arc::new(arrow_array::StringArray::from(vec!["x"]));
            let batch = arrow_array::RecordBatch::try_new(schema.arrow().clone(), vec![text]).unwrap();
            let chunk = Arc::new(parquet::Chunk::new(batch, None, Vec::new()));
            let row = [OwnedRecord {
                record_of: Some(RecordOf::Route(0)),
                columns: Some(parquet::Columns { chunk, row: 0 }),
                ..Default::default()
            }];
            crate::fake::hand_over(&dest, 1, &row).unwrap();
            crate::fake::answered(&dest, 1).unwrap();

            fake.lock().table = None;
            if replaced {
                let record = st(&[("first", DataType::Str), ("a", DataType::Str)]);
                super::tests::open(&mut client(&url), "d", &config, &record).unwrap();
                fake.lock().table.as_mut().unwrap().table_uuid = OTHER_UUID.into();
            }
            // The commit finds the table gone, so the batch is handed over again, as the egress thread does.
            crate::fake::hand_over(&dest, 2, &row).unwrap();
            let why = crate::fake::answered(&dest, 1).unwrap_err();
            assert!(why.message.contains(if replaced { REPLACED } else { DROPPED }), "{why}");
            crate::fake::hand_over(&dest, 3, &row).unwrap();
            crate::fake::answered(&dest, 1).unwrap();
            assert_eq!(*opened.lock(), 2);

            let table = committer(&url, &config, &record, &store);
            let files = live_files(&table);
            assert_eq!(files.iter().map(|f| f.record_count).sum::<i64>(), 1);
            let a = table.fit.schema.fields.iter().find(|f| f.name == "a").unwrap().id;
            assert_eq!(a, if replaced { 2 } else { 1 });
            let bytes = (table.fit)
                .get(&files[0].file_path, &mut table.fit.objects.memory.grant())
                .unwrap();
            let bytes = tokio_util::bytes::Bytes::from(bytes);
            let written = ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            let column = written.parquet_schema().column(0);
            assert_eq!(column.self_type().get_basic_info().id(), a);
        }
    }

    #[test]
    fn a_key_whose_column_the_table_holds_as_another_type_is_refused() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        committer(
            &url,
            &config,
            &st(&[("a", DataType::Str), ("k", DataType::I64)]),
            &store,
        );
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &store);
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let refused = committer.widen(&config, &route, &widened).unwrap_err();
        assert!(
            matches!(&refused, Refused::Row(why) if why.contains('k')),
            "{refused:?}"
        );
    }

    #[test]
    fn a_table_of_another_format_version_or_encrypted_is_refused() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let record = st(&[("a", DataType::Str)]);
        committer(&url, &config, &record, &Arc::new(InMemory::new()));

        fake.lock().table.as_mut().unwrap().format_version = 4;
        let Err(e) = open(&mut client(&url), "d", &config, &record) else {
            panic!("a version 4 table must be refused");
        };
        assert!(
            e.message.contains("format version 4, and versions 2 and 3 are written"),
            "{e}"
        );

        fake.lock().table.as_mut().unwrap().format_version = 1;
        let Err(e) = open(&mut client(&url), "d", &config, &record) else {
            panic!("a version 1 table must be refused");
        };
        assert!(
            e.message
                .contains("in Spark with ALTER TABLE ns.t SET TBLPROPERTIES ('format-version'='2')"),
            "{e}"
        );

        let mut held = fake.lock();
        let table = held.table.as_mut().unwrap();
        table.format_version = 2;
        table.properties.insert("encryption.key-id".into(), "k".into());
        drop(held);
        let Err(e) = open(&mut client(&url), "d", &config, &record) else {
            panic!("an encrypted table must be refused");
        };
        assert!(e.message.contains("encrypted"), "{e}");

        let mut held = fake.lock();
        let table = held.table.as_mut().unwrap();
        table.format_version = 3;
        table.properties.clear();
        table.other.insert(
            "encryption-keys".into(),
            json!([{"key-id": "k", "encrypted-key-metadata": "AA=="}]),
        );
        drop(held);
        let Err(e) = open(&mut client(&url), "d", &config, &record) else {
            panic!("a version 3 table with encryption keys must be refused");
        };
        assert!(e.message.contains("encrypted"), "{e}");

        let mut held = fake.lock();
        let table = held.table.as_mut().unwrap();
        table.other.clear();
        table.partition_specs[0].fields.push(PartitionField {
            name: "both".into(),
            transform: Transform::Other("zorder".into()),
            source_id: crate::io::iceberg::metadata::NO_SOURCE,
            source_ids: Some(vec![1, 2]),
            field_id: 1000,
        });
        drop(held);
        let Err(e) = open(&mut client(&url), "d", &config, &record) else {
            panic!("a partition field of several columns must be refused");
        };
        assert!(
            e.message
                .contains("partition field both is a transform of several columns"),
            "{e}"
        );
    }

    #[test]
    fn a_version_3_table_takes_each_snapshot_s_row_ids_from_its_next() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let mut committer = committer(&url, &config, &record, &store);
        // Upgraded from version 2 after a first snapshot, which keeps no row ids.
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
            // So that the third commit merges the second's two manifests.
            table
                .properties
                .insert("commit.manifest.min-count-to-merge".into(), "2".into());
        }
        let mut committer = self::committer(&url, &config, &record, &store);
        committer
            .commit(&[file(&committer, &[], 4), file(&committer, &[], 5)])
            .unwrap();
        committer.commit(&[file(&committer, &[], 6)]).unwrap();

        let table = fake.lock().table.clone().unwrap();
        let rows: Vec<_> = table.snapshots.iter().map(|s| (s.first_row_id, s.added_rows)).collect();
        // The second snapshot gives row ids to its own 9 rows and to the first snapshot's 3. The third gives them to
        // its own 6, and to the manifest it merges the second's two into, whose files keep the ones they have.
        assert_eq!(rows, [(None, None), (Some(100), Some(12)), (Some(112), Some(18))]);
        assert_eq!(table.next_row_id, Some(130));
        let list = manifest::read_manifest_list(
            &committer
                .fit
                .get(
                    &table.snapshots[2].manifest_list,
                    &mut committer.fit.objects.memory.grant(),
                )
                .unwrap(),
        )
        .unwrap();
        assert_eq!(list.len(), 2, "the second snapshot's manifests are merged");

        // Every live file's rows hold their own row ids, none shared.
        let mut ranges: Vec<(i64, i64)> = live_files(&committer)
            .into_iter()
            .map(|e| {
                let first = e.first_row_id.expect("every live file has a first row id");
                (first, first + e.record_count)
            })
            .collect();
        ranges.sort();
        assert_eq!(ranges, [(100, 104), (104, 109), (109, 112), (112, 118)]);
    }

    #[test]
    fn a_new_column_that_other_writers_keep_beating_is_tried_until_the_stall_timeout() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        open(&mut client(&url), "d", &config, &st(&[("a", DataType::Str)])).unwrap();
        fake.lock().faults = vec![Fault::Refused; 10_000];
        let stall_after = Duration::from_secs(1);
        let agent = ureq::Agent::config_builder().proxy(None).build().new_agent();
        let mut catalog = Catalog::new(url, None, Auth::None, agent, stall_after);

        let started = Instant::now();
        let wider = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let Err(e) = open(&mut catalog, "d", &config, &wider) else {
            panic!("no change of the table's schema was let through");
        };

        assert!(started.elapsed() >= stall_after, "{:?}", started.elapsed());
        assert!(e.message.contains("other writer commits interrupted the write"), "{e}");
        assert!(!e.is_rejection(), "{e}");
    }

    #[test]
    fn a_table_whose_new_column_the_catalog_refuses_is_refused_at_once() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let mut catalog = client(&url);
        open(&mut catalog, "d", &config, &st(&[("a", DataType::Str)])).unwrap();
        let wider = st(&[("a", DataType::Str), ("b", DataType::Str)]);

        fake.lock().faults = vec![Fault::Denied; 2];
        let Err(e) = open(&mut catalog, "d", &config, &wider) else {
            panic!("the catalog let no column be added");
        };
        assert!(e.message.contains("not allowed") && e.is_rejection(), "{e}");
        assert_eq!(
            fake.lock().faults,
            [Fault::Denied],
            "a refused commit is not made again"
        );

        fake.lock().faults = vec![Fault::Down];
        open(&mut catalog, "d", &config, &wider).unwrap();
    }

    #[test]
    fn a_new_column_the_catalogs_answer_lacks_is_committed_once() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let mut catalog = client(&url);
        open(&mut catalog, "d", &config, &st(&[("a", DataType::Str)])).unwrap();
        fake.lock().faults = vec![Fault::Ignored; 2];

        let wider = st(&[("a", DataType::Str), ("b", DataType::Str)]);
        let Err(e) = open(&mut catalog, "d", &config, &wider) else {
            panic!("the table lacks the column");
        };

        assert!(e.message.contains("does not have them") && !e.is_rejection(), "{e}");
        assert_eq!(fake.lock().faults, [Fault::Ignored], "the second commit was never made");
    }

    #[test]
    fn destinations_opened_together_first_commit_at_different_times() {
        let interval = Duration::from_secs(300);
        let d = destination(&config("http://localhost", &[]));
        let sooner: Vec<Duration> = (0..100).map(|_| FileConfig::new(&d, interval, 1).head_start).collect();
        assert!(sooner.iter().all(|s| *s <= interval), "{sooner:?}");
        // 100 draws leave a half of the interval empty once in 2^99.
        assert!(sooner.iter().any(|s| *s < interval / 2), "{sooner:?}");
        assert!(sooner.iter().any(|s| *s > interval / 2), "{sooner:?}");
    }

    #[test]
    fn a_table_upgraded_to_version_3_while_it_is_open_takes_the_next_commit() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let mut committer = committer(&url, &config, &st(&[("host", DataType::Str)]), &store);
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        fake.lock().table.as_mut().unwrap().format_version = 3;

        committer.commit(&[file(&committer, &[], 4)]).unwrap();

        let table = fake.lock().table.clone().unwrap();
        let rows: Vec<_> = table.snapshots.iter().map(|s| (s.first_row_id, s.added_rows)).collect();
        assert_eq!(rows, [(None, None), (Some(0), Some(7))]);
    }

    #[test]
    fn each_commit_adds_a_snapshot_on_the_last_holding_every_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &Arc::new(InMemory::new()));

        let first = [
            file(&committer, &[("host", "a")], 3),
            file(&committer, &[("host", "b")], 4),
        ];
        committer.commit(&first).unwrap();
        let second = [file(&committer, &[("host", "a")], 5)];
        committer.commit(&second).unwrap();

        let table = fake.lock().table.clone().unwrap();
        assert_eq!(table.snapshots.len(), 2);
        assert_eq!(
            table.snapshots[1].parent_snapshot_id,
            Some(table.snapshots[0].snapshot_id)
        );
        let summary = &table.snapshots[1].summary;
        assert_eq!(summary.get("total-records").map(String::as_str), Some("12"));
        assert_eq!(summary.get("total-data-files").map(String::as_str), Some("3"));

        let mut live: Vec<_> = live_files(&committer)
            .into_iter()
            .map(|e| {
                (
                    e.partition,
                    e.record_count,
                    e.file_path.starts_with("s3://bucket/wh/t/data/host="),
                )
            })
            .collect();
        live.sort_by_key(|(_, rows, _)| *rows);
        let host = |h: &str| vec![Some(Literal::String(h.into()))];
        assert_eq!(live, [(host("a"), 3, true), (host("b"), 4, true), (host("a"), 5, true)]);
    }

    /// `file` carrying a sketch of column `field_id` that holds `values`.
    pub(in crate::io::iceberg) fn sketched(
        mut file: DataFile,
        field_id: i32,
        values: std::ops::Range<u64>,
    ) -> DataFile {
        let mut theta = crate::io::sketch::new_sketch();
        let bytes = |v: u64| v.to_le_bytes();
        values.for_each(|v| theta.update(datasketches::hash::value::raw_bytes::from_slice(&bytes(v))));
        file.sketches.push(crate::io::sketch::Sketch {
            field_id,
            theta: theta.compact(true),
        });
        file
    }

    /// The distinct values the statistics of the table's current snapshot count in column `field_id`.
    pub(in crate::io::iceberg) fn counted(fake: &Arc<Mutex<Fake>>, field_id: i32) -> Option<String> {
        let table = fake.lock().table.clone().unwrap();
        let current = table.current_snapshot().unwrap().snapshot_id;
        let entries = table.other.get("statistics")?.as_array()?.clone();
        let entry = entries.iter().find(|e| e["snapshot-id"] == current)?;
        let blobs = entry["blob-metadata"].as_array().unwrap();
        let blob = blobs.iter().find(|b| b["fields"] == json!([field_id]))?;
        Some(blob["properties"]["ndv"].as_str().unwrap().to_string())
    }

    #[test]
    fn each_commit_adds_its_files_distinct_values_to_the_tables_counts() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);

        let first = [
            sketched(file(&committer, &[], 10), 1, 0..10),
            sketched(file(&committer, &[], 10), 1, 5..15),
        ];
        let said = crate::logs::said(|| committer.commit(&first).unwrap());
        assert_eq!(counted(&fake, 1).as_deref(), Some("15"));
        // The table held no row before its counts began.
        assert!(
            said.iter().all(|(_, _, name, _)| name != "statistics_incomplete"),
            "{said:?}"
        );

        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 10..40)])
            .unwrap();
        assert_eq!(counted(&fake, 1).as_deref(), Some("40"));

        // The statistics file is where its entry says, and holds what the entry says.
        let table = fake.lock().table.clone().unwrap();
        let entry = table.other["statistics"].as_array().unwrap().last().unwrap().clone();
        let mut held = committer.fit.objects.memory.grant();
        let bytes = committer
            .fit
            .get(entry["statistics-path"].as_str().unwrap(), &mut held)
            .unwrap();
        assert_eq!(entry["file-size-in-bytes"], bytes.len());
        let blobs = puffin::read(&bytes).unwrap();
        assert_eq!(blobs[0].metadata.properties["ndv"], "40");
        assert_eq!(
            blobs[0].metadata.snapshot_id,
            table.current_snapshot().unwrap().snapshot_id
        );

        // A commit of files with no sketch carries the counts to its snapshot as they are.
        committer.commit(&[file(&committer, &[], 1)]).unwrap();
        assert_eq!(counted(&fake, 1).as_deref(), Some("40"));
    }

    #[test]
    fn counts_that_begin_on_a_table_holding_rows_are_said_to_be_too_low() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        committer.commit(&[file(&committer, &[], 10)]).unwrap();

        let mut incomplete = |values: std::ops::Range<u64>| {
            let files = [sketched(file(&committer, &[], 10), 1, values)];
            (crate::logs::said(|| committer.commit(&files).unwrap()).iter())
                .filter(|(level, _, name, _)| *level == tracing::Level::WARN && name == "statistics_incomplete")
                .count()
        };
        assert_eq!(incomplete(0..10), 1);
        // Once the table has counts, a commit adds to them and says nothing.
        assert_eq!(incomplete(0..20), 0);
        assert_eq!(counted(&fake, 1).as_deref(), Some("20"));
    }

    #[test]
    fn rows_added_without_statistics_after_the_newest_entry_are_said_to_be_uncounted() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        let mut incomplete = |counting: bool, operation: Option<&str>| {
            committer.config.count_distinct_values = counting;
            let files = [sketched(file(&committer, &[], 10), 1, 0..10)];
            let said = crate::logs::said(|| committer.commit(&files).unwrap());
            if let Some(operation) = operation {
                let mut fake = fake.lock();
                let snapshots = &mut fake.table.as_mut().unwrap().snapshots;
                let newest = snapshots.iter_mut().max_by_key(|s| s.sequence_number).unwrap();
                newest.summary.insert("operation".into(), operation.into());
            }
            said.iter()
                .filter(|(_, _, name, _)| name == "statistics_incomplete")
                .count()
        };
        assert_eq!(incomplete(true, None), 0);
        // Rows written while the setting was off, two commits of them.
        assert_eq!([incomplete(false, None), incomplete(false, None)], [0, 0]);
        assert_eq!([incomplete(true, None), incomplete(true, None)], [1, 0], "said once");
        // A snapshot that deletes or compacts adds no value to count.
        for operation in ["delete", "replace"] {
            incomplete(false, Some(operation));
            assert_eq!(incomplete(true, None), 0, "{operation}");
        }
        incomplete(false, Some("overwrite"));
        assert_eq!(incomplete(true, None), 1);
    }

    /// The entry another writer sets on `snapshot`, of a file it wrote that counts `values` in column 1.
    fn recomputed(committer: &IcebergCommitter, snapshot: i64, values: std::ops::Range<u64>) -> Value {
        let file = sketched(file(committer, &[], 0), 1, values);
        let unread = |_: &str| unreachable!("a snapshot with no parent lists no file");
        let sketches = statistics::of_files(&[file]);
        let alone = statistics::next(&committer.fit.metadata, None, unread, sketches, (snapshot, 1));
        let written = puffin::write(alone.blobs);
        let entry = statistics::entry(snapshot, &committer.fit.meta.uri("recomputed.stats"), &written);
        let key = committer.fit.meta.key("recomputed.stats");
        committer.fit.put(&key, written.bytes).unwrap();
        json!({"action": "set-statistics", "statistics": entry})
    }

    /// How many statistics entries the table lists.
    fn entries(fake: &Arc<Mutex<Fake>>) -> usize {
        let table = fake.lock().table.clone().unwrap();
        table.other["statistics"].as_array().unwrap().len()
    }

    #[test]
    fn a_commit_counts_the_statistics_another_writer_set_and_leaves_its_own_entry_alone() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let (config, store) = (config(&url, &[]), Arc::new(InMemory::new()));
        let mut committer = committer(&url, &config, &record, &store);
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 1000..1010)])
            .unwrap();
        let older = committer.fit.metadata.current_snapshot().unwrap().snapshot_id;
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 1010..1020)])
            .unwrap();
        assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("20"), 1));

        let update = recomputed(&committer, older, 0..1010);
        apply(fake.lock().table.as_mut().unwrap(), &update, 0);

        // From a committer that has just opened the table: none keeps counts between commits.
        let mut committer = self::committer(&url, &config, &record, &store);
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 1020..1030)])
            .unwrap();
        assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("1030"), 1));
    }

    /// The catalog removes an entry by its snapshot, so a commit made from an older copy of the table removes a file
    /// set since.
    #[test]
    fn statistics_set_while_a_commit_is_made_are_set_again_and_counted_by_the_next() {
        for compressed in [false, true] {
            let store = Arc::new(InMemory::new());
            let fake = Arc::new(Mutex::new(Fake {
                metadata_files: Some(store.clone()),
                ..Fake::default()
            }));
            let url = serve(fake.clone());
            let record = st(&[("host", DataType::Str)]);
            let mut committer = committer(&url, &config(&url, &[]), &record, &store);
            committer
                .commit(&[sketched(file(&committer, &[], 10), 1, 1000..1010)])
                .unwrap();
            let snapshot = committer.fit.metadata.current_snapshot().unwrap().snapshot_id;
            fake.lock().compressed = compressed;
            fake.lock().meanwhile = Some(recomputed(&committer, snapshot, 0..1010));
            // The catalog refuses to set the entry again, then answers that it is unavailable, then sets it.
            fake.lock().faults = vec![Fault::Refused, Fault::Dropped];

            let files = [sketched(file(&committer, &[], 10), 1, 1010..1020)];
            let said = crate::logs::said(|| committer.commit(&files).unwrap());
            assert!(said.iter().all(|(_, _, name, _)| name != "statistics_lost"), "{said:?}");
            assert!(fake.lock().faults.is_empty(), "the entry was set at the third try");
            // The commit did not read the other writer's file: its entry is listed beside the commit's own.
            assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("20"), 2));

            let calls = fake.lock().commits;
            committer
                .commit(&[sketched(file(&committer, &[], 10), 1, 1020..1030)])
                .unwrap();
            assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("1030"), 1));
            assert_eq!(
                fake.lock().commits,
                calls + 1,
                "with nothing between, nothing is set again"
            );
        }
    }

    #[test]
    fn a_commit_that_cannot_tell_what_it_replaced_says_statistics_may_be_lost() {
        let store = Arc::new(InMemory::new());
        let fake = Arc::new(Mutex::new(Fake {
            // Written where the committer does not find them.
            metadata_files: Some(Arc::new(InMemory::new())),
            ..Fake::default()
        }));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 0..10)])
            .unwrap();
        let snapshot = committer.fit.metadata.current_snapshot().unwrap().snapshot_id;
        fake.lock().meanwhile = Some(recomputed(&committer, snapshot, 0..10));
        let files = [sketched(file(&committer, &[], 10), 1, 10..20)];
        let said = crate::logs::said(|| committer.commit(&files).unwrap());
        let lost: Vec<_> = said
            .iter()
            .filter(|(_, _, name, _)| name == "statistics_lost")
            .collect();
        assert!(matches!(lost[..], [(tracing::Level::WARN, ..)]), "{said:?}");
        assert_eq!(
            counted(&fake, 1).as_deref(),
            Some("20"),
            "the commit landed with its counts"
        );
    }

    #[test]
    fn statistics_the_catalog_refuses_to_set_again_are_not_asked_for_twice() {
        let store = Arc::new(InMemory::new());
        let fake = Arc::new(Mutex::new(Fake {
            metadata_files: Some(store.clone()),
            ..Fake::default()
        }));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 1000..1010)])
            .unwrap();
        let snapshot = committer.fit.metadata.current_snapshot().unwrap().snapshot_id;
        fake.lock().meanwhile = Some(recomputed(&committer, snapshot, 0..1010));
        fake.lock().faults = vec![Fault::Denied; 2];

        let files = [sketched(file(&committer, &[], 10), 1, 1010..1020)];
        let said = crate::logs::said(|| committer.commit(&files).unwrap());
        assert!(said.iter().any(|(_, _, name, _)| name == "statistics_lost"), "{said:?}");
        assert_eq!(fake.lock().faults, [Fault::Denied]);
    }

    #[test]
    fn a_missing_or_damaged_statistics_file_is_dropped_with_a_warning() {
        for missing in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let mut committer = committer(&url, &config(&url, &[]), &record, &store);
            committer
                .commit(&[sketched(file(&committer, &[], 10), 1, 0..10)])
                .unwrap();
            let table = fake.lock().table.clone().unwrap();
            let path = &statistics::listed(&table, table.current_snapshot().map(|s| s.snapshot_id))[0].path;
            let path = committer.fit.location.key_of(path).unwrap();
            if missing {
                objects::runtime().unwrap().block_on(store.delete(&path)).unwrap();
            } else {
                committer.fit.put(path.as_ref(), b"cut".to_vec()).unwrap();
            }

            let next = [sketched(file(&committer, &[], 10), 1, 10..20)];
            let said = crate::logs::said(|| committer.commit(&next).unwrap());
            let warned: Vec<&str> = (said.iter().filter(|(level, ..)| *level == tracing::Level::WARN))
                .map(|(_, _, name, _)| name.as_str())
                .collect();
            assert_eq!(warned, ["statistics_dropped"]);
            assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("10"), 1));
        }
    }

    #[test]
    fn a_statistics_file_that_may_be_read_later_is_counted_by_a_later_commit() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 0..10)])
            .unwrap();
        // The next commit has room for its manifests, and none for the statistics file.
        let files = [sketched(file(&committer, &[], 10), 1, 10..20)];
        let snapshot = committer.fit.append(&committer.fit.add(&files).unwrap()).unwrap();
        let ample = std::mem::replace(
            &mut committer.fit.objects.memory,
            crate::memory_bank::MemoryBank::new(1).open(0),
        );
        let mut statistics = None;
        let said = crate::logs::said(|| {
            statistics = (committer.fit).statistics("d", &config(&url, &[]), snapshot.snapshot_id, &files);
        });
        committer.fit.objects.memory = ample;
        assert!(
            said.iter().any(|(_, _, name, _)| name == "statistics_not_read"),
            "{said:?}"
        );
        let (subject, config) = (committer.subject.clone(), config(&url, &[]));
        (committer.fit)
            .commit_snapshot(&mut committer.catalog, &subject, &config, snapshot, statistics)
            .unwrap();
        assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("10"), 2));

        committer
            .commit(&[sketched(file(&committer, &[], 10), 1, 20..30)])
            .unwrap();
        assert_eq!((counted(&fake, 1).as_deref(), entries(&fake)), (Some("30"), 1));
    }

    #[test]
    fn a_snapshot_whose_statistics_file_cannot_be_written_commits_without_statistics() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = config(&url, &[]);
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config, &record, &Arc::new(InMemory::new()));
        let files = [sketched(file(&committer, &[], 10), 1, 0..10)];
        let snapshot = committer.fit.append(&committer.fit.add(&files).unwrap()).unwrap();
        // No object store takes a key with an empty part.
        committer.fit.meta = committer.fit.meta.join("a//b");
        let mut statistics = None;
        let said =
            crate::logs::said(|| statistics = committer.fit.statistics("d", &config, snapshot.snapshot_id, &files));
        assert!(statistics.is_none());
        assert!(
            matches!(&said[..], [(tracing::Level::WARN, _, name, _)] if name == "statistics_not_written"),
            "{said:?}"
        );
    }

    #[test]
    fn orphan_file_removal_deletes_a_statistics_file_whose_entry_a_commit_removed() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        let statistics_file = |committer: &IcebergCommitter| {
            let table = &committer.fit.metadata;
            let path = &statistics::listed(table, table.current_snapshot().map(|s| s.snapshot_id))[0].path;
            committer.fit.location.key_of(path).unwrap()
        };
        let exists = |path: &Path| objects::runtime().unwrap().block_on(store.head(path)).is_ok();
        committer
            .commit(&[sketched(file(&committer, &[], 3), 1, 0..3)])
            .unwrap();
        let first = statistics_file(&committer);
        committer
            .commit(&[sketched(file(&committer, &[], 4), 1, 3..7)])
            .unwrap();
        let second = statistics_file(&committer);
        committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)).unwrap();
        assert!(!exists(&first), "the statistics file the second commit read");
        assert!(exists(&second), "the statistics file it wrote");
        assert_eq!(counted(&fake, 1).as_deref(), Some("7"));
    }

    #[test]
    fn a_tables_files_sketch_its_first_columns_only_with_count_distinct_values_on() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let fields: Vec<(String, DataType)> = (0..SKETCHED_COLUMNS + 5)
            .map(|n| (format!("c{n}"), DataType::I64))
            .collect();
        let mut fields: Vec<(&str, DataType)> = fields.iter().map(|(name, ty)| (name.as_str(), ty.clone())).collect();
        fields.insert(1, ("nested", st(&[("inner", DataType::Str)])));
        let record = st(&fields);
        let mut config = config(&url, &[]);
        let store = Arc::new(InMemory::new());
        let mut maintained = committer(&url, &config, &record, &store);
        let columns = &mut maintained.fit.schema.fields;
        for (column, unsketched) in columns[2..]
            .iter_mut()
            .zip(["variant", "geometry(srid:4326)", "geography"])
        {
            column.field_type = Type::Primitive(Primitive::Other(unsketched.into()));
        }
        // All but the struct and the three after it.
        let sketched: Vec<i32> = [0]
            .into_iter()
            .chain(5..)
            .map(|n| columns[n].id)
            .take(SKETCHED_COLUMNS)
            .collect();
        assert_eq!(maintained.sketched(), sketched);

        config.count_distinct_values = false;
        assert_eq!(committer(&url, &config, &record, &store).sketched(), Vec::<i32>::new());
    }

    #[test]
    fn maintenance_expires_old_snapshots_and_orphan_file_removal_deletes_what_only_they_used() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        let (location, runtime) = (committer.fit.location.clone(), committer.fit.objects.runtime.clone());
        let exists = |uri: &str| runtime.block_on(store.head(&location.key_of(uri).unwrap())).is_ok();
        let first = file(&committer, &[], 3);
        committer.fit.put(&first.path, vec![0]).unwrap();
        committer.commit(std::slice::from_ref(&first)).unwrap();
        let s1 = committer.fit.metadata.current_snapshot().unwrap().clone();
        let first_manifest = manifest::read_manifest_list(
            &committer
                .fit
                .get(&s1.manifest_list, &mut committer.fit.objects.memory.grant())
                .unwrap(),
        )
        .unwrap()[0]
            .manifest_path
            .clone();

        // Another engine removes the first file in a snapshot of its own. A second snapshot of that engine lists that
        // manifest again, and a third drops it, as rewriting the table's manifests would.
        let removed = 77;
        let mut entry = live_files(&committer).remove(0);
        let first_uri = entry.file_path.clone();
        assert!(exists(&first_uri));
        (entry.status, entry.snapshot_id) = (Status::Deleted, Some(removed));
        let removing = committer
            .fit
            .put_manifest(&committer.fit.spec, removed, &[entry])
            .unwrap();
        let mut parent = s1.snapshot_id;
        for (id, sequence, manifests) in [
            (removed, 2, vec![removing.clone()]),
            (78, 3, vec![removing]),
            (79, 4, vec![]),
        ] {
            let name = format!("snap-{id}.avro");
            let list = manifest::write_manifest_list(2, id, Some(parent), sequence, &manifests).unwrap();
            committer.fit.put(&committer.fit.meta.key(&name), list).unwrap();
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.last_sequence_number = sequence;
            table.snapshots.push(Snapshot {
                snapshot_id: id,
                parent_snapshot_id: Some(parent),
                sequence_number: sequence,
                manifest_list: committer.fit.meta.uri(&name),
                ..s1.clone()
            });
            table.refs.get_mut(MAIN).unwrap().snapshot_id = id;
            parent = id;
        }
        committer.reload().unwrap();
        committer.commit(&[file(&committer, &[], 4)]).unwrap();
        let s3 = committer.fit.metadata.current_snapshot().unwrap().clone();

        // The first four are past the five days a table keeps by default; the fifth is kept, as `main`'s second. The
        // table lists its snapshots newest first, and the spec sets no order, so the expiry must not depend on it.
        {
            let mut fake = fake.lock();
            let snapshots = &mut fake.table.as_mut().unwrap().snapshots;
            for s in &mut snapshots[..4] {
                s.timestamp_ms -= 6 * 24 * 60 * 60 * 1000;
            }
            snapshots.reverse();
        }
        committer
            .maintainer()
            .maintain(Maintenance::Hourly, &crate::memory_bank::ample());
        committer.reload().unwrap();
        // Orphan-file removal deletes what only the expired snapshots used.
        committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)).unwrap();

        let table = fake.lock().table.clone().unwrap();
        let ids: Vec<i64> = table.snapshots.iter().map(|s| s.snapshot_id).collect();
        assert_eq!(ids, [s3.snapshot_id]);
        assert!(!exists(&first_uri), "the file the expired snapshot removed");
        assert!(!exists(&s1.manifest_list));
        for id in [removed, 78, 79] {
            assert!(!exists(&committer.fit.meta.uri(&format!("snap-{id}.avro"))));
        }
        assert!(!exists(&first_manifest), "a manifest no kept snapshot lists");
        assert!(exists(&s3.manifest_list));
        assert_eq!(live_files(&committer).len(), 1);
    }

    #[test]
    fn a_table_that_turns_gc_off_or_a_destination_that_may_not_maintain_it_keeps_every_snapshot() {
        for (gc_off, maintain_table) in [(true, true), (false, false)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("host", DataType::Str)]);
            let mut config = config(&url, &[]);
            config.changes.maintain_table = maintain_table;
            let mut committer = committer(&url, &config, &record, &Arc::new(InMemory::new()));
            committer.commit(&[file(&committer, &[], 3)]).unwrap();
            committer.commit(&[file(&committer, &[], 4)]).unwrap();
            {
                let mut fake = fake.lock();
                let table = fake.table.as_mut().unwrap();
                if gc_off {
                    table.properties.insert("gc.enabled".into(), "false".into());
                }
                for s in &mut table.snapshots {
                    s.timestamp_ms -= 6 * 24 * 60 * 60 * 1000;
                }
            }
            crate::io::table::maintain_due(&crate::memory_bank::ample());
            assert_eq!(fake.lock().table.as_ref().unwrap().snapshots.len(), 2);
        }
    }

    #[test]
    fn every_worker_expires_old_snapshots_and_no_commit_does() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let open = || committer(&url, &config(&url, &[]), &record, &store);
        let (mut committer, mut lowest) = (open(), open());
        lowest.writer = lowest_writer();
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        committer.commit(&[file(&committer, &[], 4)]).unwrap();
        // Both are past the five days a table keeps by default.
        for s in &mut fake.lock().table.as_mut().unwrap().snapshots {
            s.timestamp_ms -= 6 * 24 * 60 * 60 * 1000;
        }
        committer.reload().unwrap();
        lowest.reload().unwrap();
        lowest.commit(&[file(&lowest, &[], 5)]).unwrap();
        let snapshots = || fake.lock().table.as_ref().unwrap().snapshots.len();
        assert_eq!(snapshots(), 3);

        (committer.maintainer()).maintain(Maintenance::Hourly, &crate::memory_bank::ample());
        assert_eq!(snapshots(), 1);
    }

    #[test]
    fn the_caretaker_removes_orphan_files_daily_unless_the_table_turns_gc_off() {
        for (gc_off, caretaker) in [(false, true), (true, true), (false, false)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("host", DataType::Str)]);
            let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
            // Every file the commit writes goes to a store that can say a file is old.
            let aged = Arc::new(crate::io::delta::fake_store::FakeStore::default());
            committer.fit.objects.store = aged.clone();
            let writer = committer.writer.clone();
            if !caretaker {
                committer.writer = lowest_writer();
            }
            committer.commit(&[file(&committer, &[], 3)]).unwrap();
            committer.writer = writer;
            let orphan = committer.fit.data.key("orphan.parquet");
            committer.fit.put(&orphan, vec![0]).unwrap();
            aged.aged.lock().insert(orphan.clone(), 4);
            if gc_off {
                let mut fake = fake.lock();
                let table = fake.table.as_mut().unwrap();
                table.properties.insert("gc.enabled".into(), "false".into());
            }
            committer
                .maintainer()
                .maintain(Maintenance::Daily, &crate::memory_bank::ample());
            let runtime = committer.fit.objects.runtime.clone();
            let left = runtime.block_on(aged.inner.head(&Path::from(orphan.as_str()))).is_ok();
            assert_eq!(left, gc_off || !caretaker, "gc off: {gc_off}, caretaker: {caretaker}");
        }
    }

    #[test]
    fn maintenance_deletes_nothing_in_a_table_encrypted_since_the_destination_opened_it() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        let aged = Arc::new(crate::io::delta::fake_store::FakeStore::default());
        committer.fit.objects.store = aged.clone();
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        let orphan = committer.fit.data.key("orphan.parquet");
        committer.fit.put(&orphan, vec![0]).unwrap();
        aged.aged.lock().insert(orphan.clone(), 4);
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.properties.insert("encryption.key-id".into(), "k".into());
        }

        committer
            .maintainer()
            .maintain(Maintenance::Daily, &crate::memory_bank::ample());

        let runtime = committer.fit.objects.runtime.clone();
        assert!(runtime.block_on(aged.inner.head(&Path::from(orphan.as_str()))).is_ok());
    }

    #[test]
    fn a_committer_refuses_a_table_encrypted_since_it_opened_it_whenever_it_reads_the_table_again() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let config = IcebergDestinationConfig {
            other_keys: OtherKeys::Each,
            ..config(&url, &[])
        };
        let route = DataType::Struct(vec![("a".into(), DataType::Str)], true);
        let mut committer = committer(&url, &config, &route, &Arc::new(InMemory::new()));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.properties.insert("encryption.key-id".into(), "k".into());
        }

        let why = committer.reload().unwrap_err();
        assert!(why.to_string().contains("encrypted"), "{why}");
        let widened = DataType::Struct(vec![("a".into(), DataType::Str), ("k".into(), DataType::Variant)], true);
        let why = String::from(committer.widen(&config, &route, &widened).unwrap_err());
        assert!(why.contains("encrypted"), "{why}");
        assert_eq!(
            fake.lock().table.as_ref().unwrap().schemas.len(),
            1,
            "no column was added"
        );
    }

    #[test]
    fn a_table_whose_catalog_keeps_its_metadata_files_is_said_once_when_the_table_is_maintained() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut config = config(&url, &[]);
        let store = Arc::new(InMemory::new());
        let kept = |config: &IcebergDestinationConfig| {
            let said = crate::logs::said(|| drop(committer(&url, config, &record, &store)));
            said.iter()
                .filter(|(_, _, kind, _)| kind == "metadata_files_kept")
                .count()
        };
        assert_eq!(kept(&config), 0, "a table smeltr creates sets the property");
        fake.lock()
            .table
            .as_mut()
            .unwrap()
            .properties
            .remove(DELETE_AFTER_COMMIT);
        assert_eq!(kept(&config), 1);
        config.changes.maintain_table = false;
        assert_eq!(kept(&config), 0);
    }

    #[test]
    fn a_table_that_asks_for_another_file_format_is_warned_of_once() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let config = config(&url, &[]);
        let store = Arc::new(InMemory::new());
        let warned = |format: Option<&str>| {
            drop(committer(&url, &config, &record, &store));
            let mut table = fake.lock();
            let properties = &mut table.table.as_mut().unwrap().properties;
            match format {
                Some(format) => properties.insert(FORMAT.to_string(), format.to_string()),
                None => properties.remove(FORMAT),
            };
            drop(table);
            let said = crate::logs::said(|| drop(committer(&url, &config, &record, &store)));
            said.iter()
                .filter(|(_, _, kind, _)| kind == "format_not_written")
                .count()
        };
        assert_eq!(
            [None, Some("PARQUET"), Some("avro"), Some("orc")].map(warned),
            [0, 0, 1, 1]
        );
    }

    #[test]
    fn a_commit_counts_what_it_adds_to_each_partition_within_the_tables_limit() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &Arc::new(InMemory::new()));
        let mut summary = |limit: &str| {
            (fake.lock().table.as_mut().unwrap().properties)
                .insert("write.summary.partition-limit".to_string(), limit.to_string());
            let files = [
                file(&committer, &[("host", "a/b")], 3),
                file(&committer, &[("host", "a/b")], 4),
                file(&committer, &[("host", "c")], 5),
            ];
            committer.commit(&files).unwrap();
            let size = files[2].size_bytes;
            let mut summary = committer.fit.metadata.current_snapshot().unwrap().summary.clone();
            assert_eq!(summary["changed-partition-count"], "2");
            summary.retain(|key, _| key.starts_with("partition"));
            (summary, size)
        };
        for limit in ["0", "1", "many"] {
            assert_eq!(summary(limit).0, BTreeMap::new(), "{limit}");
        }
        let (summary, size) = summary("2");
        let expected = [
            ("partition-summaries-included", "true".to_string()),
            (
                "partitions.host=a%2Fb",
                format!("added-data-files=2,added-records=7,added-files-size={}", 2 * size),
            ),
            (
                "partitions.host=c",
                format!("added-data-files=1,added-records=5,added-files-size={size}"),
            ),
        ];
        assert_eq!(summary, expected.map(|(key, value)| (key.to_string(), value)).into());
    }

    #[test]
    fn orphan_file_removal_deletes_only_old_files_the_table_does_not_reach() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        for rows in [3, 4] {
            let f = file(&committer, &[], rows);
            committer.fit.put(&f.path, vec![0]).unwrap();
            committer.commit(&[f]).unwrap();
        }
        // The sweep keeps a metadata file the log names and a statistics file. It deletes a metadata file the log no
        // longer names and a data file no manifest lists, once they are old enough. It never looks at a file outside the
        // table's places.
        let [logged, statistics, unlogged, unlisted, outside] = [
            committer.fit.meta.key("00001-a.metadata.json"),
            committer.fit.meta.key("1.stats"),
            committer.fit.meta.key("00000-b.metadata.json"),
            committer.fit.data.key("lost.parquet"),
            "wh/other/x.parquet".to_string(),
        ];
        for key in [&logged, &statistics, &unlogged, &unlisted, &outside] {
            committer.fit.put(key, vec![0]).unwrap();
        }
        {
            let mut fake = fake.lock();
            let other = &mut fake.table.as_mut().unwrap().other;
            let uri = |key: &str| committer.fit.location.at(key);
            other.insert(
                "metadata-log".into(),
                json!([{"metadata-file": uri(&logged), "timestamp-ms": 1}]),
            );
            other.insert(
                "statistics".into(),
                json!([{"snapshot-id": 1, "statistics-path": uri(&statistics)}]),
            );
        }
        committer.reload().unwrap();
        let keys = || {
            let mut keys: Vec<String> = Vec::new();
            let every = |m: ObjectMeta| {
                keys.push(m.location.to_string());
                true
            };
            committer.fit.objects.list(&Path::from(""), None, every).unwrap();
            keys
        };
        let before = keys();
        assert_eq!(
            committer.fit.sweep(SystemTime::now() - ORPHAN_AGE),
            Ok(0),
            "every file is younger than the margin"
        );
        assert_eq!(committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)), Ok(2));
        let after = keys();
        let gone: Vec<&String> = before.iter().filter(|k| !after.contains(k)).collect();
        assert_eq!(gone, [&unlisted, &unlogged], "listed in key order");
        committer.commit(&[file(&committer, &[], 5)]).unwrap();
        assert_eq!(live_files(&committer).len(), 3);
    }

    #[test]
    fn orphan_file_removal_keeps_the_metadata_file_the_catalog_points_to_however_old() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        // The fake catalog answers that the table's metadata is in `metadata/v.json`.
        let current = committer.fit.meta.key("v.json");
        committer.fit.put(&current, vec![0]).unwrap();
        committer.reload().unwrap();

        committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)).unwrap();

        let mut kept = false;
        let every = |m: ObjectMeta| {
            kept |= m.location.to_string() == current;
            true
        };
        committer.fit.objects.list(&Path::from(""), None, every).unwrap();
        assert!(kept, "the current metadata file {current} was deleted");
    }

    #[test]
    fn orphan_file_removal_deletes_nothing_when_the_catalog_does_not_say_where_the_metadata_is() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &[]), &st(&[("host", DataType::Str)]), &store);
        let orphan = committer.fit.meta.key("old.json");
        committer.fit.put(&orphan, vec![0]).unwrap();
        committer.fit.metadata_location = None;

        assert!(committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)).is_err());

        let mut kept = false;
        let every = |m: ObjectMeta| {
            kept |= m.location.to_string() == orphan;
            true
        };
        committer.fit.objects.list(&Path::from(""), None, every).unwrap();
        assert!(kept, "{orphan} was deleted");
    }

    #[test]
    fn orphan_file_removal_deletes_nothing_when_the_table_names_a_file_in_another_store() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        let unlisted = committer.fit.data.key("lost.parquet");
        committer.fit.put(&unlisted, vec![0]).unwrap();
        let elsewhere = json!([{"metadata-file": "s3://other/t/metadata/00000-a.metadata.json", "timestamp-ms": 1}]);
        fake.lock()
            .table
            .as_mut()
            .unwrap()
            .other
            .insert("metadata-log".into(), elsewhere);
        committer.reload().unwrap();
        assert!(committer.fit.sweep(SystemTime::now() + Duration::from_secs(1)).is_err());
        let runtime = committer.fit.objects.runtime.clone();
        assert!(runtime.block_on(store.head(&Path::from(unlisted))).is_ok());
    }

    #[test]
    fn a_commit_keeps_the_retention_of_main() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        let retention = |main: &mut SnapshotRef| {
            main.min_snapshots_to_keep = Some(5);
            main.max_snapshot_age_ms = Some(3_600_000);
            main.max_ref_age_ms = Some(86_400_000);
        };
        retention(fake.lock().table.as_mut().unwrap().refs.get_mut(MAIN).unwrap());
        committer.reload().unwrap();

        committer.commit(&[file(&committer, &[], 4)]).unwrap();
        let table = fake.lock().table.clone().unwrap();
        let mut expected = SnapshotRef {
            snapshot_id: table.snapshots[1].snapshot_id,
            kind: "branch".into(),
            ..SnapshotRef::default()
        };
        retention(&mut expected);
        assert_eq!(table.refs[MAIN], expected);
    }

    #[test]
    fn a_commit_that_loses_a_race_is_refused_and_lands_on_the_winner_after() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let record = st(&[("a", DataType::Str)]);
        let mut loser = committer(&url, &config, &record, &store);
        let mut winner = committer(&url, &config, &record, &store);

        let files = [file(&loser, &[], 2)];
        fake.lock().faults.push(Fault::Refused);
        assert_eq!(loser.commit(&files), Err(CommitError::Conflict));
        // The winner commits while the loser waits to try again.
        winner.commit(&[file(&winner, &[], 1)]).unwrap();
        loser.commit(&files).unwrap();
        let table = fake.lock().table.clone().unwrap();
        assert_eq!(
            table.snapshots[1].parent_snapshot_id,
            Some(table.snapshots[0].snapshot_id)
        );
        let mut rows: Vec<_> = live_files(&loser).iter().map(|e| e.record_count).collect();
        rows.sort();
        assert_eq!(rows, [1, 2]);
        let listed = futures_util::TryStreamExt::try_collect::<Vec<_>>(store.list(None));
        let written = loser.fit.objects.runtime.block_on(listed).unwrap();
        let manifests = written.iter().filter(|o| o.location.as_ref().ends_with("-m0.avro"));
        assert_eq!(manifests.count(), 2, "each wrote its manifest once");
    }

    /// `committer`'s objects in a store that takes `ROUND_TRIP` for each read and each write.
    pub(super) fn slowed(committer: &mut IcebergCommitter, store: &Arc<InMemory>) {
        let wait = object_store::throttle::ThrottleConfig {
            wait_get_per_call: ROUND_TRIP,
            wait_put_per_call: ROUND_TRIP,
            ..Default::default()
        };
        let slow = object_store::throttle::ThrottledStore::new(store.clone(), wait);
        committer.fit.objects.store = Arc::new(slow);
    }

    pub(super) const ROUND_TRIP: Duration = Duration::from_millis(300);

    #[test]
    fn a_merge_reads_its_manifests_side_by_side() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let mut committer = committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
        for rows in 1..=20 {
            committer.commit(&[file(&committer, &[], rows)]).unwrap();
        }
        let to_merge = ("commit.manifest.min-count-to-merge".to_string(), "20".to_string());
        (fake.lock().table.as_mut().unwrap().properties).extend([to_merge]);
        slowed(&mut committer, &store);
        let started = Instant::now();
        committer.commit(&[file(&committer, &[], 21)]).unwrap();
        assert!(started.elapsed() < ROUND_TRIP * 20, "{:?}", started.elapsed());
        // Every manifest's files are in the merged one, in their order.
        let rows: Vec<_> = live_files(&committer).iter().map(|e| e.record_count).collect();
        assert_eq!(rows[0], 21);
        assert_eq!(rows[1..], (1..=20).rev().collect::<Vec<_>>());
    }

    #[test]
    fn a_commit_writes_its_statistics_and_its_manifest_list_side_by_side() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &store);
        (committer.commit(&[sketched(file(&committer, &[], 10), 1, 0..10)])).unwrap();
        slowed(&mut committer, &store);
        let started = Instant::now();
        (committer.commit(&[sketched(file(&committer, &[], 10), 1, 10..20)])).unwrap();
        // One after another: the manifest written, then the list and the statistics each read and written.
        assert!(started.elapsed() < ROUND_TRIP * 5, "{:?}", started.elapsed());
        assert_eq!(counted(&fake, 1).as_deref(), Some("20"));
    }

    #[test]
    fn a_commit_whose_answer_is_lost_is_found_and_not_made_twice() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let mut committer = committer(
            &url,
            &config(&url, &[]),
            &st(&[("a", DataType::Str)]),
            &Arc::new(InMemory::new()),
        );
        let files = [file(&committer, &[], 1)];
        fake.lock().faults.push(Fault::Lost);

        // Looked for at once, and found.
        committer.commit(&files).unwrap();
        let fake = fake.lock();
        assert_eq!(fake.commits, 1);
        assert_eq!(fake.table.as_ref().unwrap().snapshots.len(), 1);
    }

    #[test]
    fn a_lost_commit_that_lands_late_is_found_and_not_made_twice() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let mut committer = committer(
            &url,
            &config(&url, &[]),
            &st(&[("a", DataType::Str)]),
            &Arc::new(InMemory::new()),
        );
        let files = [file(&committer, &[], 1)];
        fake.lock().faults.push(Fault::Late);

        assert!(matches!(committer.commit(&files), Err(CommitError::Unknown(_))));
        // The retry's own commit meets the late one: a conflict. The next finds that the late one holds these
        // files.
        assert_eq!(committer.commit(&files), Err(CommitError::Conflict));
        committer.commit(&files).unwrap();
        let fake = fake.lock();
        assert_eq!(fake.commits, 1);
        assert_eq!(fake.table.as_ref().unwrap().snapshots.len(), 1);
    }

    #[test]
    fn lost_commits_of_other_files_are_not_taken_for_these() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let mut committer = committer(
            &url,
            &config(&url, &[]),
            &st(&[("a", DataType::Str)]),
            &Arc::new(InMemory::new()),
        );
        let first = [file(&committer, &[], 1)];
        fake.lock().faults.push(Fault::Late);
        assert!(matches!(committer.commit(&first), Err(CommitError::Unknown(_))));

        // The destination gave up on those; these are other files, committed on top of the late one.
        let second = [file(&committer, &[], 2)];
        assert_eq!(committer.commit(&second), Err(CommitError::Conflict));
        committer.commit(&second).unwrap();
        assert_eq!(fake.lock().table.as_ref().unwrap().snapshots.len(), 2);
    }

    #[test]
    fn small_manifests_are_merged_once_there_are_enough_of_them() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let mut committer = committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
        let to_merge = ("commit.manifest.min-count-to-merge".to_string(), "3".to_string());
        (fake.lock().table.as_mut().unwrap().properties).extend([to_merge]);
        for rows in 1..=4 {
            committer.commit(&[file(&committer, &[], rows)]).unwrap();
        }
        let snapshot = committer.fit.metadata.current_snapshot().unwrap().clone();
        let list = manifest::read_manifest_list(
            &committer
                .fit
                .get(&snapshot.manifest_list, &mut committer.fit.objects.memory.grant())
                .unwrap(),
        )
        .unwrap();
        // The fourth commit's own manifest, and the three before it merged into one.
        assert_eq!(list.len(), 2);
        assert_eq!(list[1].existing_files_count, Some(3));
        let mut rows: Vec<_> = live_files(&committer).iter().map(|e| e.record_count).collect();
        rows.sort();
        assert_eq!(rows, [1, 2, 3, 4]);
    }

    #[test]
    fn a_commit_the_destination_has_no_memory_for_is_tried_again() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let mut committer = committer(&url, &config, &st(&[("a", DataType::Str)]), &store);
        committer.commit(&[file(&committer, &[], 1)]).unwrap();
        committer.fit.objects.memory = crate::memory_bank::MemoryBank::new(0).open(0);

        let Err(CommitError::Transient(why)) = committer.commit(&[file(&committer, &[], 2)]) else {
            panic!("a commit with no memory for its parent's manifests is transient");
        };

        assert!(why.contains("this worker"), "{why}");
        committer.fit.objects.memory = crate::memory_bank::ample();
        assert_eq!(live_files(&committer).len(), 1);
    }

    #[test]
    fn vended_credentials_are_the_longest_prefix_holding_the_table() {
        let credential = |prefix: &str, key: &str| StorageCredential {
            prefix: prefix.into(),
            config: BTreeMap::from([
                (ACCESS_KEY_ID.to_string(), key.to_string()),
                (SECRET_ACCESS_KEY.to_string(), "s".to_string()),
                (EXPIRES_AT_MS.to_string(), "1000".to_string()),
            ]),
        };
        let vended = [
            credential("s3://bucket/", "short"),
            credential("s3://bucket/wh/t", "long"),
            credential("s3://x/", "x"),
        ];
        let at = |uri| Location::parse(uri).unwrap();
        let (found, expires) = vended_credential(
            &vended,
            &BTreeMap::new(),
            &at("s3a://bucket/wh/t/data"),
            &at("s3a://bucket/wh/t/metadata"),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(found, Credential::Aws(c) if c.key_id == "long"));
        assert_eq!(expires, UNIX_EPOCH + Duration::from_secs(1));
        // Credentials naming no expiry are asked for again.
        let mut undated = credential("s3://bucket/wh/t/", "undated");
        undated.config.remove(EXPIRES_AT_MS);
        let table = at("s3://bucket/wh/t");
        let (_, renew_by) = vended_credential(&[undated], &BTreeMap::new(), &table, &table)
            .unwrap()
            .unwrap();
        assert!(renew_by < SystemTime::now() + RENEW_BEFORE + UNDATED_LIFE + Duration::from_secs(1));
        assert!(matches!(
            vended_credential(&[], &BTreeMap::new(), &table, &table),
            Ok(None)
        ));
    }

    #[test]
    fn vended_credentials_are_read_for_the_cloud_the_table_is_in() {
        let read = |uri: &str, config: &[(&str, &str)]| {
            let table = Location::parse(uri).unwrap();
            let config = config.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            vended_credential(&[], &config, &table, &table)
        };
        let host = "acct.dfs.core.windows.net";
        let (sas, expires) = read(
            &format!("abfss://lake@{host}/wh/t"),
            &[
                (&format!("{SAS_TOKEN}{host}"), "sv=2024&sig=abc"),
                (&format!("{SAS_TOKEN_EXPIRES_AT_MS}{host}"), "2000"),
                (&format!("{SAS_TOKEN}other.dfs.core.windows.net"), "sig=other"),
            ],
        )
        .unwrap()
        .unwrap();
        let Credential::Azure(sas) = sas else { panic!("{sas:?}") };
        assert!(matches!(&*sas, AzureCredential::SASToken(pairs) if pairs.contains(&("sig".into(), "abc".into()))));
        assert_eq!(expires, UNIX_EPOCH + Duration::from_secs(2));
        // Another account's token signs nothing here.
        let other = [(&*format!("{SAS_TOKEN}other.dfs.core.windows.net"), "sig=other")];
        assert!(matches!(read(&format!("abfss://lake@{host}/t"), &other), Ok(None)));

        let gcs = [(OAUTH2_TOKEN, "ya29.t"), (OAUTH2_TOKEN_EXPIRES_AT, "3000")];
        let (token, expires) = read("gs://lake/wh/t", &gcs).unwrap().unwrap();
        assert!(matches!(token, Credential::Gcp(t) if t.bearer == "ya29.t"));
        assert_eq!(expires, UNIX_EPOCH + Duration::from_secs(3));
        // Keys for S3 sign nothing in another cloud.
        assert!(matches!(
            read("gs://lake/t", &[(ACCESS_KEY_ID, "k"), (SECRET_ACCESS_KEY, "s")]),
            Ok(None)
        ));
    }

    #[test]
    fn a_catalog_call_is_signed_for_its_service_and_region() {
        let key = |name: &str| SecretRef::LeaderStored {
            name: name.into(),
            version: 1,
        };
        let mut secrets = HeldSecrets::default();
        secrets.set_stored([
            ("id".to_string(), 1, "AKIDEXAMPLE".to_string()),
            ("secret".to_string(), 1, "wJalrXUtnFEMI".to_string()),
        ]);
        let table = IcebergTable {
            sign_in: CatalogSignIn::SigV4 {
                signing_name: "glue".into(),
            },
            storage: Some(S3Access {
                region: Some("us-gov-west-1".into()),
                sign_in: AwsSignIn::Key(AccessKey {
                    id: key("id"),
                    secret: key("secret"),
                }),
                ..S3Access::default()
            }),
            ..config("http://127.0.0.1:1", &[]).table
        };
        let runtime = objects::runtime().unwrap();
        let catalog = catalog(&table, "a test", None, Duration::from_secs(10), &secrets, &runtime).unwrap();
        let Auth::Signed(signer) = catalog.auth() else {
            panic!("a SigV4 sign-in signs each call");
        };
        let headers: BTreeMap<_, _> = signer
            .sign(
                "POST",
                "https://glue.us-gov-west-1.amazonaws.com/iceberg/v1/catalogs/123/namespaces",
                b"{}",
            )
            .unwrap()
            .into_iter()
            .collect();
        let authorization = &headers["authorization"];
        assert!(
            authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
                && authorization.contains("/us-gov-west-1/glue/aws4_request"),
            "{authorization}"
        );
        assert_eq!(
            headers["x-amz-content-sha256"], "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
            "the body is signed"
        );
        assert!(
            !headers.contains_key("host"),
            "the client sends the host it connects to"
        );
    }

    #[test]
    fn a_signature_waits_for_credentials_no_longer_than_a_catalog_call() {
        // STS that takes the call and never answers.
        let sts = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let key = |name: &str| SecretRef::LeaderStored {
            name: name.into(),
            version: 1,
        };
        let mut secrets = HeldSecrets::default();
        secrets.set_stored([
            ("id".to_string(), 1, "AKIDEXAMPLE".to_string()),
            ("secret".to_string(), 1, "wJalrXUtnFEMI".to_string()),
        ]);
        let table = IcebergTable {
            sign_in: CatalogSignIn::SigV4 {
                signing_name: "glue".into(),
            },
            storage: Some(S3Access {
                region: Some("us-east-1".into()),
                auth_endpoint: Some(format!("http://{}", sts.local_addr().unwrap())),
                sign_in: AwsSignIn::Role(crate::io::settings::AssumedRole {
                    arn: "arn:aws:iam::123456789012:role/writer".into(),
                    by: crate::io::settings::AssumedBy::Sts {
                        key: Some(AccessKey {
                            id: key("id"),
                            secret: key("secret"),
                        }),
                        external_id: None,
                    },
                }),
                ..S3Access::default()
            }),
            ..config("http://127.0.0.1:1", &[]).table
        };
        let runtime = objects::runtime().unwrap();
        let catalog = catalog(&table, "a test", None, Duration::from_secs(2), &secrets, &runtime).unwrap();
        let Auth::Signed(signer) = catalog.auth() else {
            panic!("a SigV4 sign-in signs each call");
        };
        let started = std::time::Instant::now();
        let e = signer
            .sign("GET", "https://glue.us-east-1.amazonaws.com/iceberg/v1/config", b"")
            .unwrap_err();
        assert!(e.contains("no AWS credentials to sign with after 1s"), "{e}");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    }

    #[test]
    fn an_aws_address_names_its_signing_region() {
        for (url, region) in [
            ("https://glue.eu-west-1.amazonaws.com/iceberg", Some("eu-west-1")),
            (
                "https://glue-fips.us-gov-west-1.amazonaws.com/iceberg",
                Some("us-gov-west-1"),
            ),
            ("https://s3tables.us-east-1.amazonaws.com/iceberg", Some("us-east-1")),
            ("https://GLUE.US-EAST-2.AMAZONAWS.COM/", Some("us-east-2")),
            ("https://catalog.example/api", None),
            ("https://amazonaws.com/", None),
            ("https://glue.amazonaws.com/", None),
            ("not a url", None),
        ] {
            assert_eq!(signing_region(url).as_deref(), region, "{url}");
        }
    }

    #[test]
    fn vended_credentials_hold_both_the_data_and_the_metadata_location() {
        let credential = |prefix: &str, key: &str| StorageCredential {
            prefix: prefix.into(),
            config: BTreeMap::from([
                (ACCESS_KEY_ID.to_string(), key.to_string()),
                (SECRET_ACCESS_KEY.to_string(), "s".to_string()),
            ]),
        };
        // Data is written outside the table's location; only the bucket-wide credential holds both.
        let vended = [
            credential("s3://bucket/", "bucket"),
            credential("s3://bucket/wh/t", "table"),
            credential("s3://bucket/lake", "lake"),
        ];
        let (data, meta) = ("s3a://bucket/lake/t", "s3://bucket/wh/t/metadata");
        let (data, meta) = (Location::parse(data).unwrap(), Location::parse(meta).unwrap());
        let (found, _) = vended_credential(&vended, &BTreeMap::new(), &data, &meta)
            .unwrap()
            .unwrap();
        assert!(matches!(found, Credential::Aws(c) if c.key_id == "bucket"));

        let Err(e) = vended_credential(&vended[1..], &BTreeMap::new(), &data, &meta) else {
            panic!("credentials holding one location alone must be refused");
        };
        assert!(
            e.contains("no single credential") && e.contains(&data.uri("")) && e.contains(&meta.uri("")),
            "{e}"
        );

        // Credentials the destination names are used whatever the catalog vends.
        let table = IcebergTable {
            storage: Some(S3Access {
                sign_in: AwsSignIn::Key(AccessKey {
                    id: SecretRef::WorkerLocal("AWS_ACCESS_KEY_ID".into()),
                    secret: SecretRef::WorkerLocal("AWS_SECRET_ACCESS_KEY".into()),
                }),
                ..S3Access::default()
            }),
            ..config("http://127.0.0.1:1", &[]).table
        };
        let renewing = || {
            catalog(
                &table,
                "a test",
                None,
                Duration::from_secs(10),
                &HeldSecrets::default(),
                &objects::runtime().unwrap(),
            )
        };
        let (_, provider) = storage(&table, &BTreeMap::new(), &vended[1..], &data, &meta, renewing).unwrap();
        assert!(provider.is_none());

        // Storage is in the region the catalog's AWS address names, unless the catalog says otherwise for the table.
        let table = IcebergTable {
            catalog: "https://glue.eu-west-1.amazonaws.com/iceberg".into(),
            ..table
        };
        let region = |table_config: &BTreeMap<String, String>| {
            let renewing = || {
                catalog(
                    &table,
                    "a test",
                    None,
                    Duration::from_secs(10),
                    &HeldSecrets::default(),
                    &objects::runtime().unwrap(),
                )
            };
            storage(&table, table_config, &[], &data, &meta, renewing)
                .unwrap()
                .0
                .region
        };
        assert_eq!(region(&BTreeMap::new()).as_deref(), Some("eu-west-1"));
        let said = BTreeMap::from([("client.region".to_string(), "eu-central-1".to_string())]);
        assert_eq!(region(&said).as_deref(), Some("eu-central-1"));
    }

    #[test]
    fn a_void_partition_field_outlives_its_source_column() {
        let column = |id: i32, name: &str| NestedField {
            id,
            name: name.into(),
            required: false,
            field_type: Type::Primitive(Primitive::String),
            doc: None,
            other: Default::default(),
        };
        let schema = |schema_id: i32, fields: Vec<NestedField>| Schema {
            kind: Default::default(),
            schema_id,
            identifier_field_ids: Vec::new(),
            fields,
        };
        let earlier = schema(0, vec![column(1, "host"), column(2, "gone")]);
        let current = schema(1, vec![column(1, "host")]);
        let field = |name: &str, transform: Transform, source_id: i32| PartitionField {
            source_ids: None,
            name: name.into(),
            transform,
            source_id,
            field_id: 1000,
        };
        let spec = |fields| PartitionSpec { spec_id: 0, fields };
        let schemas = [earlier, current.clone()];

        let types = partition_types(
            &spec(vec![
                field("host", Transform::Identity, 1),
                field("gone_null", Transform::Void, 2),
            ]),
            &current,
            &schemas,
        )
        .unwrap();
        assert_eq!(
            types,
            [
                (Primitive::String, Transform::Identity),
                (Primitive::String, Transform::Void)
            ]
        );
        // Any other transform reads its source, which must be in the current schema.
        assert!(partition_types(&spec(vec![field("gone", Transform::Identity, 2)]), &current, &schemas).is_err());
    }

    /// Files of the spec the destination opened with are refused as unfit once another writer gives the table a new
    /// default spec, and the files written after the table is opened again go by the new one.
    #[test]
    fn a_spec_another_writer_gives_the_table_is_written_by_once_it_is_opened_again() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(
            &url,
            &config,
            &st(&[("host", DataType::Str), ("zone", DataType::Str)]),
            &store,
        );
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let mut spec = table.partition_specs[0].clone();
            spec.spec_id = 1;
            spec.fields[0].source_id = table.schemas[0].fields[1].id;
            spec.fields[0].name = "zone".into();
            table.partition_specs.push(spec);
            table.default_spec_id = 1;
        }

        // The commit that reads the new spec still succeeds: a table holds files of an earlier spec.
        committer.commit(&[file(&committer, &[("host", "a")], 3)]).unwrap();
        let refused = committer.commit(&[file(&committer, &[("host", "b")], 3)]);
        assert!(
            matches!(&refused, Err(CommitError::Unfit(why)) if why.contains("partition spec")),
            "{refused:?}"
        );
        committer.reopen().unwrap();
        committer.commit(&[file(&committer, &[("zone", "z")], 3)]).unwrap();
        let live: Vec<_> = live_files(&committer).into_iter().map(|e| e.partition).collect();
        assert_eq!(
            live,
            [
                vec![Some(Literal::String("z".into()))],
                vec![Some(Literal::String("a".into()))]
            ]
        );
    }

    /// A sorted file is marked with the order it is sorted by. Once another writer gives the table a new default order,
    /// the files written after the next commit are sorted by it, and those written before still commit.
    #[test]
    fn a_sort_order_another_writer_gives_the_table_is_written_by_after_the_next_commit() {
        use super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &[]);
        let record = st(&[("host", DataType::Str), ("zone", DataType::Str)]);
        let mut committer = committer(&url, &config, &record, &store);
        let order = |id, transform| {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let host = table.schemas[0].fields[0].id;
            declare(table, id, vec![field(host, transform)]);
        };
        let marks = |committer: &IcebergCommitter| {
            let mut marks: Vec<_> = (live_files(committer).iter())
                .map(|e| (e.record_count, e.sort_order_id))
                .collect();
            marks.sort();
            marks
        };
        order(1, "identity");

        // The commit that reads the new order still succeeds: its files are in no order, and say so.
        committer.commit(&[file(&committer, &[], 1)]).unwrap();
        committer.ask(&ListedColumns::default());
        let schema = |committer: &IcebergCommitter| {
            let schema = parquet::Schema::route(&record).unwrap();
            committer.file_schema(schema).unwrap()
        };
        assert!(schema(&committer).is_sorted());
        committer.commit(&[file(&committer, &[], 2)]).unwrap();
        assert_eq!(marks(&committer), [(1, None), (2, Some(1))]);

        // A file sorted by the order before keeps that order's mark.
        order(2, "zorder");
        committer.commit(&[file(&committer, &[], 3)]).unwrap();
        committer.ask(&ListedColumns::default());
        // Smeltr cannot sort by this one, and writes on without it.
        assert!(!schema(&committer).is_sorted());
        committer.commit(&[file(&committer, &[], 4)]).unwrap();
        committer.commit(&[file(&committer, &[], 5)]).unwrap();
        assert_eq!(
            marks(&committer),
            [(1, None), (2, Some(1)), (3, Some(1)), (4, None), (5, None)]
        );

        // An order of a column that another writer adds after the destination opened the table.
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let mut schema = table.schema().unwrap().clone();
            schema.schema_id += 1;
            table.last_column_id += 1;
            let added = NestedField {
                id: table.last_column_id,
                name: "added".into(),
                ..schema.fields[1].clone()
            };
            let host = schema.fields[0].id;
            table.current_schema_id = schema.schema_id;
            declare(table, 3, vec![field(added.id, "identity"), field(host, "identity")]);
            schema.fields.push(added);
            table.schemas.push(schema);
        }
        committer.commit(&[file(&committer, &[], 6)]).unwrap();
        committer.ask(&ListedColumns::default());
        assert!(schema(&committer).is_sorted());
        committer.commit(&[file(&committer, &[], 7)]).unwrap();
        assert_eq!(marks(&committer)[5..], [(6, None), (7, Some(3))]);

        // An order of a column that another writer renames after the destination opened the table: the files keep its
        // name of before.
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let mut schema = table.schema().unwrap().clone();
            schema.schema_id += 1;
            schema.fields[0].name = "hostname".into();
            table.current_schema_id = schema.schema_id;
            declare(table, 4, vec![field(schema.fields[0].id, "identity")]);
            table.schemas.push(schema);
        }
        committer.reopen().unwrap();
        assert_eq!(hosts_written(&schema(&committer), &["b", "c", "a"]), ["a", "b", "c"]);
    }

    /// The `host` of each row of a file written with `schema` from rows of `hosts`.
    fn hosts_written(schema: &parquet::Schema, hosts: &[&str]) -> Vec<String> {
        use crate::core::buffer::BufferPool;
        use crate::format::record::RecordView;
        use crate::io::columns::str_column;
        use crate::io::parquet::{Chunk, Columns};
        use arrow_array::cast::AsArray;
        let mut pool = BufferPool::new();
        let column = str_column(&mut pool, hosts.iter().map(|host| Some(host.as_bytes())));
        let view = RecordView::from_named([("host", &column), ("zone", &column)]);
        let at: Vec<u32> = (0..hosts.len() as u32).collect();
        let chunk = Arc::new(Chunk::cut(schema, &[(&view, &at)], 0, &mut pool));
        drop(view);
        column.reclaim(&mut pool);
        let rows: Vec<_> = (at.iter())
            .map(|&row| Columns {
                chunk: chunk.clone(),
                row,
            })
            .collect();
        let file = parquet::write(schema, &rows, Compression::Snappy);
        ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(tokio_util::bytes::Bytes::from(file))
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|batch| {
                let hosts = batch.unwrap().column_by_name("host").unwrap().clone();
                (hosts.as_string::<i32>().iter())
                    .map(|host| host.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[test]
    fn a_table_partitioned_void_over_a_dropped_column_takes_commits() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let before = st(&[("host", DataType::Str), ("gone", DataType::Str)]);
        committer(&url, &config, &before, &store);
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let mut schema = table.schemas[0].clone();
            schema.schema_id = 1;
            let gone = schema.fields.pop().unwrap();
            table.schemas.push(schema);
            table.current_schema_id = 1;
            let mut spec = table.partition_specs[0].clone();
            spec.spec_id = 1;
            spec.fields.push(PartitionField {
                source_ids: None,
                name: "gone_null".into(),
                transform: Transform::Void,
                source_id: gone.id,
                field_id: 1001,
            });
            table.partition_specs.push(spec);
            table.default_spec_id = 1;
            table.last_partition_id = 1001;
        }

        let mut committer = committer(&url, &config, &st(&[("host", DataType::Str)]), &store);
        committer
            .commit(&[file(&committer, &[("host", "a"), ("gone_null", "null")], 3)])
            .unwrap();
        let live: Vec<_> = live_files(&committer).into_iter().map(|e| e.partition).collect();
        assert_eq!(live, [vec![Some(Literal::String("a".into())), None]]);
    }

    #[test]
    fn a_partition_term_its_column_cannot_take_is_refused_before_the_catalog_is_asked() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[
            ("host", DataType::Str),
            ("ratio", DataType::F64),
            ("tags", DataType::Array(Box::new(DataType::Str))),
        ]);
        for term in ["day(host)", "bucket(16, ratio)", "tags"] {
            let Err(e) = create(&mut client(&url), "d", &config(&url, &[term]), &record) else {
                panic!("{term} must be refused");
            };
            assert!(e.message.contains(term), "{e}");
        }
        assert!(fake.lock().table.is_none());
    }
}

mod compact;

#[cfg(test)]
#[path = "fuzz.rs"]
mod fuzz;

#[cfg(test)]
pub(crate) mod lake;
