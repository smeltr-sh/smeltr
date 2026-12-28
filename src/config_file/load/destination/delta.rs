use super::super::clouds::AccessDto;
use super::super::shared::*;
use super::DestinationSpec;
use crate::config_file::dto;
use serde::{Deserialize, Serialize};

/// Where a Delta table is. How its storage is reached is flattened beside it (see `NoUnknownKeys`).
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeltaTableDto {
    /// The table's root, `s3://bucket/path`, `gs://bucket/path` or
    /// `abfss://container@account.dfs.core.windows.net/path`. Exactly one of `location` and `unityCatalog`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    location: Option<String>,
    /// A Unity Catalog external table, whose root and storage credentials the catalog gives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) unity_catalog: Option<UnityCatalogDto>,
}

impl DeltaTableDto {
    /// Checks the table's name and `access`, how its storage is reached.
    pub(in super::super) fn check(&self, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>) {
        let Self {
            location,
            unity_catalog,
        } = self;
        access.check(what, errors);
        match (location, unity_catalog) {
            (Some(_), Some(_)) => errors.at("location").push(format!(
                "{what} names both `location` and `unityCatalog`. Name the table by one of them"
            )),
            (None, None) => errors.at("location").push(format!(
                "{what} names no table. Set `location`, as s3://bucket/path, or `unityCatalog`"
            )),
            (Some(location), None) => {
                if let Err(why) = crate::io::objects::Location::parse(location.trim()) {
                    errors.at("location").push(format!("{what}: {why}"));
                }
            }
            (None, Some(uc)) => check_unity_catalog(uc, access, what, errors),
        }
    }

    pub(in super::super) fn to_plan(&self, access: &S3AccessDto) -> DeltaTable {
        DeltaTable {
            // Naming both, or neither, is refused where the fields are checked.
            location: self.location.as_deref().map(str::trim).unwrap_or_default().to_string(),
            unity_catalog: self.unity_catalog.as_ref().map(|u| UnityCatalogTable {
                workspace: u.workspace.trim().to_string(),
                table: u.table.trim().to_string(),
                client_id: u.client_id.trim().to_string(),
                client_secret: to_secret_ref(&u.client_secret),
            }),
            storage: to_s3_access(access),
        }
    }

    pub(in super::super) fn secret(&self) -> Option<(&'static str, &SecretRefDto)> {
        (self.unity_catalog.as_ref()).map(|u| ("unityCatalog.clientSecret", &u.client_secret))
    }

    pub(in super::super) fn secret_mut(&mut self) -> Option<&mut SecretRefDto> {
        self.unity_catalog.as_mut().map(|u| &mut u.client_secret)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeltaDestinationDto {
    #[serde(flatten)]
    table: DeltaTableDto,
    /// The columns a created table is partitioned by, each a top-level column of the record.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) partition_by: Vec<String>,
    /// The columns to sort a table by when its rows name no sort order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) sort_order: Vec<String>,
    /// With none of its fields set, it takes the host's.
    #[serde(flatten)]
    pub(crate) access: S3AccessDto,
    #[serde(flatten)]
    tls: TlsDto,
    /// Absent is zstd.
    #[serde(default = "CompressionDto::zstd", skip_serializing_if = "CompressionDto::is_zstd")]
    pub(crate) compression: CompressionDto,
    /// When absent, the codec's default level is used (`CompressionDto::levels`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compression_level: Option<u8>,
    /// Parts of one file uploading at once.
    #[serde(default, skip_serializing_if = "InFlight::is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "ObjectBytes::is_default")]
    pub(crate) max_object_bytes: ObjectBytes,
    /// Seconds one store call, or one commit, may take before it is a stall.
    #[serde(default, skip_serializing_if = "StallAfter::is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// Seconds files stay open before they are committed and their batches acknowledged.
    #[serde(default, skip_serializing_if = "FileInterval::is_default")]
    pub(crate) file_interval_secs: FileInterval,
    /// What the table holds of an object's other keys. Absent is `"column"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    other_keys: Option<OtherKeysDto>,
    /// The column `"column"` writes the other keys in. Absent is `rest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    other_keys_column: Option<String>,
    #[serde(flatten)]
    pub(crate) changes: TableChangesDto,
    /// Whether the destination maintains the table. Absent is on.
    #[serde(default = "dto::on", skip_serializing_if = "dto::is_on")]
    maintain_table: bool,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for DeltaDestinationDto {
    /// Everything a Delta destination is checked for: its delivery limits, how it reaches its bucket, where its
    /// table is and how a created one is partitioned.
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            unknown: _,
            table,
            partition_by,
            sort_order: _,
            access,
            tls,
            compression,
            compression_level,
            in_flight,
            max_object_bytes,
            stall_after_secs,
            file_interval_secs,
            other_keys,
            other_keys_column,
            changes: _,
            maintain_table: _,
        } = self;
        let id = d.id.as_str();
        check_compression_level(id, *compression, *compression_level, Compressor::Parquet, errors);
        check_http_delivery(
            &HttpDelivery {
                id,
                address: Addressed::One {
                    field: "endpoint",
                    url: access.endpoint.as_deref().unwrap_or(S3_ENDPOINT),
                },
                request_field: "maxObjectBytes",
                tls,
                // A file's parts, not requests: checked below.
                in_flight: None,
                request_bytes: max_object_bytes.0,
                request_limits: (ObjectBytes::MIN, ObjectBytes::MAX),
                request_what: "a data file size",
                limit_why: "a file is finished early at this size",
                stall_after: *stall_after_secs,
            },
            errors,
        );
        check_file_limits(id, *in_flight, errors);
        let what = format!("destination {id:?}");
        table.check(access, &what, errors);
        // Delta partitions by top-level columns, by their values, so a term is a column's name and nothing more.
        let mut seen = HashSet::new();
        for column in partition_by {
            if column.trim().is_empty() || column.contains(['.', '(', ')', ',']) {
                errors.at("partitionBy").push(format!(
                    "{what} partitions by {column:?}; a Delta table is partitioned by top-level columns, so name one \
                     column, as host"
                ));
            } else if !seen.insert(column) {
                errors
                    .at("partitionBy")
                    .push(format!("{what} partitions by {column:?} twice; name each column once"));
            }
        }
        check_file_interval(*file_interval_secs, &what, "committed", errors);
        check_other_keys(id, true, *other_keys, other_keys_column, errors);
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            table,
            partition_by,
            sort_order,
            access,
            tls: _,
            compression,
            compression_level,
            in_flight,
            max_object_bytes,
            stall_after_secs: _,
            file_interval_secs,
            other_keys,
            other_keys_column,
            changes,
            maintain_table,
        } = self;
        DestinationKind::Delta(DeltaDestinationConfig {
            table: table.to_plan(access),
            partition_by: partition_by.clone(),
            sort_order: sort_order.clone(),
            compression: compression.to_plan(*compression_level, Compressor::Parquet),
            in_flight: in_flight.0,
            max_object_bytes: max_object_bytes.0,
            file_interval: std::time::Duration::from_secs(file_interval_secs.0),
            other_keys: to_other_keys(*other_keys, other_keys_column),
            changes: changes.to_plan(*maintain_table),
            listed: Default::default(),
            comment: None,
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        // A Unity Catalog workspace is held to more than a URL, a root alone, by its own check.
        self.access.urls()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        (self.table.secret().into_iter()).chain(self.access.secrets()).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        (self.table.secret_mut().into_iter())
            .chain(self.access.secrets_mut())
            .collect()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn access_certificates(&self) -> Vec<(&'static str, &str)> {
        self.access.certificates()
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.stall_after_secs.0)
    }
}

/// Refuses a Unity Catalog table that cannot be found or signed in to as written.
fn check_unity_catalog(uc: &UnityCatalogDto, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>) {
    let blank = |v: &str| v.trim().is_empty();
    let workspace = &uc.workspace;
    // Every API is asked under the workspace's root, so a URL copied from a browser, with a path or `?o=`, is no base.
    let root = |u: &reqwest::Url| u.path() == "/" && u.query().is_none() && u.fragment().is_none();
    if !reqwest::Url::parse(workspace.trim())
        .is_ok_and(|u| matches!(u.scheme(), "http" | "https") && u.has_host() && root(&u))
    {
        errors.at("unityCatalog.workspace").push(format!(
            "{what} reaches its Unity Catalog workspace at {workspace:?}; give the workspace's https:// URL and \
             nothing after its host, as https://dbc-1234.cloud.databricks.com"
        ));
    }
    let table = &uc.table;
    let parts: Vec<&str> = table.trim().split('.').collect();
    if parts.len() != 3 || parts.iter().copied().any(blank) {
        errors.at("unityCatalog.table").push(format!(
            "{what} names the Unity Catalog `table` {table:?}; name it by its three parts, as catalog.schema.table"
        ));
    }
    if blank(&uc.client_id) {
        errors.at("unityCatalog.clientId").push(format!(
            "{what} names no `client id`; name the OAuth client id of the service principal it signs in as"
        ));
    }
    // Unity Catalog vends the credentials for the table's storage, so storage credentials of its own go unused.
    let own = [
        ("accessKeyId", "access key ID", access.access_key_id.is_some()),
        (
            "secretAccessKey",
            "secret access key",
            access.secret_access_key.is_some(),
        ),
        ("roleArn", "role ARN", access.role_arn.is_some()),
        ("authEndpoint", "auth endpoint", access.auth_endpoint.is_some()),
        (
            "rolesAnywhereCertificate",
            "certificate",
            access.roles_anywhere_certificate.is_some(),
        ),
        ("trustAnchorArn", "trust anchor ARN", access.trust_anchor_arn.is_some()),
        ("profileArn", "profile ARN", access.profile_arn.is_some()),
    ];
    for (field, label, _) in own.into_iter().filter(|(_, _, set)| *set) {
        errors.at(field).push(format!(
            "{what} sets `{label}` beside a Unity Catalog table. Unity Catalog gives the credentials for the \
             table's storage; take the `{label}` out"
        ));
    }
}
