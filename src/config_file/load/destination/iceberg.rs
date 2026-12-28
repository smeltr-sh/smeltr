use super::super::clouds::AccessDto;
use super::super::shared::*;
use super::DestinationSpec;
use crate::config_file::dto;
use crate::io::iceberg::metadata::{FORMAT_VERSION, FORMAT_VERSIONS};
use crate::io::settings::IcebergTable;
use serde::{Deserialize, Serialize};

/// Where an Iceberg table is, and how its catalog is signed in to.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct IcebergTableDto {
    /// The catalog's base address, before `/v1`.
    pub(crate) catalog: String,
    /// Absent is the catalog's default warehouse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    warehouse: Option<String>,
    /// The table's namespace, its levels joined by `.`.
    namespace: String,
    table: String,
    /// A bearer token for the catalog. At most one of `token` and `clientId`; neither signs in as no one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<SecretRefDto>,
    /// OAuth client credentials: `clientId` and `clientSecret` together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    client_secret: Option<SecretRefDto>,
    /// Where client credentials are exchanged for a token. Absent is the catalog's own `/v1/oauth/tokens`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    /// Signs every catalog call with AWS Signature Version 4 for this service, `glue` or `s3tables`, with the AWS
    /// credentials storage names, else the host's, for the region the catalog's AWS address names, else `region`.
    /// In place of `token` and `clientId`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signing_name: Option<String>,
}

impl IcebergTableDto {
    /// Checks the table's name, how its catalog is signed in to, and `access`, storage credentials of its own.
    pub(in super::super) fn check(&self, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>) {
        let Self {
            catalog,
            warehouse,
            namespace,
            table,
            token,
            client_id,
            client_secret,
            token_url,
            scope,
            signing_name,
        } = self;
        let blank = |v: &str| v.trim().is_empty();
        if !access.is_empty() {
            access.check(what, errors);
        }
        check_not_blank(token_url.as_deref(), "tokenUrl", "token URL", what, errors);
        if token.is_some() && client_id.is_some() {
            errors.at("token").push(format!(
                "{what} names both a `token` and a `client id`. Name a `token`, or `client id` and `client secret`, not both"
            ));
        }
        if let Some(name) = signing_name
            && !blank(name)
            && !SIGNING_NAMES.contains(&name.trim())
        {
            errors.at("signingName").push(format!(
                "{what} signs its catalog calls for {name:?}; the signing service is {}",
                SIGNING_NAMES.join(" or ")
            ));
        }
        if signing_name.is_some()
            && access.region.is_none()
            && crate::io::iceberg::table::signing_region(catalog).is_none()
        {
            errors.at("region").push(format!(
                "{what} signs its catalog calls with AWS signatures, and its catalog's address {catalog:?} names no AWS \
                 region. Name the region the catalog is in"
            ));
        }
        if signing_name.is_some() && (token.is_some() || client_id.is_some()) {
            errors.at("signingName").push(format!(
                "{what} names a `signing service` beside a `token` or `client id`. A catalog signed in to with AWS signatures takes \
                 neither"
            ));
        }
        if client_id.is_some() != client_secret.is_some() {
            let missing = if client_id.is_none() {
                "clientId"
            } else {
                "clientSecret"
            };
            errors.at(missing).push(format!(
                "{what} names half of its client credentials. Name both `client id` and `client secret`, or neither"
            ));
        }
        if (token_url.is_some() || scope.is_some()) && client_id.is_none() {
            let field = if token_url.is_some() { "tokenUrl" } else { "scope" };
            errors.at(field).push(format!(
                "{what} has a `token URL` or `scope` and no `client id`; both serve signing in with client credentials"
            ));
        }
        for (field, label, value) in [
            ("warehouse", "warehouse", warehouse),
            ("clientId", "client id", client_id),
            ("scope", "scope", scope),
            ("signingName", "signing service", signing_name),
        ] {
            check_not_blank(value.as_deref(), field, label, what, errors);
        }
        if blank(namespace) {
            errors.at("namespace").push(format!("{what} names no `namespace`"));
        } else if namespace.trim().split('.').any(blank) {
            errors.at("namespace").push(format!(
                "{what} names the namespace {namespace:?}, which has an empty level. Join its levels with single dots, \
                 as logs.web"
            ));
        }
        if blank(table) {
            errors.at("table").push(format!("{what} names no `table`"));
        }
    }

    pub(in super::super) fn to_plan(&self, access: &S3AccessDto) -> IcebergTable {
        let Self {
            catalog,
            warehouse,
            namespace,
            table,
            token,
            client_id,
            client_secret,
            token_url,
            scope,
            signing_name,
        } = self;
        IcebergTable {
            catalog: catalog.trim().to_string(),
            warehouse: warehouse.as_ref().map(|w| w.trim().to_string()),
            sign_in: match (token, client_id, client_secret) {
                // Naming it beside a token or a client's credentials is refused where the fields are checked.
                _ if signing_name.is_some() => CatalogSignIn::SigV4 {
                    signing_name: signing_name.as_deref().unwrap_or_default().trim().to_string(),
                },
                (Some(token), _, _) => CatalogSignIn::Bearer(to_secret_ref(token)),
                (None, Some(client_id), Some(client_secret)) => CatalogSignIn::ClientCredentials {
                    token_url: token_url.as_ref().map(|u| u.trim().to_string()),
                    client_id: client_id.trim().to_string(),
                    client_secret: to_secret_ref(client_secret),
                    scope: scope.as_ref().map(|s| s.trim().to_string()),
                },
                // Half of a client's credentials is refused where the fields are checked.
                _ => CatalogSignIn::None,
            },
            namespace: namespace
                .trim()
                .split('.')
                .map(|level| level.trim().to_string())
                .collect(),
            name: table.trim().to_string(),
            storage: (!access.is_empty()).then(|| to_s3_access(access)),
        }
    }

    /// Whether the table looks like one in S3 Tables, which maintains its tables itself
    /// (https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance-overview.html): the
    /// catalog's signing name is `s3tables`, or the warehouse is a table bucket as Glue names it,
    /// `<account>:s3tablescatalog/<bucket>`.
    fn in_s3_tables(&self) -> bool {
        let names = |field: &Option<String>, what: &str| field.as_deref().is_some_and(|value| value.contains(what));
        names(&self.signing_name, "s3tables") || names(&self.warehouse, "s3tablescatalog/")
    }

    pub(in super::super) fn urls<'a>(&'a self, access: &'a S3AccessDto) -> Vec<(&'static str, &'a str)> {
        let mut urls = vec![("catalog", self.catalog.as_str())];
        urls.extend(self.token_url.as_deref().map(|u| ("tokenUrl", u)));
        if !access.is_empty() {
            urls.extend(access.urls());
        }
        urls
    }

    pub(in super::super) fn secrets(&self) -> impl Iterator<Item = (&'static str, &SecretRefDto)> {
        (self.token.iter().map(|r| ("token", r))).chain(self.client_secret.iter().map(|r| ("clientSecret", r)))
    }

    pub(in super::super) fn secrets_mut(&mut self) -> impl Iterator<Item = &mut SecretRefDto> {
        self.token.iter_mut().chain(self.client_secret.iter_mut())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct IcebergDestinationDto {
    #[serde(flatten)]
    table: IcebergTableDto,
    /// The partition spec a created table takes: `host`, `day(ts)`, `bucket(16, id)`, `truncate(4, name)`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) partition_by: Vec<String>,
    /// The columns to sort a table by when its rows name no sort order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) sort_order: Vec<String>,
    /// The format version a created table takes, 2 or 3. Absent is 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    format_version: Option<u8>,
    /// Storage credentials of its own. None of its fields set uses what the catalog vends.
    #[serde(flatten)]
    access: S3AccessDto,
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
    /// Seconds one store or catalog call, or one commit, may take before it is a stall.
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
    /// Whether the destination maintains the table. Absent is on, or off for a table in S3 Tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    maintain_table: Option<bool>,
    /// Whether each data commit adds its rows to the table's distinct-value counts. Absent is on.
    #[serde(default = "dto::on", skip_serializing_if = "dto::is_on")]
    count_distinct_values: bool,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for IcebergDestinationDto {
    /// Everything an Iceberg destination is checked for: its delivery limits, where its catalog is, how it signs in,
    /// which table it writes and how a created one is partitioned.
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            unknown: _,
            table,
            partition_by,
            sort_order: _,
            format_version,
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
            count_distinct_values: _,
        } = self;
        let id = d.id.as_str();
        check_compression_level(id, *compression, *compression_level, Compressor::Parquet, errors);
        check_http_delivery(
            &HttpDelivery {
                id,
                address: Addressed::One {
                    field: "catalog",
                    url: &table.catalog,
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
        let mut names = std::collections::HashSet::new();
        for term in partition_by {
            match crate::io::iceberg::transform::partition_term(term) {
                Err(why) => errors
                    .at("partitionBy")
                    .push(format!("{what} has a `partition by` term it cannot read: {why}")),
                // Iceberg names each partition field once: a catalog refuses to create a table with a second of a name.
                Ok((transform, path)) => {
                    let name = crate::io::iceberg::transform::partition_name(&transform, &path);
                    if names.contains(&name) {
                        errors.at("partitionBy").push(format!(
                            "{what} has two `partition by` terms naming the partition field {name:?}; keep one"
                        ));
                    }
                    names.insert(name);
                }
            }
        }
        if let Some(version) = format_version
            && !FORMAT_VERSIONS.contains(version)
        {
            errors.at("formatVersion").push(format!(
                "{what}: set `format version` to {} or {}, not {version}",
                FORMAT_VERSIONS.start(),
                FORMAT_VERSIONS.end()
            ));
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
            format_version,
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
            count_distinct_values,
        } = self;
        DestinationKind::Iceberg(IcebergDestinationConfig {
            table: table.to_plan(access),
            partition_by: partition_by.clone(),
            sort_order: sort_order.clone(),
            format_version: format_version.unwrap_or(FORMAT_VERSION),
            compression: compression.to_plan(*compression_level, Compressor::Parquet),
            in_flight: in_flight.0,
            max_object_bytes: max_object_bytes.0,
            file_interval: std::time::Duration::from_secs(file_interval_secs.0),
            other_keys: to_other_keys(*other_keys, other_keys_column),
            changes: changes.to_plan(maintain_table.unwrap_or(!table.in_s3_tables())),
            count_distinct_values: *count_distinct_values,
            listed: Default::default(),
            comment: None,
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        self.table.urls(&self.access)
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        (self.table.secrets()).chain(self.access.secrets()).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        (self.table.secrets_mut()).chain(self.access.secrets_mut()).collect()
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

/// The services an Iceberg catalog signed with AWS signatures answers as: Glue's Iceberg endpoint, and S3 Tables.
/// Another name signs for a service that is no catalog, and AWS signs `s3` unlike the rest.
const SIGNING_NAMES: [&str; 2] = ["glue", "s3tables"];
