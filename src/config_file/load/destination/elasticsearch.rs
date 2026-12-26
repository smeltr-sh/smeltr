use super::super::shared::*;
use super::DestinationSpec;
use crate::io::settings::DataStreams;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ElasticsearchDestinationDto {
    /// The cluster's base address, and each zone's.
    #[serde(flatten)]
    address: AddressDto,
    default_index: String,
    #[serde(flatten)]
    tls: TlsDto,
    /// The credential holding the API key or a whole `Authorization` header value, never the value itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth: Option<SecretRefDto>,
    /// Basic auth, in place of `auth`: `username` and `password` together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    /// The credential holding `username`'s password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password: Option<SecretRefDto>,
    /// `"create"` (default) or `"index"`; see `io::settings::BulkAction`.
    #[serde(default, alias = "docId", skip_serializing_if = "BulkActionDto::is_default")]
    pub(crate) action: BulkActionDto,
    /// The row field holding the document's `_id`. Omitted, it is `__destination.id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id_field: Option<String>,
    #[serde(flatten)]
    compression: GzipByDefaultDto,
    #[serde(default, skip_serializing_if = "InFlight::is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "BulkBytes::is_default")]
    pub(crate) max_bulk_bytes: BulkBytes,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "StallAfter::is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// Whether a worker learns the cluster's nodes from `url` and spreads its requests across them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sniff: bool,
    /// The node attribute naming a node's zone, which sniffing prefers the worker's own of. Absent is `zone`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    zone_attribute: Option<String>,
    /// Whether a worker creates each data stream it writes to, from an index template it writes for that name.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) auto_create: bool,
    /// The component templates each created index template lists after smeltr's own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    component_templates: Vec<String>,
    /// The priority of each created index template. Absent is 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template_priority: Option<u32>,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for ElasticsearchDestinationDto {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            address,
            default_index,
            tls,
            in_flight,
            max_bulk_bytes,
            stall_after_secs,
            sniff,
            zone_attribute,
            auth,
            username,
            password,
            id_field,
            compression,
            action,
            auto_create,
            component_templates,
            template_priority,
            ..
        } = self;
        check_elastic_sign_in(&d.id, auth, username, password, errors);
        match zone_attribute {
            Some(_) if !sniff => errors.at("zoneAttribute").push(format!(
                "destination {:?} names a zone attribute but does not sniff; turn sniffing on, or take \
                     the zone attribute off",
                d.id
            )),
            Some(a) if blank(a) => errors
                .at("zoneAttribute")
                .push(format!("destination {:?} names a blank zone attribute", d.id)),
            _ => {}
        }
        if *auto_create && *action == BulkActionDto::Index {
            errors.at("action").push(format!(
                "destination {:?} creates data streams, which take only the bulk action `create`; choose `create`, or \
                     turn `auto-create` off",
                d.id
            ));
        }
        for (field, label, set) in [
            (
                "componentTemplates",
                "component templates",
                !component_templates.is_empty(),
            ),
            ("templatePriority", "template priority", template_priority.is_some()),
        ] {
            if set && !auto_create {
                errors.at(field).push(format!(
                    "destination {:?} sets `{label}` but does not create data streams; turn `auto-create` on, or \
                     remove `{label}`",
                    d.id
                ));
            }
        }
        if component_templates.iter().any(|name| blank(name)) {
            errors
                .at("componentTemplates")
                .push(format!("destination {:?} names a blank component template", d.id));
        }
        if id_field.as_deref().is_some_and(blank) {
            errors
                .at("idField")
                .push(format!("destination {:?} names a blank id field", d.id));
        }
        check_http_delivery(
            &HttpDelivery {
                id: &d.id,
                address: Addressed::Zoned(address),
                request_field: "maxBulkBytes",
                tls,
                in_flight: Some(*in_flight),
                request_bytes: max_bulk_bytes.0,
                request_limits: (BulkBytes::MIN, BulkBytes::MAX),
                request_what: "a bulk size",
                limit_why: "Elasticsearch refuses a body over its own http.max_content_length, which \
                                defaults to 100 MB",
                stall_after: *stall_after_secs,
            },
            errors,
        );
        compression.check(&d.id, errors);
        if blank(default_index) {
            errors
                .at("defaultIndex")
                .push(format!("destination {:?} has no default index", d.id));
        }
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            address,
            default_index,
            tls: _,
            auth,
            username,
            password,
            action,
            id_field,
            compression,
            in_flight,
            max_bulk_bytes,
            stall_after_secs: _,
            sniff,
            zone_attribute,
            auto_create,
            component_templates,
            template_priority,
        } = self;
        DestinationKind::Elasticsearch(crate::io::settings::ElasticDestinationConfig {
            sniff: sniff.then(|| crate::io::settings::Sniff {
                zone_attribute: zone_attribute
                    .as_deref()
                    .unwrap_or(crate::io::settings::Sniff::DEFAULT_ZONE_ATTRIBUTE)
                    .trim()
                    .to_string(),
                zone: None,
            }),
            creates: auto_create.then(|| DataStreams {
                component_templates: component_templates.iter().map(|name| name.trim().to_string()).collect(),
                template_priority: template_priority.unwrap_or(DataStreams::DEFAULT_PRIORITY),
                mappings: Default::default(),
            }),
            address: address.to_address(),
            default_index: default_index.clone(),
            gzip: compression.gzip(),
            auth: auth.as_ref().map(to_secret_ref),
            // Validation refused a username without a password, and a password without a username.
            basic: username.clone().zip(password.as_ref().map(to_secret_ref)),
            action: match action {
                BulkActionDto::Create => BulkAction::Create,
                BulkActionDto::Index => BulkAction::Index,
            },
            id_field: id_field.clone(),
            in_flight: in_flight.0,
            max_bulk_bytes: max_bulk_bytes.0,
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        self.address.urls().collect()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        let Self { auth, password, .. } = self;
        (auth.iter().map(|r| ("auth", r)))
            .chain(password.iter().map(|r| ("password", r)))
            .collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.auth.iter_mut().chain(self.password.iter_mut()).collect()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.stall_after_secs.0)
    }
}

/// Refuses an Elasticsearch destination's sign-in where it does not hold: `check_basic`'s, and a password beside
/// `auth`.
fn check_elastic_sign_in(
    id: &str,
    auth: &Option<crate::config_file::dto::SecretRefDto>,
    username: &Option<String>,
    password: &Option<crate::config_file::dto::SecretRefDto>,
    errors: &mut ItemErrors<'_>,
) {
    let whom = format!("destination {id:?} signs in");
    check_basic(username, password, ("username", "password"), &whom, errors);
    if auth.is_some() && password.is_some() {
        errors.at("auth").push(format!(
            "destination {id:?} signs in with both an API key and a password; keep one"
        ));
    }
}
