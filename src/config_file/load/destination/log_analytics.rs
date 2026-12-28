use super::super::shared::*;
use super::DestinationSpec;
use crate::config_file::dto::is_default;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LogAnalyticsDestinationDto {
    /// The rule's logs ingestion endpoint, or the data collection endpoint it is linked to.
    endpoint: String,
    /// The rule's immutable id, `dcr-` and 32 hex digits.
    rule_id: String,
    /// The rule's stream the rows go to, such as `Custom-Events_CL`.
    stream: String,
    #[serde(flatten)]
    pub(crate) sign_in: EntraSignInDto,
    #[serde(flatten)]
    tls: TlsDto,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) max_request_bytes: RequestBytes,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) stall_after_secs: StallAfter,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for LogAnalyticsDestinationDto {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            endpoint,
            rule_id,
            stream,
            sign_in,
            tls,
            in_flight,
            max_request_bytes,
            stall_after_secs,
            unknown: _,
        } = self;
        check_http_delivery(
            &HttpDelivery {
                id: &d.id,
                address: Addressed::One {
                    field: "endpoint",
                    url: endpoint,
                },
                request_field: "maxRequestBytes",
                tls,
                in_flight: Some(*in_flight),
                request_bytes: max_request_bytes.0,
                request_limits: (RequestBytes::MIN, LOG_ANALYTICS_MAX_REQUEST_BYTES),
                request_what: "a request size",
                limit_why: "the Logs Ingestion API takes at most 1 MiB in one call",
                stall_after: *stall_after_secs,
            },
            errors,
        );
        check_log_analytics_rule(&d.id, endpoint, rule_id, stream, errors);
        check_entra_sign_in(sign_in, &[], &[], &format!("destination {:?}", d.id), errors);
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            endpoint,
            rule_id,
            stream,
            sign_in,
            tls: _,
            in_flight,
            max_request_bytes,
            stall_after_secs: _,
        } = self;
        DestinationKind::LogAnalytics(LogAnalyticsDestinationConfig {
            http: HttpDestinationConfig {
                body: RequestBody::JsonArray,
                gzip: Some(crate::io::settings::IgzipLevel::DEFAULT),
                ..to_http_core(
                    Address::new(log_analytics_stream_url(endpoint, rule_id, stream)),
                    in_flight,
                    max_request_bytes.0,
                )
            },
            sign_in: to_entra_sign_in(sign_in),
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        std::iter::once(("endpoint", self.endpoint.as_str()))
            .chain(self.sign_in.urls())
            .collect()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.sign_in.secrets()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.sign_in.secrets_mut()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.stall_after_secs.0)
    }
}

/// The Logs Ingestion API version a Log Analytics destination's requests name.
const LOGS_INGESTION_API_VERSION: &str = "2023-01-01";

/// Where rows for `stream` of the data collection rule `rule_id` are POSTed, under the rule's `endpoint`.
fn log_analytics_stream_url(endpoint: &str, rule_id: &str, stream: &str) -> String {
    format!(
        "{}/dataCollectionRules/{}/streams/{}?api-version={LOGS_INGESTION_API_VERSION}",
        endpoint.trim().trim_end_matches('/'),
        crate::io::http::percent_encode(rule_id.trim()),
        crate::io::http::percent_encode(stream.trim()),
    )
}

/// Refuses a Log Analytics destination's rule or stream that the Logs Ingestion API could not name, and an endpoint that
/// names a path: the rule and stream make the path.
fn check_log_analytics_rule(id: &str, endpoint: &str, rule_id: &str, stream: &str, errors: &mut ItemErrors<'_>) {
    let rule = rule_id.trim();
    let hex = rule.strip_prefix("dcr-").unwrap_or_default();
    if hex.len() != 32 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        errors.at("ruleId").push(format!(
            "destination {id:?} has the `rule id` {rule_id:?}; give the data collection rule's immutable id, \"dcr-\" and \
             32 hex digits, from the rule's JSON view"
        ));
    }
    if stream.trim().is_empty() {
        errors.at("stream").push(format!(
            "destination {id:?} names no `stream`; give the rule's stream, such as \"Custom-Events_CL\""
        ));
    }
    if names_a_path(endpoint) {
        errors.at("endpoint").push(format!(
            "destination {id:?} has endpoint {endpoint:?}; give the endpoint alone, such as \
             \"https://dce-1a2b.eastus-1.ingest.monitor.azure.com\": the rule and the stream follow it"
        ));
    }
}
