use super::super::shared::*;
use super::DestinationSpec;
use crate::io::http::Protocol as _;
use crate::io::http_post::Post;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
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
    #[serde(default, skip_serializing_if = "InFlight::is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "RequestBytes::is_default")]
    pub(crate) max_request_bytes: RequestBytes,
    /// Unset means the default, or one whole request if that is larger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    buffer_bytes: Option<BufferBytes>,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "StallAfter::is_default")]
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
            buffer_bytes,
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
                copies: Post::COPIES,
                request_limits: (RequestBytes::MIN, LOG_ANALYTICS_MAX_REQUEST_BYTES),
                request_what: "a request size",
                limit_why: "the Logs Ingestion API takes at most 1 MiB in one call",
                buffer_bytes: *buffer_bytes,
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
            buffer_bytes,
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
                    *buffer_bytes,
                    Post::COPIES,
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

    fn states_buffer(&self) -> bool {
        self.buffer_bytes.is_some()
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.stall_after_secs.0)
    }

    fn buffer_bytes(&self) -> usize {
        effective_buffer_bytes(self.buffer_bytes, self.max_request_bytes.0, Post::COPIES)
    }
}
