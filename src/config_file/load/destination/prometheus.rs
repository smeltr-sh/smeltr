use super::super::shared::*;
use super::DestinationSpec;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrometheusDestinationDto {
    /// The whole address each request is POSTed to.
    url: String,
    /// Zone -> the address a worker in that zone sends to instead of `url`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    zone_urls: BTreeMap<String, String>,
    /// `"1.0"` (default) or `"2.0"`.
    #[serde(default, skip_serializing_if = "RemoteWriteVersionDto::is_default")]
    version: RemoteWriteVersionDto,
    /// Header name -> its value, committed to the config repository.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, String>,
    /// Header name -> the credential holding its value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    credentials: BTreeMap<String, SecretRefDto>,
    #[serde(flatten)]
    tls: TlsDto,
    #[serde(default, skip_serializing_if = "InFlight::is_default")]
    in_flight: InFlight,
    #[serde(default, skip_serializing_if = "RequestBytes::is_default")]
    max_request_bytes: RequestBytes,
    /// Unset means the default, or one whole request if that is larger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    buffer_bytes: Option<BufferBytes>,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "StallAfter::is_default")]
    stall_after_secs: StallAfter,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for PrometheusDestinationDto {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            url,
            zone_urls,
            version: _,
            headers,
            credentials,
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
                url,
                url_field: "url",
                zone_urls: Some(zone_urls),
                request_field: "maxRequestBytes",
                tls,
                in_flight: Some(*in_flight),
                request_bytes: max_request_bytes.0,
                request_limits: (RequestBytes::MIN, RequestBytes::MAX),
                request_what: "a request size",
                limit_why: "a request is held whole in memory until the store answers it",
                buffer_bytes: *buffer_bytes,
                stall_after: *stall_after_secs,
            },
            errors,
        );
        check_http_headers(
            &format!("destination {:?}", d.id),
            headers,
            credentials,
            PROMETHEUS_HEADERS,
            "as remote_write asks",
            errors,
        );
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            url,
            zone_urls,
            version,
            headers,
            credentials,
            tls: _,
            in_flight,
            max_request_bytes,
            buffer_bytes,
            stall_after_secs: _,
        } = self;
        DestinationKind::Prometheus(PrometheusDestinationConfig {
            url: url.trim().to_string(),
            zone_urls: zone_urls
                .iter()
                .map(|(zone, url)| (zone.clone(), url.trim().to_string()))
                .collect(),
            version: match version {
                RemoteWriteVersionDto::V1 => RemoteWriteVersion::V1,
                RemoteWriteVersionDto::V2 => RemoteWriteVersion::V2,
            },
            headers: headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            credentials: credentials.iter().map(|(k, r)| (k.clone(), to_secret_ref(r))).collect(),
            in_flight: in_flight.start(affords(*buffer_bytes, max_request_bytes.0)),
            max_request_bytes: max_request_bytes.0,
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        std::iter::once(("url", self.url.as_str()))
            .chain(self.zone_urls.values().map(|u| ("zoneUrls", u.as_str())))
            .collect()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.credentials.values().map(|r| ("credentials", r)).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.credentials.values_mut().collect()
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
        effective_buffer_bytes(self.buffer_bytes, self.max_request_bytes.0)
    }
}
