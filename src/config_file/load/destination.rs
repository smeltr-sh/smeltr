//! Every kind of destination: its struct, and what it answers about itself (`DestinationSpec`), one file each. The
//! object destinations share one generic struct, in `objects`.

use super::shared::*;

mod delta;
mod elasticsearch;
mod event_hubs;
mod http;
mod iceberg;
mod kafka;
mod log_analytics;
mod objects;
mod otlp;
mod postgres;
mod prometheus;
mod sftp;
mod splunk_hec;

pub use self::{
    delta::{DeltaDestinationDto, DeltaTableDto},
    elasticsearch::ElasticsearchDestinationDto,
    event_hubs::EventHubsDestinationDto,
    http::HttpDestinationDto,
    iceberg::{IcebergDestinationDto, IcebergTableDto},
    kafka::KafkaDestinationDto,
    log_analytics::LogAnalyticsDestinationDto,
    objects::{AzureBlobDestinationDto, GcsDestinationDto, S3DestinationDto},
    otlp::OtlpDestinationDto,
    postgres::PostgresDestinationDto,
    prometheus::PrometheusDestinationDto,
    sftp::SftpDestinationDto,
    splunk_hec::SplunkHecDestinationDto,
};

/// What one kind of destination answers about itself. Each kind implements it in its own file, beside its struct.
pub(super) trait DestinationSpec {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>);
    /// The kind's own settings, as the worker reads them.
    fn to_kind(&self) -> DestinationKind;
    /// Every address this destination reaches over HTTP: the service, and where it obtains credentials when that
    /// is configured apart, by the field naming each. Empty from a kind that is not reached over HTTP.
    fn urls(&self) -> Vec<(&'static str, &str)>;
    /// Every credential this destination names, by the field naming it. Exhaustive on purpose: a kind added here
    /// must answer, or its credentials would go unnamed, unchecked at deploy and left behind on a version move.
    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)>;
    /// `secrets`, for the leader to move one onto a new version. Exhaustive as `secrets` is.
    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto>;
    /// Every certificate from Admin -> Certificates this destination names, by the field naming it: its TLS's, and
    /// any its access signs in with.
    fn certificates(&self) -> Vec<(&'static str, String)> {
        let tls = self.tls().and_then(|t| t.certificate).map(|c| ("certificate", c));
        let access = self.access_certificates().into_iter();
        tls.into_iter()
            .chain(access.map(|(field, c)| (field, c.to_string())))
            .collect()
    }
    /// The certificates from Admin -> Certificates this destination's access signs in with, by the field naming each.
    /// Empty from a kind whose access names none.
    fn access_certificates(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }
    /// The TLS this destination connects out under. `None` from a kind that speaks none.
    fn tls(&self) -> Option<TlsDto>;
    /// `tls` as it loads (`DestinationConfig::tls`). `of` names the destination, as `destination "out"`, in the
    /// messages its TLS gives an operator.
    fn loaded_tls(&self, of: &str) -> Option<Tls> {
        self.tls().and_then(|tls| to_tls(&tls, of, Side::Client))
    }
    /// How long one batch may take to deliver before it is a stall (`DestinationConfig::stall_after`).
    fn stall_after(&self) -> std::time::Duration;
}

impl DestinationKindDto {
    /// Whether this destination writes each field as a column, so a null field keeps its column.
    pub(crate) fn writes_columns(&self) -> bool {
        match self {
            DestinationKindDto::Kafka(k) => k.format == FormatDto::Avro,
            DestinationKindDto::EventHubs(k) => k.format == FormatDto::Avro,
            DestinationKindDto::S3(k) => k.objects.format.writes_columns(),
            DestinationKindDto::Gcs(k) => k.objects.format.writes_columns(),
            DestinationKindDto::AzureBlob(k) => k.objects.format.writes_columns(),
            DestinationKindDto::Sftp(k) => k.objects.format.writes_columns(),
            DestinationKindDto::Iceberg(_) | DestinationKindDto::Delta(_) | DestinationKindDto::Postgres(_) => true,
            DestinationKindDto::Elasticsearch(_)
            | DestinationKindDto::SplunkHec(_)
            | DestinationKindDto::Http(_)
            | DestinationKindDto::Prometheus(_)
            | DestinationKindDto::Otlp(_)
            | DestinationKindDto::LogAnalytics(_) => false,
        }
    }

    pub(super) fn spec(&self) -> &dyn DestinationSpec {
        match self {
            DestinationKindDto::Kafka(k) => k,
            DestinationKindDto::EventHubs(k) => k,
            DestinationKindDto::Elasticsearch(k) => k,
            DestinationKindDto::SplunkHec(k) => k,
            DestinationKindDto::S3(k) => k,
            DestinationKindDto::Gcs(k) => k,
            DestinationKindDto::AzureBlob(k) => k,
            DestinationKindDto::Sftp(k) => k,
            DestinationKindDto::Http(k) => k,
            DestinationKindDto::Prometheus(k) => k,
            DestinationKindDto::Otlp(k) => k,
            DestinationKindDto::LogAnalytics(k) => k,
            DestinationKindDto::Iceberg(k) => k,
            DestinationKindDto::Delta(k) => k,
            DestinationKindDto::Postgres(k) => k,
        }
    }

    pub(super) fn spec_mut(&mut self) -> &mut dyn DestinationSpec {
        match self {
            DestinationKindDto::Kafka(k) => k,
            DestinationKindDto::EventHubs(k) => k,
            DestinationKindDto::Elasticsearch(k) => k,
            DestinationKindDto::SplunkHec(k) => k,
            DestinationKindDto::S3(k) => k,
            DestinationKindDto::Gcs(k) => k,
            DestinationKindDto::AzureBlob(k) => k,
            DestinationKindDto::Sftp(k) => k,
            DestinationKindDto::Http(k) => k,
            DestinationKindDto::Prometheus(k) => k,
            DestinationKindDto::Otlp(k) => k,
            DestinationKindDto::LogAnalytics(k) => k,
            DestinationKindDto::Iceberg(k) => k,
            DestinationKindDto::Delta(k) => k,
            DestinationKindDto::Postgres(k) => k,
        }
    }
}

impl DestinationDto {
    /// Every address this destination reaches over HTTP: the service, and where it obtains credentials when that
    /// is configured apart, by the field naming each. Empty from a kind that is not reached over HTTP.
    pub(crate) fn urls(&self) -> Vec<(&'static str, &str)> {
        self.kind.spec().urls()
    }

    /// Every credential this destination names, by the field naming it. Exhaustive on purpose: a kind added here
    /// must answer, or its credentials would go unnamed, unchecked at deploy and left behind on a version move.
    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.kind.spec().secrets()
    }

    /// `secrets`, for the leader to move one onto a new version. Exhaustive as `secrets` is.
    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.kind.spec_mut().secrets_mut()
    }

    /// Every certificate from Admin -> Certificates this destination names, by the field naming it.
    pub fn certificates(&self) -> Vec<(&'static str, String)> {
        self.kind.spec().certificates()
    }

    /// The TLS this destination connects out under. `None` from a kind that speaks none.
    pub fn tls(&self) -> Option<TlsDto> {
        self.kind.spec().tls()
    }
}
