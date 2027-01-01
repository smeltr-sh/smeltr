//! The JSON shape: inert data with serde derives. `deny_unknown_fields` throughout, so a field this loader does not
//! know fails loudly rather than being dropped on the next save. Structs with a `#[serde(flatten)]` field cannot carry
//! it (serde breaks on the combination); their flattened enum still has it.

pub use super::load::destination::{
    AzureBlobDestinationDto, DeltaDestinationDto, ElasticsearchDestinationDto, EventHubsDestinationDto,
    GcsDestinationDto, HttpDestinationDto, IcebergDestinationDto, KafkaDestinationDto, LogAnalyticsDestinationDto,
    OtlpDestinationDto, PostgresDestinationDto, PrometheusDestinationDto, S3DestinationDto, SftpDestinationDto,
    SplunkHecDestinationDto,
};
pub use super::load::source::{
    AzureBlobListSourceDto, AzureBlobQueueSourceDto, DeltaSourceDto, ElasticReceiverSourceDto, EventHubsSourceDto,
    GcsListSourceDto, GcsPubSubSourceDto, HecReceiverSourceDto, HttpApiSourceDto, HttpReceiverSourceDto,
    IcebergSourceDto, LogsSourceDto, OktaLogsSourceDto, OtlpReceiverDto, OtlpReceiverSourceDto,
    PrometheusReceiverSourceDto, S2sReceiverSourceDto, S3SqsSourceDto, SftpSourceDto, SocketReceiverSourceDto,
};
pub use super::load::source::{KafkaSourceDto, MetricsSourceDto, S3ListSourceDto};
use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A credential a bundle names, never carries. A bare string names an environment variable on the worker's own host;
/// an object names a value the leader holds, at the version the deployment is built for.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(untagged)]
pub enum SecretRefDto {
    WorkerLocal(String),
    LeaderStored(LeaderSecretDto),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LeaderSecretDto {
    pub secret: String,
    pub version: i64,
}

impl SecretRefDto {
    /// The variable or leader secret this names. Blank names nothing a worker could look up.
    pub(crate) fn name(&self) -> &str {
        match self {
            SecretRefDto::WorkerLocal(var) => var,
            SecretRefDto::LeaderStored(l) => &l.secret,
        }
    }

    /// Moves this reference onto `version` when it names `name`. `true` when it changed.
    ///
    /// A worker-local reference is never moved: it names a variable on a host, and a version means nothing there.
    pub(crate) fn point_at(&mut self, name: &str, version: i64) -> bool {
        match self {
            SecretRefDto::LeaderStored(l) if l.secret == name && l.version != version => {
                l.version = version;
                true
            }
            _ => false,
        }
    }
}

/// Where a destination sends, as its own fields: `url`, and the address a worker in a listed zone sends to in its
/// place.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AddressDto {
    pub(crate) url: String,
    /// Zone -> the address a worker in that zone sends to instead of `url`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) zone_urls: BTreeMap<String, String>,
}

/// The TLS a source or destination connects out under, as its own fields: the certificate it presents, an entry of the
/// leader's certificate list by name, and the authorities it verifies the far end by. A worker presents the entry's
/// newest version.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TlsDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate: Option<String>,
    /// PEM. A trust store holds more than one root, so several may follow one another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trusted_authorities: Option<String>,
    /// Absent is true: a client also trusts the public roots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trust_public: Option<bool>,
}

impl TlsDto {
    /// Whether the connector says anything about its TLS.
    pub(crate) fn is_set(&self) -> bool {
        self.certificate.is_some() || self.trusted_authorities.is_some() || self.trust_public.is_some()
    }
}

/// The TLS a receiver serves: the certificate it serves to every sender, and whom it admits by theirs. It serves TLS
/// when it names a certificate. Naming authorities or sender fingerprints, it admits only a sender whose certificate
/// is named by one of the fingerprints or chains to one of the authorities, and, when it names sender names, is
/// issued to one of them (`io::senders`). A receiver trusts no public root, so it has no say over them.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ServedTlsDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) certificate: Option<String>,
    /// PEM, one or more certificates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trusted_authorities: Option<String>,
    /// As RFC 5425 (4.2.1) writes a fingerprint: `sha-256:AB:CD:…`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) sender_fingerprints: Vec<String>,
    /// Host names a sender's certificate must be issued to one of, `*.` standing for any one label.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) sender_names: Vec<String>,
}

impl ServedTlsDto {
    /// Whether the receiver says anything about its TLS.
    pub(crate) fn is_set(&self) -> bool {
        self.certificate.is_some()
            || self.trusted_authorities.is_some()
            || !self.sender_fingerprints.is_empty()
            || !self.sender_names.is_empty()
    }

    /// The same settings as any connector's.
    pub(crate) fn tls(&self) -> TlsDto {
        TlsDto {
            certificate: self.certificate.clone(),
            trusted_authorities: self.trusted_authorities.clone(),
            trust_public: None,
        }
    }
}

/// Extra librdkafka properties, split by whether the value is a credential. A bundle is committed and read in review,
/// so `properties` holds values that belong in a repository and `credentials` names where each secret one lives.
/// `config_file::load` refuses properties smeltr sets itself and credentials in the literal map.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KafkaPropsDto {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) properties: BTreeMap<String, String>,
    /// Property name -> the credential holding its value. One a worker cannot obtain is a deploy that is refused,
    /// naming it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) credentials: BTreeMap<String, SecretRefDto>,
}

impl KafkaPropsDto {
    pub(crate) fn is_empty(&self) -> bool {
        self.properties.is_empty() && self.credentials.is_empty()
    }

    /// Every credential these properties name, by the field naming them.
    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.credentials.values().map(|r| ("credentials", r)).collect()
    }

    /// `secrets`, for the leader to move one onto a new version.
    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.credentials.values_mut().collect()
    }
}

/// A whole file, at the current version: one of an older version is brought to it as it is read (`upgrade`).
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, remote = "Self")]
pub struct FileConfig {
    pub version: u32,
    #[serde(default)]
    pub sources: Vec<SourceDto>,
    #[serde(default)]
    pub destinations: Vec<DestinationDto>,
    #[serde(default)]
    pub pipelines: Vec<PipelineDto>,
    #[serde(default)]
    pub routes: Vec<RouteDto>,
    #[serde(default, rename = "lookupTables")]
    pub lookup_tables: Vec<LookupTableDto>,
    #[serde(default, rename = "grokPatterns")]
    pub grok_patterns: Vec<GrokPatternDto>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schemas: Vec<SchemaDto>,
    /// The group's answer to every exception kind. Absent means encoding is ignored, delivery blocks, and every other
    /// category is tagged.
    #[serde(default, rename = "exceptions", skip_serializing_if = "Option::is_none")]
    pub on_exception: Option<OnExceptionDto>,
    /// A group's display name. Absent means show the id instead -- a rendering choice, not a default made up here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl Serialize for FileConfig {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        FileConfig::serialize(self, s)
    }
}

impl<'de> Deserialize<'de> for FileConfig {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut file = serde_json::Value::deserialize(d)?;
        super::upgrade::file(&mut file);
        FileConfig::deserialize(file).map_err(serde::de::Error::custom)
    }
}

/// `plan::config::Answer`: `"ignore"`, `"tag"`, `"drop"`, `"block"`, or
/// `{"deliver": ["<destination>", ...]}`. Written by hand rather than derived: a
/// derived shape would nest the object one level deeper, and an untagged one answers a typo with "did not match any
/// variant".
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnswerDto {
    Ignore,
    Tag,
    Drop,
    /// One or more destination ids.
    Deliver {
        to: Vec<String>,
    },
    Block,
}

const ANSWER_LABELS: [&str; 4] = ["ignore", "tag", "drop", "block"];

impl schemars::JsonSchema for AnswerDto {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Answer".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let to = serde_json::json!({ "type": "array", "items": { "type": "string" } });
        schemars::json_schema!({ "anyOf": [
            { "enum": ANSWER_LABELS },
            { "type": "object", "properties": { "deliver": to }, "required": ["deliver"] },
        ] })
    }
}

impl Serialize for AnswerDto {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            AnswerDto::Ignore => s.serialize_str("ignore"),
            AnswerDto::Tag => s.serialize_str("tag"),
            AnswerDto::Drop => s.serialize_str("drop"),
            AnswerDto::Block => s.serialize_str("block"),
            AnswerDto::Deliver { to } => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("deliver", to)?;
                m.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for AnswerDto {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Shape;
        impl<'de> serde::de::Visitor<'de> for Shape {
            type Value = AnswerDto;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str(r#""ignore", "tag", "drop", "block", or {"deliver": [destination ids]}"#)
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<AnswerDto, E> {
                match v {
                    "ignore" => Ok(AnswerDto::Ignore),
                    "tag" => Ok(AnswerDto::Tag),
                    "drop" => Ok(AnswerDto::Drop),
                    "block" => Ok(AnswerDto::Block),
                    other => Err(E::unknown_variant(other, &ANSWER_LABELS)),
                }
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<AnswerDto, A::Error> {
                use serde::de::Error;
                let mut to = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "deliver" if to.is_none() => to = Some(map.next_value::<Vec<String>>()?),
                        "deliver" => return Err(A::Error::custom(format!("duplicate field `{key}`"))),
                        other => return Err(A::Error::unknown_field(other, &["deliver"])),
                    }
                }
                let to = to.ok_or_else(|| A::Error::missing_field("deliver"))?;
                Ok(AnswerDto::Deliver { to })
            }
        }
        d.deserialize_any(Shape)
    }
}

// -- sources / destinations --------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct SourceDto {
    pub id: String,
    /// The folder the GUI lists it under. Nothing else reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(flatten)]
    pub kind: SourceKindDto,
}

/// Refuses, as it is read, any key of a source, destination, sample or request that none of its fields name.
/// `deny_unknown_fields` cannot refuse them on a type that flattens another into it, so this takes what the
/// flattening leaves over. Each struct holds it as its last flattened field: serde fills flattened fields in order,
/// and a flattened field after it would find its keys already taken. A flattened block must not flatten another:
/// serde reads a flattened block inside a flattened block without marking its keys taken, so `NoUnknownKeys` would
/// refuse them as unknown.
#[derive(Clone, Debug, Default, PartialEq, Eq, JsonSchema)]
pub struct NoUnknownKeys {}

impl<'de> Deserialize<'de> for NoUnknownKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let keys = BTreeMap::<String, serde::de::IgnoredAny>::deserialize(deserializer)?;
        match keys.keys().next() {
            None => Ok(NoUnknownKeys {}),
            Some(key) => Err(serde::de::Error::custom(format!("unknown field `{key}`"))),
        }
    }
}

impl Serialize for NoUnknownKeys {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serde::ser::SerializeMap::end(serializer.serialize_map(Some(0))?)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum SourceKindDto {
    Kafka(KafkaSourceDto),
    /// Azure Event Hubs, read through its Kafka endpoint: loading makes it a Kafka source signed in as `sign_in`
    /// says.
    EventHubs(EventHubsSourceDto),
    /// The smeltr metrics source: this process's own observability counters (`metrics::MetricsSource`).
    Metrics(MetricsSourceDto),
    /// The smeltr logs source: this process's own logs (`io::logs::LogsSource`).
    Logs(LogsSourceDto),
    /// The objects S3 announces on an SQS queue, from whichever bucket a notification names.
    S3Sqs(S3SqsSourceDto),
    /// The objects under a prefix of one S3 bucket, found by listing it every `pollIntervalSecs`. One worker reads
    /// it.
    ///
    /// Use `s3Sqs` when the bucket can notify. Otherwise delete or move each object after commit, so the bucket is
    /// its own queue. Keep with a ledger is for a bucket the reader may not change, and costs a full listing per
    /// poll.
    S3List(S3ListSourceDto),
    /// The objects under a prefix of one Cloud Storage bucket, found by listing it, as `s3List` reads S3. Use
    /// `gcsPubSub` when the bucket can notify.
    GcsList(GcsListSourceDto),
    /// The blobs under a prefix of one Azure container, found by listing it, as `s3List` reads S3. A blob that
    /// changes after it is read is read again whole. Use `azureBlobQueue` when the account can notify.
    AzureBlobList(AzureBlobListSourceDto),
    /// The files under a prefix of one directory on an SFTP server, found by listing it, as `s3List` reads S3. A file
    /// that changes after it is read is read again whole.
    Sftp(SftpSourceDto),
    /// The blobs Event Grid announces on an Azure Storage queue, from whichever container of the account a
    /// notification names.
    AzureBlobQueue(AzureBlobQueueSourceDto),
    /// The objects Cloud Storage announces on a Pub/Sub subscription, from whichever bucket a notification names.
    GcsPubSub(GcsPubSubSourceDto),
    /// What one address answers a GET, or a POST of a fixed body, with, asked every `pollIntervalSecs`. One worker
    /// reads it.
    ///
    /// For an API that answers with JSON or lines of text. An API with its own kind is read through that kind.
    HttpApi(HttpApiSourceDto),
    /// An Okta org's System Log, every event once, in the order Okta stored them. One worker reads it.
    OktaLogs(OktaLogsSourceDto),
    /// The rows a query returns from a PostgreSQL database, each a record whose fields are the result's columns. One
    /// worker reads it, and the leader keeps how far it has read.
    #[serde(deserialize_with = "SqlSourceDto::postgres")]
    Postgres(SqlSourceDto),
    /// The rows a query returns from a MySQL or MariaDB database, read as a `postgres` source reads its own.
    #[serde(rename = "mysql", deserialize_with = "SqlSourceDto::mysql")]
    MySql(SqlSourceDto),
    /// The rows of a Delta table, each a record whose fields are the table's columns, and then the rows each new commit
    /// changes or adds. One worker reads it, and the leader keeps how far it has read.
    Delta(DeltaSourceDto),
    /// The rows of an Iceberg table, read as a `delta` source reads its own.
    Iceberg(IcebergSourceDto),
    /// What senders POST to `path` on `port`. Every worker of the group listens; a request is answered as
    /// `answerAfterDelivery` says.
    HttpReceiver(HttpReceiverSourceDto),
    /// What Splunk HTTP Event Collector clients send to `port`, at the paths Splunk serves. Every worker of the group
    /// listens; a request is answered as `answerAfterDelivery` says.
    HecReceiver(HecReceiverSourceDto),
    /// What Splunk forwarders send to `port` over Splunk-to-Splunk, as to an indexer. Every worker of the group
    /// listens, and each connection is one forwarder's. `maxRequestBytes` bounds one frame and one record.
    S2sReceiver(S2sReceiverSourceDto),

    /// What OpenTelemetry exporters send to `port` over OTLP, over HTTP as protobuf or JSON and over gRPC: the
    /// exports of one `signal`, one record per log record, data point or span. The receivers of a group's other
    /// signals may share its port, as an exporter sends every signal to one. Every worker of the group listens; an
    /// export is answered as `answerAfterDelivery` says.
    OtlpReceiver(OtlpReceiverSourceDto),
    /// What Prometheus and the agents speaking its remote_write protocol send to `port`, at `/api/v1/write`, one
    /// record per sample. Every worker of the group listens; a request is answered as
    /// `answerAfterDelivery` says.
    PrometheusReceiver(PrometheusReceiverSourceDto),
    /// What Elasticsearch clients and shippers send to `port` through the `_bulk` API, at `/_bulk` and
    /// `/{index}/_bulk`, one record per document. Every worker of the group listens; a request is answered as
    /// `answerAfterDelivery` says.
    ElasticReceiver(ElasticReceiverSourceDto),
    /// What senders send to `port`: over TCP cut into records by its framing, under TLS when it names a certificate;
    /// over UDP a datagram to a record. Syslog senders' RFC 5424 and RFC 3164 messages take `syslog` framing (RFC
    /// 6587), TLS (RFC 5425) and UDP (RFC 5426) as they come. Every worker of the group listens. No record is
    /// acknowledged to the sender, so delivery is best-effort. A full receiver stops reading TCP, which fills the
    /// sender's window, and drops UDP datagrams.
    SocketReceiver(SocketReceiverSourceDto),
}

/// What every receiver takes: where it listens and how large a request it reads. Flattened into each receiver's own
/// fields, beside the TLS it serves.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ReceiverSettingsDto {
    /// The port it listens on, at the address its worker's startup settings name.
    pub(crate) port: u16,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) max_request_bytes: MaxRequestBytes,
}

/// How many connections a receiver holds open over TCP, and how long it keeps an idle one. Flattened into every
/// receiver's fields.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ConnectionLimitsDto {
    /// The most connections it holds at once, on each worker. Absent, as many as the worker's budget for every
    /// receiver's connections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_connections: Option<u64>,
    /// The most it holds from one address. Absent, as many as `maxConnections`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_connections_per_sender: Option<u64>,
    /// How long a connection the receiver waits on may send nothing before it is closed. Absent, an idle one is held
    /// while there is room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) idle_timeout_secs: Option<u64>,
}

/// A token a HEC receiver admits.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct HecTokenDto {
    /// The credential holding the token.
    pub(crate) token: SecretRefDto,
    /// Whether its senders use indexer acknowledgement, as Splunk's `useACK`: each request names a channel and is
    /// answered at once with an `ackId`. Absent, a request is answered as the receiver's `answerAfterDelivery` says. Two names holding the same token
    /// value acknowledge if either does, since only the value is presented.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) acknowledgement: bool,
}

/// How an S2S receiver breaks one sourcetype's stream into events, and a HEC receiver one sourcetype's raw body.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourcetypeDto {
    /// A pattern whose first capture group is where an event ends, the group dropped, as Splunk's `LINE_BREAKER`.
    /// Absent, or `PER_LINE`, an event per line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) line_breaker: Option<String>,
}

/// `$`. serde's default is a function, and Rust cannot name one `$`.
fn root() -> String {
    crate::plan::tree::ROOT.to_string()
}

/// The largest request body a receiver reads.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct MaxRequestBytes(pub(crate) u64);

impl MaxRequestBytes {
    /// What a receiver keeps for one request of its own (`io::receiver::INBOX_BYTES`), so a request of the default
    /// size never borrows.
    pub(crate) const DEFAULT: u64 = 64 * 1024 * 1024;
    /// RFC 5425 (4.3.1) has a syslog receiver take messages of 2048 octets.
    pub(crate) const MIN: u64 = 2048;
}

impl Default for MaxRequestBytes {
    fn default() -> Self {
        MaxRequestBytes(Self::DEFAULT)
    }
}

/// How an API source asks.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum ApiMethodDto {
    #[default]
    Get,
    Post,
}

impl SourceKindDto {
    /// Whether this is an SQL or a table source that declares no fields yet. A capture reads it all the same: the
    /// worker declares every column of the query or the table, so its record is known only once the worker has
    /// described it.
    pub fn undeclared(&self) -> bool {
        match self {
            SourceKindDto::Delta(table) => table.fields.is_empty(),
            SourceKindDto::Iceberg(table) => table.fields.is_empty(),
            _ => self.sql().is_some_and(|(_, sql)| sql.fields.is_empty()),
        }
    }

    /// Whether a capture of this source reads it itself even where a deployment reads it. An SQL source's capture is
    /// Run, and a table source's is Read columns: each reads the source as its author has it now, and reports what the
    /// deployment's rows cannot, such as its columns.
    pub(crate) fn describes_its_columns(&self) -> bool {
        self.sql().is_some() || matches!(self, SourceKindDto::Delta(_) | SourceKindDto::Iceberg(_))
    }

    /// The server of an SFTP source that names no host key yet. A capture of it reads the key that server offers, and
    /// nothing else: it signs in to nothing. `None` for any other source.
    pub(crate) fn keyless_server(&self) -> Option<&SftpAccessDto> {
        match self {
            SourceKindDto::Sftp(s) if s.access.host_key.trim().is_empty() => Some(&s.access),
            _ => None,
        }
    }

    /// An SQL source's settings, with which SQL source it is. `None` for a kind that is not one.
    pub fn sql(&self) -> Option<(SqlKind, &SqlSourceDto)> {
        match self {
            SourceKindDto::Postgres(s) => Some((SqlKind::Postgres, s)),
            SourceKindDto::MySql(s) => Some((SqlKind::MySql, s)),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum StartPositionDto {
    // `{}` makes serde refuse an unknown field. On a variant without braces, serde ignores an unknown field beside the
    // tag.
    Earliest {},
    Latest {},
    /// Milliseconds since the Unix epoch.
    Timestamp {
        millis: i64,
    },
}

impl Default for StartPositionDto {
    fn default() -> Self {
        StartPositionDto::Earliest {}
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum StopPositionDto {
    /// Milliseconds since the Unix epoch, exclusive.
    Timestamp { millis: i64 },
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct DestinationDto {
    pub id: String,
    /// The folder the GUI lists it under. Nothing else reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    /// The destination's answer to `Refused`, over the group's. It names no other kind.
    #[serde(default, rename = "exceptions", skip_serializing_if = "Option::is_none")]
    pub(crate) on_exception: Option<OnExceptionDto>,
    /// Retired in 1.5.0: read and dropped, so a file 1.4.0 wrote still loads; to be deleted in 2.0. A destination
    /// names no schemas.
    #[serde(default, rename = "accepts", skip_serializing)]
    #[schemars(skip)]
    pub(crate) _accepts: serde::de::IgnoredAny,
    #[serde(flatten)]
    pub(crate) kind: DestinationKindDto,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum DestinationKindDto {
    Kafka(KafkaDestinationDto),
    /// Azure Event Hubs, written through its Kafka endpoint: loading makes it a Kafka destination signed in as
    /// `sign_in` says.
    EventHubs(EventHubsDestinationDto),
    Elasticsearch(ElasticsearchDestinationDto),
    /// Events sent to a Splunk HTTP Event Collector.
    SplunkHec(SplunkHecDestinationDto),
    /// Objects written to an S3 bucket, one open file per prefix.
    S3(S3DestinationDto),
    /// Objects written to a Google Cloud Storage bucket, one open file per prefix.
    Gcs(GcsDestinationDto),
    /// Blobs written to an Azure Blob Storage container, one open file per prefix.
    AzureBlob(AzureBlobDestinationDto),
    /// Files written to one directory of an SFTP server, one open file per prefix, each renamed into place whole.
    Sftp(SftpDestinationDto),
    /// Rows POSTed to one URL, as lines, a JSON array or one per request.
    Http(HttpDestinationDto),
    /// Samples sent as Prometheus remote_write to a store's endpoint.
    Prometheus(PrometheusDestinationDto),
    /// Rows sent as OTLP/HTTP exports of one signal to an OpenTelemetry endpoint.
    Otlp(OtlpDestinationDto),
    /// Rows sent to a stream of a data collection rule through Azure Monitor's Logs Ingestion API, which lands
    /// them in the rule's Log Analytics table, where Microsoft Sentinel reads them.
    LogAnalytics(LogAnalyticsDestinationDto),
    /// Rows written as Parquet data files into an Iceberg table, committed through a REST catalog.
    Iceberg(IcebergDestinationDto),
    /// Rows written as Parquet data files into a Delta table at a path in object storage, committed through its
    /// `_delta_log`.
    Delta(DeltaDestinationDto),
    /// Rows written into a PostgreSQL table that already exists, one transaction for each delivery unit.
    #[serde(deserialize_with = "PostgresDestinationDto::postgres")]
    Postgres(PostgresDestinationDto),
}

/// A Databricks Unity Catalog external table, signed in to as a service principal with OAuth client credentials.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct UnityCatalogDto {
    /// The workspace's address, as `https://dbc-1234.cloud.databricks.com`.
    pub(crate) workspace: String,
    /// The table's three-part name, `catalog.schema.table`.
    pub(crate) table: String,
    /// The service principal's OAuth client id.
    pub(crate) client_id: String,
    pub(crate) client_secret: SecretRefDto,
}

/// An app signing in with OAuth 2.0 client credentials, for a bearer token sent on every request. Flattened into the
/// HTTP API source. `clientId` with one of `clientSecret` and `privateKey`, and one of `tokenUrl` and `issuer`; none of
/// its fields set signs nothing in.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct AppSignInDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_id: Option<String>,
    /// The credential holding the app's client secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_secret: Option<SecretRefDto>,
    /// The credential holding the app's private key, an RSA key as PEM PKCS#8, that signs its assertion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) private_key: Option<SecretRefDto>,
    /// Which of the app's keys `privateKey` is, for an app with several.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) key_id: Option<String>,
    /// The token endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token_url: Option<String>,
    /// An OpenID provider, whose discovery document names the token endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scope: Option<String>,
}

impl AppSignInDto {
    /// Whether it names nothing.
    pub(crate) fn is_empty(&self) -> bool {
        let AppSignInDto {
            client_id,
            client_secret,
            private_key,
            key_id,
            token_url,
            issuer,
            scope,
        } = self;
        [client_id, key_id, token_url, issuer, scope]
            .iter()
            .all(|v| v.is_none())
            && client_secret.is_none()
            && private_key.is_none()
    }

    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        let secret = self.client_secret.iter().map(|r| ("clientSecret", r));
        secret
            .chain(self.private_key.iter().map(|r| ("privateKey", r)))
            .collect()
    }

    /// `secrets`, for the leader to move one onto a new version.
    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        [&mut self.client_secret, &mut self.private_key]
            .into_iter()
            .flatten()
            .collect()
    }

    /// Where it sends a credential, by the field naming each.
    pub(crate) fn urls(&self) -> Vec<(&'static str, &str)> {
        let token_url = self.token_url.as_deref().map(|u| ("tokenUrl", u));
        token_url
            .into_iter()
            .chain(self.issuer.as_deref().map(|u| ("issuer", u)))
            .collect()
    }
}

/// Where AWS is reached and how its requests are signed. Flattened into the S3 destination, the SQS/S3 source and
/// the Listing/S3 source.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct S3AccessDto {
    /// Absent takes the host's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) region: Option<String>,
    /// An S3-compatible service's address. Absent is AWS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint: Option<String>,
    /// Where a role is assumed: STS, or IAM Roles Anywhere. Absent means the region's STS, or Roles Anywhere in the
    /// trust anchor's region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth_endpoint: Option<String>,
    /// Both or neither. Neither takes the host's credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) access_key_id: Option<SecretRefDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) secret_access_key: Option<SecretRefDto>,
    /// A role to assume, for a bucket in another account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) role_arn: Option<String>,
    /// What the role's trust policy asks the caller to quote. Only STS reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) external_id: Option<String>,
    /// All three or none: the certificate, from Admin -> Certificates, that signs in to assume `roleArn` through IAM
    /// Roles Anywhere in place of an access key, and the trust anchor and the profile that admit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) roles_anywhere_certificate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trust_anchor_arn: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) profile_arn: Option<String>,
}

impl S3AccessDto {
    /// Whether it names nothing.
    pub(crate) fn is_empty(&self) -> bool {
        let S3AccessDto {
            region,
            endpoint,
            auth_endpoint,
            access_key_id,
            secret_access_key,
            role_arn,
            external_id,
            roles_anywhere_certificate,
            trust_anchor_arn,
            profile_arn,
        } = self;
        [
            region,
            endpoint,
            auth_endpoint,
            role_arn,
            external_id,
            roles_anywhere_certificate,
            trust_anchor_arn,
            profile_arn,
        ]
        .iter()
        .all(|v| v.is_none())
            && access_key_id.is_none()
            && secret_access_key.is_none()
    }
}

/// Where Google Cloud is reached and how its requests are signed. Flattened into the GCS destination and the
/// Pub/Sub/GCS source.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GcsAccessDto {
    /// Another Cloud Storage address, such as an emulator's. Absent is Google's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint: Option<String>,
    /// A service account's JSON key. Absent takes the host's Application Default Credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) service_account_key: Option<SecretRefDto>,
}

/// Where an Azure storage account is reached and how its requests are signed. Flattened into the Azure Blob
/// destination and the Queue/Azure Blob source.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AzureAccessDto {
    pub(crate) account: String,
    /// Another address, such as Azurite's or a sovereign cloud's. Absent is the account's in Azure's public cloud.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) endpoint: Option<String>,
    /// Where a client secret is exchanged for a token. Absent is the one in the cloud the account's `endpoint` is in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth_endpoint: Option<String>,
    /// At most one of `accessKey`, `sasToken`, `clientSecret` and `managedIdentityClientId`. None takes the host's
    /// managed or workload identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) access_key: Option<SecretRefDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sas_token: Option<SecretRefDto>,
    /// A service principal: all three or none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_secret: Option<SecretRefDto>,
    /// Which of the host's managed identities signs in: a user-assigned one's client id. Absent is the host's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) managed_identity_client_id: Option<String>,
}

impl AzureAccessDto {
    /// Its Entra sign-in, whatever its access key or SAS token says.
    pub(crate) fn entra(&self) -> EntraSignInDto {
        EntraSignInDto {
            tenant_id: self.tenant_id.clone(),
            client_id: self.client_id.clone(),
            client_secret: self.client_secret.clone(),
            auth_endpoint: self.auth_endpoint.clone(),
            managed_identity_client_id: self.managed_identity_client_id.clone(),
        }
    }
}

/// How a client signs in to an Azure service with Entra ID. Flattened into each kind that signs in so.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct EntraSignInDto {
    /// A service principal: all three or none. At most one of it and `managedIdentityClientId`; neither signs in as
    /// the host's managed identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) client_secret: Option<SecretRefDto>,
    /// Where a client secret is exchanged for a token. Absent is the one in the cloud the service is in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) auth_endpoint: Option<String>,
    /// Which of the host's managed identities signs in: a user-assigned one's client id. Absent is the host's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) managed_identity_client_id: Option<String>,
}

impl EntraSignInDto {
    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.client_secret.iter().map(|r| ("clientSecret", r)).collect()
    }

    /// `secrets`, for the leader to move one onto a new version.
    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.client_secret.iter_mut().collect()
    }

    /// Where a token is obtained when that is configured apart, by the field naming it.
    pub(crate) fn urls(&self) -> Vec<(&'static str, &str)> {
        self.auth_endpoint
            .as_deref()
            .map(|u| ("authEndpoint", u))
            .into_iter()
            .collect()
    }
}

/// Where an SFTP server is reached, which server it must be, and how this side signs in. Flattened into the SFTP
/// source and destination.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SftpAccessDto {
    pub(crate) host: String,
    #[serde(
        default = "SftpAccessDto::default_port",
        skip_serializing_if = "SftpAccessDto::is_default_port"
    )]
    /// Wider than a port, so a number out of range reaches load, which says which field it is.
    pub(crate) port: u32,
    pub(crate) username: String,
    /// Exactly one of `password` and `privateKey`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) password: Option<SecretRefDto>,
    /// An OpenSSH private key, unencrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) private_key: Option<SecretRefDto>,
    /// The server's public key as OpenSSH writes it, `ssh-ed25519 AAAA…`: the one server this connects to.
    pub(crate) host_key: String,
}

impl SftpAccessDto {
    const DEFAULT_PORT: u32 = 22;

    fn default_port() -> u32 {
        Self::DEFAULT_PORT
    }

    fn is_default_port(port: &u32) -> bool {
        *port == Self::DEFAULT_PORT
    }

    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        [("password", &self.password), ("privateKey", &self.private_key)]
            .into_iter()
            .filter_map(|(field, r)| Some((field, r.as_ref()?)))
            .collect()
    }

    /// `secrets`, for the leader to move one onto a new version.
    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        [&mut self.password, &mut self.private_key]
            .into_iter()
            .flatten()
            .collect()
    }
}

/// Which objects a listing source reads, how often it looks, where it starts and what it does with an object it
/// has read. Flattened into each listing source.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListingDto {
    /// Only the objects whose name, under the bucket, container or directory, starts with it. Empty is all of them.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) prefix: String,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) poll_interval_secs: PollIntervalSecs,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) start: ListStartDto,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) after_commit: AfterCommitDto,
    /// Where `"move"` puts an object, in place of `prefix`. Allowed only with `"move"`. Its leading `/` is dropped, and
    /// it ends in `/` exactly when `prefix` does (`load::shared::files::move_target`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) move_prefix: Option<String>,
    /// Absent is `immediately` on S3 and GCS, which list only whole objects, and `unchanged` on Azure and SFTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) read_when: Option<ReadWhenDto>,
}

/// How a stream's bytes are framed into payloads: an object source's objects, what a socket receiver's senders send
/// over TCP, an HTTP receiver's request bodies and an HTTP API's answers. Flattened into each.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct FramingSettingsDto {
    /// Absent is the kind's own: the whole body for the two HTTP kinds, lines for the rest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) framing: Option<FramingDto>,
    /// `"lines"` and `"syslog"` only: a pattern whose first capture group is where an event ends, the group dropped, as
    /// Splunk's `LINE_BREAKER`. Without one, an event ends at a line end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) line_breaker: Option<String>,
    /// `"lengthPrefix"` only, and required there: where each message's or record's length is and what it counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) length_prefix: Option<LengthPrefixDto>,
    /// `"fixed"` only, and required there: how many bytes every message or record is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fixed_bytes: Option<u64>,
}

/// Where a message's length is and what it counts. It counts the whole message or record, its header and length
/// included, or only the bytes after the length.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct LengthPrefixDto {
    /// How many bytes of the message come before its length. Absent is none.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) offset: u64,
    /// How many bytes the length is, 1 to 8.
    pub(crate) bytes: u64,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) order: ByteOrderDto,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) counts: CountsDto,
}

/// Which byte of a number comes first.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ByteOrderDto {
    /// The most significant first, as a network protocol writes it.
    #[default]
    Big,
    Little,
}

/// What a message's length counts.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum CountsDto {
    /// The bytes that follow the length.
    #[default]
    Rest,
    /// The whole message, its header and length among them.
    Message,
}

impl FramingSettingsDto {
    /// The framing it names, or `default`, the kind's own, when it names none.
    pub(crate) fn framing_or(&self, default: FramingDto) -> FramingDto {
        self.framing.unwrap_or(default)
    }

    /// Whether it says anything but a socket receiver's default, a line per record.
    fn is_set(&self) -> bool {
        self.framing_or(FramingDto::Lines) != FramingDto::Lines
            || self.line_breaker.is_some()
            || self.length_prefix.is_some()
            || self.fixed_bytes.is_some()
    }

    /// Whether it reads a datagram whole, as one record: the default does, and so does syslog with nothing else set,
    /// whose message over UDP is a datagram (RFC 5426).
    pub(crate) fn reads_datagrams(&self) -> bool {
        match self.framing {
            Some(FramingDto::Syslog) => {
                self.line_breaker.is_none() && self.length_prefix.is_none() && self.fixed_bytes.is_none()
            }
            _ => !self.is_set(),
        }
    }
}

/// What an object's bytes become.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum FramingDto {
    /// One record per line, or per event where `lineBreaker` breaks the object.
    #[default]
    Lines,
    /// The whole object is one record, for a JSON document such as CloudTrail's that a pipeline unrolls.
    Object,
    /// One record per line, unescaped as a `bytes` object destination wrote it.
    EscapedLines,
    /// One record per message, each saying how long it is where `lengthPrefix` says.
    LengthPrefix,
    /// One record per `fixedBytes` bytes.
    Fixed,
    /// One record per syslog message (RFC 6587): one that starts with a digit 1 to 9 is counted by the length before
    /// it, and any other ends at a line end, or where `lineBreaker` breaks it. A sender may mix them.
    Syslog,
}

/// Seconds a received SQS message stays hidden from every other worker.
///
/// The source extends a held message's visibility before it lapses, so this is not a bound on how long an object may
/// take. What it bounds is how long a crashed worker's messages stay hidden before another worker gets them: a minute
/// recovers quickly, and is still long enough that extending at half of it costs one call per message per half
/// minute.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct VisibilitySecs(pub(crate) u64);

impl VisibilitySecs {
    pub(crate) const DEFAULT: u64 = 60;
    /// SQS's own bounds on a visibility timeout: a second to twelve hours. A Storage queue takes these too.
    pub(crate) const MIN: u64 = 1;
    pub(crate) const MAX: u64 = 43_200;
}

impl Default for VisibilitySecs {
    fn default() -> Self {
        VisibilitySecs(Self::DEFAULT)
    }
}

/// Seconds from the start of one listing to the start of the next.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub struct PollIntervalSecs(pub u64);

impl PollIntervalSecs {
    pub(crate) const DEFAULT: u64 = 60;
}

impl Default for PollIntervalSecs {
    fn default() -> Self {
        PollIntervalSecs(Self::DEFAULT)
    }
}

/// How many ranges of a bucket's keys a source lists at once, each over a connection of its own.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct ListConnections(pub(crate) usize);

impl ListConnections {
    pub(crate) const DEFAULT: usize = 1;
    pub(crate) const MAX: usize = 32;
}

impl Default for ListConnections {
    fn default() -> Self {
        ListConnections(Self::DEFAULT)
    }
}

/// What an SQL source names, whichever database it reads: where it connects, as whom, and what it reads.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SqlSourceDto {
    /// Which database this source reads, `postgres` or `mysql`.
    #[serde(skip)]
    pub(crate) kind: SqlKind,
    #[serde(flatten)]
    pub(crate) connection: SqlConnectionDto,
    #[serde(flatten)]
    pub(crate) tls: TlsDto,
    /// A `SELECT` or a `WITH`, with no `ORDER BY` or `LIMIT` of its own. smeltr runs it inside a statement of its
    /// own, which adds the position test, the order and the batch limit.
    pub query: String,
    /// How smeltr knows a row is due.
    pub(crate) mode: SqlModeDto,
    /// Each field of the record, read from the result column of the same name.
    pub fields: Vec<SqlFieldDto>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub poll_interval_secs: PollIntervalSecs,
    /// The most rows one poll reads by a position, and every poll sends.
    #[serde(default, skip_serializing_if = "is_default")]
    pub batch: SqlBatch,
    #[serde(flatten, default)]
    pub(crate) unknown: NoUnknownKeys,
}

/// Where an SQL source or destination connects, and as whom. The TLS settings beside it say how an encrypted
/// connection is verified.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SqlConnectionDto {
    pub(crate) host: String,
    /// Absent is the kind's own port (`SqlKind::port`). A source naming that port reads as one naming none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) port: Option<u16>,
    pub(crate) database: String,
    pub(crate) user: String,
    /// The credential holding the user's password. Absent is a server that asks for none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) password: Option<SecretRefDto>,
    /// `"require"` (default) encrypts and verifies the server's certificate and name; `"disable"` sends
    /// everything, the password too, in the clear.
    // The file's `tls` is this mode; `tls` in Rust is the TLS settings below, as on every other connector.
    #[serde(default, rename = "tls", skip_serializing_if = "is_default")]
    pub(crate) encrypted: SqlTlsDto,
}

impl SqlConnectionDto {
    /// The connection to a database of `kind`, its port left out when it is the kind's own.
    pub(crate) fn read_as(mut self, kind: SqlKind) -> SqlConnectionDto {
        if self.port == Some(kind.port()) {
            self.port = None;
        }
        self
    }

    /// The port it connects to, the kind's own where it names none.
    pub(crate) fn port(&self, kind: SqlKind) -> u16 {
        self.port.unwrap_or(kind.port())
    }
}

impl SqlSourceDto {
    fn postgres<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<SqlSourceDto, D::Error> {
        SqlSourceDto::deserialize(deserializer).map(|s| s.read_as(SqlKind::Postgres))
    }

    fn mysql<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<SqlSourceDto, D::Error> {
        SqlSourceDto::deserialize(deserializer).map(|s| s.read_as(SqlKind::MySql))
    }

    fn read_as(mut self, kind: SqlKind) -> SqlSourceDto {
        self.kind = kind;
        self.connection = self.connection.read_as(kind);
        self
    }

    /// The record its fields declare, read as `kind`. Validation refuses fields that do not declare a record, so the
    /// fallback, what the kind carries before it declares any, is never what a deployment runs.
    pub(crate) fn meta(&self, kind: SqlKind) -> crate::plan::fields::SourceMeta {
        SqlFieldDto::meta(kind.meta(), &self.fields).unwrap_or(kind.meta())
    }
}

/// Which SQL source a source is, and what that decides about it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SqlKind {
    #[default]
    Postgres,
    MySql,
}

impl SqlKind {
    /// The SQL its database speaks.
    pub fn dialect(self) -> crate::io::sql::Dialect {
        match self {
            SqlKind::Postgres => crate::io::sql::Dialect::Postgres,
            SqlKind::MySql => crate::io::sql::Dialect::MySql,
        }
    }

    /// What its record carries before it declares its fields.
    pub(crate) fn meta(self) -> crate::plan::fields::SourceMeta {
        match self {
            SqlKind::Postgres => crate::plan::fields::SourceMeta::POSTGRES,
            SqlKind::MySql => crate::plan::fields::SourceMeta::MYSQL,
        }
    }

    /// The port it connects to when it names none: its server's own.
    fn port(self) -> u16 {
        match self {
            SqlKind::Postgres => 5432,
            SqlKind::MySql => 3306,
        }
    }

    /// The scheme of its place, the kind's own name.
    pub(crate) fn scheme(self) -> &'static str {
        match self {
            SqlKind::Postgres => "postgres",
            SqlKind::MySql => "mysql",
        }
    }
}

/// Whether an SQL source's connection is encrypted.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SqlTlsDto {
    #[default]
    Require,
    Disable,
}

/// How an SQL source knows a row is due, cheapest first (`io::sql_source::Mode`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub(crate) enum SqlModeDto {
    /// Rows past the last one sent, by a column that only grows as rows are added.
    #[serde(rename_all = "camelCase")]
    Incrementing {
        /// The column that only grows, then the columns that tell apart rows with the same value in it.
        position: Vec<String>,
        /// How long to wait for late commits.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settle_secs: Option<u32>,
        /// Where a source with no progress begins: `"now"` (default), `"beginning"`, or `"from"` `startFrom`.
        #[serde(default, skip_serializing_if = "is_default")]
        start: SqlStartDto,
        /// Where `"from"` begins: an integer for an i64 position, an ISO 8601 time with its offset for a datetime one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_from: Option<serde_json::Value>,
    },
    /// Rows past the last one sent, by a time every insert and update sets.
    #[serde(rename_all = "camelCase")]
    UpdatedAt {
        /// The time column, then the columns that tell apart rows with the same value in it.
        position: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settle_secs: Option<u32>,
        /// Where a source with no progress begins: `"now"` (default), `"beginning"`, or `"from"` `startFrom`.
        #[serde(default, skip_serializing_if = "is_default")]
        start: SqlStartDto,
        /// Where `"from"` begins: an integer for an i64 position, an ISO 8601 time with its offset for a datetime one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_from: Option<serde_json::Value>,
    },
    /// Every row each poll, sent when its key is new or its values changed.
    Comparing { key: Vec<String> },
    /// Every row each poll, sent whole.
    // `{}` as on [`StartPositionDto::Earliest`].
    EveryPoll {},
}

/// Where an SQL source's position mode begins when it has no progress.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SqlStartDto {
    /// At the largest value the query returns on the first poll.
    #[default]
    Now,
    /// Every row the query returns.
    Beginning,
    /// At `startFrom`.
    From,
}

/// A Confluent Schema Registry, reached under its connector's TLS.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaRegistryDto {
    /// Its address, as `https://registry.example.com`.
    pub(crate) url: String,
    /// Basic auth: `username` and `password` together. Neither signs in as no one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) password: Option<SecretRefDto>,
}

impl SchemaRegistryDto {
    /// Its password, by the field naming it.
    pub(crate) fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.password.iter().map(|r| ("schemaRegistry.password", r)).collect()
    }

    pub(crate) fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.password.iter_mut().collect()
    }

    /// Its address, by the field naming it.
    pub(crate) fn url(&self) -> (&'static str, &str) {
        ("schemaRegistry.url", &self.url)
    }
}

/// How a source's payloads become its record. Absent `format` decodes each as text into `_raw`, with the source's
/// encoding.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReadFormatDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) format: Option<SourceFormatDto>,
    /// The record each payload is read into, each field by its name in the writer's record.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) fields: Vec<SqlFieldDto>,
}

/// A payload format a source reads into declared fields.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SourceFormatDto {
    Avro,
}

impl ReadFormatDto {
    /// `kind`'s meta, its record the declared fields where it reads Avro. Validation refuses fields that do not
    /// declare a record, so the fallback is never what a deployment runs.
    pub(crate) fn meta(&self, kind: crate::plan::fields::SourceMeta) -> crate::plan::fields::SourceMeta {
        match self.format {
            Some(SourceFormatDto::Avro) => SqlFieldDto::open_meta(kind.clone(), &self.fields).unwrap_or(kind),
            None => kind,
        }
    }
}

/// One field a source declares of its record: what it is read from, an SQL result's column or an Avro record's field,
/// and its type as a pipeline spells one (`i64`, `datetime`, `array<str>`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlFieldDto {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) ty: String,
}

impl SqlFieldDto {
    /// `kind`'s meta, declaring `fields` as its record. Err names the first field that does not.
    pub(crate) fn meta(
        kind: crate::plan::fields::SourceMeta,
        fields: &[SqlFieldDto],
    ) -> Result<crate::plan::fields::SourceMeta, String> {
        kind.declaring(SqlFieldDto::record(fields)?)
    }

    /// `kind`'s meta, declaring `fields` as its open record (`SourceMeta::decoding_avro`): an Avro read's.
    pub(crate) fn open_meta(
        kind: crate::plan::fields::SourceMeta,
        fields: &[SqlFieldDto],
    ) -> Result<crate::plan::fields::SourceMeta, String> {
        kind.decoding_avro(SqlFieldDto::record(fields)?)
    }

    pub(crate) fn record(fields: &[SqlFieldDto]) -> Result<Vec<(String, crate::core::column::DataType)>, String> {
        fields
            .iter()
            .map(|f| {
                crate::expr::parse::parse_type(&f.ty)
                    .map(|ty| (f.name.clone(), ty))
                    .map_err(|e| {
                        format!(
                            "field `{}` has the type {:?}, which is not a type: {}",
                            f.name, f.ty, e.message
                        )
                    })
            })
            .collect()
    }
}

/// The most rows one poll of an SQL source reads.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub struct SqlBatch(pub u32);

impl SqlBatch {
    pub(crate) const DEFAULT: u32 = 100_000;
    pub(crate) const MAX: u32 = 100_000;
}

impl Default for SqlBatch {
    fn default() -> Self {
        SqlBatch(Self::DEFAULT)
    }
}

/// What a listing source reads first.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ListStartDto {
    /// Every object its first listing finds.
    #[default]
    Everything,
    /// Only objects modified after the source first lists.
    New,
}

/// When a listing source reads an object it lists.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ReadWhenDto {
    /// As soon as a listing shows it, for a store or writer that shows only whole objects.
    Immediately,
    /// Once two listings in a row find it unchanged.
    Unchanged,
    /// Once the poll interval has passed since its modified time.
    Settled,
}

/// What a listing source does with an object once every record of it is committed.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AfterCommitDto {
    /// Leaves it, and records it in the source's ledger. Needs only read access.
    #[default]
    Keep,
    /// Deletes it.
    Delete,
    /// Copies it under `movePrefix`, then deletes it.
    Move,
}

/// What every object store destination writes, and how much at once. Flattened into each cloud's own fields.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct ObjectSettingsDto {
    /// What every object key starts with, for a row with no `__destination.prefix`. `%Y %m %d %H %M` are the
    /// write time, UTC.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) prefix: ObjectPrefix,
    /// `"ndjson"` (default), `"json"`, `"parquet"`, `"avro"`, `"csv"`, `"text"` or `"bytes"`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) format: ObjectFormatDto,
    /// The field `"text"` or `"bytes"` writes. Absent is `_raw` for `"text"`, `__source.bytes` for `"bytes"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) field: Option<String>,
    /// What `"text"` or `"bytes"` does with a row that holds a line break. Absent is `"escape"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) newlines: Option<NewlinesDto>,
    /// How `"parquet"` writes a variant. Absent is `"json"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) variant: Option<VariantDto>,
    /// What `"parquet"`, `"avro"` or `"csv"` writes of an object's other keys. Absent is `"column"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys: Option<OtherKeysDto>,
    /// The column `"column"` writes the other keys in. Absent is `rest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys_column: Option<String>,
    /// Absent is the format's default ([`Self::compression`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression: Option<CompressionDto>,
    /// When absent, the codec's default level is used (`CompressionDto::levels`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression_level: Option<u8>,
    /// Parts of one file uploading at once.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) max_object_bytes: ObjectBytes,
    /// Seconds one store call, or one finishing of the files, may take before it is a stall.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// Seconds a file stays open, taking batch after batch, before it is finished and its batches
    /// acknowledged.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) file_interval_secs: FileInterval,
}

impl ObjectSettingsDto {
    /// The codec its files are compressed with. When none is set, Parquet takes zstd. Every other format takes gzip,
    /// for readers that cannot open zstd.
    pub(crate) fn compression(&self) -> CompressionDto {
        self.compression.unwrap_or(match self.format {
            ObjectFormatDto::Parquet => CompressionDto::Zstd,
            _ => CompressionDto::Gzip,
        })
    }
}

/// Seconds an object or table destination's files stay open before they are finished or committed. A source waits
/// this long for its batches' acknowledgement, which no source bounds: a Kafka reader keeps its membership while it
/// waits, and a queue source extends its messages' visibility. What it costs is delay, and replay: after a crash, an
/// interval's rows are read again, though no more than `maxObjectBytes` or the destination's buffer holds. Five
/// minutes is the least Amazon Security Lake takes, and long enough that a quiet stream makes files a query engine
/// reads well.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct FileInterval(pub(crate) u64);

impl FileInterval {
    pub(crate) const DEFAULT: u64 = 300;
    pub(crate) const MIN: u64 = 5;
    pub(crate) const MAX: u64 = 3600;
}

impl Default for FileInterval {
    fn default() -> Self {
        FileInterval(Self::DEFAULT)
    }
}

/// What an object store destination reached over HTTPS takes besides its [`ObjectSettingsDto`]. Flattened into the
/// S3, GCS and Azure Blob destinations.
#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct CloudSettingsDto {
    /// One of the cloud's own storage classes. Absent is the bucket's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) storage_class: Option<String>,
}

/// Where an S3 destination with no `endpoint` is reached.
pub(crate) const S3_ENDPOINT: &str = "https://s3.amazonaws.com";

/// How many times a Queue/Azure Blob source receives a message before it moves it to the poison queue.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct MaxDeliveries(pub(crate) u32);

impl MaxDeliveries {
    pub(crate) const DEFAULT: u32 = 5;
    pub(crate) const MIN: u32 = 1;
    pub(crate) const MAX: u32 = 1_000;
}

impl Default for MaxDeliveries {
    fn default() -> Self {
        MaxDeliveries(Self::DEFAULT)
    }
}

/// Where a Google Cloud Storage destination with no `endpoint` is reached.
pub(crate) const GCS_ENDPOINT: &str = "https://storage.googleapis.com";

/// Where a Pub/Sub/GCS source with no `pubsubEndpoint` is reached.
pub(crate) const PUBSUB_ENDPOINT: &str = "https://pubsub.googleapis.com";

/// Where an Azure Blob Storage destination with no `endpoint` is reached, under its account's own name.
pub(crate) const AZURE_ENDPOINT: &str = "https://blob.core.windows.net";

/// An S3 destination's key prefix.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct ObjectPrefix(pub(crate) String);

impl ObjectPrefix {
    const DEFAULT: &str = "%Y/%m/%d/%H/";
}

impl Default for ObjectPrefix {
    fn default() -> Self {
        ObjectPrefix(Self::DEFAULT.to_string())
    }
}

/// What a Kafka, Splunk or HTTP destination writes of each row: the record as JSON, one field's text, or one field's
/// bytes.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum FormatDto {
    #[default]
    Json,
    Text,
    #[serde(alias = "sourceBytes")]
    Bytes,
    /// Each row's route's record as Avro, framed with its schema's id in a registry.
    Avro,
}

/// Wire form of `io::settings::RequestBody`.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum RequestBodyDto {
    #[default]
    Lines,
    JsonArray,
    Single,
}

/// Wire form of `io::settings::RemoteWriteVersion`.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub(crate) enum RemoteWriteVersionDto {
    #[default]
    #[serde(rename = "1.0")]
    V1,
    #[serde(rename = "2.0")]
    V2,
}

/// Wire form of `io::settings::ObjectFormat`, less the text field.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ObjectFormatDto {
    #[default]
    Ndjson,
    Json,
    Parquet,
    Text,
    #[serde(alias = "sourceBytes")]
    Bytes,
    /// An Avro container file, its schema the route's record.
    Avro,
    /// A CSV file, a column per leaf of the route's record.
    Csv,
}

impl ObjectFormatDto {
    /// Whether this format writes each field as a column.
    pub(crate) fn writes_columns(self) -> bool {
        matches!(
            self,
            ObjectFormatDto::Parquet | ObjectFormatDto::Avro | ObjectFormatDto::Csv
        )
    }

    /// Who compresses a file of this format.
    pub(crate) fn compressor(self) -> Compressor {
        match self {
            ObjectFormatDto::Parquet => Compressor::Parquet,
            _ => Compressor::Smeltr,
        }
    }
}

/// Wire form of `io::settings::Newlines`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum NewlinesDto {
    Escape,
    Refuse,
}

/// How a Parquet object holds a variant: `json`, a string: a string variant as itself, any other value as its JSON;
/// or `native`, Parquet's variant type.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum VariantDto {
    Json,
    Native,
}

/// What a destination that writes the route's record type writes of an object's other keys, the keys an open struct
/// holds that none of its fields declares: `column`, all of them in one column (`otherKeysColumn`), `drop`, or
/// `each`, a column for each key.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum OtherKeysDto {
    Column,
    Drop,
    Each,
}

/// What every table destination writes, how much at once, and what it may create or change in its table. Flattened
/// into each table format's own fields. Each table format declares its own `maintainTable`, because their defaults
/// differ.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TableSettingsDto {
    /// Absent is zstd.
    #[serde(default = "CompressionDto::zstd", skip_serializing_if = "CompressionDto::is_zstd")]
    pub(crate) compression: CompressionDto,
    /// When absent, the codec's default level is used (`CompressionDto::levels`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression_level: Option<u8>,
    /// Parts of one file uploading at once.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) in_flight: InFlight,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) max_object_bytes: ObjectBytes,
    /// Seconds one store or catalog call, or one commit, may take before it is a stall.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// Seconds files stay open before they are committed and their batches acknowledged.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) file_interval_secs: FileInterval,
    /// What the table holds of an object's other keys. Absent is `"column"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys: Option<OtherKeysDto>,
    /// The column `"column"` writes the other keys in. Absent is `rest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys_column: Option<String>,
    /// Whether the destination creates the table when it is missing. Defaults to on.
    #[serde(default = "on", skip_serializing_if = "is_on")]
    pub(crate) auto_create: bool,
    /// Whether the destination adds what the table lacks: a column for each field of the record, the sort order its
    /// rows name and, for Iceberg, the bloom filters they name. Defaults to on.
    #[serde(default = "on", skip_serializing_if = "is_on")]
    evolve_schema: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sorted_file_cluster_bytes: Option<SortedFileClusterBytes>,
}

/// The size of a sorted file cluster.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
struct SortedFileClusterBytes(
    #[serde(with = "super::bytes")]
    #[schemars(with = "String")]
    usize,
);

pub(super) fn on() -> bool {
    true
}

pub(super) fn is_on(b: &bool) -> bool {
    *b
}

impl TableSettingsDto {
    pub(crate) fn changes(&self, maintain_table: bool) -> crate::io::settings::TableChanges {
        crate::io::settings::TableChanges {
            auto_create: self.auto_create,
            evolve_schema: self.evolve_schema,
            maintain_table,
            sorted_file_cluster_bytes: self.sorted_file_cluster_bytes.map(|size| size.0),
        }
    }
}

/// The largest file an object destination puts in its bucket, compressed.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct ObjectBytes(
    #[serde(with = "super::bytes")]
    #[schemars(with = "String")]
    pub(crate) usize,
);

impl ObjectBytes {
    pub(crate) const DEFAULT: usize = 512 * 1024 * 1024;
    pub(crate) const MIN: usize = 64 * 1024;
    /// Under S3's largest multipart upload, 10,000 parts of `io::files`' 8 MiB.
    pub(crate) const MAX: usize = 64 * 1024 * 1024 * 1024;
}

impl Default for ObjectBytes {
    fn default() -> Self {
        ObjectBytes(Self::DEFAULT)
    }
}

/// Wire form of `io::settings::Endpoint`.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum EndpointDto {
    #[default]
    Event,
    Raw,
}

/// Wire form of `io::settings::Acknowledgement`.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AcknowledgementDto {
    #[default]
    Indexer,
    Receipt,
}

/// Bytes of events one request may carry before the destination sends early, `DEFAULT` when unset. Stated as a size
/// or a number of bytes, like every byte figure in a bundle.
///
/// The default is the HEC content limit Splunk Cloud's service details give
/// (<https://docs.splunk.com/Documentation/SplunkCloud/latest/Service/SplunkCloudservice>).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct RequestBytes<const DEFAULT: usize = { 1024 * 1024 }>(
    #[serde(with = "super::bytes")]
    #[schemars(with = "String")]
    pub(crate) usize,
);

/// An HTTP destination's request size: one whole batch by default, so a batch is one request. A literal, so a change
/// to the batch size does not change what a stored destination means.
pub(crate) type HttpRequestBytes = RequestBytes<{ 4 * 1024 * 1024 }>;
const _: () = assert!(
    HttpRequestBytes::DEFAULT >= crate::worker::deploy::TICK_MAX_BYTES,
    "a batch is one request"
);

impl RequestBytes {
    pub(crate) const MIN: usize = 4 * 1024;
    pub(crate) const MAX: usize = 100 * 1024 * 1024;
}

impl<const DEFAULT: usize> RequestBytes<DEFAULT> {
    pub(crate) const DEFAULT: usize = DEFAULT;
}

impl<const DEFAULT: usize> Default for RequestBytes<DEFAULT> {
    fn default() -> Self {
        RequestBytes(DEFAULT)
    }
}

/// How many brokers hold a Kafka batch before it counts as delivered. Kafka's `acks` in `props` is reserved, so this is
/// the one place it is set.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum AcksDto {
    None,
    One,
    #[default]
    All,
}

impl AcksDto {
    pub(crate) fn to_plan(self) -> crate::io::settings::Acks {
        use crate::io::settings::Acks;
        match self {
            AcksDto::None => Acks::None,
            AcksDto::One => Acks::One,
            AcksDto::All => Acks::All,
        }
    }
}

/// A destination's codec. A closed set, so the GUI cannot offer a value the save would reject; Kafka's
/// `compression.type` in `props` is reserved for the same reason.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum CompressionDto {
    #[default]
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl CompressionDto {
    /// The default of a table destination, and of Kafka.
    pub(crate) fn zstd() -> Self {
        CompressionDto::Zstd
    }

    pub(crate) fn is_zstd(&self) -> bool {
        *self == CompressionDto::Zstd
    }

    /// The default `compression` of a destination that POSTs requests: gzip or none, as its kind's type chooses.
    pub(crate) fn of_requests<const GZIP_BY_DEFAULT: bool>() -> Self {
        if GZIP_BY_DEFAULT {
            CompressionDto::Gzip
        } else {
            CompressionDto::None
        }
    }

    pub(crate) fn is_of_requests<const GZIP_BY_DEFAULT: bool>(&self) -> bool {
        *self == Self::of_requests::<GZIP_BY_DEFAULT>()
    }

    /// The levels this codec takes where `by` compresses, lowest first, and the one it is given when none is set;
    /// `None` for a codec that takes none there.
    pub(crate) fn levels(self, by: Compressor) -> Option<(std::ops::RangeInclusive<u8>, u8)> {
        Some(match (self, by) {
            (CompressionDto::Gzip, Compressor::Smeltr) => {
                use crate::io::settings::IgzipLevel;
                (0..=IgzipLevel::MAX.get(), IgzipLevel::DEFAULT.get())
            }
            (CompressionDto::Gzip, Compressor::Librdkafka | Compressor::Parquet) => (1..=9, 6),
            (CompressionDto::Zstd, Compressor::Librdkafka) => (1..=12, 1),
            (CompressionDto::Zstd, Compressor::Smeltr | Compressor::Parquet) => (1..=22, 1),
            (CompressionDto::Lz4, Compressor::Librdkafka) => (0..=12, 0),
            (CompressionDto::None | CompressionDto::Snappy | CompressionDto::Lz4, _) => return None,
        })
    }

    /// The codec at `level`, or at its default where `by` compresses (`Self::levels`) when `level` is `None`. The
    /// loader has checked `level` against [`Self::levels`].
    pub(crate) fn to_plan(self, level: Option<u8>, by: Compressor) -> crate::io::settings::Compression {
        use crate::io::settings::{Compression, GzipLevel, IgzipLevel};
        let level = level.or_else(|| Some(self.levels(by)?.1));
        match self {
            CompressionDto::None => Compression::None,
            CompressionDto::Snappy => Compression::Snappy,
            // lz4 takes a level only where librdkafka compresses; elsewhere it carries 0, which nothing reads.
            CompressionDto::Lz4 => Compression::Lz4(level.unwrap_or(0)),
            CompressionDto::Zstd | CompressionDto::Gzip => {
                let level = level.expect("gzip and zstd take a level wherever they are compressed");
                match (self, by) {
                    (CompressionDto::Zstd, _) => Compression::Zstd(level),
                    (_, Compressor::Smeltr) => Compression::Gzip(GzipLevel::Igzip(
                        IgzipLevel::new(level).expect("a level the loader checked against `levels`"),
                    )),
                    (_, Compressor::Librdkafka | Compressor::Parquet) => Compression::Gzip(GzipLevel::Zlib(level)),
                }
            }
        }
    }
}

pub(crate) type GzipByDefaultDto = RequestCompressionDto<true>;
pub(crate) type PlainByDefaultDto = RequestCompressionDto<false>;

/// How a destination that POSTs requests compresses each body: `compression`, none or gzip, and gzip's
/// `compressionLevel`. The loader (`load::shared`) checks and reads them, and each kind sets its own default.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RequestCompressionDto<const GZIP_BY_DEFAULT: bool> {
    #[serde(
        default = "CompressionDto::of_requests::<GZIP_BY_DEFAULT>",
        skip_serializing_if = "CompressionDto::is_of_requests::<GZIP_BY_DEFAULT>"
    )]
    pub(crate) compression: CompressionDto,
    /// When absent, gzip's default level (`CompressionDto::levels`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression_level: Option<u8>,
}

/// Whose code compresses a destination's output, which decides the levels its codec takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
pub(crate) enum Compressor {
    /// smeltr itself: gzip through ISA-L, zstd through libzstd.
    Smeltr,
    /// librdkafka, for Kafka and Event Hubs.
    Librdkafka,
    /// The parquet writer, for Parquet files and Delta and Iceberg tables.
    Parquet,
}

/// Bytes of documents one bulk request may carry before the destination sends early. Stated as a size (`"5 MiB"`) or
/// a number of bytes, like every byte figure in a bundle (`config_file::bytes`).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct BulkBytes(
    #[serde(with = "super::bytes")]
    #[schemars(with = "String")]
    pub(crate) usize,
);

impl BulkBytes {
    pub(crate) const DEFAULT: usize = 5 * 1024 * 1024;
    pub(crate) const MIN: usize = 64 * 1024;
    /// Elasticsearch's default `http.max_content_length`.
    pub(crate) const MAX: usize = 100 * 1024 * 1024;
}

impl Default for BulkBytes {
    fn default() -> Self {
        BulkBytes(Self::DEFAULT)
    }
}

/// A source's text encoding: `"auto"` or a WHATWG label (`"utf-8"`, `"utf-16le"`, `"shift_jis"`). A newtype so an
/// absent field means `auto` rather than an empty name, and so an unchanged file saves without the field.
///
/// A string, not a closed enum: the set is encoding_rs', and load-time validation refuses a name it does not know
/// (`format::encoding::Encoding::for_label`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub struct EncodingLabel(pub String);

impl EncodingLabel {
    /// Detect per record. See `format::encoding`.
    pub(crate) const DEFAULT: &str = "auto";

    /// The encoding this label names. A source with an unknown label is refused and never opens, so only a
    /// capture reaches the fallback, which detects the encoding of each record.
    pub(crate) fn encoding(&self) -> crate::format::encoding::Encoding {
        crate::format::encoding::Encoding::for_label(&self.0).unwrap_or_default()
    }
}

impl Default for EncodingLabel {
    fn default() -> Self {
        EncodingLabel(Self::DEFAULT.to_string())
    }
}

/// A severity written down: one of `logs::LEVEL_LABELS`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct LevelLabel(pub(crate) String);

impl LevelLabel {
    /// The startup level unless one is set, so a source that names nothing carries what a process keeps until an
    /// operator sets levels.
    const DEFAULT: &str = "info";
}

impl Default for LevelLabel {
    fn default() -> Self {
        LevelLabel(Self::DEFAULT.to_string())
    }
}

/// Seconds a destination may spend delivering one batch before it gives up and reports a stall.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct StallAfter(pub(crate) u64);

impl StallAfter {
    pub(crate) const DEFAULT: u64 = 30;
    pub(crate) const MIN: u64 = 1;
    /// An hour, long enough for the slowest single call to a store. A deadline is the present instant plus the
    /// threshold, so the threshold has a ceiling, or a huge one would overflow that sum.
    pub(crate) const MAX: u64 = 3600;
}

impl Default for StallAfter {
    fn default() -> Self {
        StallAfter(Self::DEFAULT)
    }
}

/// Concurrent bulk requests to a destination. A newtype so an absent field means the default, not zero.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(transparent)]
pub(crate) struct InFlight(pub(crate) usize);

impl InFlight {
    /// Where pacing starts, not where it stops: a destination climbs from here to what its memory account holds, at
    /// most `io::settings::MAX_SENDERS`.
    pub(crate) const DEFAULT: usize = 4;
}

impl Default for InFlight {
    fn default() -> Self {
        InFlight(Self::DEFAULT)
    }
}

/// Wire form of `io::settings::BulkAction`. The older values still read: `auto` and `dedupe` as `create`, `overwrite`
/// as `index`.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) enum BulkActionDto {
    #[default]
    #[serde(alias = "auto", alias = "dedupe")]
    Create,
    #[serde(alias = "overwrite")]
    Index,
}

// -- routes -------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RouteDto {
    /// The author's id, carried onto `RouteConfig`. Unique, so a diff can tell an edit from a delete-and-insert.
    pub id: String,
    pub source: String,
    #[serde(default)]
    pub condition: Option<String>,
    pub pipeline: String,
    /// Rules are additive: a row matching two goes to the union of their destinations, once each. Empty delivers
    /// nowhere.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deliver: Vec<DeliverRuleDto>,
    /// The route's answer to its pipeline's exceptions, over the group's. Absent means the group's. It names no
    /// delivery kind.
    #[serde(default, rename = "exceptions", skip_serializing_if = "Option::is_none")]
    pub on_exception: Option<OnExceptionDto>,
}

/// A condition over the pipeline's output, and the destinations a matching row goes to.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeliverRuleDto {
    /// Omitted matches every surviving row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) when: Option<String>,
    /// `DestinationDto.id`s.
    pub(crate) to: Vec<String>,
}

// -- pipelines ------------------------------------------------------------

/// A pipeline, at the current version: one written before is brought to it as it is read (`upgrade`).
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, remote = "Self")]
pub struct PipelineDto {
    pub id: String,
    pub name: String,
    /// The folder the GUI lists it under. Nothing else reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(default)]
    pub steps: Vec<StepDto>,
    /// The schemas it produces, by id. The pipeline must produce all fields required by each schema, and may also write
    /// additional fields.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    // Written by hand: schemars drops the default of a field that serde leaves out when it holds that default.
    #[schemars(extend("default" = Vec::<String>::new()))]
    pub produces: Vec<String>,
}

impl PipelineDto {
    /// What a reader calls it: its name, or its id when it has none.
    pub(crate) fn shown(&self) -> &str {
        if self.name.is_empty() { &self.id } else { &self.name }
    }
}

impl Serialize for PipelineDto {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        PipelineDto::serialize(self, s)
    }
}

impl<'de> Deserialize<'de> for PipelineDto {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut pipeline = serde_json::Value::deserialize(d)?;
        super::upgrade::pipeline(&mut pipeline);
        PipelineDto::deserialize(pipeline).map_err(serde::de::Error::custom)
    }
}

/// `plan::config::OnException`, over the answers of the layer below: the built-in ones, then the group's. Each key
/// optional: `categories` answers each category it names, then `kinds` each kind it names. `tagField` names the field
/// that holds a tagged or delivered row's failures; the group's is `smeltr.exception` unless it names another, and a
/// route may name its own. A dotted name nests.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OnExceptionDto {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub categories: BTreeMap<String, AnswerDto>,
    #[serde(
        default,
        deserialize_with = "super::upgrade::kinds",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub kinds: BTreeMap<String, AnswerDto>,
    #[serde(default, rename = "tagField", skip_serializing_if = "Option::is_none")]
    pub tag_field: Option<String>,
}

/// `plan::config::Step` as one discriminated union. Every step carries an `id`. No two share one within a pipeline,
/// counting every call's id and the steps its calls inline. Every `"type"` but `"if"` and `"comment"` also carries
/// `filter` and `disabled`.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum StepDto {
    If {
        id: String,
        condition: String,
        #[serde(default)]
        then: Vec<StepDto>,
        #[serde(default)]
        r#else: Vec<StepDto>,
    },
    Comment {
        id: String,
        text: String,
    },
    Eval {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        assignments: Vec<AssignmentDto>,
    },
    Code {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        body: String,
    },
    Drop {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        condition: String,
    },
    Rename {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        pairs: Vec<RenamePairDto>,
    },
    Remove {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        fields: Vec<String>,
    },
    Parser {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        input: String,
        /// The object the parse writes into. A step written before it reads `$`, the record.
        #[serde(default = "root")]
        into: String,
        kind: ParserKindDto,
        #[serde(default)]
        declared: Vec<FieldDto>,
    },
    #[serde(rename_all = "camelCase")]
    Lookup {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        input: String,
        /// A `LookupTableDto.id`. Everything else here is this step's own.
        table: String,
        match_kind: MatchKindDto,
        #[serde(default)]
        multiplicity: MultiplicityDto,
        /// Unused for an MMDB table, which has no key column.
        #[serde(default)]
        key_column: String,
        /// The object the outputs go under. Absent is `$`, the record.
        #[serde(default = "root")]
        into: String,
        /// Each column, or MMDB path, the step writes, at its own path under `into`.
        outputs: Vec<String>,
    },
    // The enum's `rename_all` renames variants, not fields.
    #[serde(rename_all = "camelCase")]
    Unroll {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        field: String,
        /// See `plan::config::FunctionKind::Unroll`.
        #[serde(default)]
        keep_parent_fields: bool,
    },
    /// Inline another pipeline's steps here. `config_file::load` expands every `Call` before the compiler sees the
    /// pipeline.
    Call {
        id: String,
        #[serde(default)]
        filter: Option<String>,
        #[serde(default)]
        disabled: bool,
        /// A `PipelineDto.id`.
        pipeline: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AssignmentDto {
    pub target: String,
    pub expr: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RenamePairDto {
    pub(crate) from: String,
    pub(crate) to: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum ParserKindDto {
    #[serde(rename_all = "camelCase")]
    Json {
        /// Whether a key is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
    },
    /// ArcSight's Common Event Format.
    #[serde(rename_all = "camelCase")]
    Cef {
        /// Whether a key is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
    },
    /// The columns are the step's own `declared` list, in order -- see `StepDto::Parser`.
    #[serde(rename_all = "camelCase")]
    Csv {
        /// One ASCII character, as a 1-character string.
        delimiter: String,
        /// Whether a key is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
        /// Whether the parse rebuilds its input, each skipped column left empty.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        rebuild: bool,
    },
    #[serde(rename_all = "camelCase")]
    KeyValue {
        pair_sep: String,
        kv_sep: String,
        #[serde(default)]
        quote: Option<String>,
        /// Whether an unquoted value runs to the separator before the next key; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_key: Option<bool>,
        /// Whether a key is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
        /// Whether the parse rebuilds its input, each skipped pair left out.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        rebuild: bool,
    },
    #[serde(rename_all = "camelCase")]
    Xml {
        /// Whether a name is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
    },
    #[serde(rename_all = "camelCase")]
    Grok {
        patterns: Vec<String>,
        #[serde(default)]
        custom_patterns: Vec<CustomPatternDto>,
        /// Whether a key is split at its dots into a path; absent is the parser's default.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        split_dots: Option<bool>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CustomPatternDto {
    pub(crate) name: String,
    pub(crate) pattern: String,
}

/// A schema the bundle declares (`schema`): a table of fields, named by id from the pipelines that produce it.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaDto {
    pub id: String,
    /// Shown for it. The id where empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) description: String,
    #[serde(default)]
    pub(crate) fields: Vec<SchemaFieldDto>,
}

/// One field of a schema: a row of its table.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchemaFieldDto {
    /// Its keys from the record's root, dotted.
    pub(crate) field: String,
    /// What it must hold, spelled as a declaration spells a type: `str`, `array<i64>`, `{...}` for an object.
    #[serde(rename = "type")]
    pub(crate) ty: String,
    /// Whether a row must hold it, should, or may.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) requirement: Requirement,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) description: String,
    /// A value it may hold, as text: what a standard or a spreadsheet gives as its example.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) example: String,
    /// How it maps in an Elasticsearch index: a field's mapping, laid over the one its type has (`io::elastic_mapping`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) elasticsearch: Option<serde_json::Map<String, serde_json::Value>>,
}

/// How much a schema asks of a row for one field. A field sits in the object its path names, so it is asked of a row
/// only where that object is there.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Requirement {
    /// A row that lacks it breaks the schema.
    Required,
    /// A row should hold it; one that lacks it is told so, and still keeps the schema.
    Recommended,
    #[default]
    Optional,
}

impl Requirement {
    /// The requirement a standard or a spreadsheet names: `required`, `recommended` or `optional`, without regard
    /// to case.
    pub(crate) fn named(name: &str) -> Option<Requirement> {
        match name.trim().to_ascii_lowercase().as_str() {
            "required" => Some(Requirement::Required),
            "recommended" => Some(Requirement::Recommended),
            "optional" => Some(Requirement::Optional),
            _ => None,
        }
    }
}

/// A named grok pattern, declared once for the bundle and named as `%{id}` from any grok in it.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GrokPatternDto {
    pub id: String,
    pub(crate) pattern: String,
}

/// A shared lookup table, referenced by id from any number of `StepDto::Lookup` steps.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct LookupTableDto {
    pub id: String,
    #[serde(flatten)]
    pub source: LookupSourceDto,
    /// Each column's or MMDB path's type. A column or path not named here is a `variant`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FieldDto>,
}

/// `plan::config::LookupSource`'s DTO.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum LookupSourceDto {
    Csv {
        #[serde(with = "no_file_yet")]
        #[schemars(with = "String")]
        path: Option<LookupPath>,
        /// One ASCII character, as a 1-character string.
        delimiter: String,
    },
    Inline {
        headers: Vec<String>,
        rows: Vec<Vec<String>>,
    },
    Mmdb {
        #[serde(with = "no_file_yet")]
        #[schemars(with = "String")]
        path: Option<LookupPath>,
    },
}

impl LookupSourceDto {
    /// The file the table reads. An inline table reads none, and neither does one whose file is not uploaded yet.
    pub fn file(&self) -> Option<&LookupPath> {
        match self {
            LookupSourceDto::Csv { path, .. } | LookupSourceDto::Mmdb { path } => path.as_ref(),
            LookupSourceDto::Inline { .. } => None,
        }
    }
}

/// A lookup file's path, relative to the bundle that names it: `lookups/<name>`, where an upload puts it. A table's
/// contents can be read through its output fields, so a path outside `lookups/` is refused where it is parsed, and a
/// link on disk is refused where the file is resolved.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LookupPath(String);

impl TryFrom<String> for LookupPath {
    type Error = String;
    fn try_from(path: String) -> Result<Self, String> {
        // Split on `/` alone: a `\` is refused, not read as a separator, so a file has one spelling on every platform.
        let mut parts = path.split('/');
        let in_lookups = parts.next() == Some(super::LOOKUPS_DIR)
            && parts.clone().next().is_some()
            && parts.all(|p| !matches!(p, "" | "." | "..") && !p.contains('\\'));
        match in_lookups {
            true => Ok(LookupPath(path)),
            false => Err(format!(
                "lookup file `{path}` is not in `{dir}/`, where a bundle keeps its lookup files -- name it `{dir}/<name>`",
                dir = super::LOOKUPS_DIR
            )),
        }
    }
}

impl std::ops::Deref for LookupPath {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

/// A table whose file is not uploaded yet has the path `""`.
pub(crate) mod no_file_yet {
    use super::LookupPath;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(path: &Option<LookupPath>, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(path.as_deref().unwrap_or(""))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Option<LookupPath>, D::Error> {
        parse(&String::deserialize(from)?).map_err(serde::de::Error::custom)
    }

    pub(crate) fn parse(path: &str) -> Result<Option<LookupPath>, String> {
        (!path.is_empty())
            .then(|| LookupPath::try_from(path.to_string()))
            .transpose()
    }
}

impl std::fmt::Display for LookupPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum MatchKindDto {
    Exact,
    Cidr,
    Regex,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum MultiplicityDto {
    #[default]
    Best,
    First,
    All,
}

// -- shared: declared fields / DataType --------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldDto {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) ty: DataTypeDto,
}

/// A scalar is a bare lowercase string (`"i64"`); everything else is a tagged object.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum DataTypeDto {
    Scalar(String),
    Compound(CompoundTypeDto),
}

/// A type written as a tagged object rather than a bare scalar string: `Array`, `Struct`, or a `datetime` with the
/// `parseTime` format its text arrives in (`{"type":"datetime","format":"%Y/%m/%d %H:%M:%S"}`). A bare `"datetime"`
/// string is the auto-detected form. `plan::config::TimeSource` is the compiled form of either.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum CompoundTypeDto {
    Array {
        of: Box<DataTypeDto>,
    },
    /// An object: its named fields. It keeps every other key as one of its unclaimed fields.
    Struct {
        fields: Vec<FieldDto>,
        /// Retired in 1.5.1: read and dropped, so a file 1.5.0 wrote still loads; to be deleted in 2.0.
        #[serde(default, rename = "open", skip_serializing)]
        #[schemars(skip)]
        _open: serde::de::IgnoredAny,
    },
    /// `rename` pins the wire spelling: `rename_all` alone would camelCase this variant's name to `"dateTime"`,
    /// lowercasing only the leading `D` and leaving the inner `T` capitalized.
    #[serde(rename = "datetime")]
    DateTime {
        format: String,
    },
}

pub(super) fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The schema of an answer is written by hand, beside how it is written and read.
    #[test]
    fn every_answer_fits_its_schema() {
        let schema = serde_json::json!(schemars::schema_for!(AnswerDto));
        let fits = |value: &serde_json::Value| jsonschema::is_valid(&schema, value);
        let to = vec!["search".to_string()];
        for answer in [
            AnswerDto::Ignore,
            AnswerDto::Tag,
            AnswerDto::Drop,
            AnswerDto::Block,
            AnswerDto::Deliver { to },
        ] {
            let written = serde_json::to_value(&answer).unwrap();
            assert!(fits(&written), "{written}");
        }
        for wrong in [serde_json::json!("deliver"), serde_json::json!({ "to": ["search"] })] {
            assert!(!fits(&wrong), "{wrong}");
        }
    }

    /// A table destination's switches are on unless the file turns one off, and a file names one only when off.
    #[test]
    fn a_table_change_is_on_unless_turned_off_and_written_only_when_off() {
        let read = |json: &str| serde_json::from_str::<TableSettingsDto>(json).unwrap();
        let on = read("{}");
        assert_eq!(on.changes(true), crate::io::settings::TableChanges::ALL);
        assert_eq!(
            serde_json::to_string(&read(r#"{"autoCreate":true,"evolveSchema":true}"#)).unwrap(),
            "{}"
        );
        let off = read(r#"{"evolveSchema":false}"#);
        assert!(off.changes(true).auto_create && !off.changes(true).evolve_schema);
        assert_eq!(serde_json::to_string(&off).unwrap(), r#"{"evolveSchema":false}"#);
    }

    #[test]
    fn a_sorted_file_cluster_size_is_read_as_any_size_and_written_only_when_set() {
        let read = |json: &str| serde_json::from_str::<TableSettingsDto>(json);
        assert_eq!(read("{}").unwrap().changes(true).sorted_file_cluster_bytes, None);
        let set = read(r#"{"sortedFileClusterBytes":4294967296}"#).unwrap();
        let named = read(r#"{"sortedFileClusterBytes":"4 GiB"}"#).unwrap();
        assert_eq!(set.changes(true), named.changes(true));
        assert_eq!(set.changes(true).sorted_file_cluster_bytes, Some(4 << 30));
        assert_eq!(
            serde_json::to_string(&set).unwrap(),
            r#"{"sortedFileClusterBytes":"4 GiB"}"#
        );
        assert!(read(r#"{"sortedFileClusterBytes":"4 lots"}"#).is_err());
    }

    /// The settings both table destinations share are read into one struct, and saved as they were read.
    #[test]
    fn every_table_destination_saves_the_shared_settings_it_read() {
        for table in [
            serde_json::json!({"type": "iceberg", "catalog": "https://c", "namespace": "n", "table": "t"}),
            serde_json::json!({"type": "delta", "location": "s3://b/t"}),
        ] {
            let mut item = serde_json::json!({
                "id": "lake", "compression": "gzip", "compressionLevel": 3, "inFlight": 2, "maxObjectBytes": "64 MiB",
                "stallAfterSecs": 11, "fileIntervalSecs": 12, "otherKeys": "drop", "otherKeysColumn": "others",
                "autoCreate": false, "evolveSchema": false, "sortedFileClusterBytes": "4 GiB"
            });
            item.as_object_mut().unwrap().extend(table.as_object().unwrap().clone());
            let read: DestinationDto = serde_json::from_value(item.clone()).unwrap();
            assert_eq!(serde_json::to_value(&read).unwrap(), item);
            item["inFlights"] = 3.into();
            let refused = serde_json::from_value::<DestinationDto>(item).unwrap_err().to_string();
            assert!(refused.contains("unknown field `inFlights`"), "{refused}");
        }
    }

    /// Saving leaves out a setting that is at its default, and keeps one that is not.
    #[test]
    fn a_setting_at_its_default_is_not_saved() {
        fn saves_only_other_values<T: serde::Serialize + serde::de::DeserializeOwned>(
            required: serde_json::Value,
            defaults: serde_json::Value,
            others: serde_json::Value,
        ) {
            let saved = |settings: &serde_json::Value| {
                let mut item = required.clone();
                item.as_object_mut()
                    .unwrap()
                    .extend(settings.as_object().unwrap().clone());
                let dto: T = serde_json::from_value(item.clone()).unwrap();
                (item, serde_json::to_value(&dto).unwrap())
            };
            assert_eq!(saved(&defaults).1, required);
            let (given, kept) = saved(&others);
            assert_eq!(kept, given);
        }
        use serde_json::json;
        saves_only_other_values::<SourceDto>(
            json!({"id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["orders"]}),
            json!({"start": {"type": "earliest"}, "encoding": "auto"}),
            json!({"start": {"type": "latest"}, "encoding": "utf-8"}),
        );
        saves_only_other_values::<SourceDto>(
            json!({"id": "api", "type": "httpApi", "url": "http://127.0.0.1:9"}),
            json!({"method": "GET", "sinceOverlapSecs": 0, "pollIntervalSecs": 60, "start": "everything"}),
            json!({"method": "POST", "sinceOverlapSecs": 5, "pollIntervalSecs": 61, "start": "new"}),
        );
        saves_only_other_values::<DestinationDto>(
            json!({"id": "k", "type": "kafka", "brokers": "b:9092", "defaultTopic": "out"}),
            json!({"format": "json", "acks": "all", "stallAfterSecs": 30}),
            json!({"format": "text", "acks": "one", "stallAfterSecs": 31}),
        );
        saves_only_other_values::<DestinationDto>(
            json!({"id": "es", "type": "elasticsearch", "url": "http://127.0.0.1:9", "defaultIndex": "a"}),
            json!({"action": "create", "inFlight": 4, "maxBulkBytes": 5 * 1024 * 1024}),
            json!({"action": "index", "inFlight": 5, "maxBulkBytes": "6 MiB"}),
        );
    }

    /// A postgres source as an earlier build stored it: every field it has, in the order it writes them.
    const STORED_POSTGRES: &str = r#"{"id":"pg","type":"postgres","host":"db.internal",PORT"database":"auth","user":"reader","password":{"secret":"pg","version":2},"tls":"disable","query":"SELECT id FROM events","mode":{"type":"everyPoll"},"fields":[{"name":"id","type":"i64"}],"pollIntervalSecs":120,"batch":100}"#;

    /// A stored postgres source reads and writes back byte for byte, with or without a port.
    #[test]
    fn a_stored_postgres_source_writes_back_as_it_was_stored() {
        for port in ["", r#""port":6432,"#] {
            let json = STORED_POSTGRES.replace("PORT", port);
            let dto: SourceDto = serde_json::from_str(&json).unwrap();
            assert!(matches!(dto.kind, SourceKindDto::Postgres(_)));
            assert_eq!(serde_json::to_string(&dto).unwrap(), json);
        }
    }

    /// A source naming its kind's own port reads as one naming none, and is written without it, as an earlier build
    /// wrote a postgres source naming 5432.
    #[test]
    fn a_source_naming_its_own_port_is_written_without_it() {
        for (kind, own, other) in [("postgres", 5432, 3306), ("mysql", 3306, 5432)] {
            let named = |port: u16| {
                STORED_POSTGRES
                    .replace(r#""type":"postgres""#, &format!(r#""type":"{kind}""#))
                    .replace("PORT", &format!(r#""port":{port},"#))
            };
            let dto: SourceDto = serde_json::from_str(&named(own)).unwrap();
            let (sql_kind, sql) = dto.kind.sql().unwrap();
            assert_eq!(sql.connection.port, None, "{kind}");
            assert_eq!(sql.connection.port(sql_kind), own);
            assert_eq!(
                serde_json::to_string(&dto).unwrap(),
                STORED_POSTGRES
                    .replace(r#""type":"postgres""#, &format!(r#""type":"{kind}""#))
                    .replace("PORT", "")
            );
            let dto: SourceDto = serde_json::from_str(&named(other)).unwrap();
            assert_eq!(dto.kind.sql().unwrap().1.connection.port(sql_kind), other, "{kind}");
            assert_eq!(serde_json::to_string(&dto).unwrap(), named(other));
        }
    }

    /// A source, a pipeline and a destination keep the folder a file gives them, and a file that gives none is
    /// written back without one.
    #[test]
    fn a_folder_is_kept_and_none_is_not_written() {
        fn round_trip<T: serde::Serialize + serde::de::DeserializeOwned>(json: &str) {
            let dto: T = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&dto).unwrap(), json);
        }
        let source = STORED_POSTGRES.replace("PORT", "");
        round_trip::<SourceDto>(&source);
        round_trip::<SourceDto>(&source.replace(r#"{"id":"pg","#, r#"{"id":"pg","folder":"emea / lon","#));
        let pipeline = r#"{"id":"p","name":"P","steps":[]}"#;
        round_trip::<PipelineDto>(pipeline);
        round_trip::<PipelineDto>(&pipeline.replace(r#""name":"P","#, r#""name":"P","folder":"security","#));
        let destination = r#"{"id":"es","type":"elasticsearch","url":"http://127.0.0.1:9","defaultIndex":"a"}"#;
        let dto: DestinationDto =
            serde_json::from_str(&destination.replace(r#"{"id":"es","#, r#"{"id":"es","folder":"prod","#)).unwrap();
        assert_eq!(dto.folder.as_deref(), Some("prod"));
        let dto: DestinationDto = serde_json::from_str(destination).unwrap();
        assert!(!serde_json::to_string(&dto).unwrap().contains("folder"));
    }

    /// A mysql source is tagged `"mysql"`, and refuses a field it does not know as a postgres source does.
    #[test]
    fn a_mysql_source_reads_as_mysql_and_refuses_unknown_fields() {
        let json = STORED_POSTGRES
            .replace(r#""type":"postgres""#, r#""type":"mysql""#)
            .replace("PORT", "");
        let dto: SourceDto = serde_json::from_str(&json).unwrap();
        assert!(matches!(dto.kind, SourceKindDto::MySql(_)));
        assert!(dto.kind.single_worker() && dto.kind.describes_its_columns());
        for kind in ["postgres", "mysql"] {
            let unknown = STORED_POSTGRES
                .replace(r#""type":"postgres""#, &format!(r#""type":"{kind}""#))
                .replace("PORT", r#""sslmode":"verify-full","#);
            assert!(serde_json::from_str::<SourceDto>(&unknown).is_err(), "{kind}");
        }
    }

    /// Pins the exact wire tag against drift: `rename_all = "camelCase"` alone would camelCase the Rust variant
    /// name `DateTime` to `"dateTime"`, and the GUI editor sends the lowercase `"datetime"`.
    #[test]
    fn a_datetime_field_serializes_with_a_lowercase_tag() {
        let dto = DataTypeDto::Compound(CompoundTypeDto::DateTime {
            format: "%Y/%m/%d".into(),
        });
        let json = serde_json::to_string(&dto).unwrap();
        assert!(json.contains(r#""type":"datetime""#), "{json}");
        assert!(json.contains(r#""format":"%Y/%m/%d""#), "{json}");

        let back: DataTypeDto = serde_json::from_str(&json).unwrap();
        assert!(matches!(
            back,
            DataTypeDto::Compound(CompoundTypeDto::DateTime { format }) if format == "%Y/%m/%d"
        ));
    }

    /// A file that 1.5.0 wrote with `open` on an object still loads, and the next save drops the key.
    #[test]
    fn an_object_reads_a_retired_open_and_writes_none() {
        let written = r#"{"type":"struct","fields":[{"name":"a","type":"i64"}]}"#;
        for json in [written.to_string(), written.replace("}]}", r#"}],"open":true}"#)] {
            let dto: DataTypeDto = serde_json::from_str(&json).unwrap();
            assert_eq!(serde_json::to_string(&dto).unwrap(), written);
        }
    }

    /// Pins the wire shape the GUI writes: four bare words and one object.
    #[test]
    fn an_answer_is_a_word_or_a_deliver_object() {
        for (json, dto) in [
            (r#""ignore""#, AnswerDto::Ignore),
            (r#""tag""#, AnswerDto::Tag),
            (r#""block""#, AnswerDto::Block),
            (r#""drop""#, AnswerDto::Drop),
            (
                r#"{"deliver":["a","b"]}"#,
                AnswerDto::Deliver {
                    to: vec!["a".into(), "b".into()],
                },
            ),
        ] {
            assert_eq!(serde_json::to_string(&dto).unwrap(), json);
            assert_eq!(serde_json::from_str::<AnswerDto>(json).unwrap(), dto);
        }
    }

    /// A shape it does not know is an error naming what was wrong, not a silent default.
    #[test]
    fn an_answer_it_does_not_know_says_what_was_wrong() {
        for (json, says) in [
            (r#""deliver""#, "unknown variant `deliver`"),
            (r#"{"deliver":"a"}"#, "expected a sequence"),
            (r#"{}"#, "missing field `deliver`"),
            (r#"{"deliver":["a"],"payload":"original"}"#, "unknown field `payload`"),
        ] {
            let err = serde_json::from_str::<AnswerDto>(json).unwrap_err().to_string();
            assert!(err.contains(says), "{json}: {err}");
        }
    }

    /// A `millis` beside `earliest` would be dropped, and the source would read from its beginning.
    #[test]
    fn a_start_stop_or_mode_with_a_field_it_does_not_have_is_refused() {
        let start = |json| serde_json::from_str::<StartPositionDto>(json).unwrap_err();
        let stop = |json| serde_json::from_str::<StopPositionDto>(json).unwrap_err();
        let mode = |json| serde_json::from_str::<SqlModeDto>(json).unwrap_err();
        for err in [
            start(r#"{"type":"earliest","extra":5}"#),
            start(r#"{"type":"latest","extra":5}"#),
            start(r#"{"type":"timestamp","millis":5,"extra":5}"#),
            stop(r#"{"type":"timestamp","millis":5,"extra":5}"#),
            mode(r#"{"type":"everyPoll","extra":5}"#),
        ] {
            assert!(err.to_string().contains("unknown field `extra`"), "{err}");
        }
    }

    /// A `datetime` object carries a format and nothing else: the bare string already says auto.
    #[test]
    fn a_datetime_object_without_a_format_is_a_deserialize_error() {
        assert!(serde_json::from_str::<DataTypeDto>(r#"{"type":"datetime"}"#).is_err());
        assert!(serde_json::from_str::<DataTypeDto>(r#"{"type":"datetime","from":"rfc3339"}"#).is_err());
    }

    /// A source that says nothing about where to start or stop stores nothing about
    /// it, the way every other optional field on the same variant already behaves.
    ///
    /// The GUI's dirty check compares what it sent against what the file holds, so a
    /// default written back is a difference the author never made: the editor then
    /// reports that the file moved under an edit nobody else touched.
    #[test]
    fn a_kafka_source_at_its_defaults_stores_no_start_or_stop() {
        let sent = r#"{"id":"kafka-1","type":"kafka","brokers":"b:9092","topics":["orders"],"groupId":"etl"}"#;
        let dto: SourceDto = serde_json::from_str(sent).unwrap();
        let json = serde_json::to_string(&dto).unwrap();
        assert!(!json.contains("start"), "{json}");
        assert!(!json.contains("stop"), "{json}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(sent).unwrap(),
            serde_json::from_str::<serde_json::Value>(&json).unwrap()
        );
    }

    /// Same rule, same reason, on the other page an author saves from: a
    /// destination that says nothing about refusals stores nothing about them.
    #[test]
    fn a_destination_answering_no_refusal_stores_no_answer() {
        let sent = r#"{"id":"kafka-1","type":"kafka","brokers":"b:9092","defaultTopic":"out"}"#;
        let dto: DestinationDto = serde_json::from_str(sent).unwrap();
        let json = serde_json::to_string(&dto).unwrap();
        assert!(!json.contains("exceptions"), "{json}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(sent).unwrap(),
            serde_json::from_str::<serde_json::Value>(&json).unwrap()
        );
    }

    #[test]
    fn an_answer_to_refusals_the_author_chose_is_stored() {
        let sent = concat!(
            r#"{"id":"kafka-1","exceptions":{"kinds":{"Refused":"drop"}},"#,
            r#""type":"kafka","brokers":"b:9092","defaultTopic":"out"}"#
        );
        let dto: DestinationDto = serde_json::from_str(sent).unwrap();
        let json = serde_json::to_string(&dto).unwrap();
        assert!(json.contains(r#""exceptions":{"kinds":{"Refused":"drop"}}"#), "{json}");
    }

    /// A position the author did choose is still written, and reads back as itself.
    #[test]
    fn a_start_and_stop_the_author_chose_are_stored() {
        let sent = concat!(
            r#"{"id":"kafka-1","type":"kafka","brokers":"b:9092","topics":["orders"],"#,
            r#""groupId":"etl","start":{"type":"latest"},"stop":{"type":"timestamp","millis":42}}"#
        );
        let dto: SourceDto = serde_json::from_str(sent).unwrap();
        let json = serde_json::to_string(&dto).unwrap();
        assert!(json.contains(r#""start":{"type":"latest"}"#), "{json}");
        assert!(json.contains(r#""stop":{"type":"timestamp","millis":42}"#), "{json}");
    }
}
