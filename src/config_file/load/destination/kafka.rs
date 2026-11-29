use super::super::shared::*;
use super::DestinationSpec;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaDestinationDto {
    pub(crate) brokers: String,
    pub(crate) default_topic: String,
    #[serde(flatten)]
    pub(crate) tls: TlsDto,
    #[serde(default, skip_serializing_if = "FormatDto::is_default")]
    pub(crate) format: FormatDto,
    /// The field `"text"` or `"bytes"` writes. Absent is `_raw` for `"text"`, `__source.bytes` for `"bytes"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) field: Option<String>,
    #[serde(default, skip_serializing_if = "CompressionDto::is_default")]
    pub(crate) compression: CompressionDto,
    /// When absent, the codec's default level is used (`CompressionDto::levels`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression_level: Option<u8>,
    #[serde(default, skip_serializing_if = "AcksDto::is_default")]
    pub(crate) acks: AcksDto,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "StallAfter::is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// Unset means the worker sizes it to its memory (`worker::memory::fit`), `BufferBytes::DEFAULT` without a
    /// memory figure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) buffer_bytes: Option<BufferBytes>,
    /// Where `format` is `"avro"`: the registry each route's record is registered with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema_registry: Option<SchemaRegistryDto>,
    /// What `"avro"` writes of an object's other keys. Absent is `"column"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys: Option<OtherKeysDto>,
    /// The column `"column"` writes the other keys in. Absent is `rest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) other_keys_column: Option<String>,
    #[serde(default, flatten, skip_serializing_if = "KafkaPropsDto::is_empty")]
    pub(crate) props: KafkaPropsDto,
    #[serde(flatten, default)]
    pub(crate) unknown: NoUnknownKeys,
}

impl DestinationSpec for KafkaDestinationDto {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        check_field(
            &d.id,
            matches!(&self.format, FormatDto::Text | FormatDto::Bytes),
            &self.field,
            errors,
        );
        check_stream_avro(self.format, &self.schema_registry, &d.id, errors);
        check_other_keys(
            &d.id,
            self.format == FormatDto::Avro,
            self.other_keys,
            &self.other_keys_column,
            errors,
        );
        check_stall_after(self.stall_after_secs, &d.id, errors);
        check_compression_level(
            &d.id,
            self.compression,
            self.compression_level,
            Compressor::Librdkafka,
            errors,
        );
        validate_kafka_props(&self.props, &format!("destination {:?}", d.id), errors);
        check_kafka_tls(&self.tls, &self.props, &format!("destination {:?}", d.id), errors);
        check_kafka_buffer(self.buffer_bytes, &d.id, errors);
        if blank(&self.brokers) {
            errors
                .at("brokers")
                .push(format!("destination {:?} has no brokers", d.id));
        }
        if blank(&self.default_topic) {
            errors
                .at("defaultTopic")
                .push(format!("destination {:?} has no default topic", d.id));
        }
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            brokers,
            default_topic,
            tls: _,
            props,
            compression,
            compression_level,
            acks,
            stall_after_secs: _,
            buffer_bytes: _,
            format,
            field,
            schema_registry,
            other_keys,
            other_keys_column,
        } = self;
        DestinationKind::Kafka(KafkaDestinationConfig {
            payload: to_payload(*format, field),
            brokers: brokers.clone(),
            props: to_kafka_props(props),
            default_topic: default_topic.clone(),
            compression: compression.to_plan(*compression_level, Compressor::Librdkafka),
            acks: acks.to_plan(),
            service: KafkaService::Kafka,
            avro: avro_write(*format, schema_registry, to_other_keys(*other_keys, other_keys_column)),
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        self.schema_registry.iter().map(|r| r.url()).collect()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        let Self {
            props, schema_registry, ..
        } = self;
        (props.secrets().into_iter())
            .chain(schema_registry.iter().flat_map(|r| r.secrets()))
            .collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        let Self {
            props, schema_registry, ..
        } = self;
        (props.secrets_mut().into_iter())
            .chain(schema_registry.iter_mut().flat_map(|r| r.secrets_mut()))
            .collect()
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
        self.buffer_bytes.map_or(BufferBytes::DEFAULT, |b| b.0)
    }
}
