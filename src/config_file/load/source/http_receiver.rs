use super::super::shared::*;
use super::receiver::{ReceiverKindDto, ReceiverSourceDto};
use crate::config_file::dto::is_default;
use crate::io::settings::{HttpReceiverConfig, Receiver};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type HttpReceiverSourceDto = ReceiverSourceDto<HttpReceiverDto, FramingSettingsDto>;

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HttpReceiverDto {
    /// Whether a request is answered only once every destination has its records, rather than as soon as it is
    /// received.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    answer_after_delivery: bool,
    /// How a record's bytes become text. See [`EncodingLabel`].
    #[serde(default, skip_serializing_if = "is_default")]
    encoding: EncodingLabel,
    /// The path senders POST to.
    #[serde(default = "root_path", skip_serializing_if = "is_root_path")]
    path: String,
    /// Token name -> the credential holding a token a sender may present as `Authorization: Bearer`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    tokens: BTreeMap<String, SecretRefDto>,
}

impl ReceiverKindDto for HttpReceiverDto {
    /// Where one payload of a body ends and the next starts. Absent is the whole body.
    type Framing = FramingSettingsDto;

    fn meta(&self) -> SourceMeta {
        SourceMeta::HTTP_RECEIVER
    }

    fn check(
        &self,
        s: &SourceDto,
        what: &str,
        listener: &ReceiverSettingsDto,
        framing: &FramingSettingsDto,
        errors: &mut ItemErrors<'_>,
    ) {
        let Self { path, encoding, .. } = self;
        check_encoding(encoding, &s.id, errors);
        // A body is framed whole, so a payload is at most its largest request.
        check_framing(
            FramingCheck {
                dto: framing,
                default: FramingDto::Object,
                id: &s.id,
                max: listener.max_request_bytes.0,
                unit: "record",
            },
            errors,
        );
        if !path.starts_with('/') || path.contains(['?', '#', ':', '*']) || path.chars().any(char::is_whitespace) {
            errors.at("path").push(format!(
                "{what} takes requests at {path:?}; a path starts with / and holds no ?, #, :, * or space"
            ));
        } else if path == crate::io::receiver::HEALTH_PATH {
            errors.at("path").push(format!(
                "{what} takes requests at {path:?}, which is where it answers health checks; give it another \
                     path"
            ));
        }
    }

    fn receiver(&self, framing: &FramingSettingsDto) -> Receiver {
        Receiver::Http(HttpReceiverConfig {
            path: self.path.clone(),
            framing: to_framing(framing, FramingDto::Object),
        })
    }

    fn answer_after_delivery(&self) -> bool {
        self.answer_after_delivery
    }

    fn tokens(&self) -> Vec<(&String, &SecretRefDto)> {
        self.tokens.iter().collect()
    }

    fn tokens_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.tokens.values_mut().collect()
    }

    fn encoding(&self) -> Encoding {
        self.encoding.encoding()
    }
}

fn root_path() -> String {
    "/".to_string()
}

fn is_root_path(path: &str) -> bool {
    path == "/"
}
