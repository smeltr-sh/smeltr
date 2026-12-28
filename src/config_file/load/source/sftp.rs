use super::super::shared::*;
use super::SourceSpec;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SftpSourceDto {
    /// Absolute, or under the user's home directory. Empty is the home directory.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    directory: String,
    #[serde(flatten)]
    pub(crate) access: SftpAccessDto,
    #[serde(flatten)]
    framing: FramingSettingsDto,
    #[serde(default, flatten)]
    read: ReadFormatDto,
    /// How this source's record bytes become text. See [`EncodingLabel`].
    #[serde(default, skip_serializing_if = "is_default")]
    encoding: EncodingLabel,
    #[serde(flatten)]
    listing: ListingDto,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl SourceSpec for SftpSourceDto {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let what = format!("source {:?}", s.id);
        check_sftp_access(&self.access, &what, errors);
        check_encoding(&self.encoding, &s.id, errors);
        check_framing(
            FramingCheck {
                dto: &self.framing,
                default: FramingDto::Lines,
                id: &s.id,
                max: PAYLOAD_RESERVE,
                unit: "record",
            },
            errors,
        );
        check_listing(&self.listing, &what, errors);
    }

    fn to_kind(&self) -> SourceKind {
        let Self {
            unknown: _,
            directory,
            access,
            framing,
            encoding: _,
            read: _,
            listing,
        } = self;
        listed(
            to_list(
                ListPlace::Sftp(SftpStore {
                    directory: sftp_directory(directory),
                    access: to_sftp_access(access),
                }),
                listing,
                ListConnections::default(),
            ),
            framing,
        )
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.access.secrets()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.access.secrets_mut()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }

    fn dials(&self) -> Vec<String> {
        vec![format!("{}:{}", self.access.host, self.access.port)]
    }

    fn tls(&self) -> Option<TlsDto> {
        None
    }

    fn read(&self) -> Option<&ReadFormatDto> {
        Some(&self.read)
    }

    fn declared_meta(&self) -> SourceMeta {
        SourceMeta::SFTP
    }

    fn single_worker(&self) -> bool {
        true
    }

    fn encoding(&self) -> Encoding {
        self.encoding.encoding()
    }

    fn framing(&self) -> Option<&FramingSettingsDto> {
        Some(&self.framing)
    }
}
