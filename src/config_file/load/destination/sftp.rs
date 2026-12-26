use super::super::shared::*;
use super::DestinationSpec;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SftpDestinationDto {
    /// Absolute, or under the user's home directory. Empty is the home directory.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    directory: String,
    #[serde(flatten)]
    pub(crate) access: SftpAccessDto,
    #[serde(flatten)]
    pub(crate) objects: ObjectSettingsDto,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl DestinationSpec for SftpDestinationDto {
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        check_objects(&d.id, &self.objects, "sftp", &TlsDto::default(), errors);
        if self.objects.stall_after_secs.0 < SFTP_MIN_STALL_AFTER {
            errors.at("stallAfterSecs").push(format!(
                "destination {:?} sets a stall threshold of {}s; an SFTP destination needs at least \
                     {SFTP_MIN_STALL_AFTER}s, or a slow sign-in or a dead connection outlasts every write",
                d.id, self.objects.stall_after_secs.0
            ));
        }
        check_sftp_access(&self.access, &format!("destination {:?}", d.id), errors);
    }

    fn to_kind(&self) -> DestinationKind {
        let Self {
            unknown: _,
            directory,
            access,
            objects,
        } = self;
        to_objects(
            Cloud::Sftp(SftpStore {
                directory: sftp_directory(directory),
                access: to_sftp_access(access),
            }),
            objects,
            // An SFTP server has no storage classes, and is trusted by its host key.
            &CloudSettingsDto::default(),
        )
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.access.secrets()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.access.secrets_mut()
    }

    fn tls(&self) -> Option<TlsDto> {
        None
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.objects.stall_after_secs.0)
    }
}

/// The shortest stall threshold an SFTP destination takes. A write is cut off at the threshold, so a shorter one
/// would cut off a sign-in before it finishes, and a request on a dead connection before the SFTP client's own 10 s
/// timeout drops that connection.
const SFTP_MIN_STALL_AFTER: u64 = 15;
