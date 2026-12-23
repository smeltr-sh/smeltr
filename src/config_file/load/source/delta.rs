use super::super::clouds::AccessDto;
use super::super::destination::DeltaTableDto;
use super::super::shared::*;
use super::SourceSpec;
use crate::io::settings::{DeltaSourceConfig, RewrittenFiles};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaSourceDto {
    #[serde(flatten)]
    table: DeltaTableDto,
    /// With none of its fields set, it takes the host's.
    #[serde(flatten)]
    access: S3AccessDto,
    #[serde(flatten)]
    tls: TlsDto,
    /// Each field of the record, read from the table's column of the same name.
    pub(crate) fields: Vec<SqlFieldDto>,
    /// Where it starts the first time it runs, a time being when rows were committed to the table.
    #[serde(default, skip_serializing_if = "StartPositionDto::is_default")]
    start: StartPositionDto,
    /// What it sends of a commit that replaces files, when the table does not track rows.
    #[serde(default, skip_serializing_if = "RewrittenFilesDto::is_default")]
    rewritten_files: RewrittenFilesDto,
    /// Seconds from the start of one look for new commits to the start of the next.
    #[serde(default, skip_serializing_if = "PollIntervalSecs::is_default")]
    poll_interval_secs: PollIntervalSecs,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RewrittenFilesDto {
    /// Every row of the new files, so a row the commit did not change is sent again.
    #[default]
    Read,
    /// None of them, so a row the commit changed or added is missed.
    Skip,
}

impl RewrittenFilesDto {
    fn is_default(&self) -> bool {
        *self == RewrittenFilesDto::Read
    }
}

impl SourceSpec for DeltaSourceDto {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let what = format!("source {:?}", s.id);
        check_tls_reaches(&self.tls, &s.urls(), &what, errors);
        self.table.check(&self.access, &what, errors);
        match SqlFieldDto::record(&self.fields) {
            Err(why) => errors.at("fields").push(format!("{what}: {why}")),
            Ok(fields) => {
                for (name, ty) in &fields {
                    if let Some(t) = crate::io::values::unbuilt(ty) {
                        errors.at("fields").push(format!(
                            "{what} declares the field `{name}` {}, which a Delta source cannot read",
                            t.spell()
                        ));
                    }
                }
                if let Err(why) = SourceMeta::DELTA.declaring(fields) {
                    errors.at("fields").push(format!("{what}: {why}"));
                }
            }
        }
        if self.poll_interval_secs.0 == 0 {
            errors.at("pollIntervalSecs").push(format!(
                "{what} polls every 0 seconds; `poll interval seconds` is at least 1"
            ));
        }
    }

    fn to_kind(&self) -> SourceKind {
        let fields = SqlFieldDto::record(&self.fields).unwrap_or_default();
        SourceKind::Delta(DeltaSourceConfig {
            location: self.table.location(),
            unity_catalog: self.table.unity_catalog(),
            storage: to_s3_access(&self.access),
            fields: fields.into(),
            meta: self.declared_meta(),
            start: to_start(self.start),
            rewritten_files: match self.rewritten_files {
                RewrittenFilesDto::Read => RewrittenFiles::Read,
                RewrittenFilesDto::Skip => RewrittenFiles::Skip,
            },
            poll_interval: Duration::from_secs(self.poll_interval_secs.0),
        })
    }

    fn declared_meta(&self) -> SourceMeta {
        // Fields that declare no record are refused where they are checked.
        SqlFieldDto::meta(SourceMeta::DELTA, &self.fields).unwrap_or(SourceMeta::DELTA)
    }

    fn single_worker(&self) -> bool {
        true
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        (self.table.secret().into_iter()).chain(self.access.secrets()).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        (self.table.secret_mut().into_iter())
            .chain(self.access.secrets_mut())
            .collect()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        // A Unity Catalog workspace is held to more than a URL, a root alone, by its own check.
        self.access.urls()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn access_certificates(&self) -> Vec<(&'static str, &str)> {
        self.access.certificates()
    }
}
