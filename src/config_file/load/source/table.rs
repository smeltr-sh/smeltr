//! The sources that read a table: each is a [`TableSourceDto`] around its format's table location.

use super::super::clouds::AccessDto;
use super::super::destination::{DeltaTableDto, IcebergTableDto};
use super::super::shared::*;
use super::SourceSpec;
use crate::io::settings::{DeltaTable, IcebergTable, RewrittenFiles, TableSourceConfig};
use serde::{Deserialize, Serialize};

/// Where a table source's table is, as its format says it.
pub(crate) trait TableDto {
    type Table;
    /// The format's name, as a refusal gives it: `a Delta`.
    const NAMED: &'static str;
    const META: SourceMeta;

    /// Checks where the table is, and `access`, how its storage is reached.
    fn check(&self, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>);
    fn to_table(&self, access: &S3AccessDto) -> Self::Table;
    fn to_kind(table: TableSourceConfig<Self::Table>) -> SourceKind;
    fn urls<'a>(&'a self, access: &'a S3AccessDto) -> Vec<(&'static str, &'a str)>;
    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)>;
    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto>;
}

impl TableDto for DeltaTableDto {
    type Table = DeltaTable;
    const NAMED: &'static str = "a Delta";
    const META: SourceMeta = SourceMeta::DELTA;

    fn check(&self, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>) {
        self.check(access, what, errors);
    }

    fn to_table(&self, access: &S3AccessDto) -> DeltaTable {
        DeltaTable {
            location: self.location(),
            unity_catalog: self.unity_catalog(),
            storage: to_s3_access(access),
        }
    }

    fn to_kind(table: TableSourceConfig<DeltaTable>) -> SourceKind {
        SourceKind::Delta(table)
    }

    fn urls<'a>(&'a self, access: &'a S3AccessDto) -> Vec<(&'static str, &'a str)> {
        // A Unity Catalog workspace is held to more than a URL, a root alone, by its own check.
        access.urls()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.secret().into_iter().collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.secret_mut().into_iter().collect()
    }
}

impl TableDto for IcebergTableDto {
    type Table = IcebergTable;
    const NAMED: &'static str = "an Iceberg";
    const META: SourceMeta = SourceMeta::ICEBERG;

    fn check(&self, access: &S3AccessDto, what: &str, errors: &mut ItemErrors<'_>) {
        if self.catalog.trim().is_empty() {
            errors.at("catalog").push(format!("{what} has no URL"));
        }
        self.check(access, what, errors);
    }

    fn to_table(&self, access: &S3AccessDto) -> IcebergTable {
        self.to_plan(access)
    }

    fn to_kind(table: TableSourceConfig<IcebergTable>) -> SourceKind {
        SourceKind::Iceberg(table)
    }

    fn urls<'a>(&'a self, access: &'a S3AccessDto) -> Vec<(&'static str, &'a str)> {
        self.urls(access)
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.secrets().collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.secrets_mut().collect()
    }
}

pub type DeltaSourceDto = TableSourceDto<DeltaTableDto>;
pub type IcebergSourceDto = TableSourceDto<IcebergTableDto>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableSourceDto<T> {
    #[serde(flatten)]
    table: T,
    /// How the table's storage is reached. With none of its fields set, a Delta table takes the host's credentials,
    /// and an Iceberg table what its catalog vends.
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

impl<T: TableDto> SourceSpec for TableSourceDto<T> {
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
                            "{what} declares the field `{name}` {}, which {} source cannot read",
                            t.spell(),
                            T::NAMED
                        ));
                    }
                }
                if let Err(why) = T::META.declaring(fields) {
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
        T::to_kind(TableSourceConfig {
            table: self.table.to_table(&self.access),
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
        SqlFieldDto::meta(T::META, &self.fields).unwrap_or(T::META)
    }

    fn single_worker(&self) -> bool {
        true
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        (self.table.secrets().into_iter())
            .chain(self.access.secrets())
            .collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        (self.table.secrets_mut().into_iter())
            .chain(self.access.secrets_mut())
            .collect()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        self.table.urls(&self.access)
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn access_certificates(&self) -> Vec<(&'static str, &str)> {
        self.access.certificates()
    }
}
