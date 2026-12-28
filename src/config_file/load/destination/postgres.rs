use super::super::shared::*;
use super::DestinationSpec;
use crate::config_file::dto::is_default;
use serde::{Deserialize, Serialize};

/// A PostgreSQL table that already exists, which the route's record is written into.
#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PostgresDestinationDto {
    #[serde(flatten)]
    pub(crate) connection: SqlConnectionDto,
    #[serde(flatten)]
    tls: TlsDto,
    /// The table, as `schema.table` or `table`.
    pub(crate) table: String,
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) in_flight: InFlight,
    /// Seconds one batch may take to deliver before it is a stall.
    #[serde(default, skip_serializing_if = "is_default")]
    pub(crate) stall_after_secs: StallAfter,
    /// What the table holds of an object's other keys. Absent is `"column"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    other_keys: Option<OtherKeysDto>,
    /// The column `"column"` writes the other keys in. Absent is `rest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    other_keys_column: Option<String>,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl PostgresDestinationDto {
    /// A destination read with PostgreSQL's port left out when it names the default, as a source's is.
    pub(crate) fn postgres<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut d = PostgresDestinationDto::deserialize(deserializer)?;
        d.connection = d.connection.read_as(SqlKind::Postgres);
        Ok(d)
    }
}

impl DestinationSpec for PostgresDestinationDto {
    /// Everything a PostgreSQL destination is checked for: where it connects, its table, its senders and its other
    /// keys.
    fn check(&self, d: &DestinationDto, errors: &mut ItemErrors<'_>) {
        let Self {
            connection,
            tls,
            table,
            in_flight,
            stall_after_secs,
            other_keys,
            other_keys_column,
            unknown: _,
        } = self;
        let id = d.id.as_str();
        let what = format!("destination {id:?}");
        check_sql_connection(connection, tls, &what, "the database the table is in", errors);
        if table.trim().is_empty() {
            errors.at("table").push(format!(
                "{what} names no `table`; give the table it writes, as schema.table"
            ));
        }
        check_in_flight(id, *in_flight, errors);
        check_stall_after(*stall_after_secs, id, errors);
        check_other_keys(id, true, *other_keys, other_keys_column, errors);
        // A column for each key would need the table changed, which this destination never does.
        if *other_keys == Some(OtherKeysDto::Each) {
            errors.at("otherKeys").push(format!(
                "{what} sets `other keys` to \"each\", which needs a column added for each key, and smeltr never changes a PostgreSQL table; set it to \"column\" or \"drop\""
            ));
        }
    }

    fn to_kind(&self) -> DestinationKind {
        let crate::io::settings::SqlDatabase::Postgres(connection) = sql_database(&self.connection, SqlKind::Postgres)
        else {
            unreachable!("a PostgreSQL connection")
        };
        DestinationKind::Postgres(PostgresDestinationConfig {
            connection,
            table: self.table.trim().to_string(),
            in_flight: self.in_flight.0,
            other_keys: to_other_keys(self.other_keys, &self.other_keys_column),
        })
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.connection.password.iter().map(|r| ("password", r)).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.connection.password.iter_mut().collect()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn stall_after(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.stall_after_secs.0)
    }
}
