use super::super::shared::*;
use super::SourceSpec;

/// A `postgres` and a `mysql` source are one struct, told apart by its `kind`.
impl SourceSpec for SqlSourceDto {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let (kind, sql) = (self.kind, self);
        let SqlSourceDto {
            connection,
            tls,
            query,
            mode,
            fields,
            poll_interval_secs,
            batch,
            ..
        } = sql;
        let what = format!("source {:?}", s.id);
        check_sql_connection(connection, tls, &what, "the database the query runs in", errors);
        if kind == SqlKind::MySql {
            check_no_fingerprints(tls, &what, errors);
        }
        let read = SqlRead {
            query,
            mode,
            fields,
            poll_interval_secs: *poll_interval_secs,
            batch: *batch,
        };
        read.check(&s.id, kind.dialect(), kind.meta(), errors);
    }

    fn to_kind(&self) -> SourceKind {
        let (kind, sql) = (self.kind, self);
        let database = sql_database(&sql.connection, kind);
        let topic = database.address();
        let read = SqlRead {
            query: &sql.query,
            mode: &sql.mode,
            fields: &sql.fields,
            poll_interval_secs: sql.poll_interval_secs,
            batch: sql.batch,
        };
        SourceKind::Sql(read.config(
            kind.dialect(),
            kind.meta(),
            &format!("{}://{topic}", kind.scheme()),
            topic.clone(),
            database,
        ))
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        self.connection.password.iter().map(|r| ("password", r)).collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        self.connection.password.iter_mut().collect()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        Vec::new()
    }

    fn dials(&self) -> Vec<String> {
        vec![format!("{}:{}", self.connection.host, self.connection.port(self.kind))]
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn declared_meta(&self) -> SourceMeta {
        self.meta(self.kind)
    }

    fn single_worker(&self) -> bool {
        true
    }
}

/// What an SQL source reads, whatever its database: the settings every SQL kind shares.
struct SqlRead<'a> {
    query: &'a str,
    mode: &'a SqlModeDto,
    fields: &'a [SqlFieldDto],
    poll_interval_secs: PollIntervalSecs,
    batch: SqlBatch,
}

/// The value `startFrom` names, in a position whose first column is `ty`: an integer for an i64, an ISO 8601 time
/// with its offset for a datetime.
fn sql_start_value(value: &serde_json::Value, ty: &DataType) -> Result<crate::io::values::Value, String> {
    use crate::io::values::Value;
    match ty {
        DataType::I64 => value
            .as_i64()
            .map(Value::Int)
            .ok_or_else(|| format!("{value} is not an integer, and the position's first column is an i64")),
        DataType::DateTime => value
            .as_str()
            .and_then(|text| {
                ["%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"]
                    .iter()
                    .find_map(|fmt| crate::ops::timeparse::parse_with_format(text, fmt))
            })
            .map(Value::Time)
            .ok_or_else(|| {
                format!(
                    "{value} is not a time like \"2026-01-31T09:00:00Z\", and the position's first column is a datetime"
                )
            }),
        other => Err(format!("the position's first column is {other:?}, which has no start")),
    }
}

/// How long a position whose first column is a time waits for late commits when its source names no wait.
const SQL_SETTLE_SECS: u32 = 30;

impl SqlRead<'_> {
    /// Refuses a query `dialect` would not run as a source's, fields that declare no record, and a mode the fields
    /// cannot hold.
    fn check(
        &self,
        id: &str,
        dialect: crate::io::sql::Dialect,
        kind: crate::plan::fields::SourceMeta,
        errors: &mut ItemErrors<'_>,
    ) {
        let what = format!("source {id:?}");
        // The possessive leaves the id unquoted: `source "pg"'s query` reads as broken punctuation.
        let whose = format!("source {id}'s");
        let query = match crate::io::sql::Query::parse(self.query, dialect) {
            Ok(query) => Some(query),
            Err(why) => {
                errors.at("query").push(format!("{whose} query: {why}"));
                None
            }
        };
        if let Err(why) = SqlFieldDto::meta(kind, self.fields) {
            errors.at("fields").push(format!("{what}: {why}"));
        }
        let types: HashMap<&str, Option<DataType>> = self
            .fields
            .iter()
            .map(|f| (f.name.as_str(), crate::expr::parse::parse_type(&f.ty).ok()))
            .collect();
        if self.poll_interval_secs.0 == 0 {
            errors.at("pollIntervalSecs").push(format!(
                "{what} polls every 0 seconds; `poll every (seconds)` is at least 1"
            ));
        }
        if !(1..=SqlBatch::MAX).contains(&self.batch.0) {
            errors.at("batch").push(format!(
                "{what} reads {} rows a poll; `batch` is between 1 and {}",
                self.batch.0,
                SqlBatch::MAX
            ));
        }
        // A mode reads fields, so it is checked once there are some. Run reads a query that declares none yet.
        if self.fields.is_empty() {
            return;
        }
        let named = |column: &str| types.contains_key(column);
        match self.mode {
            SqlModeDto::Incrementing {
                position,
                settle_secs,
                start,
                start_from,
            }
            | SqlModeDto::UpdatedAt {
                position,
                settle_secs,
                start,
                start_from,
            } => {
                let updated_at = matches!(self.mode, SqlModeDto::UpdatedAt { .. });
                let Some(first) = position.first() else {
                    errors.at("mode").push(format!(
                        "{what} names no position; give the column rows are read in the order of"
                    ));
                    return;
                };
                for (i, column) in position.iter().enumerate() {
                    if position[..i].contains(column) {
                        errors
                            .at("mode")
                            .push(format!("{what} names `{column}` twice in its position"));
                    } else if !named(column) {
                        errors.at("mode").push(format!(
                            "{whose} position names `{column}`, which is not one of its fields; a position is read \
                             from the record"
                        ));
                    }
                }
                let first_type = types.get(first.as_str()).cloned().flatten();
                match (&first_type, updated_at) {
                    (Some(DataType::DateTime), _) | (Some(DataType::I64), false) | (None, _) => {}
                    (Some(_), false) => errors.at("mode").push(format!(
                        "{what} reads by `{first}`, which is neither an i64 nor a datetime; a position is a number \
                         or a time that only grows"
                    )),
                    (Some(_), true) => errors.at("mode").push(format!(
                        "{what} reads by updated at `{first}`, which is not a datetime; give the time every insert \
                         and update sets"
                    )),
                }
                for column in &position[1..] {
                    if let Some(Some(ty)) = types.get(column.as_str())
                        && !matches!(ty, DataType::I64 | DataType::DateTime | DataType::Str)
                    {
                        errors.at("mode").push(format!(
                            "{what} tells rows apart by `{column}`, which is not an i64, a datetime or a str"
                        ));
                    }
                }
                if settle_secs.is_some() && first_type.as_ref().is_some_and(|t| *t != DataType::DateTime) {
                    errors.at("mode").push(format!(
                        "{what} waits for late commits by `{first}`, which is not a time; only a time can wait. \
                         Take `wait for late commits (seconds)` off"
                    ));
                }
                match (start, start_from) {
                    (SqlStartDto::From, None) => errors
                        .at("mode")
                        .push(format!("{what} starts from a value it does not give; give the `start from` value")),
                    (SqlStartDto::From, Some(value)) => {
                        if let Some(ty) = &first_type
                            && let Err(why) = sql_start_value(value, ty)
                        {
                            errors.at("mode").push(format!("{whose} `start from` value: {why}"));
                        }
                    }
                    (SqlStartDto::Now | SqlStartDto::Beginning, Some(_)) => errors.at("mode").push(format!(
                        "{what} gives a `start from` value but does not start from it; take the value off, or set `start from` to \"a value\""
                    )),
                    (SqlStartDto::Now | SqlStartDto::Beginning, None) => {}
                }
                if let Some(query) = &query {
                    for column in query.last_columns() {
                        if !named(column) {
                            errors.at("query").push(format!(
                                "{whose} query names :last.{column}, and `{column}` is not one of its fields; :last \
                                 is the value a field held in the last row sent"
                            ));
                        }
                    }
                }
            }
            SqlModeDto::Comparing { key } => {
                if key.is_empty() {
                    errors.at("mode").push(format!(
                        "{what} compares values by no key; give the columns that tell each row apart"
                    ));
                }
                for column in key.iter().filter(|c| !named(c)) {
                    errors
                        .at("mode")
                        .push(format!("{whose} key names `{column}`, which is not one of its fields"));
                }
            }
            SqlModeDto::EveryPoll {} => {}
        }
        if let (Some(query), SqlModeDto::Comparing { .. } | SqlModeDto::EveryPoll {}) = (&query, self.mode)
            && let Some(column) = query.last_columns().first()
        {
            errors.at("query").push(format!(
                "{whose} query names :last.{column}; only a mode that reads past the last row sent has one"
            ));
        }
    }

    /// The source `check` passed. `database` names where it connects, as its place begins; `topic` is what each
    /// record's `__source.database` reads.
    fn config(
        &self,
        dialect: crate::io::sql::Dialect,
        kind: crate::plan::fields::SourceMeta,
        database: &str,
        topic: String,
        connection: crate::io::settings::SqlDatabase,
    ) -> crate::io::settings::SqlConfig {
        use crate::io::sql_source::{Mode, Position, Start};
        let query = crate::io::sql::Query::parse(self.query, dialect)
            .unwrap_or_else(|why| unreachable!("validation refuses a query that does not parse: {why}"));
        let fields: Vec<(String, DataType)> = self
            .fields
            .iter()
            .map(|f| {
                let ty = crate::expr::parse::parse_type(&f.ty)
                    .unwrap_or_else(|why| unreachable!("validation refuses a type that does not parse: {why:?}"));
                (f.name.clone(), ty)
            })
            .collect();
        let position =
            |columns: &[String], settle_secs: Option<u32>, start: SqlStartDto, from: Option<&serde_json::Value>| {
                let first = fields
                    .iter()
                    .find(|(name, _)| Some(name) == columns.first())
                    .map(|(_, ty)| ty);
                let time = first == Some(&DataType::DateTime);
                let start = match (start, from, first) {
                    (SqlStartDto::Now, ..) => Start::Now,
                    (SqlStartDto::Beginning, ..) => Start::Beginning,
                    (SqlStartDto::From, Some(value), Some(ty)) => {
                        Start::From(sql_start_value(value, ty).unwrap_or_else(|why| {
                            unreachable!("validation refuses a startFrom that does not read: {why}")
                        }))
                    }
                    (SqlStartDto::From, ..) => unreachable!("validation refuses a start from no value"),
                };
                Position {
                    start,
                    columns: columns.to_vec(),
                    settle_secs: if time {
                        Some(settle_secs.unwrap_or(SQL_SETTLE_SECS))
                    } else {
                        None
                    },
                }
            };
        let (mode, by) = match self.mode {
            SqlModeDto::Incrementing {
                position: p,
                settle_secs,
                start,
                start_from,
            } => (
                Mode::Incrementing(position(p, *settle_secs, *start, start_from.as_ref())),
                format!("incrementing:{}", p.join(",")),
            ),
            SqlModeDto::UpdatedAt {
                position: p,
                settle_secs,
                start,
                start_from,
            } => (
                Mode::UpdatedAt(position(p, *settle_secs, *start, start_from.as_ref())),
                format!("updatedAt:{}", p.join(",")),
            ),
            SqlModeDto::Comparing { key } => (
                Mode::Comparing { key: key.clone() },
                format!("comparing:{}", key.join(",")),
            ),
            SqlModeDto::EveryPoll {} => (Mode::EveryPoll, "everyPoll".to_string()),
        };
        // The query and the columns its mode remembers by decide what the stored progress means, so either changing
        // starts afresh. A digest keeps the place short whatever the query's length.
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, format!("{by}\n{}", self.query).as_bytes());
        let digest = crate::format::bytes_text::BytesForm::Hex.text(&digest.as_ref()[..8]);
        let meta = SqlFieldDto::meta(kind, self.fields)
            .unwrap_or_else(|why| unreachable!("validation refuses fields that declare no record: {why}"));
        crate::io::settings::SqlConfig {
            database: connection,
            source: crate::io::sql_source::SqlSourceConfig {
                query,
                mode,
                fields: fields.into(),
                poll_interval: Duration::from_secs(self.poll_interval_secs.0),
                batch: self.batch.0,
                place: topic.into(),
            },
            meta,
            place: format!("{database}#{digest}"),
        }
    }
}
