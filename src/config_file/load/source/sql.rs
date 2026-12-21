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
