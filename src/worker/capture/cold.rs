use crate::core::buffer::BufferPool;
use crate::core::column::DataType;
use crate::io::delta::source::DeltaLog;
use crate::io::iceberg::source::IcebergLog;
use crate::io::settings::{SourceKind, TableSourceConfig};
use crate::io::sql_source::Described;
use crate::io::table_source::{self, SourceTable};
use crate::io::{DecodedBatch, SourceRecord};
use crate::plan::fields::SourceMeta;
use std::sync::Arc;
use std::time::Duration;

use super::session::{Admitted, Captures, RawAt, RawCapture};

/// The consumer group a cold capture reads under: the session's own, never the one the configuration names.
///
/// Joining the configured group would rebalance it the moment a real deployment existed, and this path is for a
/// source nothing is running -- which is exactly when a deployment is most likely to start underneath it. Several
/// workers capturing the same session share this id and so split the partitions rather than each reading all of
/// them.
fn capture_group_id(session: &str) -> String {
    format!("smeltr-capture-{session}")
}

/// The `thread` label every capture reports under. One label for all of them, never the session id: a label is
/// structural (design doc, Observability) and the key count has to stay bounded by the topology, where sessions are
/// unbounded over time. Which session a number came from is the capture's own panel to answer, not the series'.
pub(crate) const CAPTURE_LABEL: &str = "capture";

/// The invitation's source, rewritten to read without advancing anything: its own consumer group, and starting at
/// `from`, or at the end so a capture shows what is arriving now.
///
/// Nothing on this path commits -- there is no `CommitTracker` on it at all -- so the group id never accumulates an
/// offset and the source is left exactly as it was found.
fn cold_source_config(
    source: &crate::config_file::SourceDto,
    session: &str,
    from: Option<crate::config_file::StartPositionDto>,
) -> crate::config_file::SourceDto {
    let mut source = source.clone();
    use crate::config_file::SourceKindDto;
    use crate::config_file::{EventHubsSourceDto, KafkaSourceDto};
    if let SourceKindDto::Kafka(KafkaSourceDto {
        group_id: group,
        start,
        stop,
        ..
    })
    | SourceKindDto::EventHubs(EventHubsSourceDto {
        consumer_group: group,
        start,
        stop,
        ..
    }) = &mut source.kind
    {
        *group = capture_group_id(session);
        *start = from.unwrap_or(crate::config_file::StartPositionDto::Latest);
        *stop = None;
    }
    source
}

/// Run `admitted` against a source of its own: one this worker is not already reading, or any source for a capture
/// that reads the source itself (`CaptureInvitation::reads_source_itself`).
///
/// Opens the source, polls it, and never commits: there is no `CommitTracker` on this path at all, so nothing this
/// does can move an offset. It stops as soon as its admission is closed -- a bound reached, the deadline, or the
/// leader no longer listing it -- and the source is dropped with it. A later admission under the same id is not its
/// to drive.
///
/// Blocking, so it runs on a thread of its own. Failing to open the source ends the session as `Failed` rather than
/// leaving whoever asked watching an empty sample fill up forever.
///
/// Unless it reads the source itself, it also stops when a deployment starts reading the source, which a redeploy
/// mid-capture can do: from that moment the transform threads are tapping the same flow into the same session, and
/// one reader is what the sample needs.
pub fn run_cold_capture(
    captures: &Arc<Captures>,
    admitted: &Admitted,
    registry: &Arc<crate::metrics::Metrics>,
    secrets: &crate::io::secrets::HeldSecrets,
) {
    let invitation = &admitted.invitation;
    let _about = invitation.span().entered();
    let session = invitation.session.clone();
    let Some(source) = &invitation.source else {
        // Admitted finished: `Session::new` said why.
        return;
    };
    let cold = Cold {
        captures,
        admitted,
        config: cold_source_config(source, &session, invitation.start),
    };
    if let Some(server) = cold.config.kind.keyless_server() {
        return read_host_key(&cold, server);
    }
    if cold.config.kind.sql().is_some() {
        return run_sql_capture(&cold, registry, secrets);
    }
    match crate::config_file::source_kind(&cold.config) {
        SourceKind::Delta(table) => return run_table_capture::<DeltaLog>(&cold, registry, secrets, table),
        SourceKind::Iceberg(table) => return run_table_capture::<IcebergLog>(&cold, registry, secrets, table),
        _ => {}
    }

    let loaded = match source_config_of(cold.config.clone()) {
        Ok(loaded) => loaded,
        Err(e) => {
            tracing::warn!(
                name: "source_kind_unknown", target: "captures",
                error = %e,
                "a capture named a source this worker cannot build"
            );
            cold.fail(e);
            return;
        }
    };
    // Opened here it would take requests and answer them, with nothing delivered: the sender would drop what it
    // sent. A receiver is captured where it is deployed, from the records its reader takes, or as sent, by a listener
    // that answers nothing.
    if let crate::io::settings::SourceKind::Receiver(config) = &loaded.kind {
        if !invitation.raw {
            cold.fail(
                "a receiver is captured only on a worker that runs it; deploy it, then capture again".to_string(),
            );
            return;
        }
        let mut secrets = secrets.clone();
        secrets.take(invitation.secrets.clone());
        let mut source = match crate::io::receiver::open_raw(config, loaded.tls.as_ref(), &secrets) {
            Ok(source) => source,
            Err(e) => {
                cold.fail(format!("opening the receiver failed: {e}"));
                return;
            }
        };
        source.tap_raw(Arc::new(RawCapture {
            captures: captures.clone(),
            at: RawAt::cold(admitted),
        }));
        let metrics = crate::metrics::MetricsHandle::new(registry.clone(), CAPTURE_LABEL);
        drive(
            &cold,
            source.as_mut(),
            &loaded.meta(),
            loaded.kind.avro_writers(),
            &metrics,
            None,
        );
        return;
    }
    let meta = loaded.meta();
    let metrics = crate::metrics::MetricsHandle::new(registry.clone(), CAPTURE_LABEL);

    // The worker's own credentials, plus the ones this invitation brought for this source alone. A local copy: it
    // goes out of scope with the capture, so nothing the capture was lent outlives the session or is ever reported
    // back as held.
    let mut secrets = secrets.clone();
    secrets.take(invitation.secrets.clone());

    // The capture's own certificate arrived with this invitation, lent for this session alone, so it is checked
    // here as a deploy checks the ones its commit names.
    if let Some(tls) = &loaded.tls
        && let Some(why) = crate::io::secrets::certificate_error(tls, &secrets)
    {
        cold.fail(why);
        return;
    }

    // A metrics or logs source reads the process this runs in: the runtime when one was running as the capture
    // arrived, the supervisor otherwise.
    let subjects = captures.deployed.lock().clone();
    let writers = loaded.kind.avro_writers();
    let mut source = match crate::io::build_source(
        &loaded,
        registry,
        &subjects,
        &secrets,
        // A capture's source holds only its reserve.
        &crate::memory_bank::MemoryBank::new(0),
        // A capture commits nothing, so its source keeps no ledger.
        &std::env::temp_dir(),
    ) {
        Ok(source) => source,
        Err(e) => {
            tracing::warn!(
                name: "source_not_opened", target: "captures",
                error = %e,
                "a capture could not open its source"
            );
            cold.fail(format!("opening the source failed: {e}"));
            return;
        }
    };
    drive(&cold, source.as_mut(), &meta, writers, &metrics, None);
}

/// How long a server is given to offer its key: less than the form that asked waits, so the form hears of a server that
/// does not answer.
const KEY_WITHIN: Duration = Duration::from_secs(15);

/// Reports the key `server` offers. It needs no credential, since it hangs up before signing in.
fn read_host_key(cold: &Cold, server: &crate::config_file::SftpAccessDto) {
    let read = u16::try_from(server.port)
        .map_err(|e| e.to_string())
        .and_then(|port| crate::io::sftp::server_key(server.host.trim(), port, KEY_WITHIN));
    match read {
        Ok(key) => {
            cold.captures.offered_key(cold.admitted, key);
            cold.end();
        }
        Err(why) => cold.fail(why),
    }
}

/// Whether a source read once is done: None while it still reads, and Err for what it could not read.
type ReadOnce<S> = fn(&S) -> Option<Result<(), String>>;

/// Poll `source` into `cold`'s session until the session closes or a deployment starts reading the source. A session
/// that reads its source itself (`CaptureInvitation::reads_source_itself`) reads on whatever is deployed. An SQL Run
/// or a table's Read columns passes `run`, and ends once `run` answers, as it does when all it reads is read; its Err,
/// or a connection error, is then the reason it ends. `writers` are the schemas an Avro source's payloads name.
fn drive<S: crate::io::Source + ?Sized>(
    cold: &Cold,
    source: &mut S,
    meta: &SourceMeta,
    writers: Option<Arc<crate::io::avro::Writers>>,
    metrics: &crate::metrics::MetricsHandle,
    run: Option<ReadOnce<S>>,
) {
    // A sample holds everything its source set, read or not.
    source.keep_headers(true);

    // A deployment that starts reading the source serves the session from then on.
    while cold.open() && !cold.served() {
        // A capture never commits what it samples, and the source is dropped after it, so its polls share one id.
        let records = match source.poll_batch(
            0,
            crate::worker::deploy::TICK_MAX_ROWS,
            crate::worker::deploy::TICK_MAX_BYTES,
            POLL_TIMEOUT,
        ) {
            Ok(records) => records,
            Err(e) => {
                tracing::warn!(
                    name: "poll_failed", target: "captures",
                    error = %e,
                    "a capture could not poll its source, so it ends with what it has"
                );
                cold.fail(format!("polling failed: {e}"));
                return;
            }
        };
        // An SQL source reports a refused poll here rather than as an error, so it can try again next interval. A
        // capture shows the refusal instead of waiting out its deadline on it.
        if let Some(why) = run.and_then(|_| source.connection_error()) {
            cold.fail(why);
            return;
        }
        if records.is_empty() {
            match run.and_then(|read| read(source)) {
                Some(Ok(())) => return cold.end(),
                Some(Err(why)) => return cold.fail(why),
                None => continue,
            }
        }
        // The decode ingest would have done, with this source's own encoding: a captured record is text, however it
        // was captured.
        let mut pool = BufferPool::new();
        let decoded = meta.decode(
            &records,
            None::<&[&str]>,
            writers.as_ref(),
            Some(&cold.config.id),
            &mut pool,
        );
        // Labeled by the source's own name rather than a positional id, which `Subjects::resolve` leaves as it is:
        // the source may be in no deployment.
        metrics.incr(
            "smeltr_capture_records_total",
            &[("source", &cold.config.id)],
            records.len() as u64,
        );
        cold.offer(&records, meta, &decoded);
        decoded.batch.reclaim(&mut pool);
    }
}

/// Run: the capture of an SQL source. The worker describes the query's result before it reads, and reports its
/// columns, and what the database plans for a poll, beside the rows. A source that declares no fields yet, or fields its
/// query no longer returns, reads every column as its suggested type, so Run can show a query's rows before its author
/// has chosen anything.
///
/// It reads from the beginning, at most the rows the capture wants a poll, and never commits.
fn run_sql_capture(cold: &Cold, registry: &Arc<crate::metrics::Metrics>, secrets: &crate::io::secrets::HeldSecrets) {
    use crate::io::settings::SqlDatabase;
    let invitation = &cold.admitted.invitation;
    let (kind, sql) = cold.config.kind.sql().expect("only an SQL source is run here");
    // A source with fields declared is loaded as a save loads it, in the order its declaration gives
    // (`source_config_of`, below).
    let query = match crate::io::sql::Query::parse_for_run(&sql.query, kind.dialect()) {
        Ok(query) => query,
        Err(why) => return cold.fail(format!("the query: {why}")),
    };

    let mut secrets = secrets.clone();
    secrets.take(invitation.secrets.clone());
    let database = crate::config_file::sql_connection(&cold.config).expect("an SQL source names a database");
    let tls = cold.config.loaded_tls();
    let place = database.address();
    let opened = match database {
        SqlDatabase::Postgres(connection) => {
            crate::io::postgres::PostgresDriver::new(connection, tls.as_ref(), &secrets)
                .map(|driver| run_sql_capture_on(cold, registry, driver, query, place))
        }
        SqlDatabase::MySql(connection) => crate::io::mysql::MySqlDriver::new(connection, tls.as_ref(), &secrets)
            .map(|driver| run_sql_capture_on(cold, registry, driver, query, place)),
    };
    if let Err(e) = opened {
        cold.fail(format!("opening the source failed: {e}"));
    }
}

/// `run_sql_capture` once its driver is open, `place` the database it reads.
fn run_sql_capture_on<D: crate::io::sql_source::Driver + 'static>(
    cold: &Cold,
    registry: &Arc<crate::metrics::Metrics>,
    mut driver: D,
    query: crate::io::sql::Query,
    place: String,
) {
    use crate::io::sql::{Poll, ReadFrom};
    use crate::io::sql_source::{Mode, SqlSource, SqlSourceConfig};
    let invitation = &cold.admitted.invitation;
    let dto = &cold.config;
    let (kind, sql) = dto.kind.sql().expect("only an SQL source is run here");
    // Every mode reads what the capture wants a poll: Run shows the query's first rows, never its whole result.
    let wanted = u32::try_from(invitation.max_matches).unwrap_or(u32::MAX).max(1);
    let poll_interval = std::time::Duration::from_secs(sql.poll_interval_secs.0);
    let typed: Vec<(String, DataType)> = (sql.fields.iter())
        .filter_map(|f| {
            crate::expr::parse::parse_type(&f.ty)
                .ok()
                .map(|ty| (f.name.clone(), ty))
        })
        .collect();
    let whole = crate::io::sql::statement(
        &query,
        &Poll {
            position: &[],
            from: ReadFrom::Beginning,
            settle_secs: None,
            batch: wanted,
            fields: &typed,
        },
    );
    let described = match crate::io::sql_source::Driver::describe(&mut driver, &whole) {
        Ok(described) => described,
        Err(why) => return cold.fail(why),
    };
    let declares_none = declares_none(sql.fields.iter().map(|f| f.name.as_str()), &described);

    // The source as it would run, but from the beginning and a capture's worth at a time.
    let (mut config, meta) = if declares_none {
        let fields = every_field(&described);
        let meta = match kind.meta().declaring(fields.clone()) {
            Ok(meta) => meta,
            Err(why) => return cold.fail(format!("the query's columns cannot be fields: {why}")),
        };
        let config = SqlSourceConfig {
            query,
            mode: Mode::EveryPoll,
            fields: fields.into(),
            poll_interval,
            batch: wanted,
            place: place.into(),
        };
        (config, meta)
    } else {
        match source_config_of(dto.clone()).map(|s| s.kind) {
            Ok(crate::io::settings::SourceKind::Sql(sql)) => {
                let mut config = sql.source;
                if let Mode::Incrementing(p) | Mode::UpdatedAt(p) = &mut config.mode {
                    p.start = crate::io::sql_source::Start::Beginning;
                }
                // The batch stays the source's own until the plan is asked, so the plan is a real poll's.
                (config, sql.meta)
            }
            Ok(_) => unreachable!("an SQL source loads as an SQL one"),
            Err(why) => return cold.fail(why),
        }
    };
    let reads_past = matches!(config.mode, Mode::Incrementing(_) | Mode::UpdatedAt(_));
    if !reads_past {
        // A mode that reads the whole result is bounded by how large a result may be, and refuses one past it. With
        // no position, a poll is the query's first `wanted` rows, unordered: what Run shows of any query.
        config.mode = Mode::Incrementing(crate::io::sql_source::Position {
            columns: Vec::new(),
            settle_secs: None,
            start: crate::io::sql_source::Start::Beginning,
        });
    }
    // A capture commits nothing, so its source keeps no ledger.
    let mut source = SqlSource::new(
        driver,
        config,
        &crate::memory_bank::MemoryBank::new(0),
        &std::env::temp_dir(),
    );
    // Only a mode that reads past the last row can be served by an index; the others read the whole result by design.
    let verdict = match reads_past.then(|| source.plan()).flatten() {
        Some(Ok(crate::io::sql_source::Verdict::Indexed { indexes, rows })) => {
            Some(crate::heartbeat::SqlVerdict::Indexed { indexes, rows })
        }
        Some(Ok(crate::io::sql_source::Verdict::FullScan { relation, rows })) => {
            Some(crate::heartbeat::SqlVerdict::FullScan { relation, rows })
        }
        Some(Err(why)) => {
            tracing::warn!(
                name: "plan_failed", target: "captures",
                error = %why,
                "a capture could not ask the database how it would run the poll, so the poll shows no verdict"
            );
            None
        }
        None => None,
    };
    source.read_at_most(wanted);
    cold.describe(&described, verdict, declares_none.then(|| meta.clone()));
    let metrics = crate::metrics::MetricsHandle::new(registry.clone(), CAPTURE_LABEL);
    let read_once = |source: &SqlSource<D>| source.read_once().then_some(Ok(()));
    drive(cold, &mut source, &meta, None, &metrics, Some(read_once));
}

/// Whether a capture reads every column of `described` rather than the fields its source declares: it declares none,
/// or its query or table was changed since and no longer has them, so its author sees the new columns rather than a
/// poll that refuses them.
fn declares_none<'a>(mut declared: impl ExactSizeIterator<Item = &'a str>, described: &[Described]) -> bool {
    declared.len() == 0 || !declared.all(|name| described.iter().any(|d| d.name == name))
}

/// Every column of `described` as a field.
fn every_field(described: &[Described]) -> Vec<(String, DataType)> {
    (described.iter())
        .map(|d| (d.name.clone(), d.suggested.clone().unwrap_or(DataType::Str)))
        .collect()
}

/// Read columns: the capture of a source that reads a table, `config` as its author has it now.
fn run_table_capture<T: SourceTable>(
    cold: &Cold,
    registry: &Arc<crate::metrics::Metrics>,
    secrets: &crate::io::secrets::HeldSecrets,
    config: TableSourceConfig<T::At>,
) {
    let mut secrets = secrets.clone();
    secrets.take(cold.admitted.invitation.secrets.clone());
    let config = TableSourceConfig {
        start: crate::io::settings::StartPosition::Earliest,
        // It ends once a look finds nothing more, which a receive answers after waiting this long for the next look.
        poll_interval: POLL_TIMEOUT,
        ..config
    };
    // A capture's source holds only its reserve.
    let bank = crate::memory_bank::MemoryBank::new(0);
    let opened = crate::io::objects::runtime()
        .and_then(|runtime| T::connect(&config, cold.config.loaded_tls().as_ref(), &secrets, &bank, runtime));
    match opened {
        Ok(table) => run_table_capture_on(cold, registry, table, config, &bank),
        Err(e) => cold.fail(format!("opening the source failed: {e}")),
    }
}

/// `run_table_capture` once `table` is open. It reports the table's columns beside its first rows, and reads
/// every column when the source declares no fields yet.
fn run_table_capture_on<T: SourceTable>(
    cold: &Cold,
    registry: &Arc<crate::metrics::Metrics>,
    table: T,
    config: TableSourceConfig<T::At>,
    bank: &Arc<crate::memory_bank::MemoryBank>,
) {
    let described = match table.describe() {
        Ok(described) => described,
        Err(why) => return cold.fail(why),
    };
    let declares_none = declares_none(config.fields.iter().map(|(name, _)| name.as_str()), &described);
    let (fields, meta) = if declares_none {
        let fields = every_field(&described);
        match T::META.declaring(fields.clone()) {
            Ok(meta) => (fields.into(), meta),
            Err(why) => return cold.fail(format!("the table's columns cannot be fields: {why}")),
        }
    } else {
        (config.fields, config.meta)
    };
    // A capture commits nothing, so its source keeps no ledger.
    let mut source =
        match table_source::source(table.reading(fields), config.poll_interval, bank, &std::env::temp_dir()) {
            Ok(source) => source,
            Err(e) => return cold.fail(format!("opening the source failed: {e}")),
        };
    cold.describe(&described, None, declares_none.then(|| meta.clone()));
    let metrics = crate::metrics::MetricsHandle::new(registry.clone(), CAPTURE_LABEL);
    let read_once = crate::io::object_source::ObjectSource::read_once;
    drive(cold, &mut source, &meta, None, &metrics, Some(read_once));
}

/// A session this worker reads a source of its own for, and the source as it reads it (`cold_source_config`). Built
/// once the invitation is known to name a source, so nothing after asks again.
struct Cold<'a> {
    captures: &'a Captures,
    admitted: &'a Admitted,
    config: crate::config_file::SourceDto,
}

impl Cold<'_> {
    fn open(&self) -> bool {
        self.captures.open(self.admitted)
    }

    fn served(&self) -> bool {
        self.captures.served(self.admitted)
    }

    fn offer(&self, records: &[SourceRecord], meta: &SourceMeta, decoded: &DecodedBatch) {
        self.captures.offer(self.admitted, records, meta, decoded)
    }

    fn describe(
        &self,
        described: &[Described],
        verdict: Option<crate::heartbeat::SqlVerdict>,
        meta: Option<SourceMeta>,
    ) {
        let columns = (described.iter())
            .map(|d| crate::heartbeat::SqlColumn {
                name: d.name.clone(),
                database_type: d.database_type.clone(),
                suggested: d.suggested.as_ref().unwrap_or(&DataType::Str).spell(),
                table: d.table.clone(),
                unique: d.unique,
            })
            .collect();
        let run = crate::heartbeat::SqlRun { columns, verdict };
        self.captures.describe(self.admitted, run, meta)
    }

    fn fail(&self, reason: impl Into<String>) {
        self.captures.fail(self.admitted, reason)
    }

    fn end(&self) {
        self.captures.end(self.admitted)
    }
}

/// How long a cold capture waits on one poll. Short enough that a deadline is noticed promptly on a silent source.
const POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// One source DTO as it loads.
///
/// Loaded as a one-source configuration rather than converted by hand, so a capture's source is validated exactly as
/// a deployment's is and there is one conversion in the codebase rather than two.
pub fn source_config_of(dto: crate::config_file::SourceDto) -> Result<crate::io::settings::SourceConfig, String> {
    let file = crate::config_file::FileConfig {
        version: crate::config_file::CURRENT_VERSION,
        sources: vec![dto],
        destinations: Vec::new(),
        pipelines: Vec::new(),
        routes: Vec::new(),
        lookup_tables: Vec::new(),
        grok_patterns: Vec::new(),
        on_exception: None,
        name: None,
        schemas: vec![],
    };
    let json = serde_json::to_string(&file).map_err(|e| e.to_string())?;
    let system = crate::config_file::load_str(&json).map_err(|e| e.to_string())?;
    system
        .topology
        .sources
        .into_iter()
        .next()
        .ok_or_else(|| "the capture's source did not load".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::capture::session::tests::{deployed_here, held};
    use crate::worker::capture::tests::with_room;

    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use crate::config_file::{KafkaSourceDto, LogsSourceDto, MetricsSourceDto, SourceDto, SourceKindDto};
    use crate::heartbeat::{CaptureEnd, CaptureInvitation};
    use crate::worker::capture::tests::{
        column, deployed, invitation, kafka_source, offer, records, rows, syslog_receiver, tap,
    };

    /// A capture's certificate is delivered fresh with the invitation, so it is checked here as a deploy checks the
    /// ones its commit names, before the source is ever opened: a Kafka source presents it as a client.
    #[test]
    fn a_capture_whose_certificate_cannot_be_presented_as_a_client_is_refused() {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["smeltr-test".to_string()]).unwrap();
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let server_only = params.self_signed(&key).unwrap().pem();

        let mut source = kafka_source("orders");
        if let SourceKindDto::Kafka(KafkaSourceDto { tls, props, .. }) = &mut source.kind {
            tls.certificate = Some("acme".to_string());
            // The operator's, and refused without it: librdkafka defaults to plaintext, where nothing the TLS
            // settings say is used.
            props
                .properties
                .insert("security.protocol".to_string(), "SSL".to_string());
        }

        let mut inv = invitation("s1", 10, 1_000_000, 60);
        inv.source = Some(source);
        inv.secrets = vec![crate::heartbeat::SecretDelivery {
            name: "acme".to_string(),
            version: 1,
            value: key.serialize_pem(),
            chain: Some(server_only),
        }];

        let captures = Arc::new(with_room());
        let admitted = captures.admit(&[inv]).remove(0);
        run_cold_capture(
            &captures,
            &admitted,
            &Arc::new(crate::metrics::Metrics::new()),
            &Default::default(),
        );

        let reports = captures.reports("w1");
        assert_eq!(reports.len(), 1);
        match &reports[0].finished {
            Some(CaptureEnd::Failed(reason)) => {
                assert!(
                    reason.contains("orders") && reason.contains("client authentication"),
                    "{reason}"
                )
            }
            other => panic!("expected Failed to name the source, got {other:?}"),
        }
    }

    /// A capture on a source delivering nothing still finishes: the deadline is checked when asked, not when a
    /// record happens to arrive.
    #[test]
    fn a_session_on_a_silent_source_finishes_at_its_deadline() {
        let captures = Arc::new(with_room());
        captures.admit(&[invitation("s1", 100, 1_000_000, 0)]);
        assert!(!captures.watching("orders"), "already past its deadline");

        let reports = captures.reports("w1");
        assert_eq!(reports.len(), 1);
        assert!(reports[0].batches.is_empty());
        assert_eq!(reports[0].finished, Some(CaptureEnd::Deadline));
    }

    /// The source-open failure `run_cold_capture` meets when the source itself refuses to build, carried as
    /// `CaptureEnd::Failed`'s reason.
    #[test]
    fn a_capture_whose_source_will_not_open_reports_why() {
        let captures = Arc::new(with_room());
        let mut bad = invitation("s1", 10, 1_000_000, 60);
        let SourceKindDto::Kafka(KafkaSourceDto { topics, .. }) = &mut bad.source.as_mut().unwrap().kind else {
            panic!("still a kafka source");
        };
        topics.clear();
        let admitted = captures.admit(&[bad]).remove(0);

        let registry = Arc::new(crate::metrics::Metrics::new());
        run_cold_capture(&captures, &admitted, &registry, &Default::default());

        let reports = captures.reports("w1");
        assert_eq!(reports.len(), 1);
        match &reports[0].finished {
            Some(CaptureEnd::Failed(reason)) => assert!(reason.contains("topic"), "{reason}"),
            other => panic!("expected Failed to name the reason, got {other:?}"),
        }
    }

    /// An SFTP source as a form asks for its server's key: where the server is, and nothing to sign in with.
    fn keyless(port: u16) -> SourceDto {
        serde_json::from_value(serde_json::json!({
            "id": "orders", "type": "sftp", "host": "127.0.0.1", "port": port, "username": "", "hostKey": "",
        }))
        .unwrap()
    }

    /// The key is read from the server itself, so a deployment that already reads a source of that name neither
    /// retires the capture nor fills it.
    #[test]
    fn a_capture_of_an_sftp_source_with_no_host_key_reports_the_key_its_server_offers() {
        let (_runtime, port, _) = crate::io::sftp::tests::ssh_server();
        let captures = Arc::new(with_room());
        captures.set_deployed(&deployed(&["orders"]));
        let mut asked = invitation("s1", 10, 1_000_000, 60);
        asked.source = Some(keyless(port));
        let admitted = captures.admit(&[asked]).remove(0);
        run_cold_capture(&captures, &admitted, &Arc::default(), &Default::default());

        let report = captures.reports("w1").remove(0);
        assert_eq!(report.finished, Some(CaptureEnd::Matches));
        let offered = report.host_key.expect("the server's key");
        assert_eq!(offered.fingerprint, crate::io::sftp::tests::SERVER_FINGERPRINT);
    }

    #[test]
    fn a_host_key_that_cannot_be_read_ends_the_capture_with_why() {
        let (runtime, port, _) = crate::io::sftp::tests::ssh_server();
        drop(runtime);
        let captures = Arc::new(with_room());
        let mut asked = invitation("s1", 10, 1_000_000, 60);
        asked.source = Some(keyless(port));
        let admitted = captures.admit(&[asked]).remove(0);
        run_cold_capture(&captures, &admitted, &Arc::default(), &Default::default());

        let report = captures.reports("w1").remove(0);
        assert_eq!(report.host_key, None);
        assert!(matches!(report.finished, Some(CaptureEnd::Failed(why)) if why.starts_with("127.0.0.1:")));
    }

    /// A metrics source reads the process the capture runs in, and each capture holds its own cursor: a second
    /// capture on the same registry still reads every count.
    #[test]
    fn a_cold_capture_of_a_metrics_source_reports_the_process_counters() {
        let captures = Arc::new(with_room());
        let mut inv = invitation("s1", 1, 1_000_000, 10);
        inv.source = Some(SourceDto {
            folder: None,
            id: "self".to_string(),
            kind: SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 1 }),
        });
        let first = captures.admit(&[inv.clone()]).remove(0);

        let registry = Arc::new(crate::metrics::Metrics::new());
        registry.incr("smeltr_rows_in_total", &[("thread", "reader-0")], 5);
        run_cold_capture(&captures, &first, &registry, &Default::default());

        let reports = captures.reports("w1");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].finished, Some(CaptureEnd::Matches), "one wanted, one caught");
        let parsed: serde_json::Value =
            serde_json::from_str(column(&reports[0].batches, "_raw")[0].as_str().unwrap()).unwrap();
        assert_eq!(parsed["metric"], "smeltr_rows_in_total");
        assert_eq!(parsed["value"], 5);

        // The first capture counted its own records too, and a bucket comes out in no set order, so the filter
        // pins which record the second one keeps.
        let mut second = inv;
        second.session = "s2".into();
        second.filter = Some(r#"includes(_raw, "smeltr_rows_in_total")"#.into());
        let second = captures.admit(&[second]).remove(0);
        run_cold_capture(&captures, &second, &registry, &Default::default());

        let reports = captures.reports("w1");
        let report = reports
            .iter()
            .find(|r| r.session == "s2")
            .expect("the second capture answered");
        assert_eq!(report.finished, Some(CaptureEnd::Matches), "one wanted, one caught");
        assert_eq!(rows(&report.batches), 1);
        let parsed: serde_json::Value =
            serde_json::from_str(column(&report.batches, "_raw")[0].as_str().unwrap()).unwrap();
        assert_eq!(parsed["metric"], "smeltr_rows_in_total");
        assert_eq!(
            parsed["value"], 5,
            "the first capture's read took the count from the second"
        );
    }

    /// A capture as sent of a receiver this worker does not run listens on its address itself, and keeps what a
    /// sender writes there.
    #[test]
    fn a_cold_capture_as_sent_listens_on_the_receivers_address() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let captures = Arc::new(with_room());
        let mut inv = invitation("s1", 1, 1_000_000, 20);
        inv.source = Some(syslog_receiver(port));
        inv.raw = true;
        let admitted = captures.admit(&[inv]).remove(0);
        let driving = captures.clone();
        let driver = std::thread::spawn(move || {
            let registry = Arc::new(crate::metrics::Metrics::new());
            run_cold_capture(&driving, &admitted, &registry, &Default::default());
        });

        let deadline = Instant::now() + Duration::from_secs(10);
        let report = loop {
            if let Some(report) = captures.reports("w1").into_iter().find(|r| r.finished.is_some()) {
                break report;
            }
            assert!(Instant::now() < deadline, "nothing arrived");
            if let Ok(mut sender) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                use std::io::Write;
                sender.write_all(b"not syslog at all").unwrap();
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        driver.join().unwrap();
        assert_eq!(report.finished, Some(CaptureEnd::Matches));
        assert_eq!(column(&report.batches, "_raw")[0], "not syslog at all");
    }

    /// A cold capture never joins the group the configuration names: doing so would rebalance production the moment
    /// a deployment existed, and this path exists for a source no deployment is running yet.
    #[test]
    fn a_cold_capture_reads_under_its_own_consumer_group() {
        let invitation = invitation("s1", 10, 1_000_000, 60);
        let source = cold_source_config(
            invitation.source.as_ref().unwrap(),
            &invitation.session,
            invitation.start,
        );
        let SourceKindDto::Kafka(KafkaSourceDto { group_id, start, .. }) = &source.kind else {
            panic!("still a kafka source");
        };
        assert_eq!(group_id, "smeltr-capture-s1");
        assert_ne!(group_id, "production-group");
        assert_eq!(*start, crate::config_file::StartPositionDto::Latest);
    }

    /// A start the capture names is where it reads from, whatever the configuration's own start says.
    #[test]
    fn a_cold_capture_starts_where_it_asks() {
        let mut invitation = invitation("s1", 10, 1_000_000, 60);
        let at = crate::config_file::StartPositionDto::Timestamp {
            millis: 1_760_000_000_000,
        };
        invitation.start = Some(at);
        let source = cold_source_config(
            invitation.source.as_ref().unwrap(),
            &invitation.session,
            invitation.start,
        );
        let SourceKindDto::Kafka(KafkaSourceDto { group_id, start, .. }) = &source.kind else {
            panic!("still a kafka source");
        };
        assert_eq!(group_id, "smeltr-capture-s1");
        assert_eq!(*start, at);
    }

    /// The cold path exists for a source no deployment reads. Once one does, the cold consumer's loop ends and the
    /// session goes with it: the runtime is invited again and answers with a session of its own, and two answers
    /// for one worker means the leader keeps whichever lands first rather than the fuller one.
    #[test]
    fn a_cold_capture_is_retired_once_a_deployment_reads_its_source() {
        let captures = Arc::new(with_room());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        assert!(!deployed_here(&captures, "orders"), "nothing is running it yet");

        captures.set_deployed(&deployed(&["orders"]));
        assert!(deployed_here(&captures, "orders"));
        assert!(
            !captures.open(&s1),
            "the cold session outlived the source it was reading"
        );
        assert!(
            captures.reports("w1").is_empty(),
            "the cold session would still have answered for this worker"
        );
        assert!(
            !captures.watching("orders"),
            "the retired session is still being filled"
        );
    }

    /// A capture that has already answered is not a race with anything: no replacement is going to produce it,
    /// and the leader's session can expire before one could try.
    #[test]
    fn a_finished_cold_capture_survives_the_deployment_taking_its_source() {
        let captures = Arc::new(with_room());
        let s1 = captures.admit(&[invitation("s1", 1, 1_000_000, 60)]).remove(0);
        captures.fail(&s1, "the source would not open");
        assert!(!captures.open(&s1), "the session is finished");

        captures.set_deployed(&deployed(&["orders"]));
        assert_eq!(
            captures.reports("w1").len(),
            1,
            "a finished capture was dropped instead of handed back"
        );
    }

    /// Only the sessions whose source was taken: a capture on a source the deployment does not read is still this
    /// worker's to serve.
    #[test]
    fn a_cold_capture_on_another_source_survives_a_deployment() {
        let captures = Arc::new(with_room());
        let s1 = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);

        captures.set_deployed(&deployed(&["payments"]));
        assert!(
            captures.open(&s1),
            "a session on an undeployed source was retired anyway"
        );
    }

    /// An SQL source's capture is Run, which reads the query as its author has it, so a deployment reading the source
    /// neither retires it nor fills it. A filter on a query with no fields yet waits for the query's columns.
    #[test]
    fn an_sql_run_reads_its_own_query_where_the_source_is_deployed() {
        let source: SourceDto = serde_json::from_value(serde_json::json!({
            "id": "orders", "type": "postgres", "host": "db", "database": "d", "user": "u",
            "query": "SELECT 1", "mode": {"type": "everyPoll"}, "fields": []
        }))
        .unwrap();
        let run = CaptureInvitation {
            source: Some(source),
            filter: Some("customer == \"c1\"".to_string()),
            ..invitation("s1", 10, 1_000_000, 60)
        };
        let captures = Arc::new(with_room());
        let s1 = captures.admit(&[run]).remove(0);
        assert!(
            captures.open(&s1),
            "the filter names a column the query has not been described to have yet"
        );

        captures.set_deployed(&deployed(&["orders"]));
        assert!(captures.open(&s1), "a deployment reading the source retired the Run");
        assert!(
            !captures.watching("orders"),
            "the deployment's records would fill the Run"
        );
    }

    /// A table of the files `paths`, each of two rows.
    fn lake(paths: &[&str]) -> crate::io::delta::source::tests::Lake {
        let mut lake = crate::io::delta::source::tests::Lake::new(serde_json::json!({}), &[]);
        for (at, path) in (0..).zip(paths) {
            let add = lake.rows(path, &[2 * at + 1, 2 * at + 2]);
            lake.commit(&[add]);
        }
        lake
    }

    /// Reads the columns of `lake`'s table with a source that declares `fields`, and gives what the leader is told.
    fn read_columns(
        lake: &crate::io::delta::source::tests::Lake,
        fields: serde_json::Value,
    ) -> crate::heartbeat::CaptureReport {
        let source: SourceDto = serde_json::from_value(serde_json::json!({
            "id": "log", "type": "delta", "location": "s3://b/t", "fields": fields
        }))
        .unwrap();
        let SourceKind::Delta(table) = crate::config_file::source_kind(&source) else {
            panic!("a Delta source reads a Delta table");
        };
        let table = TableSourceConfig {
            poll_interval: Duration::ZERO,
            ..table
        };
        let captures = Arc::new(with_room());
        let read = CaptureInvitation {
            source: Some(source.clone()),
            ..invitation("s1", 10, 1_000_000, 60)
        };
        let admitted = captures.admit(&[read]).remove(0);
        let cold = Cold {
            captures: &captures,
            admitted: &admitted,
            config: source,
        };
        let registry = Arc::new(crate::metrics::Metrics::new());
        let bank = crate::memory_bank::MemoryBank::new(0);
        run_table_capture_on(&cold, &registry, lake.log(table.clone()), table, &bank);
        captures.reports("w1").remove(0)
    }

    /// The columns come from the table and the rows from its files, so a file that does not read costs only its rows,
    /// and says why they are missing.
    #[test]
    fn read_columns_says_which_file_it_could_not_read() {
        let lake = lake(&["a.parquet", "gone.parquet"]);
        lake.delete("gone.parquet");
        let report = read_columns(&lake, serde_json::json!([]));
        let Some(CaptureEnd::Failed(why)) = &report.finished else {
            panic!("ended as {:?}", report.finished);
        };
        assert!(why.starts_with("gone.parquet could not be read"), "{why}");
        assert_eq!(report.sql.as_ref().unwrap().columns.len(), 2);
        assert_eq!(column(&report.batches, "id"), [1, 2]);
    }

    #[test]
    fn read_columns_reports_a_tables_columns_and_its_rows_and_ends() {
        let id = serde_json::json!([{"name": "id", "type": "i64"}]);
        // A column renamed since its field was declared: every column is read, so its author sees the new name.
        let renamed = serde_json::json!([{"name": "old_id", "type": "i64"}]);
        for (fields, read) in [
            (serde_json::json!([]), vec!["id", "body"]),
            (id, vec!["id"]),
            (renamed, vec!["id", "body"]),
        ] {
            let report = read_columns(&lake(&["a.parquet", "b.parquet"]), fields.clone());
            assert_eq!(report.finished, Some(CaptureEnd::Matches), "{fields}");
            let columns: Vec<_> = (report.sql.as_ref().unwrap().columns.iter())
                .map(|c| (c.name.as_str(), c.database_type.as_str(), c.suggested.as_str()))
                .collect();
            assert_eq!(columns, [("id", "long", "i64"), ("body", "string", "str")], "{fields}");
            assert_eq!(column(&report.batches, "id"), [1, 2, 3, 4], "{fields}");
            let captured: Vec<_> = (report.batches[0].columns.iter().map(|c| c.name.as_str()))
                .filter(|name| !name.starts_with("__source."))
                .collect();
            assert_eq!(captured, read, "{fields}");
        }
    }

    /// What a deployment taps is only what arrives now, so a capture that starts elsewhere reads the source itself
    /// where it is deployed: the deployment neither retires it nor fills it.
    #[test]
    fn a_capture_with_a_start_reads_its_source_where_it_is_deployed() {
        let captures = Arc::new(with_room());
        let from_earliest = CaptureInvitation {
            start: Some(crate::config_file::StartPositionDto::Earliest),
            ..invitation("s1", 10, 1_000_000, 60)
        };
        assert!(from_earliest.reads_source_itself());
        let s1 = captures.admit(&[from_earliest]).remove(0);
        assert!(!captures.watching("orders"), "the deployment's records would fill it");

        captures.set_deployed(&deployed(&["orders"]));
        assert!(captures.open(&s1), "a deployment reading the source retired it");
        tap(&captures, &records(0, &["now"]), &["now"]);
        assert!(held(&captures, "s1").is_empty(), "it took what the deployment read");
    }

    /// A cold driver sees its session let go at its next poll, and ends.
    #[test]
    fn a_cold_capture_ends_when_the_leader_stops_listing_it() {
        let captures = Arc::new(with_room());
        let mut inv = invitation("s1", 1_000_000, 1_000_000, 30);
        inv.source = Some(SourceDto {
            folder: None,
            id: "self".into(),
            kind: SourceKindDto::Metrics(MetricsSourceDto { bucket_seconds: 1 }),
        });
        let admitted = captures.admit(&[inv]).remove(0);

        let (tx, rx) = std::sync::mpsc::channel();
        let driving = captures.clone();
        std::thread::spawn(move || {
            let registry = Arc::new(crate::metrics::Metrics::new());
            run_cold_capture(&driving, &admitted, &registry, &Default::default());
            let _ = tx.send(());
        });

        std::thread::sleep(Duration::from_millis(100));
        captures.drop_unlisted(&HashSet::new());
        assert!(
            rx.recv_timeout(Duration::from_secs(3)).is_ok(),
            "the cold driver kept polling a session the leader let go"
        );
        assert!(!captures.holds("s1"));
    }

    /// A cold driver drives the admission it was started for. Once its session is let go the same id can be
    /// admitted again while the driver is still in a poll: its next look finds its own admission gone, and nothing
    /// it does -- a record, a failure -- reaches the new one.
    #[test]
    fn a_driver_of_a_session_let_go_never_drives_a_later_admission_of_it() {
        let captures = Arc::new(with_room());
        let first = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);
        captures.drop_unlisted(&HashSet::new());
        let second = captures.admit(&[invitation("s1", 10, 1_000_000, 60)]).remove(0);

        assert!(
            !captures.open(&first),
            "a driver let go of took a later admission for its own"
        );
        offer(&captures, &first, &records(0, &["one"]), &["one"]);
        captures.fail(&first, "polling failed");

        assert!(
            captures.open(&second),
            "the old driver's failure ended the later admission"
        );
        assert!(
            captures.reports("w1").iter().all(|r| rows(&r.batches) == 0),
            "the old driver's records reached the later admission"
        );
    }

    /// A cold logs capture the leader stops listing ends, and its end closes its queue.
    #[test]
    fn a_cold_logs_capture_closes_its_queue_when_the_leader_stops_listing_it() {
        let _taps = crate::logs::TAPS_LOCK.lock();

        let captures = Arc::new(with_room());
        let mut inv = invitation("s1", 10, 1_000_000, 30);
        inv.source = Some(SourceDto {
            folder: None,
            id: "own-logs".into(),
            kind: SourceKindDto::Logs(LogsSourceDto {
                min_level: Default::default(),
            }),
        });
        let admitted = captures.admit(&[inv]).remove(0);

        let (tx, rx) = std::sync::mpsc::channel();
        let driving = captures.clone();
        std::thread::spawn(move || {
            let registry = Arc::new(crate::metrics::Metrics::new());
            run_cold_capture(&driving, &admitted, &registry, &Default::default());
            let _ = tx.send(());
        });

        let opened = Instant::now();
        while crate::logs::taps_open() == 0 {
            assert!(
                opened.elapsed() < Duration::from_secs(5),
                "the cold capture never opened a queue"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        captures.drop_unlisted(&HashSet::new());
        assert!(
            rx.recv_timeout(Duration::from_secs(3)).is_ok(),
            "the cold driver kept polling a session the leader let go"
        );
        assert_eq!(crate::logs::taps_open(), 0, "the capture's end left its queue open");
    }
}
