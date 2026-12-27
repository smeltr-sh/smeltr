//! What the loader of a source, destination or cloud kind checks and converts with: the `check_*` and `to_*`
//! functions the kinds share, and the types they report through (`ItemErrors`, `ValidationError`). A loader imports
//! these from here; `load` keeps what loads a bundle as a whole: pipelines, routes, steps, lookups and ids.

pub(super) use std::collections::{BTreeMap, HashMap, HashSet};
pub(super) use std::time::Duration;

pub(super) use crate::core::column::DataType;
pub(super) use crate::format::encoding::Encoding;
pub(super) use crate::io::PAYLOAD_RESERVE;
pub(super) use crate::io::entra::IMDS_API_VERSION;
pub(super) use crate::io::framing::Framing;
pub(super) use crate::io::framing::{ByteOrder, Counts, LengthPrefix};
pub(super) use crate::io::line_breaker::{LineBreaker, PER_LINE};
pub(super) use crate::io::logs::LogsSourceConfig;
use crate::io::peers::Fingerprint;
pub(super) use crate::io::settings::{
    AccessKey, Acknowledgement, Address, AfterCommit, AssumedBy, AssumedRole, AwsSignIn, BulkAction, CatalogSignIn,
    Cloud, ConnectionLimits, DeltaDestinationConfig, DeltaTable, DestinationKind, Endpoint, EntraSignIn,
    HttpDestinationConfig, IcebergDestinationConfig, KafkaDelivery, KafkaDestinationConfig, KafkaProps, KafkaService,
    KafkaSourceConfig, ListPlace, ListStart, LogAnalyticsDestinationConfig, Newlines, ObjectFormat, ObjectQueue,
    ObjectSourceConfig, ObjectsDestinationConfig, OktaSignIn, OtlpDestinationConfig, PostgresDestinationConfig,
    PrometheusDestinationConfig, ReadWhen, RemoteWriteVersion, RequestBody, S3Access, SftpAccess, SftpCredential,
    SftpStore, SourceKind, SplunkHecDestinationConfig, StartPosition, StopPosition, Tls, Transport, UnityCatalogTable,
};
pub(super) use crate::io::trust::Side;
pub(super) use crate::metrics::MetricsSourceConfig;
pub(super) use crate::plan::config::{OtherKeys, Payload};
pub(super) use crate::plan::fields::{Signal, SourceMeta};

pub(super) use super::super::bytes;
pub(super) use super::super::dto::*;

mod entra;
mod files;
mod framing;
mod http;
mod kafka;

pub(crate) use entra::*;
pub(super) use files::*;
pub(crate) use framing::*;
pub(crate) use http::*;
pub(crate) use kafka::*;

/// One problem `validate` found, attributed to where it came from when it is known. A compile error carries the
/// pipeline and function step whose expression failed. A check on one source or destination carries that
/// item and, where one setting is wrong, its field. A problem that names no item and no pipeline keeps the whole worker
/// group from loading.
#[derive(Clone, Debug, PartialEq)]
pub struct ValidationError {
    pub pipeline: Option<String>,
    pub function: Option<crate::core::id::FunctionId>,
    /// `function`, resolved to the step's own string id through that pipeline's `step_ids`. Stable across a `call`
    /// step's inlining, where `function` alone is not.
    pub step: Option<String>,
    /// The eval assignment, by its position in the step's own list. See `CompileError::assignment_index`.
    pub assignment_index: Option<u32>,
    /// The item this is about, such as a source, a destination or a route.
    pub item: Option<ItemRef>,
    /// The setting this is about, by its name in the file: a key of `item`, or of the assignment. A key inside a map
    /// follows the map's name after a dot, as in `properties.security.protocol`.
    pub field: Option<&'static str>,
    /// The route's delivery rule this is about, by its position in the route's `deliver`. See `CompileError::rule`.
    pub rule: Option<u32>,
    /// The part of `field`'s text at fault. See `CompileError::span`.
    pub span: Option<crate::expr::ast::Span>,
    pub message: String,
}

impl From<String> for ValidationError {
    fn from(message: String) -> Self {
        ValidationError {
            pipeline: None,
            function: None,
            step: None,
            assignment_index: None,
            item: None,
            field: None,
            rule: None,
            span: None,
            message,
        }
    }
}

/// One item of a bundle section that is a list: the section's name in the file, and the item's id.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, schemars::JsonSchema)]
pub struct ItemRef {
    pub section: &'static str,
    pub id: String,
}

/// Where the checks on one item put what they find, so each error names the item and, through `at`, the field.
pub(super) struct ItemErrors<'a> {
    errors: &'a mut Vec<ValidationError>,
    item: ItemRef,
    field: Option<&'static str>,
}

impl<'a> ItemErrors<'a> {
    pub(super) fn new(errors: &'a mut Vec<ValidationError>, section: &'static str, id: &str) -> Self {
        ItemErrors {
            errors,
            item: ItemRef {
                section,
                id: id.to_string(),
            },
            field: None,
        }
    }

    /// A problem with the item as a whole, or after `at`, with one setting. `message` names the item, as the error
    /// bar shows it without its id.
    pub(super) fn push(&mut self, message: String) {
        debug_assert!(
            message.contains(&self.item.id),
            "{message:?} does not name {}",
            self.item.id
        );
        self.errors.push(ValidationError {
            field: self.field,
            ..ValidationError::about(self.item.section, &self.item.id, message)
        });
    }

    /// The same item's errors, about one of its settings.
    pub(super) fn at(&mut self, field: &'static str) -> ItemErrors<'_> {
        ItemErrors {
            errors: self.errors,
            item: self.item.clone(),
            field: Some(field),
        }
    }
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl ValidationError {
    /// A problem with item `id` of the bundle's `section`.
    pub(super) fn about(section: &'static str, id: &str, message: String) -> Self {
        let id = id.to_string();
        ValidationError {
            item: Some(ItemRef { section, id }),
            ..message.into()
        }
    }

    pub(crate) fn is_about(&self, section: &str, id: &str) -> bool {
        self.item.as_ref().is_some_and(|i| i.section == section && i.id == id)
    }

    /// Whether this is about pipeline `id` or a step of it.
    pub(crate) fn is_in_pipeline(&self, id: &str) -> bool {
        self.pipeline.as_deref() == Some(id) || self.is_about("pipelines", id)
    }

    /// Reads the message text alone, so callers that only ever cared what the problem said do not have to learn
    /// about attribution to keep asking.
    pub fn contains(&self, needle: &str) -> bool {
        self.message.contains(needle)
    }
}

/// The TLS `of` speaks, or `None` for a connector that says nothing about it. A receiver trusts no public root:
/// whom it admits is its authorities' say alone.
pub(super) fn to_tls(dto: &TlsDto, of: &str, side: Side) -> Option<Tls> {
    dto.is_set().then(|| Tls {
        of: of.to_string(),
        certificate: dto.certificate.as_deref().map(|c| c.trim().to_string()),
        authorities: dto.trusted_authorities.clone(),
        trust_public: side != Side::Server && dto.trust_public != Some(false),
        side,
        // What does not read was refused at save.
        peers: crate::io::settings::Peers {
            fingerprints: (dto.trusted_fingerprints.iter())
                .filter_map(|f| Fingerprint::parse(f).ok())
                .collect(),
            sender_names: Vec::new(),
        },
    })
}

/// The database a connection of `kind` reaches, from its connection settings alone.
pub(super) fn sql_database(sql: &SqlConnectionDto, kind: SqlKind) -> crate::io::settings::SqlDatabase {
    let (host, port, database, user) = (
        sql.host.trim().to_string(),
        sql.port(kind),
        sql.database.trim().to_string(),
        sql.user.trim().to_string(),
    );
    let password = sql.password.as_ref().map(to_secret_ref);
    let encrypted = match sql.encrypted {
        SqlTlsDto::Require => crate::io::sql_connection::Encrypted::Require,
        SqlTlsDto::Disable => crate::io::sql_connection::Encrypted::Disable,
    };
    match kind {
        SqlKind::Postgres => crate::io::settings::SqlDatabase::Postgres(crate::io::postgres::PostgresConnection {
            host,
            port,
            database,
            user,
            password,
            encrypted,
        }),
        SqlKind::MySql => crate::io::settings::SqlDatabase::MySql(crate::io::mysql::MySqlConnection {
            host,
            port,
            database,
            user,
            password,
            encrypted,
        }),
    }
}

/// Refuses a connection that names no host, database or user, port 0, or `tls`, its TLS settings, with TLS turned
/// off. `what` names its source or destination, and `database` says what the database is for.
pub(super) fn check_sql_connection(
    sql: &SqlConnectionDto,
    tls: &TlsDto,
    what: &str,
    database: &str,
    errors: &mut ItemErrors<'_>,
) {
    let SqlConnectionDto {
        host,
        port,
        database: name,
        user,
        encrypted,
        password: _,
    } = sql;
    if tls.is_set() && *encrypted == SqlTlsDto::Disable {
        errors.at("certificate").push(format!(
            "{what} sets TLS and turns it off, so nothing its certificate or trusted authorities say would be \
                     used. Set `TLS` to \"require\", or take them off it"
        ));
    }
    for (field, value, names) in [
        ("host", host, "the database server's host name or address"),
        ("database", name, database),
        ("user", user, "the user it connects as"),
    ] {
        if value.trim().is_empty() {
            errors
                .at(field)
                .push(format!("{what} names no `{field}`; give {names}"));
        }
    }
    if *port == Some(0) {
        errors
            .at("port")
            .push(format!("{what} connects to port 0; give the server's `port`"));
    }
}

pub(super) fn check_stall_after(t: StallAfter, id: &str, errors: &mut ItemErrors<'_>) {
    if t.0 < StallAfter::MIN || t.0 > StallAfter::MAX {
        errors.at("stallAfterSecs").push(format!(
            "destination {id:?} sets a stall threshold of {}s; it must be between {} and {}.",
            t.0,
            StallAfter::MIN,
            StallAfter::MAX
        ));
    }
}

/// A listing source of `queue`. Nothing hides a listed object, so its visibility is the queue kinds' default.
pub(super) fn listed(queue: ObjectQueue, framing: &FramingSettingsDto) -> SourceKind {
    SourceKind::Objects(ObjectSourceConfig {
        queue,
        framing: to_framing(framing, FramingDto::Lines),
        avro: None,
        visibility: Duration::from_secs(VisibilitySecs::DEFAULT),
    })
}

/// The longest ack deadline Pub/Sub takes, in seconds.
pub(super) const ACK_DEADLINE_MAX: u64 = 600;

/// Refuses an optional setting that is given but empty. `what` names the connector, `field` the setting and `label`
/// its name on the form.
pub(super) fn check_not_blank(
    value: Option<&str>,
    field: &'static str,
    label: &str,
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    if value.is_some_and(|v| v.trim().is_empty()) {
        errors
            .at(field)
            .push(format!("{what} has an empty `{label}`; name one, or leave it out"));
    }
}

pub(super) fn to_secret_ref(dto: &crate::config_file::dto::SecretRefDto) -> crate::io::settings::SecretRef {
    use crate::config_file::dto::SecretRefDto;
    match dto {
        SecretRefDto::WorkerLocal(var) => crate::io::settings::SecretRef::WorkerLocal(var.clone()),
        SecretRefDto::LeaderStored(l) => crate::io::settings::SecretRef::LeaderStored {
            name: l.secret.clone(),
            version: l.version,
        },
    }
}

// -- TLS --------------------------------------------------------------------

/// Refuses `pem` unless it holds certificates and nothing else. Read with the same library that will present
/// them, so a save cannot accept PEM the connector would go on to refuse.
///
/// Every PEM section, not `CertificateDer`'s own iterator: that one selects certificate sections rather than
/// proving there is nothing else, so a certificate beside a CSR or a public key would pass it silently.
///
/// Each section's DER is parsed as X.509, not just labeled `CERTIFICATE`: a `CERTIFICATE` section wrapping
/// malformed or truncated DER passes the label check and only surfaces at the TLS handshake, in a chain member
/// `io::trust::refuse_unless_usable` never reads (it looks at the leaf alone) or in an authorities bundle
/// nothing else here reads at all.
pub(super) fn refuse_unless_certificates(pem: &str) -> Result<(), String> {
    use rustls::pki_types::pem::{PemObject, SectionKind};

    if pem.contains("PRIVATE KEY") {
        return Err("it holds a private key".to_string());
    }
    let mut certificates = 0;
    for section in <(SectionKind, Vec<u8>)>::pem_slice_iter(pem.as_bytes()) {
        let (kind, der) = section.map_err(|e| format!("{e}"))?;
        if kind != SectionKind::Certificate {
            return Err(format!("it holds a {kind:?} section, not a certificate"));
        }
        let (remainder, _) = x509_parser::parse_x509_certificate(&der)
            .map_err(|e| format!("it holds a certificate that is not one this can read: {e}"))?;
        if !remainder.is_empty() {
            return Err("it holds a certificate followed by bytes that are not one".to_string());
        }
        certificates += 1;
    }
    if certificates == 0 {
        return Err("it holds no certificate".to_string());
    }
    Ok(())
}

/// What `dto` says of a receiver's connections.
pub(super) fn to_connection_limits(dto: &ConnectionLimitsDto) -> crate::io::settings::ConnectionLimits {
    let size = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
    crate::io::settings::ConnectionLimits {
        max: dto.max_connections.map(size),
        per_sender: dto.max_connections_per_sender.map(size),
        idle: dto.idle_timeout_secs.map(std::time::Duration::from_secs),
    }
}

/// Checks what a connector's TLS settings say, before anything reads them: a certificate named by name, authorities
/// that are certificates, and a trust setting that leaves something to verify a far end against.
pub(super) fn check_tls(tls: &TlsDto, what: &str, errors: &mut ItemErrors<'_>) {
    if tls.certificate.as_deref().is_some_and(|c| c.trim().is_empty()) {
        errors.at("certificate").push(format!(
            "{what} names a `certificate` by a blank name. Choose one from the list"
        ));
    }
    let trusts = tls.trusted_authorities.is_some() || !tls.trusted_fingerprints.is_empty();
    if tls.certificate.is_none() && !trusts && tls.trust_public == Some(true) {
        errors.at("trustPublic").push(format!(
            "{what} names no certificate, trusted authorities or trusted fingerprints, so trust public roots changes \
             nothing. Give one of them, or leave trust public roots at its default"
        ));
    }
    if tls.trust_public == Some(false) && !trusts {
        errors.at("trustPublic").push(format!(
            "{what} trusts no public root and names no trusted authority or fingerprint, so nothing it connects to \
             could be verified. Give its trusted authorities or trusted fingerprints, or trust public roots"
        ));
    }
    if let Some(authorities) = &tls.trusted_authorities
        && let Err(why) = refuse_unless_certificates(authorities)
    {
        errors.at("trustedAuthorities").push(format!(
            "{what} trusts what is not a certificate authority: {why}. Leave it out to verify a far end against \
             the public roots"
        ));
    }
    for fingerprint in &tls.trusted_fingerprints {
        if let Err(why) = Fingerprint::parse(fingerprint) {
            errors.at("trustedFingerprints").push(format!(
                "{what} trusts {fingerprint:?}, which is not a fingerprint: {why}. Write one as sha-256:AB:CD:…"
            ));
        }
    }
}

/// Refuses trusted fingerprints on a connector whose client library checks a server's certificate itself, by its
/// roots alone.
pub(super) fn check_no_fingerprints(tls: &TlsDto, what: &str, errors: &mut ItemErrors<'_>) {
    if !tls.trusted_fingerprints.is_empty() {
        errors.at("trustedFingerprints").push(format!(
            "{what} names trusted fingerprints, which Kafka and MySQL connections cannot check. Paste its trusted \
             authorities instead"
        ));
    }
}

/// Refuses TLS settings on a connector reached at `urls` of which none negotiates TLS: nothing they say would be
/// used. A blank address is refused on its own.
pub(super) fn check_tls_reaches(tls: &TlsDto, urls: &[(&'static str, &str)], what: &str, errors: &mut ItemErrors<'_>) {
    let https = |url: &str| url.trim().to_ascii_lowercase().starts_with("https://");
    if tls.is_set()
        && let Some((field, url)) = urls.first()
        && !url.trim().is_empty()
        && !urls.iter().any(|(_, url)| https(url))
    {
        errors.at(field).push(format!(
            "{what} sets TLS and is reached over {url:?}, which does not negotiate TLS, so nothing its certificate or \
             trusted authorities say would be used. Give it an https:// URL, or take them off it"
        ));
    }
}

/// Refuses how a source reads its payloads where it does not hold: a stream's Avro read without a registry, an
/// encoding or a framing beside Avro, fields that declare no record, and a registry or fields where the source reads
/// no Avro.
pub(super) fn check_read(kind: &SourceKindDto, id: &str, errors: &mut ItemErrors<'_>) {
    use crate::config_file::dto::SourceFormatDto;
    let Some(read) = kind.read() else { return };
    let what = format!("source {id:?}");
    let stream = matches!(kind, SourceKindDto::Kafka(_) | SourceKindDto::EventHubs(_));
    let framing = kind.framing();
    if let Some(registry) = kind.schema_registry() {
        check_registry(registry, &what, errors);
    }
    let Some(SourceFormatDto::Avro) = read.format else {
        if kind.schema_registry().is_some() {
            errors.at("schemaRegistry").push(format!(
                "{what} names a `schema registry` but reads no Avro; set `format` to \"avro\""
            ));
        }
        if !read.fields.is_empty() {
            errors.at("fields").push(format!(
                "{what} declares fields but reads no Avro; set `format` to \"avro\""
            ));
        }
        return;
    };
    if stream && kind.schema_registry().is_none() {
        errors.at("schemaRegistry.url").push(format!(
            "{what} reads Avro, which a stream frames with its schema's id in a schema registry, but names none"
        ));
    }
    if kind.encoding() != Encoding::default() {
        errors.at("encoding").push(format!(
            "{what} reads Avro, whose strings are UTF-8; leave `encoding` at {:?}",
            EncodingLabel::DEFAULT
        ));
    }
    if framing.is_some_and(|f| f.framing_or(FramingDto::Lines) != FramingDto::Lines || f.line_breaker.is_some()) {
        errors.at("framing").push(format!(
            "{what} reads Avro container files, each its own records; remove `framing` and `line breaker`"
        ));
    }
    if let Err(why) = SqlFieldDto::open_meta(crate::plan::fields::SourceMeta::NONE, &read.fields) {
        errors.at("fields").push(format!("{what}: {why}"));
    }
}

/// The most a Log Analytics destination's request may carry, before compression: the most the Logs Ingestion API takes
/// in one call.
pub(super) const LOG_ANALYTICS_MAX_REQUEST_BYTES: usize = 1024 * 1024;

pub(super) fn blank(v: &str) -> bool {
    v.trim().is_empty()
}

/// Every field with no workable default, and every bounded value. About emptiness and range, not reachability: a broker
/// that is down is a runtime concern, or a restart would depend on everything else being up. Whitespace counts as
/// empty.
pub(super) fn required_fields(file: &FileConfig, attributed: &mut Vec<ValidationError>) {
    check_receiver_ports(file, attributed);

    let with_tls = (file
        .sources
        .iter()
        .filter_map(|s| Some(("sources", "source", &s.id, s.tls()?))))
    .chain(
        file.destinations
            .iter()
            .filter_map(|d| Some(("destinations", "destination", &d.id, d.tls()?))),
    );
    for (section, what, id, tls) in with_tls {
        check_tls(
            &tls,
            &format!("{what} {id:?}"),
            &mut ItemErrors::new(attributed, section, id),
        );
    }

    // A credential that names nothing is refused here, or it surfaces only when a worker fails to look it up.
    let named = (file.sources.iter().map(|s| ("sources", "source", &s.id, s.secrets()))).chain(
        file.destinations
            .iter()
            .map(|d| ("destinations", "destination", &d.id, d.secrets())),
    );
    for (section, what, id, secrets) in named {
        let errors = &mut ItemErrors::new(attributed, section, id);
        let mut fields: Vec<_> = secrets
            .iter()
            .filter(|(_, r)| blank(r.name()))
            .map(|(f, _)| *f)
            .collect();
        fields.dedup();
        for field in fields {
            errors.at(field).push(format!(
                "{what} {id:?} names a credential by a blank name. Name the environment variable or leader secret \
                 holding it"
            ));
        }
    }

    check_group_topics(file, attributed);

    let addressed = (file.sources.iter().map(|s| ("sources", "source", &s.id, s.urls()))).chain(
        file.destinations
            .iter()
            .map(|d| ("destinations", "destination", &d.id, d.urls())),
    );
    for (section, what, id, urls) in addressed {
        let errors = &mut ItemErrors::new(attributed, section, id);
        for (field, url) in urls {
            check_web_url(url, field, &format!("{what} {id:?}"), errors);
        }
    }

    for s in &file.sources {
        let errors = &mut ItemErrors::new(attributed, "sources", &s.id);
        check_read(&s.kind, &s.id, errors);
        s.kind.spec().check(s, errors);
    }

    for d in &file.destinations {
        let errors = &mut ItemErrors::new(attributed, "destinations", &d.id);
        d.kind.spec().check(d, errors);
    }
    for p in &file.pipelines {
        eval_assignments(&p.steps, p, &blank, attributed);
    }
}

/// An eval assignment writes `target` from `expr`, so neither is optional: a blank target names a
/// column nothing can read back, and a blank expression has nothing to compute. Steps nest, so this
/// walks `if` branches too.
///
/// Attributed to the assignment's row and field, so the editor puts the message on the box that is blank.
pub(super) fn eval_assignments(
    steps: &[StepDto],
    pipeline: &PipelineDto,
    blank: &impl Fn(&str) -> bool,
    errors: &mut Vec<ValidationError>,
) {
    for step in steps {
        match step {
            StepDto::If { then, r#else, .. } => {
                eval_assignments(then, pipeline, blank, errors);
                eval_assignments(r#else, pipeline, blank, errors);
            }
            StepDto::Eval { id, assignments, .. } => {
                for (index, a) in assignments.iter().enumerate() {
                    let at = |field, message| ValidationError {
                        pipeline: Some(pipeline.id.clone()),
                        step: Some(id.clone()),
                        assignment_index: Some(index as u32),
                        field: Some(field),
                        ..ValidationError::from(message)
                    };
                    if blank(&a.target) {
                        errors.push(at(
                            "target",
                            format!(
                                "pipeline {:?}, step {id:?}: an assignment has no target field. \
                                 Name the field it writes, or remove the assignment",
                                pipeline.name
                            ),
                        ));
                    }
                    if blank(&a.expr) {
                        // Naming a target that is itself blank would read as `assignment to ""`.
                        let which = match blank(&a.target) {
                            true => "an assignment".to_string(),
                            false => format!("the assignment to {:?}", a.target),
                        };
                        errors.push(at(
                            "expr",
                            format!(
                                "pipeline {:?}, step {id:?}: {which} has no expression. Give it \
                                 one, or remove the assignment",
                                pipeline.name
                            ),
                        ));
                    }
                }
            }
            _ => {}
        }
    }
}

/// A destination's `field` is read only by formats `"text"` and `"bytes"`, and names a field when it is there.
pub(super) fn check_field(id: &str, reads_field: bool, field: &Option<String>, errors: &mut ItemErrors<'_>) {
    match field {
        Some(_) if !reads_field => errors.at("field").push(format!(
            "destination {id:?} names a field, which only the \"text\" and \"bytes\" formats read"
        )),
        Some(field) if field.trim().is_empty() => errors.at("field").push(format!(
            "destination {id:?} has an empty field; name one, or leave it out"
        )),
        _ => {}
    }
}

/// Refuses `otherKeys` and `otherKeysColumn` on a destination that does not write the route's record type, a column
/// named when the other keys are dropped, and a column name that is blank or starts with `__`: no name that starts
/// with `__` is ever written.
pub(super) fn check_other_keys(
    id: &str,
    writes_record: bool,
    other_keys: Option<OtherKeysDto>,
    column: &Option<String>,
    errors: &mut ItemErrors<'_>,
) {
    let what = format!("destination {id:?}");
    if !writes_record {
        if other_keys.is_some() || column.is_some() {
            let at = if other_keys.is_some() {
                "otherKeys"
            } else {
                "otherKeysColumn"
            };
            errors.at(at).push(format!(
                "{what} names other keys, which only a format that writes the record type reads: \"parquet\", \"avro\" or \"csv\""
            ));
        }
        return;
    }
    match (other_keys, column.as_deref().map(str::trim)) {
        (Some(OtherKeysDto::Drop), Some(_)) => errors.at("otherKeysColumn").push(format!(
            "{what} names a column for its other keys, and drops them; leave `column name` out, or set `other keys` to \"column\""
        )),
        (Some(OtherKeysDto::Each), Some(_)) => errors.at("otherKeysColumn").push(format!(
            "{what} sets `other keys` to \"each\", which writes a column for each key, and names a column for them; leave `column name` out, or set `other keys` to \"column\""
        )),
        (_, Some("")) => errors.at("otherKeysColumn").push(format!(
            "{what} has an empty `column name`; name one, or leave it out for `{}`",
            OtherKeys::COLUMN
        )),
        (_, Some(name)) if name.starts_with("__") => errors.at("otherKeysColumn").push(format!(
            "{what} names the column {name:?} for its other keys, and a name that starts with __ is never written"
        )),
        _ => {}
    }
}

/// What `otherKeys` and `otherKeysColumn` name; with neither set, one column named `rest`.
pub(super) fn to_other_keys(other_keys: Option<OtherKeysDto>, column: &Option<String>) -> OtherKeys {
    match other_keys {
        Some(OtherKeysDto::Drop) => OtherKeys::Drop,
        Some(OtherKeysDto::Each) => OtherKeys::Each,
        None | Some(OtherKeysDto::Column) => match column {
            Some(name) => OtherKeys::Column(name.trim().into()),
            None => OtherKeys::default(),
        },
    }
}

/// What a Kafka, Splunk or HTTP destination's `format` writes of each row.
pub(super) fn to_payload(format: FormatDto, field: &Option<String>) -> Payload {
    match format {
        // An Avro destination writes its record by its own encoder, which `KafkaDestinationConfig::avro` holds.
        FormatDto::Json | FormatDto::Avro => Payload::Record,
        FormatDto::Text => Payload::text(&text_field(field)),
        FormatDto::Bytes => Payload::bytes(&bytes_field(field)),
    }
}

/// The field format `"text"` writes: `_raw` unless one is named.
pub(super) fn text_field(field: &Option<String>) -> String {
    field.clone().unwrap_or_else(|| "_raw".to_string())
}

/// The field format `"bytes"` writes: `__source.bytes` unless one is named.
pub(super) fn bytes_field(field: &Option<String>) -> String {
    field
        .clone()
        .unwrap_or_else(|| crate::plan::fields::SOURCE_BYTES.to_string())
}

/// Refuses two receivers on one port: every worker of the group binds each, and the second bind would fail on every
/// one of them. OTLP receivers of different signals share one, as an exporter sends every signal to one port, so they
/// serve it alike: on one address, under one certificate. A TCP port and a UDP port are two ports, whatever their number.
pub(super) fn check_receiver_ports(file: &FileConfig, attributed: &mut Vec<ValidationError>) {
    let mut by_port: std::collections::BTreeMap<(Transport, u16), Vec<&SourceDto>> = std::collections::BTreeMap::new();
    for s in &file.sources {
        let Some(port) = s.kind.receiver_port().filter(|p| *p != 0) else {
            continue;
        };
        let on_port = by_port.entry((s.kind.receiver_transport(), port)).or_default();
        let why = match (on_port.first(), &s.kind) {
            (None, _) => None,
            (
                Some(
                    first @ SourceDto {
                        kind:
                            SourceKindDto::OtlpReceiver(OtlpReceiverSourceDto {
                                tls: theirs,
                                connections: their_limits,
                                ..
                            }),
                        ..
                    },
                ),
                SourceKindDto::OtlpReceiver(OtlpReceiverSourceDto {
                    tls,
                    kind: OtlpReceiverDto { signal, .. },
                    connections,
                    ..
                }),
            ) => {
                let same = |o: &SourceDto| matches!(&o.kind, SourceKindDto::OtlpReceiver(OtlpReceiverSourceDto { kind: OtlpReceiverDto { signal: other, .. }, .. }) if other == signal);
                if let Some(taken) = on_port.iter().find(|o| same(o)) {
                    Some(format!(
                        "source {:?} takes {} on port {port}, which source {:?} already does; an export of \
                         one signal reaches one receiver, so give it another port",
                        s.id,
                        signal.name(),
                        taken.id
                    ))
                } else if tls != theirs {
                    Some(format!(
                        "source {:?} shares port {port} with source {:?}, which serves it; give both the same \
                         certificate and trusted authorities, or this one another port",
                        s.id, first.id
                    ))
                } else if to_connection_limits(connections) != to_connection_limits(their_limits) {
                    Some(format!(
                        "source {:?} shares port {port} with source {:?}, which serves it; give both the same \
                         `max connections`, `max connections per sender` and `idle timeout seconds`, or this one \
                         another port",
                        s.id, first.id
                    ))
                } else {
                    None
                }
            }
            (Some(first), _) => Some(format!(
                "source {:?} listens on port {port}, which source {:?} already does; every worker binds both, so \
                 give each its own port",
                s.id, first.id
            )),
        };
        if let Some(why) = why {
            ItemErrors::new(attributed, "sources", &s.id).at("port").push(why);
        }
        on_port.push(s);
    }
}

/// Checks that a destination's `compressionLevel` is one its codec takes where `by` compresses
/// (`CompressionDto::levels`).
pub(super) fn check_compression_level(
    id: &str,
    compression: CompressionDto,
    level: Option<u8>,
    by: Compressor,
    errors: &mut ItemErrors<'_>,
) {
    let Some(level) = level else { return };
    let codec = compression.to_plan(None, by).as_property();
    match compression.levels(by) {
        Some((levels, _)) if levels.contains(&level) => {}
        Some((levels, _)) => errors.at("compressionLevel").push(format!(
            "destination {id:?} compresses with {codec} at level {level}; {codec} takes levels {} to {}",
            levels.start(),
            levels.end()
        )),
        None => errors.at("compressionLevel").push(format!(
            "destination {id:?} sets a compression level, which {codec} does not take"
        )),
    }
}

impl<const GZIP_BY_DEFAULT: bool> RequestCompressionDto<GZIP_BY_DEFAULT> {
    /// Refuses a codec other than none or gzip, and a level gzip does not take.
    pub(super) fn check(&self, id: &str, errors: &mut ItemErrors<'_>) {
        let Self {
            compression,
            compression_level,
        } = self;
        if !matches!(compression, CompressionDto::None | CompressionDto::Gzip) {
            errors.at("compression").push(format!(
                "destination {id:?} compresses with {compression:?}; set `compression` to none or gzip"
            ));
        }
        check_compression_level(id, *compression, *compression_level, Compressor::Smeltr, errors);
    }

    /// The gzip level each request is sent at, or `None` to send it plain. [`Self::check`] has passed.
    pub(super) fn gzip(&self) -> Option<crate::io::settings::IgzipLevel> {
        use crate::io::settings::{Compression, GzipLevel};
        match self.compression.to_plan(self.compression_level, Compressor::Smeltr) {
            Compression::Gzip(GzipLevel::Igzip(level)) => Some(level),
            Compression::None => None,
            other => unreachable!("check refused a request compressed with {other:?}"),
        }
    }
}
