//! The level each log line is kept at, which can change while the process runs.
//!
//! A line has a class and a type, and a service when it talks to one (`docs/architecture/observability.md`). An
//! override names a class and a type, a service, or a class. A line is kept at the first of these that names it, in
//! that order, then at the default.

use crate::sync::RwLock;
use std::collections::BTreeMap;

use tracing::Level;

/// What lines are kept at: `default` for every line no override names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Levels {
    pub(crate) default: Level,
    /// By class, then type.
    pub(crate) types: BTreeMap<String, BTreeMap<String, Level>>,
    pub(crate) services: BTreeMap<String, Level>,
    pub(crate) classes: BTreeMap<String, Level>,
}

impl Levels {
    /// Every line at `default`.
    pub(crate) const fn at(default: Level) -> Levels {
        Levels {
            default,
            types: BTreeMap::new(),
            services: BTreeMap::new(),
            classes: BTreeMap::new(),
        }
    }

    /// The level a line of `class` and `kind` is kept at, from code that talks to `service`. A library's line said
    /// outside any span of ours has no class.
    pub(crate) fn kept_at(&self, class: Option<&str>, kind: &str, service: Option<&str>) -> Level {
        let by_type = class.and_then(|c| self.types.get(c)).and_then(|types| types.get(kind));
        let by_service = || service.and_then(|s| self.services.get(s));
        let by_class = || class.and_then(|c| self.classes.get(c));
        by_type
            .or_else(by_service)
            .or_else(by_class)
            .copied()
            .unwrap_or(self.default)
    }

    /// The most any line is kept at.
    fn most(&self) -> Level {
        self.types
            .values()
            .flat_map(BTreeMap::values)
            .chain(self.services.values())
            .chain(self.classes.values())
            .copied()
            .fold(self.default, Level::max)
    }
}

/// Every class a line of smeltr's is in, for whoever chooses one to turn up.
pub(crate) const CLASSES: &[&str] = &[
    "sources",
    "destinations",
    "pipelines",
    "deploy",
    "heartbeats",
    "enrollment",
    "certificates",
    "git",
    "captures",
    "status",
    "alerts",
    "api",
    "accounts",
    "secrets",
    "store",
    "logs",
    "processes",
    "updates",
];

/// Whether `kind` can be a line's type: snake_case, which starts with a letter and has no empty word.
pub(crate) fn is_type(kind: &str) -> bool {
    kind.starts_with(|c: char| c.is_ascii_lowercase())
        && kind.split('_').all(|word| !word.is_empty())
        && kind
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Where a line is said, and the outside service the code there talks to: a module, or a library that names itself.
/// A module's own modules are in it.
const SERVICES: &[(&str, &str)] = &[
    ("smeltr::io::kafka", "kafka"),
    ("librdkafka", "kafka"),
    ("smeltr::io::elastic_receiver", "elasticReceiver"),
    ("smeltr::io::elastic", "elasticsearch"),
    ("smeltr::io::elastic_mapping", "elasticsearch"),
    ("smeltr::io::elastic_nodes", "elasticsearch"),
    ("smeltr::io::elastic_templates", "elasticsearch"),
    ("smeltr::io::iceberg", "iceberg"),
    ("smeltr::io::delta", "delta"),
    ("smeltr::io::files", "files"),
    ("smeltr::io::sftp", "sftp"),
    ("smeltr::io::sql_source", "sql"),
    ("smeltr::io::mysql", "sql"),
    ("smeltr::io::pubsub", "gcsPubSub"),
    ("smeltr::io::storage_queue", "azureBlobQueue"),
    ("smeltr::io::s2s_receiver", "s2sReceiver"),
    ("smeltr::io::s2s", "s2sReceiver"),
    ("smeltr::io::hec", "hecReceiver"),
    ("smeltr::io::otlp::export", "otlp"),
    ("smeltr::io::otlp", "otlpReceiver"),
    ("smeltr::io::prometheus", "prometheusReceiver"),
    ("smeltr::io::sqs", "s3Sqs"),
    ("smeltr::io::postgres", "sql"),
    ("smeltr::io::sql", "sql"),
    ("smeltr::io::http_api", "httpApi"),
    ("smeltr::io::splunk", "splunkHec"),
    ("smeltr::io::okta", "oktaLogs"),
    ("smeltr::io::remote_write", "prometheus"),
    ("smeltr::leader::acme", "acme"),
    ("smeltr::leader::acme_dns", "acme"),
    ("smeltr::leader::api::acme", "acme"),
    ("smeltr::leader::oidc", "oidc"),
    ("smeltr::leader::api::oidc", "oidc"),
    ("smeltr::leader::remote", "gitRemote"),
];

/// The service a line said at `origin` talks to: its module path, or a library's own name.
pub(crate) fn service(origin: &str) -> Option<&'static str> {
    SERVICES
        .iter()
        .find(|(at, _)| {
            origin
                .strip_prefix(at)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
        })
        .map(|(_, service)| *service)
}

/// Every service a line can name, each once.
pub(crate) fn services() -> Vec<&'static str> {
    let mut all: Vec<&str> = SERVICES.iter().map(|(_, s)| *s).collect();
    all.sort_unstable();
    all.dedup();
    all
}

static LEVELS: RwLock<Levels> = RwLock::new(Levels::at(Level::INFO));

/// The level a line of `class` and `kind` from code that talks to `service` is kept at now.
pub(crate) fn kept_at(class: Option<&str>, kind: &str, service: Option<&str>) -> Level {
    LEVELS.read().kept_at(class, kind, service)
}

/// Whether a line of `class` and `kind` from code that talks to `service`, said at `level`, is kept now.
pub(crate) fn keeps(level: Level, class: Option<&str>, kind: &str, service: Option<&str>) -> bool {
    level <= super::max_level() && level <= kept_at(class, kind, service)
}

/// Keep lines at `levels` from now on. Every call site is asked again, so one that was off costs nothing until an
/// override that names it is turned up, and one turned down costs nothing again at once.
pub(crate) fn set(levels: Levels) {
    let most = levels.most();
    {
        let mut held = LEVELS.write();
        if *held == levels {
            return;
        }
        *held = levels;
    }
    super::MAX_LEVEL.store(super::level_ord(most), std::sync::atomic::Ordering::Relaxed);
    tracing_log::log::set_max_level(super::as_log_filter(super::layer::facade_ceiling(most)));
    tracing::callsite::rebuild_interest_cache();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_talks_to_the_service_its_module_is_listed_for() {
        assert_eq!(service("smeltr::io::kafka"), Some("kafka"));
        assert_eq!(service("smeltr::io::kafka::client"), Some("kafka"));
        assert_eq!(service("librdkafka"), Some("kafka"));
        assert_eq!(service("smeltr::io::elastic_receiver"), Some("elasticReceiver"));
        assert_eq!(service("smeltr::io::elastic"), Some("elasticsearch"));
        assert_eq!(service("smeltr::leader::remote"), Some("gitRemote"));
        assert_eq!(service("smeltr::leader::store"), None);
        assert_eq!(service("smeltr::io::kafkaesque"), None);
    }

    /// Every module under `src/io` names the service it talks to, is shared by several, or talks to none, so a new
    /// one is placed rather than left without a service.
    #[test]
    fn every_io_module_is_placed() {
        // Each serves several services, which its module path cannot tell apart, so its lines name none.
        const SHARED: &[&str] = &[
            "api",
            "app_sign_in",
            "client_credentials",
            "connections",
            "discovery",
            "entra",
            "framing",
            "http",
            "http_post",
            "listing",
            "oauth",
            "object_source",
            "objects",
            "raw",
            "receiver",
            "roles_anywhere",
            "socket_receiver",
            "sql_connection",
            "table_source",
            "vended",
        ];
        // Each talks to no outside service.
        const NONE: &[&str] = &[
            "arn",
            "arrow_values",
            "avro",
            "batch_wait",
            "chunk",
            "columns",
            "compact",
            "csv",
            "forms",
            "gzip",
            "ledger",
            "line_breaker",
            "lines",
            "logs",
            "other_keys",
            "pacer",
            "parquet",
            "parquet_variant",
            "pending",
            "pipelined",
            "reads",
            "secrets",
            "senders",
            "settings",
            "sketch",
            "sort",
            "stored",
            "table",
            "trust",
            "values",
            "writers",
        ];
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/io");
        let mut unplaced = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let Some(module) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if module == "mod" || path.extension().is_some_and(|e| e != "rs") {
                continue;
            }
            let listed = service(&format!("smeltr::io::{module}")).is_some();
            let placed = [listed, SHARED.contains(&module), NONE.contains(&module)];
            if placed.iter().filter(|&&p| p).count() != 1 {
                unplaced.push(module.to_string());
            }
        }
        unplaced.sort();
        unplaced.dedup();
        assert!(
            unplaced.is_empty(),
            "modules under src/io placed on no list, or on two: {unplaced:?}"
        );
    }

    /// Each class and type a line names is checked against [`CLASSES`], and each type is snake_case, so a line in a
    /// class nobody can choose does not compile past this test. A line of ours names its type in `name:`.
    #[test]
    fn every_line_names_a_listed_class_and_a_type() {
        fn walk(dir: &std::path::Path, found: &mut Vec<String>) {
            // A line's class and type, or a span's class, which takes its name as its sentence.
            let line = regex::Regex::new(r#"(name: "([^"]*)",\s*)?target(: | = )"([^"]*)"\s*[,)]"#).unwrap();
            let span = regex::Regex::new(r"(_span!\(\s*(parent: [^,]+,\s*)?|instrument\([^)]*)$").unwrap();
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, found);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let text = std::fs::read_to_string(&path).unwrap();
                    for named in line.captures_iter(&text) {
                        let class = &named[4];
                        let at = named.get(0).unwrap().start();
                        let is_span = span.is_match(&text[at.saturating_sub(200)..at]);
                        // A library's target: librdkafka's, or one said in a test of the layer.
                        if class == "test" || class.is_empty() || super::super::layer::is_library(class) {
                            continue;
                        }
                        if !CLASSES.contains(&class) {
                            found.push(format!("{}: class {class}", path.display()));
                        }
                        match named.get(2) {
                            Some(kind) if !is_type(kind.as_str()) => {
                                found.push(format!("{}: type {}", path.display(), kind.as_str()))
                            }
                            None if !is_span => found.push(format!("{}: {class} has no type", path.display())),
                            _ => {}
                        }
                    }
                }
            }
        }
        let mut found = Vec::new();
        walk(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut found,
        );
        assert!(found.is_empty(), "lines that cannot be chosen:\n{}", found.join("\n"));
    }

    #[test]
    fn a_line_is_kept_at_the_first_override_that_names_it() {
        let mut levels = Levels::at(Level::INFO);
        levels.classes.insert("sources".into(), Level::TRACE);
        levels.services.insert("kafka".into(), Level::DEBUG);
        levels
            .types
            .entry("sources".into())
            .or_default()
            .insert("assigned".into(), Level::WARN);
        assert_eq!(levels.kept_at(Some("sources"), "assigned", Some("kafka")), Level::WARN);
        assert_eq!(
            levels.kept_at(Some("sources"), "poll_failed", Some("kafka")),
            Level::DEBUG
        );
        assert_eq!(levels.kept_at(Some("sources"), "poll_failed", None), Level::TRACE);
        assert_eq!(levels.kept_at(Some("store"), "statement_ran", None), Level::INFO);
        assert_eq!(levels.kept_at(None, "ureq", None), Level::INFO);
        assert_eq!(levels.most(), Level::TRACE);
    }
}
