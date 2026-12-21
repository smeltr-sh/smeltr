//! What brings a file of an older format version to the current one, so a file nobody has saved since still loads.
//! Each version after the first has one step from the version before it, and a file takes every step after its own
//! version, in order. A step leaves what is already current as it is.

use super::CURRENT_VERSION;
use serde_json::Value;

/// The oldest `"version"` this build reads.
pub(super) const OLDEST_VERSION: u32 = 1;

/// Whether this build reads a file of `version`.
pub(super) fn reads(version: u32) -> bool {
    (OLDEST_VERSION..=CURRENT_VERSION).contains(&version)
}

/// Brings the items of a bundle's array file `path` (`sources.json`) written at `version` to the current version.
pub(super) fn array(path: &str, version: u32, items: &mut [Value]) {
    match path {
        "sources.json" => sources(version, items),
        "destinations.json" => destinations(version, items),
        "lookup-tables.json" => lookup_tables(version, items),
        _ => {}
    }
}

/// Brings sources written at `version` to the current version.
fn sources(version: u32, sources: &mut [Value]) {
    if version < 2 {
        sources.iter_mut().for_each(syslog_is_a_socket_receiver);
    }
    if version < 4 {
        sources.iter_mut().for_each(http_frames_as_every_source_does);
    }
    if version < 5 {
        sources.iter_mut().for_each(|s| sized_by_the_worker(s, "fetchBytes"));
    }
}

/// Brings destinations written at `version` to the current version.
fn destinations(version: u32, destinations: &mut [Value]) {
    if version < 3 {
        destinations.iter_mut().for_each(smeltr_gzips_at_most_3);
    }
    if version < 5 {
        destinations
            .iter_mut()
            .for_each(|d| sized_by_the_worker(d, "bufferBytes"));
    }
    if version < 7 {
        destinations.iter_mut().for_each(names_the_compression_it_defaulted_to);
    }
}

/// Brings lookup tables written at `version` to the current version.
fn lookup_tables(version: u32, tables: &mut [Value]) {
    if version < 5 {
        tables.iter_mut().for_each(columns_come_from_the_file);
        tables.iter_mut().for_each(files_are_in_lookups);
    }
}

/// Brings a whole file to the current version. One of a version this build does not read is left as it is, for the
/// load to refuse by its version.
pub(super) fn file(file: &mut Value) {
    let Some(version) = file
        .get("version")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
    else {
        return;
    };
    if version == CURRENT_VERSION || !reads(version) {
        return;
    }
    if let Some(Value::Array(written)) = file.get_mut("sources") {
        sources(version, written);
    }
    if let Some(Value::Array(written)) = file.get_mut("destinations") {
        destinations(version, written);
    }
    if let Some(Value::Array(written)) = file.get_mut("lookupTables") {
        lookup_tables(version, written);
    }
    file["version"] = CURRENT_VERSION.into();
}

/// Brings a pipeline to the current version. A pipeline's file names no version, so each upgrade finds what it changes
/// by its shape.
pub(super) fn pipeline(pipeline: &mut Value) {
    if let Some(Value::Array(steps)) = pipeline.get_mut("steps") {
        steps.iter_mut().for_each(a_lookup_written_before_is_its_code);
    }
}

/// Version 6: a lookup step writes each column or MMDB path it names at that path under one object, at the type its
/// table gives it. A step written before named each output's field, miss default and type, and becomes the code it
/// ran: its `lookup` call, then each output converted to its type. An older step is told by its outputs: objects, where
/// a current step's are names.
fn a_lookup_written_before_is_its_code(step: &mut Value) {
    for branch in ["then", "else"] {
        if let Some(Value::Array(steps)) = step.get_mut(branch) {
            steps.iter_mut().for_each(a_lookup_written_before_is_its_code);
        }
    }
    let Some(code) = lookup_code(step) else {
        return;
    };
    let mut written = serde_json::Map::new();
    for key in ["id", "filter", "disabled"] {
        if let Some(v) = step.get(key) {
            written.insert(key.into(), v.clone());
        }
    }
    written.insert("type".into(), "code".into());
    written.insert("body".into(), code.into());
    *step = Value::Object(written);
}

/// The code a lookup step written before version 6 ran, or `None` for any other step, or where an output's name does
/// not parse.
fn lookup_code(step: &Value) -> Option<String> {
    let outputs = step.get("outputs")?.as_array()?;
    if step.get("type")?.as_str()? != "lookup" || !outputs.iter().any(Value::is_object) {
        return None;
    }
    let text = |key: &str| step.get(key).and_then(Value::as_str).unwrap_or_default();
    let quoted = |s: &str| Value::from(s).to_string();
    let mut options = vec![format!("match: {}", quoted(text("matchKind")))];
    if !text("keyColumn").is_empty() {
        options.push(format!("column: {}", quoted(text("keyColumn"))));
    }
    let all = match text("multiplicity") {
        "first" => {
            options.push("first: true".into());
            false
        }
        "all" => {
            options.push("all: true".into());
            true
        }
        _ => false,
    };
    let mut fields = Fields::default();
    let mut converts = Vec::new();
    for o in outputs {
        let field = o.get("field")?.as_str()?;
        let default = match o.get("default").and_then(Value::as_str) {
            Some(d) if !d.is_empty() => quoted(d),
            _ => "null".into(),
        };
        let spelled = crate::plan::tree::parse_name(field).ok()?;
        let keys: Vec<String> = crate::plan::tree::segments(&spelled).map(|k| k.into_owned()).collect();
        fields.insert(&keys, format!("[{}, {default}]", quoted(o.get("source")?.as_str()?)));
        converts.push(converted(&code_name(&keys), o.get("type"), all));
    }
    options.push(format!("fields: {}", fields.code()));
    let input = crate::plan::tree::parse_name(text("input")).ok()?;
    let input = code_name(&crate::plan::tree::segments(&input).collect::<Vec<_>>());
    let call = format!("lookup({}, {input}, {{{}}})", quoted(text("table")), options.join(", "));
    Some(format!("Object.assign($, {call});\n{}", converts.join("\n")))
}

/// The line that declares `name` as `ty`, the type an output was written with (`str` where absent), and converts it.
/// Under `all` it declares an `array` of `ty` and converts each element.
fn converted(name: &str, ty: Option<&Value>, all: bool) -> String {
    let (scalar, format) = match ty {
        Some(Value::Object(t)) => ("datetime", t.get("format").and_then(Value::as_str)),
        Some(Value::String(t)) => (t.as_str(), None),
        _ => ("str", None),
    };
    let read = |v: &str| match format {
        Some(f) => format!("parseTime({v} as str, {})", Value::from(f)),
        None => format!("parseTime({v} as str)"),
    };
    match (scalar, all) {
        ("datetime", false) => format!("{name}: datetime = {};", read(name)),
        ("datetime", true) => format!("{name}: array<datetime> = {name}.map(v => {});", read("v")),
        (t, false) => format!("{name}: {t} = {name} as {t};"),
        (t, true) => format!("{name}: array<{t}> = {name} as array<{t}>;"),
    }
}

/// A `lookup` call's `fields`, each output under the objects its name nests it in. `plan::lower`'s `put` nests the
/// same way, in an expression.
#[derive(Default)]
struct Fields(Vec<(String, Field)>);

enum Field {
    Column(String),
    Object(Fields),
}

impl Fields {
    /// Puts `column`, the code of one output's column and default, at `keys`.
    fn insert(&mut self, keys: &[String], column: String) {
        let Some((key, below)) = keys.split_first() else {
            return;
        };
        if below.is_empty() {
            self.0.push((key.clone(), Field::Column(column)));
            return;
        }
        let at = match self
            .0
            .iter()
            .position(|(k, f)| k == key && matches!(f, Field::Object(_)))
        {
            Some(at) => at,
            None => {
                self.0.push((key.clone(), Field::Object(Fields::default())));
                self.0.len() - 1
            }
        };
        if let Field::Object(inner) = &mut self.0[at].1 {
            inner.insert(below, column);
        }
    }

    fn code(&self) -> String {
        let entries: Vec<String> = (self.0.iter())
            .map(|(key, field)| {
                let value = match field {
                    Field::Column(column) => column.clone(),
                    Field::Object(inner) => inner.code(),
                };
                format!("{}: {value}", Value::from(key.as_str()))
            })
            .collect();
        format!("{{{}}}", entries.join(", "))
    }
}

/// A name's `keys` as code writes them: joined by dots where every key is an identifier that is not a keyword, else
/// each in brackets under `$`.
fn code_name<K: AsRef<str>>(keys: &[K]) -> String {
    let ident = |k: &str| {
        k.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !crate::expr::lex::KEYWORDS.iter().any(|(word, _)| *word == k)
    };
    match keys.iter().all(|k| ident(k.as_ref())) {
        true => keys.iter().map(AsRef::as_ref).collect::<Vec<_>>().join("."),
        false => keys
            .iter()
            .map(|k| format!("[{}]", Value::from(k.as_ref())))
            .fold("$".into(), |a, k| a + &k),
    }
}

/// Version 2: a syslog receiver is a socket receiver that frames syslog's messages, over TCP and over UDP alike.
fn syslog_is_a_socket_receiver(source: &mut Value) {
    let Some(source) = source.as_object_mut() else {
        return;
    };
    if source.get("type").and_then(Value::as_str) != Some("syslogReceiver") {
        return;
    }
    source.insert("type".into(), "socketReceiver".into());
    source.insert("framing".into(), "syslog".into());
}

/// Version 3: smeltr's own gzip takes levels 0 to 3 (`CompressionDto::levels`), so a gzip level above 3 is lowered
/// to 3. Kafka, Event Hubs, Delta Lake, Iceberg and parquet files are compressed by librdkafka and the parquet writer,
/// and keep their levels.
fn smeltr_gzips_at_most_3(destination: &mut Value) {
    let Some(destination) = destination.as_object_mut() else {
        return;
    };
    let by_library = matches!(
        destination.get("type").and_then(Value::as_str),
        Some("kafka" | "eventHubs" | "delta" | "iceberg")
    ) || destination.get("format").and_then(Value::as_str) == Some("parquet");
    if by_library || destination.get("compression").and_then(Value::as_str) != Some("gzip") {
        return;
    }
    if let Some(level) = destination.get_mut("compressionLevel")
        && level.as_u64().is_some_and(|l| l > 3)
    {
        *level = 3.into();
    }
}

/// Version 7: a saved destination that names no codec keeps its former one: gzip for files, zstd for tables and none
/// for the rest. One that compresses with zstd and names no level keeps level 3. A new destination defaults to zstd at
/// level 1 for files, tables and Kafka, to gzip for Elasticsearch, Splunk and OTLP, and to none for the rest.
fn names_the_compression_it_defaulted_to(destination: &mut Value) {
    let codec = match destination.get("type").and_then(Value::as_str) {
        Some("s3" | "gcs" | "azureBlob" | "sftp") => "gzip",
        Some("delta" | "iceberg") => "zstd",
        Some("kafka" | "elasticsearch" | "splunkHec" | "otlp") => "none",
        _ => return,
    };
    if destination.get("compression").is_none() {
        destination["compression"] = codec.into();
    }
    if destination["compression"] == "zstd" && destination.get("compressionLevel").is_none() {
        destination["compressionLevel"] = 3.into();
    }
}

/// Version 4: the two HTTP kinds frame their bodies by `framing`, as every source that reads bytes does. `records:
/// lines` becomes `framing: lines`. `records: body` and `records: array` become the default framing, one payload per
/// body, which a pipeline unrolls. So `records` and `recordsAt` are removed.
fn http_frames_as_every_source_does(source: &mut Value) {
    let Some(source) = source.as_object_mut() else {
        return;
    };
    if !matches!(
        source.get("type").and_then(Value::as_str),
        Some("httpReceiver" | "httpApi")
    ) {
        return;
    }
    if source.remove("records").as_ref().and_then(Value::as_str) == Some("lines") {
        source.insert("framing".into(), "lines".into());
    }
    source.remove("recordsAt");
}

/// Version 5: a CSV lookup table's columns are read from its file when they are needed, so the `headers` a table
/// carried as a copy of its header row are removed. An inline table's `headers` are its data, and stay.
fn columns_come_from_the_file(table: &mut Value) {
    let Some(table) = table.as_object_mut() else {
        return;
    };
    if table.get("type").and_then(Value::as_str) == Some("csv") {
        table.remove("headers");
    }
}

/// Version 5: a table's path names a file in `lookups/`, so a path elsewhere, which no pipeline could read, becomes
/// `""`: the table's file is not uploaded yet.
fn files_are_in_lookups(table: &mut Value) {
    let outside = |path: &&mut Value| {
        path.as_str()
            .is_some_and(|p| super::dto::no_file_yet::parse(p).is_err())
    };
    if let Some(path) = table.get_mut("path").filter(outside) {
        *path = "".into();
    }
}

/// Version 5: a worker sizes every destination's queue budget and every Kafka source's fetches to its memory
/// (`worker::memory::fit`), so `bufferBytes` and `fetchBytes` are removed.
fn sized_by_the_worker(item: &mut Value, field: &str) {
    if let Some(item) = item.as_object_mut() {
        item.remove(field);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_version_1_syslog_receiver_is_a_socket_receiver_framing_syslog() {
        let mut v1 = json!({"version": 1, "sources": [
            {"id": "tcp", "type": "syslogReceiver", "port": 6514, "lineBreaker": "(\\x00)"},
            {"id": "udp", "type": "syslogReceiver", "port": 514, "transport": "udp"},
            {"id": "other", "type": "httpReceiver", "port": 8080}]});
        file(&mut v1);
        assert_eq!(
            v1,
            json!({"version": CURRENT_VERSION, "sources": [
                {"id": "tcp", "type": "socketReceiver", "framing": "syslog", "port": 6514, "lineBreaker": "(\\x00)"},
                {"id": "udp", "type": "socketReceiver", "framing": "syslog", "port": 514, "transport": "udp"},
                {"id": "other", "type": "httpReceiver", "port": 8080}]})
        );
    }

    #[test]
    fn a_version_2_gzip_level_smeltr_compresses_above_3_is_3() {
        let gzip = |kind: &str, format: Option<&str>, level: u8| {
            let mut d = json!({"id": kind, "type": kind, "compression": "gzip", "compressionLevel": level});
            if let Some(f) = format {
                d["format"] = f.into();
            }
            d
        };
        let mut v2 = json!({"version": 2, "destinations": [
            gzip("http", None, 9), gzip("otlp", None, 2), gzip("s3", Some("ndjson"), 6),
            gzip("s3", Some("parquet"), 9), gzip("kafka", None, 9), gzip("eventHubs", None, 9),
            gzip("delta", None, 9), gzip("iceberg", None, 9),
            {"id": "z", "type": "http", "compression": "zstd", "compressionLevel": 19}]});
        file(&mut v2);
        assert_eq!(
            v2,
            json!({"version": CURRENT_VERSION, "destinations": [
                gzip("http", None, 3), gzip("otlp", None, 2), gzip("s3", Some("ndjson"), 3),
                gzip("s3", Some("parquet"), 9), gzip("kafka", None, 9), gzip("eventHubs", None, 9),
                gzip("delta", None, 9), gzip("iceberg", None, 9),
                {"id": "z", "type": "http", "compression": "zstd", "compressionLevel": 19}]})
        );
    }

    #[test]
    fn a_version_6_destination_names_the_compression_it_defaulted_to() {
        let cases = [
            ("s3", json!({}), json!({"compression": "gzip"})),
            ("gcs", json!({}), json!({"compression": "gzip"})),
            ("azureBlob", json!({}), json!({"compression": "gzip"})),
            ("sftp", json!({}), json!({"compression": "gzip"})),
            (
                "s3",
                json!({"compressionLevel": 2}),
                json!({"compression": "gzip", "compressionLevel": 2}),
            ),
            ("s3", json!({"compression": "snappy"}), json!({"compression": "snappy"})),
            (
                "s3",
                json!({"compression": "zstd"}),
                json!({"compression": "zstd", "compressionLevel": 3}),
            ),
            ("kafka", json!({}), json!({"compression": "none"})),
            (
                "kafka",
                json!({"compression": "zstd"}),
                json!({"compression": "zstd", "compressionLevel": 3}),
            ),
            (
                "kafka",
                json!({"compression": "zstd", "compressionLevel": 9}),
                json!({"compression": "zstd", "compressionLevel": 9}),
            ),
            (
                "delta",
                json!({}),
                json!({"compression": "zstd", "compressionLevel": 3}),
            ),
            (
                "iceberg",
                json!({"compressionLevel": 5}),
                json!({"compression": "zstd", "compressionLevel": 5}),
            ),
            ("elasticsearch", json!({}), json!({"compression": "none"})),
            ("splunkHec", json!({}), json!({"compression": "none"})),
            ("otlp", json!({}), json!({"compression": "none"})),
            ("eventHubs", json!({}), json!({})),
            ("http", json!({}), json!({})),
        ];
        for (kind, mut saved, mut upgraded) in cases {
            saved["type"] = kind.into();
            upgraded["type"] = kind.into();
            let mut v6 = json!({"version": 6, "destinations": [saved]});
            file(&mut v6);
            assert_eq!(v6["destinations"][0], upgraded);
        }
    }

    #[test]
    fn a_version_3_http_source_frames_by_framing() {
        let mut v3 = json!({"version": 3, "sources": [
            {"id": "a", "type": "httpApi", "url": "https://a/", "records": "array", "recordsAt": "/data"},
            {"id": "b", "type": "httpReceiver", "port": 8080, "records": "lines"},
            {"id": "c", "type": "httpReceiver", "port": 8081, "records": "body"},
            {"id": "d", "type": "httpApi", "url": "https://d/", "records": "array"},
            {"id": "e", "type": "socketReceiver", "port": 514, "records": "lines"}]});
        file(&mut v3);
        assert_eq!(
            v3,
            json!({"version": CURRENT_VERSION, "sources": [
                {"id": "a", "type": "httpApi", "url": "https://a/"},
                {"id": "b", "type": "httpReceiver", "port": 8080, "framing": "lines"},
                {"id": "c", "type": "httpReceiver", "port": 8081},
                {"id": "d", "type": "httpApi", "url": "https://d/"},
                {"id": "e", "type": "socketReceiver", "port": 514, "records": "lines"}]})
        );
    }

    #[test]
    fn a_version_4_csv_lookup_table_reads_its_columns_from_its_file() {
        let mut v4 = json!({"version": 4, "lookupTables": [
            {"id": "a", "type": "csv", "path": "lookups/a.csv", "delimiter": ",", "headers": ["ip", "site"]},
            {"id": "b", "type": "inline", "headers": ["k", "v"], "rows": [["x", "y"]]},
            {"id": "c", "type": "mmdb", "path": "lookups/c.mmdb"}]});
        file(&mut v4);
        assert_eq!(
            v4,
            json!({"version": CURRENT_VERSION, "lookupTables": [
                {"id": "a", "type": "csv", "path": "lookups/a.csv", "delimiter": ","},
                {"id": "b", "type": "inline", "headers": ["k", "v"], "rows": [["x", "y"]]},
                {"id": "c", "type": "mmdb", "path": "lookups/c.mmdb"}]})
        );
    }

    #[test]
    fn a_version_4_lookup_table_naming_a_file_outside_lookups_has_no_file_yet() {
        let table = |path: &str| json!({"id": "a", "type": "mmdb", "path": path});
        for path in ["/etc/passwd", "../x.mmdb", "x.mmdb", "lookups/../x.mmdb"] {
            let mut tables = [table(path)];
            array("lookup-tables.json", 4, &mut tables);
            assert_eq!(tables, [table("")], "{path}");
        }
        for path in ["", "lookups/x.mmdb"] {
            let mut tables = [table(path)];
            array("lookup-tables.json", 4, &mut tables);
            assert_eq!(tables, [table(path)], "{path}");
        }
    }

    /// A bundle's `lookup-tables.json` takes the same step as a whole file's `lookupTables`.
    #[test]
    fn a_bundles_lookup_tables_take_their_steps() {
        let mut tables = [json!({"id": "a", "type": "csv", "path": "lookups/a.csv", "delimiter": ",", "headers": []})];
        array("lookup-tables.json", 4, &mut tables);
        assert_eq!(
            tables,
            [json!({"id": "a", "type": "csv", "path": "lookups/a.csv", "delimiter": ","})]
        );
    }

    #[test]
    fn a_version_this_build_does_not_read_is_left_for_the_load_to_refuse() {
        for version in [0, CURRENT_VERSION + 1] {
            let mut unread = json!({"version": version, "sources": [{"id": "s", "type": "syslogReceiver"}]});
            let before = unread.clone();
            file(&mut unread);
            assert_eq!(unread, before);
        }
    }

    #[test]
    fn a_version_4_buffer_or_fetch_size_is_left_to_the_worker() {
        let mut v4 = json!({"version": 4,
            "sources": [
                {"id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g", "fetchBytes": "128 MiB"},
                {"id": "h", "type": "eventHubs", "namespace": "n", "eventHub": "e", "fetchBytes": 8388608}],
            "destinations": [
                {"id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i", "bufferBytes": "1 GiB"},
                {"id": "lake", "type": "s3", "bucket": "b", "format": "parquet", "bufferBytes": "2 GiB"}]});
        file(&mut v4);
        assert_eq!(
            v4,
            json!({"version": CURRENT_VERSION,
                "sources": [
                    {"id": "k", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"},
                    {"id": "h", "type": "eventHubs", "namespace": "n", "eventHub": "e"}],
                "destinations": [
                    {"id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i",
                     "compression": "none"},
                    {"id": "lake", "type": "s3", "bucket": "b", "format": "parquet", "compression": "gzip"}]})
        );
    }

    #[test]
    fn a_lookup_step_written_before_is_the_code_it_ran() {
        let mut before = json!({"id": "p", "name": "p", "steps": [
            {"id": "if", "type": "if", "condition": "true", "then": [
                {"id": "app", "type": "lookup", "filter": "app != null", "disabled": true, "input": "app",
                 "table": "apps", "matchKind": "exact", "multiplicity": "first", "keyColumn": "name", "outputs": [
                    {"source": "risk", "field": "panw.app_risk", "default": "0", "type": "i64"},
                    {"source": "seen", "field": "seen", "default": "", "type": {"type": "datetime", "format": "%Y-%m-%d"}}]}]},
            {"id": "geo", "type": "lookup", "input": "client.ip", "table": "geo", "matchKind": "cidr",
             "multiplicity": "all", "outputs": [{"source": "city.names.en", "field": "a b"}]}]});
        pipeline(&mut before);
        let app = "Object.assign($, lookup(\"apps\", app, {match: \"exact\", column: \"name\", first: true, \
                   fields: {\"panw\": {\"app_risk\": [\"risk\", \"0\"]}, \"seen\": [\"seen\", null]}}));\n\
                   panw.app_risk: i64 = panw.app_risk as i64;\n\
                   seen: datetime = parseTime(seen as str, \"%Y-%m-%d\");";
        let geo = "Object.assign($, lookup(\"geo\", client.ip, {match: \"cidr\", all: true, \
                   fields: {\"a b\": [\"city.names.en\", null]}}));\n\
                   $[\"a b\"]: array<str> = $[\"a b\"] as array<str>;";
        assert_eq!(
            before,
            json!({"id": "p", "name": "p", "steps": [
                {"id": "if", "type": "if", "condition": "true", "then": [
                    {"id": "app", "filter": "app != null", "disabled": true, "type": "code", "body": app}]},
                {"id": "geo", "type": "code", "body": geo}]})
        );
    }

    #[test]
    fn a_current_lookup_step_is_left_as_it_is() {
        let current = json!({"id": "p", "name": "p", "steps": [
            {"id": "geo", "type": "lookup", "input": "ip", "table": "geo", "matchKind": "cidr",
             "into": "geo", "outputs": ["city.names.en"]}]});
        let mut read = current.clone();
        pipeline(&mut read);
        assert_eq!(read, current);
    }
}
