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
                    {"id": "es", "type": "elasticsearch", "url": "http://es:9200", "defaultIndex": "i"},
                    {"id": "lake", "type": "s3", "bucket": "b", "format": "parquet"}]})
        );
    }
}
