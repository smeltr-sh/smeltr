//! What brings a file of an older format version to the current one, so a file nobody has saved since still loads.
//! Each version after the first has one step from the version before it, and a file takes every step after its own
//! version, in order. A step leaves what is already current as it is.

use super::CURRENT_VERSION;
use serde_json::Value;

/// The oldest `"version"` this build reads.
const OLDEST_VERSION: u32 = 1;

/// Whether this build reads a file of `version`.
pub(super) fn reads(version: u32) -> bool {
    (OLDEST_VERSION..=CURRENT_VERSION).contains(&version)
}

/// Brings sources written at `version` to the current version.
pub(super) fn sources(version: u32, sources: &mut [Value]) {
    if version < 2 {
        sources.iter_mut().for_each(syslog_is_a_socket_receiver);
    }
    if version < 3 {
        sources.iter_mut().for_each(http_frames_as_every_source_does);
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

/// Version 3: the two HTTP kinds frame their bodies by `framing`, as every source that reads bytes does. `records`
/// becomes the framing it named, and `recordsAt` the array's pointer.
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
    // `records: body` names no framing, since the whole body is each kind's own.
    let framing = match source.remove("records").as_ref().and_then(Value::as_str) {
        Some("lines") => Some("lines"),
        Some("array") => Some("jsonArray"),
        _ => None,
    };
    if let Some(framing) = framing {
        source.insert("framing".into(), framing.into());
    }
    if let Some(at) = source.remove("recordsAt") {
        source.insert("arrayAt".into(), at);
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
    fn a_version_2_http_source_frames_by_framing() {
        let mut v2 = json!({"version": 2, "sources": [
            {"id": "a", "type": "httpApi", "url": "https://a/", "records": "array", "recordsAt": "/data"},
            {"id": "b", "type": "httpReceiver", "port": 8080, "records": "lines"},
            {"id": "c", "type": "httpReceiver", "port": 8081, "records": "body"},
            {"id": "d", "type": "httpApi", "url": "https://d/", "records": "array"},
            {"id": "e", "type": "socketReceiver", "port": 514, "records": "lines"}]});
        file(&mut v2);
        assert_eq!(
            v2,
            json!({"version": CURRENT_VERSION, "sources": [
                {"id": "a", "type": "httpApi", "url": "https://a/", "framing": "jsonArray", "arrayAt": "/data"},
                {"id": "b", "type": "httpReceiver", "port": 8080, "framing": "lines"},
                {"id": "c", "type": "httpReceiver", "port": 8081},
                {"id": "d", "type": "httpApi", "url": "https://d/", "framing": "jsonArray"},
                {"id": "e", "type": "socketReceiver", "port": 514, "records": "lines"}]})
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
}
