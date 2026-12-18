//! What an Elasticsearch receiver reads: the `_bulk` API, as Elasticsearch's clients send it.
//!
//! A bulk body is newline-delimited JSON: an action line, then, for `index`, `create` and `update`, a document line.
//! Each `index` or `create` action's document is one record, the document as it was sent. What the action names for it,
//! its index, id and ingest pipeline, rides with the record as its `__source` fields. An `update` or `delete` action
//! changes a stored document, which a receiver has none of, so it is answered with an error of its own and takes
//! nothing. The rest of the request is taken all the same, as Elasticsearch answers each action of a bulk request by
//! itself. A document line is read no further than its end: only transform reads inside a payload.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;

use crate::format::json::{json_string_len, write_json_string};
use crate::format::json_scan::{Next, Reader};

/// What a document is filed under, as `hec::Filed` is.
pub(crate) type Filed = super::hec::Filed;

/// The keys a document is filed under, beside `hec::NAMED`'s `index`, by the `__source` field each is read as.
pub(crate) const ID: &str = "id";
pub(crate) const PIPELINE: &str = "pipeline";

/// `hec::NAMED`'s key for the index, so a document's index is read as a HEC event's is.
const INDEX: &str = super::hec::NAMED[3];

/// The Elasticsearch version a receiver names itself as, which a client checks before it sends.
const VERSION: &str = "8.17.0";

/// The longest index name Elasticsearch takes, in bytes.
const INDEX_BYTES: usize = 255;

/// The most an item's answer holds besides its index and id, plus the bytes that begin and end the whole answer.
const ITEM_BYTES: usize = 320;

/// What a request's path and query name for each action that names none itself.
#[derive(Default)]
pub(crate) struct Defaults {
    pub(crate) index: Option<String>,
    pub(crate) pipeline: Option<String>,
}

/// Why a whole bulk request is refused: Elasticsearch's error type and its reason.
#[derive(Debug, PartialEq)]
pub(crate) struct Invalid {
    pub(crate) kind: &'static str,
    pub(crate) reason: String,
}

impl Invalid {
    fn validation(reason: &str) -> Invalid {
        Invalid {
            kind: "action_request_validation_exception",
            reason: format!("Validation Failed: 1: {reason};"),
        }
    }

    fn malformed(line: usize, why: &str) -> Invalid {
        Invalid {
            kind: "illegal_argument_exception",
            reason: format!("Malformed action/metadata line [{line}], {why}"),
        }
    }
}

/// The documents of a bulk body that are taken, one at a time as each is cut, each where `read` found it.
pub(crate) struct Documents {
    body: Vec<u8>,
    taken: std::vec::IntoIter<Taken>,
}

/// A taken document's place in its body, and what it is filed under. Documents filed alike, as under the index a path
/// names, share one.
type Taken = (Range<usize>, Arc<Filed>);

impl Documents {
    /// The next taken document, as sent, and what it is filed under.
    pub(crate) fn next_record(&mut self) -> Option<(&[u8], Arc<Filed>)> {
        let (document, filed) = self.taken.next()?;
        Some((&self.body[document], filed))
    }
}

/// The fields of a bulk answer that a request's `filter_path` keeps: all of them when it names none, or names a path
/// in a form this does not read (an exclusion or a partial wildcard).
pub(crate) struct Filter(Option<Vec<Vec<String>>>);

impl Filter {
    pub(crate) fn of(filter_path: Option<&str>) -> Filter {
        let paths = filter_path.map(|paths| {
            let paths = paths.split(',').map(str::trim).filter(|p| !p.is_empty());
            paths.map(|p| p.split('.').map(str::to_string).collect())
        });
        let read = |paths: &Vec<Vec<String>>| {
            !paths.is_empty()
                && (paths.iter().flatten()).all(|key| !key.starts_with('-') && (key == "*" || !key.contains('*')))
        };
        Filter(paths.map(Iterator::collect).filter(read))
    }

    /// Whether the field at `path` is written: it is within a path kept, or holds a kept path.
    fn keeps(&self, path: &[&str]) -> bool {
        let within = |kept: &Vec<String>| kept.iter().zip(path).all(|(kept, key)| kept == "*" || kept == key);
        self.0.as_ref().is_none_or(|kept| kept.iter().any(within))
    }
}

/// A bulk answer except for its `took`.
pub(crate) struct Answer {
    took: bool,
    errors: Option<bool>,
    /// The end of the answer: `"items":[...]}`, or only the `}` when `filter_path` keeps no item.
    pub(crate) items: Vec<u8>,
}

impl Answer {
    /// The answer as JSON, `took` and `errors` written before the items in the room left for them.
    pub(crate) fn json(mut self, took: Duration) -> Vec<u8> {
        let took = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
        let mut head = String::from("{");
        head.extend(self.took.then(|| format!(r#""took":{took},"#)));
        head.extend(self.errors.map(|errors| format!(r#""errors":{errors},"#)));
        if self.items == b"}" && head.ends_with(',') {
            head.pop();
        }
        self.items.splice(0..0, head.into_bytes());
        self.items
    }
}

/// `body`'s documents and the answer to each of its actions, with the answer's fields as `filter` keeps them, or why
/// the whole request is refused. Every line is read here, so none of a refused request is taken. `hold` is given the
/// room the answer and the place of each taken document take, in all, before either grows to it.
pub(crate) fn read<E: From<Invalid>>(
    body: Vec<u8>,
    defaults: Defaults,
    filter: &Filter,
    mut hold: impl FnMut(usize) -> Result<(), E>,
) -> Result<(Documents, Answer), E> {
    const TAKEN_BYTES: usize = size_of::<Taken>();
    hold(ITEM_BYTES)?;
    let (mut lines, mut items, mut actions, mut errors) = (Lines::default(), Vec::with_capacity(ITEM_BYTES), 0, false);
    let mut taken: Vec<Taken> = Vec::new();
    let keeps = filter.keeps(&["items"]);
    while let Some(action) = next_action(&body, &mut lines, &defaults)? {
        let id = action.id.as_deref().map_or(0, json_string_len);
        let most = items.len() + ITEM_BYTES + json_string_len(&action.index) + id;
        if keeps && most > items.capacity() {
            let room = most.max(2 * items.capacity());
            hold(room + taken.capacity() * TAKEN_BYTES)?;
            items.reserve_exact(room - items.len());
        }
        if keeps {
            items.extend_from_slice(if actions == 0 { br#""items":["# } else { b"," });
            action.answer(filter, &mut items);
        }
        actions += 1;
        errors |= !action.takes();
        if let Some(document) = action.document.clone().filter(|_| action.takes()) {
            if taken.len() == taken.capacity() {
                let room = (2 * taken.capacity()).max(16);
                hold(items.capacity() + room * TAKEN_BYTES)?;
                taken.reserve_exact(room - taken.len());
            }
            let filed = match taken.last() {
                Some((_, last))
                    if last
                        .iter()
                        .map(|(key, text)| (key.as_str(), &text[..]))
                        .eq(action.named()) =>
                {
                    Arc::clone(last)
                }
                _ => Arc::new(
                    action
                        .named()
                        .map(|(key, text)| (key.to_string(), text.to_vec()))
                        .collect(),
                ),
            };
            taken.push((document, filed));
        }
    }
    if actions == 0 {
        return Err(Invalid::validation("no requests added").into());
    }
    items.extend_from_slice(if keeps { b"]}" } else { b"}" });
    let answer = Answer {
        took: filter.keeps(&["took"]),
        errors: filter.keeps(&["errors"]).then_some(errors),
        items,
    };
    let taken = taken.into_iter();
    Ok((Documents { body, taken }, answer))
}

/// One action of a bulk body: what it names for its document, and its document line when it has one.
struct Action {
    name: &'static str,
    index: String,
    id: Option<String>,
    pipeline: Option<String>,
    document: Option<Range<usize>>,
}

impl Action {
    /// Whether it takes its document: an `update` or `delete` changes a stored one, which a receiver has none of.
    fn takes(&self) -> bool {
        matches!(self.name, "index" | "create")
    }

    /// What its document is filed under, each key with its text.
    fn named(&self) -> impl Iterator<Item = (&str, &[u8])> {
        let named = [
            (INDEX, Some(&self.index)),
            (ID, self.id.as_ref()),
            (PIPELINE, self.pipeline.as_ref()),
        ];
        named
            .into_iter()
            .filter_map(|(key, text)| Some((key, text?.as_bytes())))
    }

    /// Appends its item, `{"<action>":{...}}`, to `out`, with its fields as `filter` keeps them.
    fn answer(&self, filter: &Filter, out: &mut Vec<u8>) {
        let (mut index, mut id, name) = (Vec::new(), Vec::new(), self.name);
        write_json_string(self.index.as_bytes(), &mut index);
        match (&self.id, self.takes()) {
            (Some(text), _) => write_json_string(text.as_bytes(), &mut id),
            (None, true) => write_json_string(generated_id().as_bytes(), &mut id),
            (None, false) => id.extend_from_slice(b"null"),
        }
        let error = (!self.takes()).then(|| {
            format!(
                "{{\"type\":\"illegal_argument_exception\",\"reason\":\"a receiver takes [index] and [create] \
                 actions only: it holds no stored document to {name}\"}}"
            )
        });
        let error = error.unwrap_or_default();
        let fields: &[(&str, &[u8])] = match self.takes() {
            true => &[
                ("_index", &index),
                ("_id", &id),
                ("_version", b"1"),
                ("result", br#""created""#),
                ("_shards", br#"{"total":1,"successful":1,"failed":0}"#),
                ("_seq_no", b"0"),
                ("_primary_term", b"1"),
                ("status", b"201"),
            ],
            false => &[
                ("_index", &index),
                ("_id", &id),
                ("status", b"400"),
                ("error", error.as_bytes()),
            ],
        };
        out.extend_from_slice(b"{\"");
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b"\":{");
        let kept = fields.iter().filter(|(key, _)| filter.keeps(&["items", name, key]));
        for (n, (key, value)) in kept.enumerate() {
            out.extend_from_slice(if n == 0 { b"\"" } else { b",\"" });
            out.extend_from_slice(key.as_bytes());
            out.extend_from_slice(b"\":");
            out.extend_from_slice(value);
        }
        out.extend_from_slice(b"}}");
    }
}

/// `body`'s next action after `lines`, or why the request is refused at it.
fn next_action(body: &[u8], lines: &mut Lines, defaults: &Defaults) -> Result<Option<Action>, Invalid> {
    let Some((n, line)) = lines.next(body) else {
        return Ok(None);
    };
    let (name, meta) = action(&body[line], n)?;
    // A value of another type names nothing, and is not taken for one that is absent.
    // A control character is refused, as serde_json does.
    let text = |key: &str, value: Option<Option<String>>| match value {
        None => Ok(None),
        Some(Some(text)) if text.chars().any(char::is_control) => {
            Err(Invalid::malformed(n, &format!("[{key}] holds a control character")))
        }
        Some(Some(text)) => Ok(Some(text)),
        Some(None) => Err(Invalid::malformed(n, &format!("[{key}] is not a string"))),
    };
    let index = text("_index", meta.index)?
        .or_else(|| defaults.index.clone())
        .ok_or_else(|| Invalid::validation("index is missing"))?;
    if index.len() > INDEX_BYTES {
        return Err(Invalid::validation(&format!(
            "index name is longer than {INDEX_BYTES} bytes"
        )));
    }
    let id = text("_id", meta.id)?;
    let pipeline = text("pipeline", meta.pipeline)?.or_else(|| defaults.pipeline.clone());
    let document = match name {
        "delete" => None,
        _ => Some(
            lines
                .next(body)
                .ok_or_else(|| Invalid::malformed(n, &format!("the [{name}] action has no document line")))?
                .1,
        ),
    };
    Ok(Some(Action {
        name,
        index,
        id,
        pipeline,
        document,
    }))
}

/// A cursor over a body's lines: it hands out each line numbered from 1 with its place in the body, without its `\n`
/// or `\r\n`, and passes over blank lines.
#[derive(Default)]
struct Lines {
    at: usize,
    n: usize,
}

impl Lines {
    fn next(&mut self, body: &[u8]) -> Option<(usize, Range<usize>)> {
        while self.at < body.len() {
            let start = self.at;
            let end = memchr::memchr(b'\n', &body[start..]).map_or(body.len(), |i| start + i);
            self.at = end + 1;
            self.n += 1;
            if !body[start..end].trim_ascii().is_empty() {
                let end = if body[..end].ends_with(b"\r") { end - 1 } else { end };
                return Some((self.n, start..end));
            }
        }
        None
    }
}

/// What an action names for its document: each of its keys present, as text, or `None` where it is no text.
#[derive(Default)]
struct Meta {
    index: Option<Option<String>>,
    id: Option<Option<String>>,
    pipeline: Option<Option<String>>,
}

/// An action line's action and the metadata it names, or why the request is refused at line `n`.
fn action(line: &[u8], n: usize) -> Result<(&'static str, Meta), Invalid> {
    let not_json = || Invalid::malformed(n, "expected a JSON object");
    if !is_json(line) {
        return Err(not_json());
    }
    let mut r = Reader::new(line).map_err(|_| not_json())?;
    if r.value().map_err(|_| not_json())? != Next::Object {
        return Err(not_json());
    }
    let one = || Invalid::malformed(n, "expected an object with one action");
    let name = r.key().map_err(|_| not_json())?.ok_or_else(one)?;
    let meta = r.raw().map_err(|_| not_json())?;
    if r.key().map_err(|_| not_json())?.is_some() {
        return Err(one());
    }
    let name = ["index", "create", "update", "delete"]
        .into_iter()
        .find(|known| *known == name)
        .ok_or_else(|| Invalid::malformed(n, &format!("unknown action [{name}]")))?;
    let mut r = Reader::new(meta).map_err(|_| not_json())?;
    if r.value().map_err(|_| not_json())? != Next::Object {
        return Err(Invalid::malformed(
            n,
            &format!("expected an object of metadata for [{name}]"),
        ));
    }
    let mut named = Meta::default();
    while let Some(key) = r.key().map_err(|_| not_json())? {
        let slot = match &*key {
            "_index" => &mut named.index,
            "_id" => &mut named.id,
            "pipeline" => &mut named.pipeline,
            _ => {
                r.skip().map_err(|_| not_json())?;
                continue;
            }
        };
        *slot = Some(match r.raw().map_err(|_| not_json())? {
            raw if raw.first() == Some(&b'"') => match Reader::new(raw).map(|mut r| r.value()) {
                Ok(Ok(Next::Str(text))) => Some(text.into_owned()),
                _ => None,
            },
            _ => None,
        });
    }
    Ok((name, named))
}

/// Whether `text` is one JSON value and nothing more.
fn is_json(text: &[u8]) -> bool {
    Reader::new(text).is_ok_and(|mut r| r.skip().is_ok() && r.end())
}

/// An id for a document whose action names none, 20 URL-safe base64 characters as Elasticsearch's are. The time this
/// process first made one, with a count after it, keeps each distinct from every other this process makes and from a
/// process started at another time.
fn generated_id() -> String {
    static STARTED: OnceLock<u64> = OnceLock::new();
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let started = *STARTED.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos() as u64)
    });
    let count = COUNT.fetch_add(1, Ordering::Relaxed);
    let mut bytes = [0u8; 15];
    bytes[..8].copy_from_slice(&started.to_be_bytes());
    bytes[8..].copy_from_slice(&count.to_be_bytes()[1..]);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// An Elasticsearch error body, as JSON: its `error`, of `kind` for `reason`, and the `status` it is answered with.
pub(crate) fn error(status: u16, kind: &str, reason: &str) -> Vec<u8> {
    let (mut kind_json, mut reason_json) = (Vec::new(), Vec::new());
    write_json_string(kind.as_bytes(), &mut kind_json);
    write_json_string(reason.as_bytes(), &mut reason_json);
    let (kind, reason) = (
        String::from_utf8_lossy(&kind_json),
        String::from_utf8_lossy(&reason_json),
    );
    format!(
        r#"{{"error":{{"root_cause":[{{"type":{kind},"reason":{reason}}}],"type":{kind},"reason":{reason}}},"status":{status}}}"#
    )
    .into_bytes()
}

/// What `GET /_license` answers, as JSON: a basic license, active, which a Beat checks it may send under before it
/// sends.
pub(crate) fn license() -> Vec<u8> {
    br#"{"license":{"status":"active","uid":"c2tlbHRyLWxpY2Vuc2U","type":"basic","issue_date":"2024-12-11T00:00:00.000Z","issue_date_in_millis":1733875200000,"max_nodes":1000,"max_resource_units":null,"issued_to":"smeltr","issuer":"smeltr","start_date_in_millis":-1}}"#.to_vec()
}

/// What `GET /` answers, as JSON: the cluster a receiver names itself as, at [`VERSION`].
pub(crate) fn cluster() -> Vec<u8> {
    format!(
        r#"{{"name":"smeltr","cluster_name":"smeltr","cluster_uuid":"c2tlbHRyLXJlY2VpdmVy","version":{{"number":"{VERSION}","build_flavor":"default","build_type":"docker","build_hash":"0000000000000000000000000000000000000000","build_date":"2024-12-11T12:08:05.663969764Z","build_snapshot":false,"lucene_version":"9.12.0","minimum_wire_compatibility_version":"7.17.0","minimum_index_compatibility_version":"7.0.0"}},"tagline":"You Know, for Search"}}"#
    )
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults::default()
    }

    /// `body` read with nothing filtered out of its answer, and room for all of it.
    fn read(body: Vec<u8>, defaults: Defaults) -> Result<(Documents, Answer), Invalid> {
        super::read(body, defaults, &Filter::of(None), |_| Ok(()))
    }

    fn records(documents: &mut Documents) -> Vec<(String, Filed)> {
        let mut records = Vec::new();
        while let Some((record, filed)) = documents.next_record() {
            records.push((String::from_utf8(record.to_vec()).unwrap(), Filed::clone(&filed)));
        }
        records
    }

    fn filed(pairs: &[(&str, &str)]) -> Filed {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
            .collect()
    }

    fn items(answer: &serde_json::Value) -> Vec<(String, serde_json::Value)> {
        answer["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                let (action, result) = item.as_object().unwrap().iter().next().unwrap();
                (action.clone(), result.clone())
            })
            .collect()
    }

    #[test]
    fn takes_index_and_create_of_any_document_and_answers_each_action_in_order() {
        let body = concat!(
            "{\"index\":{\"_index\":\"logs\",\"_id\":\"a\"}}\n",
            "{\"msg\":\"one\"}\n",
            "{\"delete\":{\"_index\":\"logs\",\"_id\":\"b\"}}\n",
            "{\"create\":{\"_index\":\"logs\"}}\n",
            "{\"msg\":\"two\"}\n",
            "{\"update\":{\"_index\":\"logs\",\"_id\":\"c\"}}\n",
            "{\"doc\":{\"msg\":\"three\"}}\n",
            "{\"index\":{\"_index\":\"logs\"}}\n",
            "[1,2]\n",
        );
        let (mut documents, items_) = read(body.as_bytes().to_vec(), defaults()).unwrap();
        assert_eq!(
            records(&mut documents),
            vec![
                ("{\"msg\":\"one\"}".to_string(), filed(&[("index", "logs"), (ID, "a")])),
                ("{\"msg\":\"two\"}".to_string(), filed(&[("index", "logs")])),
                ("[1,2]".to_string(), filed(&[("index", "logs")])),
            ]
        );
        let answer = serde_json::from_slice::<serde_json::Value>(&items_.json(Duration::from_millis(7))).unwrap();
        assert_eq!(answer["took"], 7);
        assert_eq!(answer["errors"], true);
        let items = items(&answer);
        let actions: Vec<_> = items.iter().map(|(a, _)| a.as_str()).collect();
        assert_eq!(actions, ["index", "delete", "create", "update", "index"]);
        let statuses: Vec<_> = items.iter().map(|(_, r)| r["status"].as_u64().unwrap()).collect();
        assert_eq!(statuses, [201, 400, 201, 400, 201]);
        assert_eq!(items[0].1["_id"], "a");
        assert_eq!(items[0].1["result"], "created");
        assert_eq!(items[0].1["_shards"]["successful"], 1);
        assert_eq!(items[1].1["_id"], "b");
        assert_eq!(items[1].1["error"]["type"], "illegal_argument_exception");
        assert_eq!(items[3].1["error"]["type"], "illegal_argument_exception");
        assert_eq!(items[4].1["result"], "created");
        assert_eq!(items[4].1["_index"], "logs");
    }

    #[test]
    fn errors_is_false_when_every_action_is_taken() {
        let body = b"{\"index\":{\"_index\":\"i\"}}\n{\"a\":1}\n".to_vec();
        let (_, items) = read(body, defaults()).unwrap();
        let answer = serde_json::from_slice::<serde_json::Value>(&items.json(Duration::ZERO)).unwrap();
        assert_eq!(answer["errors"], false);
        assert_eq!(answer["took"], 0);
    }

    #[test]
    fn reads_crlf_blank_lines_and_a_last_line_without_a_newline() {
        let body = b"\r\n{\"index\":{\"_index\":\"i\"}}\r\n\r\n  \n{\"a\":1}\r\n\n{\"create\":{\"_index\":\"i\"}}\r\n{\"b\":2}";
        let (mut documents, _) = read(body.to_vec(), defaults()).unwrap();
        let records: Vec<_> = records(&mut documents).into_iter().map(|(r, _)| r).collect();
        assert_eq!(records, ["{\"a\":1}", "{\"b\":2}"]);
    }

    #[test]
    fn a_record_is_its_document_line_as_sent() {
        let document = "{ \"b\" : 2,\t\"a\": [1, 2.50, \"\\u00e9\"] }";
        let body = format!("{{\"index\":{{\"_index\":\"i\"}}}}\n{document}\n");
        let (mut documents, _) = read(body.into_bytes(), defaults()).unwrap();
        assert_eq!(documents.next_record().unwrap().0, document.as_bytes());
        assert!(documents.next_record().is_none());
    }

    #[test]
    fn delete_has_no_document_line() {
        let body = b"{\"delete\":{\"_index\":\"i\",\"_id\":\"1\"}}\n{\"index\":{\"_index\":\"i\"}}\n{\"a\":1}\n";
        let (mut documents, items) = read(body.to_vec(), defaults()).unwrap();
        assert_eq!(records(&mut documents).len(), 1);
        let answer = serde_json::from_slice::<serde_json::Value>(&items.json(Duration::ZERO)).unwrap();
        let actions: Vec<_> = self::items(&answer).into_iter().map(|(a, _)| a).collect();
        assert_eq!(actions, ["delete", "index"]);
    }

    #[test]
    fn a_missing_document_line_refuses_the_whole_request() {
        let body = b"{\"index\":{\"_index\":\"i\"}}\n{\"a\":1}\n{\"create\":{\"_index\":\"i\"}}\n\n";
        let invalid = read(body.to_vec(), defaults()).err().unwrap();
        assert_eq!(invalid.kind, "illegal_argument_exception");
        assert!(invalid.reason.contains("[3]"), "{}", invalid.reason);
    }

    #[test]
    fn a_malformed_action_line_refuses_the_whole_request() {
        for line in [
            "not json",
            "[1]",
            "{}",
            "{\"index\":{},\"create\":{}}",
            "{\"upsert\":{}}",
            "{\"index\":\"i\"}",
            "{\"index\":{\"_index\":7}}",
            "{\"create\":{\"_index\":\"i\",\"_id\":{\"a\":1}}}",
            "{\"index\":{\"_index\":\"i\",\"pipeline\":true}}",
        ] {
            let body = format!("{{\"index\":{{\"_index\":\"i\"}}}}\n{{}}\n{line}\n{{}}\n");
            let invalid = read(body.into_bytes(), defaults()).err().unwrap();
            assert_eq!(invalid.kind, "illegal_argument_exception", "{line}");
            assert!(invalid.reason.contains("[3]"), "{line}: {}", invalid.reason);
        }
    }

    /// An answer filtered by `filter_path`, as JSON.
    fn filtered(body: &str, filter_path: &str) -> serde_json::Value {
        let (_, answer) = super::read(
            body.as_bytes().to_vec(),
            defaults(),
            &Filter::of(Some(filter_path)),
            |_| Ok::<_, Invalid>(()),
        )
        .unwrap();
        serde_json::from_slice(&answer.json(Duration::ZERO)).unwrap()
    }

    /// Filebeat's `filter_path` and the Elasticsearch destination's are answered with only the fields each asks for.
    #[test]
    fn an_answer_holds_only_what_filter_path_keeps() {
        let body = "{\"create\":{\"_index\":\"logs\"}}\n{}\n{\"delete\":{\"_index\":\"logs\",\"_id\":\"a\"}}\n";
        let filebeat = filtered(body, "errors,items.*.error,items.*.status");
        let why = "a receiver takes [index] and [create] actions only: it holds no stored document to delete";
        let error = serde_json::json!({"type": "illegal_argument_exception", "reason": why});
        let items = serde_json::json!([{"create": {"status": 201}}, {"delete": {"status": 400, "error": error}}]);
        assert_eq!(filebeat, serde_json::json!({"errors": true, "items": items}));
        let ours = "errors,items.*.status,items.*.error.type,items.*.error.reason,items.*.failure_store";
        assert_eq!(filtered(body, ours), filebeat);
        // A field is kept whole, so a path within it keeps all of it.
        let errors = serde_json::json!([{"create": {}}, {"delete": {"error": error}}]);
        assert_eq!(
            filtered(body, "items.*.error.type"),
            serde_json::json!({"items": errors})
        );
        assert_eq!(filtered(body, " errors , items.*.status,,items.*.error "), filebeat);
        assert_eq!(filtered(body, "took"), serde_json::json!({"took": 0}));
        assert_eq!(
            filtered(body, "errors,took"),
            serde_json::json!({"took": 0, "errors": true})
        );
    }

    /// A `filter_path` this does not read, an exclusion or a partial wildcard, leaves the answer whole.
    #[test]
    fn a_filter_path_not_read_leaves_the_answer_whole() {
        let body = "{\"create\":{\"_index\":\"logs\",\"_id\":\"a\"}}\n{}\n";
        let (_, whole) = read(body.as_bytes().to_vec(), defaults()).unwrap();
        let whole: serde_json::Value = serde_json::from_slice(&whole.json(Duration::ZERO)).unwrap();
        for filter_path in ["-took", "items.*.err*", "**.status", "errors,-items", "", " , "] {
            assert_eq!(filtered(body, filter_path), whole, "{filter_path}");
        }
    }

    /// An index past Elasticsearch's 255 bytes refuses the whole request, whether an action or the path names it.
    #[test]
    fn an_index_past_255_bytes_refuses_the_whole_request() {
        let longest = "i".repeat(INDEX_BYTES);
        let body = |index: &str| format!("{{\"create\":{{\"_index\":\"{index}\"}}}}\n{{}}\n").into_bytes();
        assert!(read(body(&longest), defaults()).is_ok());
        let invalid = read(body(&format!("{longest}i")), defaults()).err().unwrap();
        assert_eq!(invalid.kind, "action_request_validation_exception");
        let from_path = Defaults {
            index: Some(format!("{longest}i")),
            pipeline: None,
        };
        assert_eq!(read(b"{\"create\":{}}\n{}\n".to_vec(), from_path).err(), Some(invalid));
    }

    /// The answer and the places of the 200 documents taken reserve their room before they grow, never more than `hold`
    /// is told of; a `hold` that refuses the room refuses the request.
    #[test]
    fn the_answer_holds_its_room_before_it_grows() {
        let mut body = String::new();
        for n in 0..200 {
            let quoted = "\\\"".repeat(n % 7);
            body.push_str(&format!(
                "{{\"create\":{{\"_index\":\"i{quoted}\",\"_id\":\"{quoted}{n}\"}}}}\n{{}}\n"
            ));
            body.push_str(&format!("{{\"delete\":{{\"_index\":\"{quoted}\"}}}}\n"));
        }
        let mut held = 0;
        let hold = |room| {
            held = room;
            Ok::<_, Invalid>(())
        };
        let (_, answer) = super::read(body.clone().into_bytes(), defaults(), &Filter::of(None), hold).unwrap();
        let places = 256 * size_of::<Taken>();
        assert_eq!(
            answer.items.capacity() + places,
            held,
            "they grew to the room they were given"
        );
        assert_eq!(
            answer.json(Duration::MAX).capacity() + places,
            held,
            "and no further once it is written whole"
        );
        let mut held = 0;
        let hold = |room| {
            held = room;
            Ok::<_, Invalid>(())
        };
        let (_, head) = super::read(
            body.clone().into_bytes(),
            defaults(),
            &Filter::of(Some("took,errors")),
            hold,
        )
        .unwrap();
        assert_eq!(
            head.json(Duration::MAX).capacity() + places,
            held,
            "an answer that keeps no item has room for the rest"
        );
        let refused = Invalid::validation("no room");
        let none = |_| Err(Invalid::validation("no room"));
        assert_eq!(
            super::read(body.into_bytes(), defaults(), &Filter::of(None), none).err(),
            Some(refused)
        );
    }

    #[test]
    fn a_missing_index_refuses_the_whole_request() {
        let body = b"{\"index\":{\"_index\":\"i\"}}\n{}\n{\"index\":{}}\n{}\n";
        let invalid = read(body.to_vec(), defaults()).err().unwrap();
        assert_eq!(invalid.kind, "action_request_validation_exception");
        assert!(invalid.reason.contains("index is missing"));
    }

    #[test]
    fn a_control_character_in_an_index_or_id_refuses_the_whole_request() {
        for line in [
            "{\"delete\":{\"_index\":\"a\x01\"}}",
            r#"{"delete":{"_index":"i","_id":"\u0001"}}"#,
        ] {
            let invalid = read(format!("{line}\n").into_bytes(), defaults()).err().unwrap();
            assert!(
                invalid.reason.contains("control character"),
                "{line}: {}",
                invalid.reason
            );
        }
    }

    #[test]
    fn an_empty_body_is_refused() {
        for body in ["", "\n", " \r\n \n"] {
            let invalid = read(body.as_bytes().to_vec(), defaults()).err().unwrap();
            assert_eq!(invalid.kind, "action_request_validation_exception");
        }
    }

    #[test]
    fn defaults_apply_where_an_action_names_none() {
        let defaults = Defaults {
            index: Some("from-path".to_string()),
            pipeline: Some("from-query".to_string()),
        };
        let body = concat!(
            "{\"index\":{}}\n{\"a\":1}\n",
            "{\"index\":{\"_index\":\"own\",\"pipeline\":\"own-pipe\",\"_id\":\"x\",\"routing\":\"r\",\"_type\":\"_doc\"}}\n{\"a\":2}\n",
        );
        let (mut documents, items) = read(body.as_bytes().to_vec(), defaults).unwrap();
        assert_eq!(
            records(&mut documents),
            vec![
                (
                    "{\"a\":1}".to_string(),
                    filed(&[("index", "from-path"), (PIPELINE, "from-query")])
                ),
                (
                    "{\"a\":2}".to_string(),
                    filed(&[("index", "own"), (ID, "x"), (PIPELINE, "own-pipe")])
                ),
            ]
        );
        let answer = serde_json::from_slice::<serde_json::Value>(&items.json(Duration::ZERO)).unwrap();
        let items = self::items(&answer);
        assert_eq!(items[0].1["_index"], "from-path");
        assert_eq!(items[1].1["_index"], "own");
    }

    #[test]
    fn generated_ids_are_distinct_and_shaped_as_elasticsearchs() {
        let body = "{\"index\":{\"_index\":\"i\"}}\n{}\n".repeat(100);
        let (mut documents, items) = read(body.into_bytes(), defaults()).unwrap();
        assert!(
            records(&mut documents)
                .iter()
                .all(|(_, filed)| filed == &self::filed(&[("index", "i")]))
        );
        let answer = serde_json::from_slice::<serde_json::Value>(&items.json(Duration::ZERO)).unwrap();
        let mut ids: Vec<String> = self::items(&answer)
            .into_iter()
            .map(|(_, r)| r["_id"].as_str().unwrap().to_string())
            .collect();
        assert!(
            ids.iter()
                .all(|id| id.len() == 20 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'))
        );
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 100);
    }

    #[test]
    fn error_and_cluster_are_elasticsearch_shaped() {
        let error: serde_json::Value =
            serde_json::from_slice(&error(400, "illegal_argument_exception", "why\"")).unwrap();
        assert_eq!(error["status"], 400);
        assert_eq!(error["error"]["type"], "illegal_argument_exception");
        assert_eq!(error["error"]["root_cause"][0]["reason"], "why\"");
        let license: serde_json::Value = serde_json::from_slice(&license()).unwrap();
        assert_eq!(license["license"]["status"], "active");
        let cluster: serde_json::Value = serde_json::from_slice(&cluster()).unwrap();
        assert_eq!(cluster["version"]["number"], VERSION);
        assert_eq!(cluster["tagline"], "You Know, for Search");
    }

    #[test]
    fn documents_and_answers_cross_threads() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<Documents>();
        send_sync::<Answer>();
    }
}
