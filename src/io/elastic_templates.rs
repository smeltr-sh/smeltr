//! The data streams an Elasticsearch destination creates, each from an index template of its own.
//!
//! ```text
//!   index template `smeltr-<name>`   written once, then the admin's to change
//!     composed of, the last winning:
//!       component template `smeltr-<name>`   the fields of the records written there
//!       the destination's component templates
//! ```
//!
//! A name that Elasticsearch already has is left alone, unless its data stream uses the template made here. In one
//! that does, the fields its records gain are added to the component template, for the backing indexes to come, and to
//! the write index. A field that has a type keeps it.
//!
//! Elasticsearch replaces a template whole, so two workers that add fields at one time can lose one worker's
//! fields. Each reads the template again after it writes, and once more for each deployment.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use ureq::http::Method;

use super::elastic::Client;
use super::elastic_mapping::{Properties, add_missing, differing, properties_of, shared};
use super::http::percent_encode;
use super::{IoError, RecordOf};
use crate::io::settings::{DataStreams, ElasticDestinationConfig};
use crate::sync::Mutex;

/// How long a data stream that could not be created is refused before it is tried again.
const REFUSED_FOR: Duration = Duration::from_secs(30);

/// How many times fields are added before what another worker writes over them is left for the next deployment.
const TRIES: usize = 4;

/// Characters that name several indexes, or that no index name contains. The names are put in patterns and paths, where a
/// record's own `*` would reach every index.
const NOT_IN_A_NAME: &[char] = &['*', '?', ',', '\\', '/', '"', '<', '>', '|', ' ', '#', ':'];

/// The most bytes a data stream's name may have. Its backing index adds 22, as `.ds-<name>-2026.01.01-000001`, and
/// Elasticsearch takes 255.
const LONGEST_NAME: usize = 233;

/// What one destination's senders know of the data streams it writes to.
pub(crate) struct Templates {
    client: Client,
    url: String,
    default_index: String,
    creates: DataStreams,
    /// The destination, as its warnings name it.
    subject: String,
    /// What came of each name and record type tried.
    tried: Mutex<HashMap<(String, Option<RecordOf>), Tried>>,
    /// Held while the cluster is asked, so that one sender creates a data stream and the rest wait for it.
    asking: Mutex<()>,
}

enum Tried {
    Ready,
    Refused { error: IoError, at: Instant },
}

impl Templates {
    pub(crate) fn new(c: &ElasticDestinationConfig, creates: &DataStreams, client: Client, subject: &str) -> Templates {
        Templates {
            client,
            url: c.address.url.trim_end_matches('/').to_string(),
            default_index: c.default_index.clone(),
            creates: creates.clone(),
            subject: subject.to_string(),
            tried: Mutex::default(),
            asking: Mutex::default(),
        }
    }

    /// Readies the data stream `name` for the records of `of`, by `deadline`. A rejection says why it cannot be
    /// created, and any other error is worth another try.
    pub(crate) fn ready(&self, name: &str, of: Option<RecordOf>, deadline: Instant) -> Result<(), IoError> {
        // These name no index, and some would reach several.
        if name.contains(NOT_IN_A_NAME) || name.starts_with(['-', '_', '+']) || matches!(name, "" | "." | "..") {
            return Err(IoError::rejected(format!("{name} is not a name an index can have")));
        }
        let key = (name.to_string(), of);
        if let Some(known) = self.known(&key) {
            return known;
        }
        let _asking = self.asking.lock();
        // Another sender may have asked while this one waited.
        if let Some(known) = self.known(&key) {
            return known;
        }
        let ask = Ask {
            templates: self,
            name,
            template: format!("smeltr-{name}"),
            deadline,
        };
        let empty = Properties::new();
        let own = of
            .and_then(|of| self.creates.mappings.by_record.get(&of))
            .unwrap_or(&empty);
        let mut wanted = own.clone();
        if name == self.default_index {
            wanted = self.creates.mappings.default.clone();
            add_missing(&mut wanted, own);
        }
        let answer = ask
            .ready(own, &wanted)
            .map_err(|e| e.prefixed(&format!("data stream {name}")));
        let tried = match &answer {
            Ok(()) => Tried::Ready,
            Err(e) if e.is_rejection() => Tried::Refused {
                error: e.clone(),
                at: Instant::now(),
            },
            Err(_) => return answer,
        };
        let mut all = self.tried.lock();
        // A name can come from a record, so the refused ones are not kept past their time.
        all.retain(|_, tried| tried.holds());
        all.insert(key, tried);
        answer
    }

    /// What came of `key`, where it was tried and is not yet to be tried again.
    fn known(&self, key: &(String, Option<RecordOf>)) -> Option<Result<(), IoError>> {
        let all = self.tried.lock();
        match all.get(key).filter(|tried| tried.holds())? {
            Tried::Ready => Some(Ok(())),
            Tried::Refused { error, .. } => Some(Err(error.clone())),
        }
    }
}

impl Tried {
    /// Whether the name is not yet to be tried again.
    fn holds(&self) -> bool {
        match self {
            Tried::Ready => true,
            Tried::Refused { at, .. } => at.elapsed() < REFUSED_FOR,
        }
    }
}

/// One data stream being readied.
struct Ask<'a> {
    templates: &'a Templates,
    name: &'a str,
    /// The name of its index template, and of smeltr's component template.
    template: String,
    deadline: Instant,
}

impl Ask<'_> {
    /// Creates the data stream where nothing has its name, and adds the fields of `wanted` it lacks where smeltr
    /// created it. `own` are the fields of the records this is asked for.
    fn ready(&self, own: &Properties, wanted: &Properties) -> Result<(), IoError> {
        match self.get(&self.path(&format!("_resolve/index/{}", self.name)))? {
            None => self.create(wanted)?,
            Some(found) if found["data_streams"].as_array().is_none_or(Vec::is_empty) => return Ok(()),
            Some(_) => {}
        }
        // A data stream of another template is not smeltr's.
        let Some(stream) = self.data_stream()?.filter(|s| s["template"] == self.template.as_str()) else {
            return Ok(());
        };
        let index = (stream["indices"].as_array().and_then(|all| all.last()))
            .and_then(|write| write["index_name"].as_str())
            .ok_or_else(|| IoError::transient("Elasticsearch names no index of it"))?;
        self.add_fields(index, own, wanted)
    }

    /// What Elasticsearch says of the data stream, where there is one.
    fn data_stream(&self) -> Result<Option<Value>, IoError> {
        let answer = self.get(&self.path(&format!("_data_stream/{}", self.name)))?;
        Ok(answer.and_then(|mut a| a.pointer_mut("/data_streams/0").map(Value::take)))
    }

    /// Writes the templates and creates the data stream from them.
    fn create(&self, wanted: &Properties) -> Result<(), IoError> {
        if self.name.contains(char::is_uppercase)
            || self.name.starts_with(".ds-")
            || self.name.starts_with(".fs-")
            || self.name.len() > LONGEST_NAME
        {
            return Err(IoError::rejected("not a name a data stream can have"));
        }
        self.check_priority()?;
        self.add_to_component(wanted)?;

        let creates = &self.templates.creates;
        let composed_of: Vec<&str> = std::iter::once(self.template.as_str())
            .chain(creates.component_templates.iter().map(String::as_str))
            .collect();
        let template = self.path(&format!("_index_template/{}", self.template));
        let body = json!({
            "index_patterns": [self.name],
            "priority": creates.template_priority,
            "data_stream": {},
            "composed_of": composed_of,
        });
        self.put_new(&format!("{template}?create=true"), &template, Some(&body))?;
        let stream = self.path(&format!("_data_stream/{}", self.name));
        self.put_new(&stream, &stream, None)?;
        tracing::info!(
            name: "data_stream_created", target: "destinations",
            destination = %self.templates.subject,
            data_stream = self.name,
            index_template = %self.template,
            "an Elasticsearch destination created a data stream and its index template"
        );
        Ok(())
    }

    /// Refuses the name where another index template of a higher priority matches it. Elasticsearch would apply that one
    /// and say nothing of smeltr's. Elasticsearch itself refuses to write a template of an equal priority.
    fn check_priority(&self) -> Result<(), IoError> {
        let answer = self.get(
            "_index_template?filter_path=index_templates.name,index_templates.index_template.index_patterns,\
             index_templates.index_template.priority",
        )?;
        let all = answer.as_ref().and_then(|a| a["index_templates"].as_array());
        let priority = |t: &Value| t["index_template"]["priority"].as_u64().unwrap_or(0);
        let (own, others): (Vec<&Value>, Vec<&Value>) =
            (all.into_iter().flatten()).partition(|t| t["name"] == self.template.as_str());
        // One written before is the admin's by now, and keeps the priority it has.
        let written = own.first().map(|t| priority(t));
        let ours = written.unwrap_or(self.templates.creates.template_priority.into());
        let above = (others.into_iter())
            .filter(|t| priority(t) > ours)
            .filter(|t| {
                let patterns = t["index_template"]["index_patterns"].as_array();
                (patterns.into_iter().flatten().filter_map(Value::as_str)).any(|pattern| matches(pattern, self.name))
            })
            .max_by_key(|t| priority(t));
        let Some(above) = above else { return Ok(()) };
        let raise = match written {
            Some(_) => format!(
                "in Elasticsearch, raise the priority of index template {}",
                self.template
            ),
            None => "raise the destination's `template priority`".to_string(),
        };
        Err(IoError::rejected(format!(
            "index template {} of priority {} applies to this name before smeltr's own template; {raise}, now {ours}, \
             above {}",
            above["name"].as_str().unwrap_or_default(),
            priority(above),
            priority(above),
        )))
    }

    /// Adds the fields of `wanted` that `index` (the data stream's write index) and smeltr's component template lack.
    /// Where Elasticsearch refuses to add them, a warning says why, and records are still sent.
    fn add_fields(&self, index: &str, own: &Properties, wanted: &Properties) -> Result<(), IoError> {
        let mut refused = None;
        for _ in 0..TRIES {
            let added = match self.add_lacking(index, wanted) {
                Err(e) if e.is_rejection() => {
                    refused = Some(e);
                    continue;
                }
                answer => answer?,
            };
            refused = None;
            if !added {
                break;
            }
        }
        if let Some(why) = refused {
            tracing::warn!(
                name: "fields_not_added", target: "destinations",
                destination = %self.templates.subject,
                data_stream = self.name,
                error = %why,
                "Elasticsearch refused to add new fields to a data stream, and records are still sent"
            );
        }
        let held = properties_of(&self.component()?["template"]);
        for field in differing(&held, own) {
            tracing::warn!(
                name: "field_type_kept", target: "destinations",
                destination = %self.templates.subject,
                data_stream = self.name,
                field = %field.field,
                kept = %field.held,
                written = %field.wanted,
                "a pipeline writes a field as another type than its data stream has, so the data stream keeps its type, and Elasticsearch refuses the values that do not fit it"
            );
        }
        Ok(())
    }

    /// Adds the fields of `wanted` that `index` and smeltr's component template lack, and returns whether either
    /// lacked any. Another worker may have added a field since they were read, and then Elasticsearch can refuse them.
    fn add_lacking(&self, index: &str, wanted: &Properties) -> Result<bool, IoError> {
        let answer = self.get(&self.path(&format!("{index}/_mapping")))?.unwrap_or_default();
        let mut live = properties_of(&answer[index]);
        let added = add_missing(&mut live, wanted);
        if !added.is_empty() {
            let path = format!(
                "{}?write_index_only=true",
                self.path(&format!("{}/_mapping", self.name))
            );
            self.call(Method::PUT, &path, Some(&json!({ "properties": added })))?;
        }
        // A field the index has already, as one Elasticsearch typed itself, keeps the type it has there.
        let kept = self.add_to_component(&shared(&live, wanted))?;
        Ok(kept || !added.is_empty())
    }

    /// Adds the fields of `wanted` that smeltr's component template lacks, creating it where there is none, and returns
    /// whether it was written. What else an admin put in it stays.
    fn add_to_component(&self, wanted: &Properties) -> Result<bool, IoError> {
        let mut body = self.component()?;
        let mut held = properties_of(&body["template"]);
        let lacked = !add_missing(&mut held, wanted).is_empty() || body.is_null();
        if lacked {
            body["template"]["mappings"]["properties"] = Value::Object(held);
            let path = self.path(&format!("_component_template/{}", self.template));
            self.call(Method::PUT, &path, Some(&body))?;
        }
        Ok(lacked)
    }

    /// Smeltr's component template, as it would be written again, or null where there is none.
    fn component(&self) -> Result<Value, IoError> {
        let answer = self.get(&self.path(&format!("_component_template/{}", self.template)))?;
        let mut body = answer
            .and_then(|mut a| {
                a.pointer_mut("/component_templates/0/component_template")
                    .map(Value::take)
            })
            .unwrap_or_default();
        if let Some(said) = body.as_object_mut() {
            // Elasticsearch's answer can have fields of a template that it does not accept in a write.
            said.retain(|key, _| ["template", "version", "_meta", "deprecated"].contains(&key.as_str()));
        }
        Ok(body)
    }

    /// PUTs `body` to `path`, to create what `made` then answers for. Another worker may have created it first.
    fn put_new(&self, path: &str, made: &str, body: Option<&Value>) -> Result<(), IoError> {
        match self.call(Method::PUT, path, body) {
            Err(e) if e.is_rejection() && self.get(made)?.is_none() => Err(e),
            Err(e) if !e.is_rejection() => Err(e),
            _ => Ok(()),
        }
    }

    fn get(&self, path: &str) -> Result<Option<Value>, IoError> {
        self.call(Method::GET, path, None)
    }

    /// Each segment of `path` percent-encoded.
    fn path(&self, path: &str) -> String {
        path.split('/').map(percent_encode).collect::<Vec<_>>().join("/")
    }

    /// The answer to `method` of `path`, or `None` for a 404. Any other status but a success is an error with
    /// Elasticsearch's own reason.
    fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Option<Value>, IoError> {
        let budget = self.deadline.saturating_duration_since(Instant::now());
        if budget.is_zero() {
            return Err(IoError::transient("not ready in time"));
        }
        let url = format!("{}/{path}", self.templates.url);
        let answer = self
            .templates
            .client
            .call(method.clone(), &url, body.map(Value::to_string), budget)?;
        let said: Option<Value> = serde_json::from_slice(&answer.body).ok();
        match answer.status {
            200..300 => said
                .map(Some)
                .ok_or_else(|| IoError::transient(format!("{method} {path} answered what is not JSON"))),
            404 => Ok(None),
            status => {
                let why = (said.as_ref().and_then(|said| said["error"]["reason"].as_str()))
                    .map_or_else(|| answer.describe(), str::to_string);
                Err(IoError::of_status(
                    status,
                    format!("{method} {path} answered {status}: {why}"),
                ))
            }
        }
    }
}

/// Whether the index pattern `pattern`, whose `*` stands for any text, matches `name`.
fn matches(pattern: &str, name: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == name,
        Some((start, rest)) => (name.strip_prefix(start)).is_some_and(|name| {
            (name.char_indices().map(|(i, _)| i).chain([name.len()])).any(|i| matches(rest, &name[i..]))
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_patterns_star_stands_for_any_text() {
        for (pattern, name, want) in [
            ("logs", "logs", true),
            ("logs", "logs-a", false),
            ("logs-*", "logs-", true),
            ("logs-*-*", "logs-app-prod", true),
            ("logs-*-*", "logs-app", false),
            ("*-prod", "logs-app-prod", true),
            ("*-prod", "logs-prod-1", false),
        ] {
            assert_eq!(matches(pattern, name), want, "{pattern} {name}");
        }
    }
}
