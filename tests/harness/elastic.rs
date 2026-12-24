//! A destination that creates data streams, and the part of Elasticsearch it asks: what keeps templates, data streams
//! and mappings. Each answer's status and shape is what Elasticsearch 8.15 gave for the same request.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};
use smeltr::io::Destination;
use smeltr::io::elastic_mapping::Properties;
use smeltr::io::settings::{Address, DataStreams, DestinationKind, ElasticDestinationConfig, Mappings, RecordOf};

/// What the cluster holds. A test puts in what an admin made, and reads what a destination did.
#[derive(Default)]
pub struct Catalog {
    /// Each component template's `component_template`.
    pub components: BTreeMap<String, Value>,
    /// Each index template, as it was written.
    pub templates: BTreeMap<String, Value>,
    pub streams: BTreeMap<String, Stream>,
    /// Each plain index's `mappings.properties`.
    pub indexes: BTreeMap<String, Value>,
    /// Each alias, of a plain index.
    pub aliases: Vec<String>,
    /// The most fields a data stream's index takes, where it has a limit.
    pub field_limit: Option<usize>,
    /// Every request but a GET, in order, as `METHOD path`.
    pub writes: Vec<String>,
}

/// A data stream with one backing index.
pub struct Stream {
    pub template: String,
    /// Its write index's `mappings.properties`.
    pub properties: Value,
}

type Answer = (u16, Value);

fn refused(kind: &str, reason: String) -> Answer {
    (400, json!({"error": {"type": kind, "reason": reason}, "status": 400}))
}

fn missing() -> Answer {
    (
        404,
        json!({"error": {"type": "resource_not_found_exception", "reason": "not found"}, "status": 404}),
    )
}

fn done() -> Answer {
    (200, json!({"acknowledged": true}))
}

/// Whether `pattern`, which has at most one `*`, matches `name`.
fn matches(pattern: &str, name: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == name,
        Some((start, end)) => name.len() >= start.len() + end.len() && name.starts_with(start) && name.ends_with(end),
    }
}

/// Lays `over` on `under`: a field both have takes `over`'s type, and an object the fields of both.
fn lay(under: &mut Value, over: &Value) {
    for (key, mapping) in over.as_object().into_iter().flatten() {
        match under.get_mut(key) {
            Some(has) if has.get("properties").is_some() && mapping.get("properties").is_some() => {
                lay(&mut has["properties"], &mapping["properties"]);
            }
            _ => under[key] = mapping.clone(),
        }
    }
}

/// The first field of `new` that `held` gives another type, as Elasticsearch refuses to change it.
fn changed(held: &Value, new: &Value) -> Option<String> {
    new.as_object()?.iter().find_map(|(key, mapping)| {
        let has = held.get(key)?;
        if has.get("type") != mapping.get("type") {
            return Some(format!(
                "mapper [{key}] cannot be changed from type [{}] to [{}]",
                has["type"].as_str().unwrap_or("object"),
                mapping["type"].as_str().unwrap_or("object")
            ));
        }
        changed(has.get("properties")?, mapping.get("properties")?)
    })
}

/// `segment` with each `%` and its two digits as the byte they name.
fn unescaped(segment: &str) -> String {
    let mut parts = segment.split('%');
    let mut out = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        out.push(u8::from_str_radix(&part[..2], 16).expect("two hexadecimal digits"));
        out.extend_from_slice(&part.as_bytes()[2..]);
    }
    String::from_utf8(out).expect("an escaped name is UTF-8")
}

impl Catalog {
    /// The answer to a request for `target`, or `None` for a request that is not about templates, streams or mappings.
    pub fn answer(&mut self, method: &str, target: &str, body: &[u8]) -> Option<Answer> {
        let (path, query) = target
            .trim_start_matches('/')
            .split_once('?')
            .unwrap_or((target.trim_start_matches('/'), ""));
        let segments: Vec<String> = path.split('/').map(unescaped).collect();
        let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
        let body: Value = serde_json::from_slice(body).unwrap_or_default();
        let answer = match (method, segments.as_slice()) {
            ("GET", ["_resolve", "index", name]) => self.resolve(name),
            ("GET", ["_data_stream", name]) => self.stream(name),
            ("PUT", ["_data_stream", name]) => self.create_stream(name),
            ("GET", ["_component_template", name]) => match self.components.get(*name) {
                Some(c) => (
                    200,
                    json!({"component_templates": [{"name": name, "component_template": c}]}),
                ),
                None => missing(),
            },
            ("PUT", ["_component_template", name]) => {
                self.components.insert(name.to_string(), body);
                done()
            }
            ("GET", ["_index_template"]) => {
                let all: Vec<Value> = (self.templates.iter())
                    .map(|(name, t)| json!({"name": name, "index_template": t}))
                    .collect();
                (200, json!({ "index_templates": all }))
            }
            ("GET", ["_index_template", name]) => match self.templates.get(*name) {
                Some(t) => (200, json!({"index_templates": [{"name": name, "index_template": t}]})),
                None => missing(),
            },
            ("PUT", ["_index_template", name]) => self.put_template(name, body, query.contains("create=true")),
            ("GET", [name, "_mapping"]) => self.mapping(name),
            ("PUT", [name, "_mapping"]) => self.put_mapping(name, &body["properties"]),
            _ => return None,
        };
        if method != "GET" {
            self.writes.push(format!("{method} {path}"));
        }
        Some(answer)
    }

    /// The index templates whose patterns match `name`.
    fn matching(&self, name: &str) -> Vec<String> {
        (self.templates.iter())
            .filter(|(_, t)| {
                (t["index_patterns"].as_array().into_iter().flatten()).any(|p| matches(p.as_str().unwrap(), name))
            })
            .map(|(template, _)| template.clone())
            .collect()
    }

    /// The index template that applies to `name`.
    fn applied(&self, name: &str) -> Option<String> {
        (self.matching(name).into_iter()).max_by_key(|t| self.templates[t]["priority"].as_u64())
    }

    fn is_alias(&self, name: &str) -> bool {
        self.aliases.iter().any(|alias| alias == name)
    }

    fn resolve(&self, name: &str) -> Answer {
        let named = |there: bool| if there { json!([{ "name": name }]) } else { json!([]) };
        let (index, alias) = (self.indexes.contains_key(name), self.is_alias(name));
        let stream = self.streams.contains_key(name);
        if !(index || alias || stream) {
            return missing();
        }
        (
            200,
            json!({"indices": named(index), "aliases": named(alias), "data_streams": named(stream)}),
        )
    }

    fn stream(&self, name: &str) -> Answer {
        if self.indexes.contains_key(name) {
            return (200, json!({"data_streams": []}));
        }
        if self.is_alias(name) {
            return refused(
                "illegal_argument_exception",
                format!(
                    "The provided expression [{name}] matches an alias, specify the corresponding concrete indices instead."
                ),
            );
        }
        match self.streams.get(name) {
            Some(s) => (
                200,
                json!({"data_streams": [{
                    "name": name,
                    "template": s.template,
                    "indices": [{"index_name": backing(name)}],
                }]}),
            ),
            None => missing(),
        }
    }

    fn create_stream(&mut self, name: &str) -> Answer {
        if self.streams.contains_key(name) {
            return refused(
                "resource_already_exists_exception",
                format!("data_stream [{name}] already exists"),
            );
        }
        let applied = self
            .applied(name)
            .filter(|t| self.templates[t].get("data_stream").is_some());
        let Some(template) = applied else {
            return refused(
                "illegal_argument_exception",
                format!("no matching index template found for data stream [{name}]"),
            );
        };
        let mut properties = json!({"@timestamp": {"type": "date"}});
        for component in self.templates[&template]["composed_of"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let template = &self.components[component.as_str().unwrap()]["template"];
            lay(&mut properties, &template["mappings"]["properties"]);
        }
        self.streams.insert(name.to_string(), Stream { template, properties });
        done()
    }

    fn put_template(&mut self, name: &str, body: Value, create: bool) -> Answer {
        if create && self.templates.contains_key(name) {
            return refused(
                "illegal_argument_exception",
                format!("index template [{name}] already exists"),
            );
        }
        let lacks: Vec<&str> = (body["composed_of"].as_array().into_iter().flatten())
            .filter_map(Value::as_str)
            .filter(|c| !self.components.contains_key(*c))
            .collect();
        if !lacks.is_empty() {
            return refused(
                "invalid_index_template_exception",
                format!(
                    "index_template [{name}] invalid, cause [index template [{name}] specifies component templates {lacks:?} that do not exist]"
                ),
            );
        }
        // A destination names one index in its pattern, so another's pattern overlaps it by matching it.
        let pattern = body["index_patterns"][0].as_str().unwrap();
        let equal = (self.matching(pattern).into_iter())
            .find(|other| other != name && self.templates[other]["priority"] == body["priority"]);
        if let Some(other) = equal {
            return refused(
                "illegal_argument_exception",
                format!(
                    "index template [{name}] has index patterns [{pattern}] matching patterns from existing templates \
                     [{other}] that have the same priority [{}], multiple index templates may not match during index \
                     creation, please use a different priority",
                    body["priority"]
                ),
            );
        }
        self.templates.insert(name.to_string(), body);
        done()
    }

    /// The mapping of an index, a data stream or its backing index.
    fn mapping(&self, name: &str) -> Answer {
        let stream = (self.streams.iter()).find(|(stream, _)| *stream == name || backing(stream) == name);
        let (index, properties) = match (stream, self.indexes.get(name)) {
            (Some((stream, s)), _) => (backing(stream), &s.properties),
            (None, Some(properties)) => (name.to_string(), properties),
            (None, None) => return missing(),
        };
        (
            200,
            json!(Map::from_iter([(
                index,
                json!({"mappings": {"properties": properties}})
            )])),
        )
    }

    fn put_mapping(&mut self, name: &str, new: &Value) -> Answer {
        let Some(stream) = self.streams.get_mut(name) else {
            return missing();
        };
        if let Some(reason) = changed(&stream.properties, new) {
            return refused("illegal_argument_exception", reason);
        }
        let mut grown = stream.properties.clone();
        lay(&mut grown, new);
        if let Some(limit) = self
            .field_limit
            .filter(|limit| grown.as_object().unwrap().len() > *limit)
        {
            return refused(
                "illegal_argument_exception",
                format!("Limit of total fields [{limit}] has been exceeded"),
            );
        }
        stream.properties = grown;
        done()
    }
}

fn backing(stream: &str) -> String {
    format!(".ds-{stream}-2026.01.01-000001")
}

/// A component template that maps `properties` and sets nothing else.
pub fn component(properties: Value) -> Value {
    json!({"template": {"mappings": {"properties": properties}}})
}

/// A destination whose default index is `logs`, creating data streams for records of `by_record`.
pub fn creating(
    url: &str,
    default_index: &str,
    component_templates: &[&str],
    by_record: &[(RecordOf, Value)],
) -> Box<dyn Destination> {
    let by_record: Vec<(RecordOf, Properties)> = by_record
        .iter()
        .map(|(of, p)| (*of, p.as_object().unwrap().clone()))
        .collect();
    let mut default = Properties::new();
    for (_, fields) in &by_record {
        for (key, mapping) in fields {
            default.entry(key).or_insert_with(|| mapping.clone());
        }
    }
    let kind = DestinationKind::Elasticsearch(ElasticDestinationConfig {
        address: Address::new(url),
        sniff: None,
        default_index: default_index.into(),
        auth: None,
        basic: None,
        action: Default::default(),
        gzip: None,
        id_field: None,
        in_flight: 1,
        max_bulk_bytes: 5 * 1024 * 1024,
        creates: Some(DataStreams {
            component_templates: component_templates.iter().map(|c| c.to_string()).collect(),
            template_priority: DataStreams::DEFAULT_PRIORITY,
            mappings: Arc::new(Mappings {
                default,
                by_record: by_record.into_iter().collect(),
            }),
        }),
    });
    smeltr::io::build_destination(
        &crate::harness::destination(kind),
        &crate::harness::queue_account(),
        smeltr::metrics::MetricsHandle::new(Arc::new(smeltr::metrics::Metrics::new()), "test"),
        &Default::default(),
        None,
    )
    .unwrap()
}
