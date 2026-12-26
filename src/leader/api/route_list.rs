//! The route list, for the routes under `/api/` outside `/api/worker/`: each route on it is registered once, with what
//! it does and the types its handler takes and answers.
//!
//! ```mermaid
//! flowchart LR
//!   L["route list<br/>(path, method, what it does, handler)"] --> R[the leader's router]
//!   L --> A["the AI agent's catalog,<br/>without what is not the agent's to call"]
//!   L --> O["website/src/lib/openapi.json"] --> W[the website's API reference]
//! ```
//!
//! A route's types are read from its handler's signature, so a route's described types cannot differ from its handler's.
//! Each module of `api` registers its handlers' routes in its `routes`, and `api::listed_routes` gathers them.

use axum::extract::rejection::JsonRejection;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Multipart, Path, Query, State};
use axum::handler::Handler;
use axum::http::{HeaderMap, Method};
use axum::middleware::map_response;
use axum::response::{Redirect, Response};
use axum::routing::{MethodFilter, MethodRouter};
use axum::{Json, Router};
use schemars::generate::SchemaSettings;
use schemars::transform::{RecursiveTransform, Transform};
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde_json::{Map, Value, json};

use crate::leader::access::Level;
use crate::leader::agent;
use crate::leader::api::policy::{self, Need};
use crate::leader::envelope::{ANY, ApiError, At, Envelope, Refusal, codes, refused_with};

/// Where an OpenAPI document holds the types its routes share.
const COMPONENTS: &str = "/components/schemas";

/// The types the routes share, by whether a request or an answer holds them: a field with a default may be left out
/// of a request and is always in an answer.
pub(crate) struct Types {
    requests: SchemaGenerator,
    answers: SchemaGenerator,
}

impl Types {
    fn new() -> Types {
        let settings = SchemaSettings::draft2020_12().with_transform(RecursiveTransform(undescribed));
        let at = |path: String| settings.clone().with(|s| s.definitions_path = path.into());
        Types {
            requests: at(COMPONENTS.into()).for_deserialize().into_generator(),
            answers: at(format!("{COMPONENTS}/Answer")).for_serialize().into_generator(),
        }
    }

    /// The schema of `T` as one field of a request.
    pub(crate) fn request_part<T: JsonSchema>(&mut self) -> Value {
        self.requests.subschema_for::<T>().into()
    }
}

/// Drops the descriptions. They are the code's comments, written for whoever reads the code.
fn undescribed(schema: &mut Schema) {
    schema.remove("description");
}

/// `T`'s own schema, the types it holds left in `types`.
fn shape<T: JsonSchema>(types: &mut SchemaGenerator) -> Schema {
    let mut schema = T::json_schema(types);
    RecursiveTransform(undescribed).transform(&mut schema);
    schema
}

/// What a route takes and answers.
#[derive(Default)]
pub(crate) struct Shapes {
    pub query: Option<Value>,
    pub body: Option<Value>,
    /// The parts of a request that is an upload rather than JSON.
    pub upload: Option<Schema>,
    pub answer: Option<Schema>,
    /// The content type of an answer that is not JSON.
    pub content_type: Option<&'static str>,
    /// A header it reads, beside its caller's credential.
    pub header: Option<&'static str>,
    /// Whether it checks the caller's own browser session itself.
    pub own_session: bool,
    /// Whether it answers by sending the browser to another address.
    pub redirect: bool,
}

/// One argument of a handler, or its answer: what it adds to the route's shapes.
pub(crate) trait Shaped {
    /// The statuses it can refuse a request with, as [`codes`].
    const REFUSES: u16 = 0;
    /// The status of the answer when nothing is refused.
    const DONE: u16 = 200;

    fn shape(_types: &mut Types, _shapes: &mut Shapes) {}
}

impl<T> Shaped for State<T> {}
impl<T> Shaped for Extension<T> {}
impl<T> Shaped for Path<T> {
    const REFUSES: u16 = codes([400]);
}
impl Shaped for HeaderMap {}
impl<T> Shaped for ConnectInfo<T> {}

impl<T: JsonSchema> Shaped for Query<T> {
    const REFUSES: u16 = codes([400]);

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        let mut query = shape::<T>(&mut types.requests).to_value();
        // A handler may take its query as several types, each with its own fields.
        if let Some(before) = shapes.query.take() {
            query = merged(&before, &query);
        }
        shapes.query = Some(query);
    }
}

impl<T: JsonSchema> Shaped for Json<T> {
    const REFUSES: u16 = codes([400, 413, 415, 422]);

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.body = Some(shape::<T>(&mut types.requests).to_value());
    }
}

impl Shaped for Multipart {
    const REFUSES: u16 = codes([400, 413]);

    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.upload = Some(json_schema!({
            "type": "object",
            "properties": { "file": { "type": "string", "contentMediaType": "application/octet-stream" } },
            "required": ["file"],
        }));
    }
}

impl<T: JsonSchema> Shaped for Envelope<T> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.answer = Some(shape::<T>(&mut types.answers));
    }
}

impl<const CODES: u16> Shaped for Refusal<CODES> {
    const REFUSES: u16 = CODES;
}

/// A body whose handler words the refusal itself.
impl Shaped for JsonRejection {}

impl<const STATUS: u16, T: Shaped> Shaped for At<STATUS, T> {
    const DONE: u16 = STATUS;

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

impl<T: Shaped, Refused: Shaped> Shaped for Result<T, Refused> {
    const REFUSES: u16 = T::REFUSES | Refused::REFUSES;
    const DONE: u16 = T::DONE;

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

/// An argument that may be left out is described like any other. For a body, an empty object does the same as no body.
impl<T: Shaped> Shaped for Option<T> {
    const REFUSES: u16 = T::REFUSES;

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

/// An answer with headers of its own.
impl<Headers, T: Shaped> Shaped for (Headers, T) {
    const REFUSES: u16 = T::REFUSES;
    const DONE: u16 = T::DONE;

    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

impl Shaped for Redirect {
    const DONE: u16 = 303;

    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.redirect = true;
    }
}

/// The statuses a route answers with.
#[derive(Clone, Copy)]
pub(crate) struct Answers {
    done: u16,
    /// As [`codes`].
    refuses: u16,
}

impl Answers {
    /// Stops a build with debug assertions when a handler answers with a status its type does not list. The compiler
    /// finds this for a status written in the code. A store error, a Git error and an answer that is refused with
    /// fields of its own have a status that is known only here.
    async fn check(self, handler: &str, answer: Response) -> Response {
        let status = answer.status().as_u16();
        let listed = [self.done, 500, 503].contains(&status) || refused_with(self.refuses).any(|code| code == status);
        assert!(listed, "{handler} answered {status}, which its type does not list");
        answer
    }
}

/// A handler whose arguments, `Args`, and answer all say what they add to its route's shapes.
pub(crate) trait Described<Args> {
    const ANSWERS: Answers;

    fn shapes(types: &mut Types) -> Shapes;
}

macro_rules! described {
    ($($arg:ident)*) => {
        impl<Handling, Answering, Answer: Shaped, $($arg: Shaped),*> Described<($($arg,)*)> for Handling
        where
            Handling: Fn($($arg),*) -> Answering,
            Answering: Future<Output = Answer>,
        {
            const ANSWERS: Answers = Answers {
                done: Answer::DONE,
                refuses: {
                    assert!(Answer::REFUSES != ANY, "the handler's type names no codes");
                    Answer::REFUSES $(| $arg::REFUSES)*
                },
            };

            fn shapes(types: &mut Types) -> Shapes {
                let mut shapes = Shapes::default();
                $($arg::shape(types, &mut shapes);)*
                Answer::shape(types, &mut shapes);
                shapes
            }
        }
    };
}
described!();
described!(A);
described!(A B);
described!(A B C);
described!(A B C D);
described!(A B C D E);
described!(A B C D E F);

/// One route on the list.
pub(crate) struct Listed {
    path: &'static str,
    operation: Operation,
}

impl Listed {
    /// Whether this is `method` on `path`.
    pub(crate) fn is(&self, method: &str, path: &str) -> bool {
        self.operation.method == method && self.path == path
    }
}

/// What a path does for one HTTP method.
struct Operation {
    method: Method,
    /// What it does, in one line.
    summary: &'static str,
    /// What a caller must know to use it, or empty.
    note: &'static str,
    answers: Answers,
    shapes: fn(&mut Types) -> Shapes,
}

/// The methods of one path, as axum's own `MethodRouter`, each with what it does.
pub(crate) struct Methods<S> {
    router: MethodRouter<S>,
    list: Vec<Operation>,
}

impl<S: Clone + Send + Sync + 'static> Methods<S> {
    pub(crate) fn new() -> Self {
        Methods {
            router: MethodRouter::new(),
            list: Vec::new(),
        }
    }

    pub(crate) fn get<H, T, A>(self, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        self.on(Method::GET, summary, note, handler)
    }

    pub(crate) fn post<H, T, A>(self, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        self.on(Method::POST, summary, note, handler)
    }

    pub(crate) fn put<H, T, A>(self, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        self.on(Method::PUT, summary, note, handler)
    }

    pub(crate) fn patch<H, T, A>(self, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        self.on(Method::PATCH, summary, note, handler)
    }

    pub(crate) fn delete<H, T, A>(self, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        self.on(Method::DELETE, summary, note, handler)
    }

    /// Takes a request body of up to `bytes`, for the methods added before it.
    pub(crate) fn up_to(mut self, bytes: usize) -> Self {
        self.router = self.router.layer(DefaultBodyLimit::max(bytes));
        self
    }

    fn on<H, T, A>(mut self, method: Method, summary: &'static str, note: &'static str, handler: H) -> Self
    where
        H: Handler<T, S> + Described<A>,
        T: 'static,
    {
        let filter = MethodFilter::try_from(method.clone()).expect("axum routes this method");
        let mut router = MethodRouter::new().on(filter, handler);
        if cfg!(debug_assertions) {
            router = router.route_layer(map_response(|answer| {
                H::ANSWERS.check(std::any::type_name::<H>(), answer)
            }));
        }
        self.router = self.router.merge(router);
        self.list.push(Operation {
            method,
            summary,
            note,
            answers: H::ANSWERS,
            shapes: H::shapes,
        });
        self
    }
}

/// Routes and their list, built together.
pub(crate) struct Routes<S> {
    pub router: Router<S>,
    pub list: Vec<Listed>,
}

impl<S: Clone + Send + Sync + 'static> Routes<S> {
    pub(crate) fn new() -> Self {
        Routes {
            router: Router::new(),
            list: Vec::new(),
        }
    }

    pub(crate) fn route(mut self, path: &'static str, methods: Methods<S>) -> Self {
        self.router = self.router.route(path, methods.router);
        let listed = methods.list.into_iter();
        self.list.extend(listed.map(|operation| Listed { path, operation }));
        self
    }

    pub(crate) fn merge(mut self, other: Self) -> Self {
        self.router = self.router.merge(other.router);
        self.list.extend(other.list);
        self
    }
}

/// `list` as routes of the AI agent's catalog, without the uploads, which it cannot send. The text is leaked: the
/// catalog is built once and lives as long as the process.
pub(crate) fn for_agent(list: &[Listed]) -> Vec<agent::Route> {
    let mut types = Types::new();
    let mut described = Vec::new();
    for Listed { path, operation } in list {
        let shapes = (operation.shapes)(&mut types);
        if shapes.upload.is_some() {
            continue;
        }
        let query = match &shapes.query {
            Some(query) => format!(
                "Query: {}.",
                fields_in_short(query, "", types.requests.definitions()).join(", ")
            ),
            None => "No query.".to_string(),
        };
        let body = shapes.body.map(|body| as_json(&body, types.requests.definitions()));
        let said = format!("{}. {}", operation.summary, operation.note);
        described.push(agent::Route {
            method: operation.method.as_str().to_string().leak(),
            path,
            what: format!("{} {query}", said.trim_end()).leak(),
            body: body.unwrap_or_default().leak(),
        });
    }
    described
}

/// A request's body, or a type that one contains, as the API reference and the AI agent show it: a JSON object with each
/// field's type as its value. A type that takes one of several forms is written as each of them.
fn as_json(schema: &Value, types: &Map<String, Value>) -> String {
    if schema["items"].is_object() {
        return type_in_short(schema, types);
    }
    let Some(forms) = forms(schema) else {
        return format!("{{\n  {}\n}}", fields_in_short(schema, "\"", types).join(",\n  "));
    };
    let form = |form: &Value| {
        // Each kind of source or destination has its settings in a type of its own.
        let settings = named(form, types).unwrap_or(&Value::Null);
        as_json(&merged(&merged(schema, form), settings), types)
    };
    forms.iter().map(form).collect::<Vec<_>>().join("\nor\n")
}

/// Each field of `object` with its type, its name in `quote`s. A `?` marks a field that may be left out, and `=` gives
/// its default.
fn fields_in_short(object: &Value, quote: &str, types: &Map<String, Value>) -> Vec<String> {
    let field = |(name, schema): (String, Value)| {
        let optional = if requires(object, &name) { "" } else { "?" };
        // A null default says only that the field may be left out.
        let default = schema.get("default").filter(|default| !default.is_null());
        let default = default.map(|default| format!(" = {default}")).unwrap_or_default();
        format!(
            "{quote}{name}{quote}{optional}: {}{default}",
            type_in_short(&schema, types)
        )
    };
    let mut fields: Vec<_> = fields(object).into_iter().collect();
    // The `type` that tells one form from another comes first.
    fields.sort_by_key(|(_, schema)| schema.get("const").is_none());
    fields.into_iter().map(field).collect()
}

/// A type's name where it is an object, or else its values.
fn type_in_short(schema: &Value, types: &Map<String, Value>) -> String {
    if let Some(choices) = choices(schema) {
        return choices.join("|");
    }
    if let Some(definition) = named(schema, types) {
        return match is_object(definition) {
            true => shown_name(name_of(schema).unwrap_or_default()).to_string(),
            false => type_in_short(definition, types),
        };
    }
    if let Some(item) = schema.get("items") {
        return type_in_short(item, types) + "[]";
    }
    if schema["properties"].is_object() {
        return format!("{{ {} }}", fields_in_short(schema, "\"", types).join(", "));
    }
    if schema["additionalProperties"].is_object() {
        return format!(
            "{{ [name]: {} }}",
            type_in_short(&schema["additionalProperties"], types)
        );
    }
    // A type that may be null is written as a list of types, or as one of several schemas.
    let several: Vec<String> = match (&schema["type"], schema["anyOf"].as_array()) {
        (Value::String(name), _) => return name.clone(),
        (Value::Array(names), _) => names.iter().filter_map(Value::as_str).map(str::to_string).collect(),
        (_, Some(schemas)) => schemas.iter().map(|one| type_in_short(one, types)).collect(),
        _ => return "any".to_string(),
    };
    let named: Vec<_> = several.into_iter().filter(|name| name != "null").collect();
    named.join("|")
}

/// The types that a request's fields name, each as the API reference shows it. The settings of one kind of source or
/// destination are part of that kind.
fn named_types(types: &Map<String, Value>) -> Map<String, Value> {
    let forms = types.values().filter_map(forms).flatten();
    let kinds = forms.filter(|form| form["properties"].is_object());
    let settings: Vec<_> = kinds.filter_map(name_of).collect();
    let shown = types
        .iter()
        .filter(|(name, schema)| is_object(schema) && !settings.contains(&name.as_str()));
    shown
        .map(|(name, schema)| (shown_name(name).to_string(), as_json(schema, types).into()))
        .collect()
}

/// The name of the type that `schema` refers to.
fn name_of(schema: &Value) -> Option<&str> {
    schema["$ref"].as_str()?.rsplit('/').next()
}

fn named<'a>(schema: &Value, types: &'a Map<String, Value>) -> Option<&'a Value> {
    types.get(name_of(schema)?)
}

/// A type's name as readers see it: without `Dto`, the code's mark for a type that is stored or sent.
fn shown_name(name: &str) -> &str {
    name.trim_end_matches("Dto")
}

/// The forms of a type that takes one of several.
fn forms(schema: &Value) -> Option<&Vec<Value>> {
    schema.get("oneOf").or(schema.get("anyOf"))?.as_array()
}

/// Whether every form of a type is an object with fields.
fn is_object(schema: &Value) -> bool {
    schema["properties"].is_object() || forms(schema).is_some_and(|forms| forms.iter().all(is_object))
}

/// The values of a type that is a choice of a few.
fn choices(schema: &Value) -> Option<Vec<String>> {
    if let Some(values) = schema["enum"].as_array() {
        return Some(values.iter().map(Value::to_string).collect());
    }
    if let Some(value) = schema.get("const") {
        return Some(vec![value.to_string()]);
    }
    // When the code comments on a choice's value, the schema has an entry for that value alone.
    let each = schema["oneOf"].as_array()?.iter();
    Some(each.map(choices).collect::<Option<Vec<_>>>()?.concat())
}

/// `list` as an OpenAPI 3.1 document.
pub(crate) fn openapi(list: &[Listed]) -> Value {
    let mut types = Types::new();
    let mut paths = Map::new();
    let error = types.answers.subschema_for::<ApiError>();
    for Listed { path, operation } in list {
        let shapes = (operation.shapes)(&mut types);
        // axum's `{*path}` takes the rest of a path, and OpenAPI has only `{path}`.
        let named_path = path.replace("{*", "{");
        let named = |part: &str| Some(part.strip_prefix('{')?.strip_suffix('}')?.to_string());
        let mut parameters: Vec<Value> = (named_path.split('/').filter_map(named))
            .map(|name| json!({ "name": name, "in": "path", "required": true, "schema": { "type": "string" } }))
            .collect();
        if let Some(query) = &shapes.query {
            for (name, schema) in fields(query) {
                let required = requires(query, &name);
                parameters.push(json!({ "name": name, "in": "query", "required": required, "schema": schema }));
            }
        }
        if let Some(name) = shapes.header {
            parameters.push(json!({ "name": name, "in": "header", "schema": { "type": "string" } }));
        }
        let answer = shapes.answer.unwrap_or_default();
        let answers = |ok: bool| match shapes.content_type {
            Some(content_type) if ok => json!({ content_type: {} }),
            _ => json!({ "application/json": { "schema": enveloped(&answer, &error, ok) } }),
        };
        let session = match operation.method.is_safe() {
            true => json!({ "session": [] }),
            false => json!({ "session": [], "csrf": [] }),
        };
        let security = match need(&operation.method, path) {
            Need::Public if shapes.own_session => json!([session]),
            Need::Public => json!([]),
            _ => json!([{ "key": [] }, session]),
        };
        let done = match shapes.redirect {
            true => json!({ "303": { "description": "`Location` says where the browser goes next." } }),
            false => {
                let done = operation.answers.done.to_string();
                json!({ done: { "description": "Done. `errors` holds any warnings.", "content": answers(true) } })
            }
        };
        let mut described = json!({
            "summary": operation.summary,
            "description": operation.note,
            "x-smeltr-access": access(&operation.method, path, shapes.own_session),
            "x-smeltr-query": shapes.query.as_ref().map(|query| fields_in_short(query, "", types.requests.definitions()).join(", ")),
            "x-smeltr-body": shapes.body.as_ref().map(|body| as_json(body, types.requests.definitions())),
            "security": security,
            "parameters": parameters,
            "responses": done,
        });
        let gate = match need(&operation.method, path) {
            Need::Public => 0,
            Need::Account => codes([400, 401]),
            _ => codes([400, 401, 403]),
        };
        for code in refused_with(operation.answers.refuses | gate) {
            described["responses"][code.to_string()] = json!({ "$ref": "#/components/responses/Refused" });
        }
        described["responses"]["default"] =
            json!({ "description": "Refused. `errors` says why.", "content": answers(false) });
        let json = shapes.body.map(|body| ("application/json", body));
        if let Some((content_type, body)) =
            json.or(shapes.upload.map(|parts| ("multipart/form-data", parts.to_value())))
        {
            described["requestBody"] = json!({ "required": true, "content": { content_type: { "schema": body } } });
        }
        let methods = paths.entry(named_path).or_insert_with(|| json!({}));
        methods[operation.method.as_str().to_lowercase()] = described;
    }
    let mut schemas = types.requests.take_definitions(true);
    let named_types = named_types(&schemas);
    let answers = types.answers.take_definitions(true);
    schemas.extend(
        answers
            .into_iter()
            .map(|(name, schema)| (format!("Answer{name}"), schema)),
    );
    let document = json!({
        "openapi": "3.1.0",
        "info": { "title": "Smeltr operator API", "version": "unreleased" },
        "paths": paths,
        "x-smeltr-types": named_types,
        "components": {
            "schemas": schemas,
            "responses": { "Refused": {
                "description": "Refused. `errors` says why.",
                "content": { "application/json": { "schema": enveloped(&Schema::default(), &error, false) } },
            } },
            "securitySchemes": {
                "key": { "type": "http", "scheme": "bearer" },
                "session": { "type": "apiKey", "in": "cookie", "name": super::gate::SECURE_COOKIE },
                "csrf": { "type": "apiKey", "in": "header", "name": super::gate::CSRF_HEADER },
            },
        },
    });
    // A generator names a type by its path and its name; one path segment holds both here.
    let text = document.to_string().replace("schemas/Answer/", "schemas/Answer");
    serde_json::from_str(&text).expect("a document that was JSON")
}

/// An object's fields and their schemas.
fn fields(object: &Value) -> Map<String, Value> {
    object["properties"].as_object().cloned().unwrap_or_default()
}

/// The object with the fields of both.
fn merged(one: &Value, other: &Value) -> Value {
    let mut every = fields(one);
    every.extend(fields(other));
    let required = |of: &Value| of["required"].as_array().cloned().unwrap_or_default();
    let required = [required(one), required(other)].concat();
    json!({ "type": "object", "properties": every, "required": required })
}

/// Whether `object` must have the field `name`.
fn requires(object: &Value, name: &str) -> bool {
    let required = object["required"].as_array();
    required.is_some_and(|required| required.iter().any(|field| field == name))
}

/// `answer` in the envelope every JSON route answers. A refusal need not hold the route's own fields.
fn enveloped(answer: &Schema, error: &Schema, ok: bool) -> Value {
    let mut fields = fields(answer.as_value());
    fields.insert("ok".into(), json!({ "const": ok }));
    fields.insert("errors".into(), json!({ "type": "array", "items": error }));
    let own = answer.get("required").filter(|_| ok).and_then(Value::as_array);
    let required: Vec<Value> = [json!("ok"), json!("errors")]
        .into_iter()
        .chain(own.into_iter().flatten().cloned())
        .collect();
    json!({ "type": "object", "properties": fields, "required": required })
}

/// What the gate asks of whoever calls `method` on `path`.
fn need(method: &Method, path: &str) -> Need {
    let called: Vec<&str> = (path.split('/'))
        .map(|part| if part.starts_with('{') { "any" } else { part })
        .collect();
    policy::need(method, &called.join("/"))
}

/// [`need`], as the API reference says it.
fn access(method: &Method, path: &str, own_session: bool) -> String {
    let named = |level| match level {
        Level::Viewer => "Viewer",
        Level::Editor => "Editor",
        Level::Deployer => "Deployer",
    };
    match need(method, path) {
        Need::Area { level, .. } => format!("{} in this area", named(level)),
        Need::Somewhere(level) => format!("{} in at least one area", named(level)),
        Need::Change(level) => format!("{} in every area the change touches", named(level)),
        Need::Account => "Signed-in account".to_string(),
        Need::Public if own_session => "Browser session".to_string(),
        Need::Public => "Public".to_string(),
        Need::Administrator => "Administrator".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::leader::api::listed_routes;

    #[test]
    fn a_requests_fields_are_shown_with_their_choices_and_defaults() {
        let document = openapi(&listed_routes());
        let paths = &document["paths"];
        let series = paths["/api/series"]["get"]["x-smeltr-query"].as_str().unwrap();
        for field in [
            "metric: string,",
            "draw?: \"perSecond\"|\"totals\" = \"perSecond\"",
            "windowMinutes?: integer = 60",
        ] {
            assert!(series.contains(field), "{field} is not in {series}");
        }
        assert_eq!(
            paths["/api/enrollment-codes"]["post"]["x-smeltr-body"],
            "{\n  \"groupId\"?: string = \"\",\n  \"kind\"?: \"permanent\"|\"ephemeral\",\n  \"lifetimeHours\"?: integer,\n  \"maxUses\"?: integer\n}"
        );
        let presets = &paths["/api/areas/{area}/sources/{id}/preset"]["put"]["x-smeltr-body"];
        let values = "\"fast\"|\"sensitive\"|\"balanced\"|\"quiet\"|\"off\"";
        assert_eq!(
            presets,
            &format!("{{\n  \"rows\"?: {values},\n  \"senders\"?: {values}\n}}")
        );
        // The handler takes the sender and the times as two types.
        assert_eq!(
            paths["/api/areas/{area}/sources/{id}/senders/chart"]["get"]["x-smeltr-query"],
            "field: string, fromMillis: integer, toMillis: integer, value: string, windowMillis?: integer"
        );
        let pipeline = &paths["/api/areas/{area}/pipelines/{id}"]["put"];
        assert_eq!(pipeline["x-smeltr-query"], "branch: string");
        let body = pipeline["x-smeltr-body"].as_str().unwrap();
        assert!(body.contains("\"steps\"?: Step[] = []"), "{body}");
        assert_eq!(
            paths["/api/areas/{area}/lookups"]["put"]["x-smeltr-body"],
            "LookupTableEdit[]"
        );
        // An undo takes one of two forms.
        let undo = paths["/api/areas/{area}/undo"]["post"]["x-smeltr-body"]
            .as_str()
            .unwrap();
        assert!(
            undo.starts_with("{\n  \"id\": string,\n  \"section\": \"sources\"|"),
            "{undo}"
        );
        assert!(
            undo.ends_with("|\"pipelines\"\n}\nor\n{\n  \"path\": string\n}"),
            "{undo}"
        );
    }

    #[test]
    fn every_type_a_request_names_is_shown() {
        let document = openapi(&listed_routes());
        let types = document["x-smeltr-types"].as_object().unwrap();
        let operations = document["paths"].as_object().unwrap().values();
        let bodies = operations.flat_map(|path| path.as_object().unwrap().values());
        let shown = bodies.filter_map(|operation| operation["x-smeltr-body"].as_str());
        for text in shown.chain(types.values().filter_map(Value::as_str)) {
            // Between two quotes is a field's name or a value.
            for unquoted in text.split('"').step_by(2) {
                let words = unquoted.split(|c: char| !c.is_alphanumeric());
                for name in words.filter(|word| word.starts_with(char::is_uppercase)) {
                    assert!(types.contains_key(name), "{name} is named in {text}");
                }
            }
        }
        // A kind of source holds the fields every source has, and its own settings.
        let source = types["Source"].as_str().unwrap();
        assert!(
            source.starts_with("{\n  \"type\": \"kafka\",\n  \"brokers\": string,"),
            "{source}"
        );
        assert!(source.contains("\"start\"?: StartPosition,"), "{source}");
        assert!(!types.contains_key("KafkaSource"));
    }

    #[test]
    fn an_upload_says_its_parts() {
        let document = openapi(&listed_routes());
        let required = |path: &str| {
            let body = &document["paths"][path]["post"]["requestBody"]["content"];
            body["multipart/form-data"]["schema"]["required"].clone()
        };
        assert_eq!(required("/api/areas/{area}/preview/imports"), json!(["file"]));
        assert_eq!(required("/api/areas/{area}/imports"), json!(["file", "answers"]));
    }

    #[test]
    fn a_sign_in_route_says_who_may_call_it_and_where_it_sends_the_browser() {
        let document = openapi(&listed_routes());
        let paths = &document["paths"];
        let password = &paths["/api/auth/password"]["put"];
        assert_eq!(password["x-smeltr-access"], "Browser session");
        assert_eq!(password["security"], json!([{ "session": [], "csrf": [] }]));
        let login = &paths["/api/auth/login"]["post"];
        assert_eq!(login["x-smeltr-access"], "Public");
        assert_eq!(login["security"], json!([]));
        assert!(login["responses"]["2XX"].is_object());
        let start = &paths["/api/auth/oidc/start"]["get"]["responses"];
        assert!(start["303"].is_object() && start["2XX"].is_null(), "{start}");
    }

    /// `Envelope<serde_json::Value>` compiles, and tells a reader nothing.
    #[test]
    fn every_listed_answer_says_what_it_holds() {
        let mut types = Types::new();
        for Listed { path, operation } in listed_routes() {
            let shapes = (operation.shapes)(&mut types);
            let answer = shapes.answer.unwrap_or_default();
            // `Empty`, an answer with no fields of its own, is `null`.
            let described = [Some(&json!("object")), Some(&json!("null"))].contains(&answer.get("type"));
            assert!(
                described || shapes.content_type.is_some() || shapes.redirect,
                "{} {path} answers {answer:?}. Give the answer a struct.",
                operation.method
            );
        }
    }
}
