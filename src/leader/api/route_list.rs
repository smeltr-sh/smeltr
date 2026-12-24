//! The route list: each operator route registered once, with what it does and the types its handler takes and answers.
//!
//! ```mermaid
//! flowchart LR
//!   L["route list<br/>(path, method, what it does, handler)"] --> R[the leader's router]
//!   L --> A[the AI agent's catalog]
//!   L --> O["website/src/lib/openapi.json"] --> W[the website's API reference]
//! ```
//!
//! A route's types are read from its handler's signature, so a route's described types cannot differ from its handler's.
//! `api::listed_routes` gathers the list. Routes not on it are registered in `api::router` and described in
//! `api::agent_catalog`.

use axum::extract::{Extension, Path, Query, State};
use axum::handler::Handler;
use axum::http::Method;
use axum::routing::{MethodFilter, MethodRouter};
use axum::{Json, Router};
use schemars::generate::SchemaSettings;
use schemars::transform::{RecursiveTransform, Transform};
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde_json::{Map, Value, json};

use crate::leader::access::Level;
use crate::leader::agent;
use crate::leader::api::policy::{self, Need};
use crate::leader::envelope::{ApiError, Envelope};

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
    pub query: Option<Schema>,
    pub body: Option<Schema>,
    pub answer: Option<Schema>,
    /// A header it reads, beside its caller's credential.
    pub header: Option<&'static str>,
}

/// One argument of a handler, or its answer: what it adds to the route's shapes.
pub(crate) trait Shaped {
    fn shape(_types: &mut Types, _shapes: &mut Shapes) {}
}

impl<T> Shaped for State<T> {}
impl<T> Shaped for Extension<T> {}
impl<T> Shaped for Path<T> {}

impl<T: JsonSchema> Shaped for Query<T> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.query = Some(shape::<T>(&mut types.requests));
    }
}

impl<T: JsonSchema> Shaped for Json<T> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.body = Some(shape::<T>(&mut types.requests));
    }
}

impl<T: JsonSchema> Shaped for Envelope<T> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.answer = Some(shape::<T>(&mut types.answers));
    }
}

/// A handler whose arguments, `Args`, and answer all say what they add to its route's shapes.
pub(crate) trait Described<Args> {
    fn shapes(types: &mut Types) -> Shapes;
}

macro_rules! described {
    ($($arg:ident)*) => {
        impl<F, Answering, Answer: Shaped, $($arg: Shaped),*> Described<($($arg,)*)> for F
        where
            F: Fn($($arg),*) -> Answering,
            Answering: Future<Output = Answer>,
        {
            fn shapes(types: &mut Types) -> Shapes {
                let mut shapes = Shapes::default();
                $($arg::shape(types, &mut shapes);)*
                Answer::shape(types, &mut shapes);
                shapes
            }
        }
    };
}
described!(A);
described!(A B);
described!(A B C);
described!(A B C D);

/// One route on the list.
pub(crate) struct Listed {
    path: &'static str,
    operation: Operation,
}

/// What a path does for one HTTP method.
struct Operation {
    method: Method,
    /// What it does, in a sentence or two. The AI agent reads it.
    what: &'static str,
    shapes: fn(&mut Types) -> Shapes,
}

/// The methods of one path, as axum's own `MethodRouter`, each with what it does.
pub(crate) struct Methods<S> {
    router: MethodRouter<S>,
    list: Vec<Operation>,
}

pub(crate) fn get<S, H, T, A>(what: &'static str, handler: H) -> Methods<S>
where
    S: Clone + Send + Sync + 'static,
    H: Handler<T, S> + Described<A>,
    T: 'static,
{
    let methods = Methods {
        router: MethodRouter::new(),
        list: Vec::new(),
    };
    methods.on(Method::GET, what, handler)
}

impl<S: Clone + Send + Sync + 'static> Methods<S> {
    pub(crate) fn post<H: Handler<T, S> + Described<A>, T: 'static, A>(self, what: &'static str, handler: H) -> Self {
        self.on(Method::POST, what, handler)
    }

    pub(crate) fn put<H: Handler<T, S> + Described<A>, T: 'static, A>(self, what: &'static str, handler: H) -> Self {
        self.on(Method::PUT, what, handler)
    }

    fn on<H: Handler<T, S> + Described<A>, T: 'static, A>(
        mut self,
        method: Method,
        what: &'static str,
        handler: H,
    ) -> Self {
        let filter = MethodFilter::try_from(method.clone()).expect("axum routes this method");
        self.router = self.router.on(filter, handler);
        self.list.push(Operation {
            method,
            what,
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
}

/// `list` as the AI agent's catalog holds a route, a body as its JSON Schema. The text is leaked: the catalog is built
/// once and lives as long as the process.
pub(crate) fn for_agent(list: &[Listed]) -> Vec<agent::Route> {
    let mut types = Types::new();
    let mut described = Vec::new();
    for Listed { path, operation } in list {
        let shapes = (operation.shapes)(&mut types);
        let query = match shapes
            .query
            .as_ref()
            .map(|q| fields(q).keys().cloned().collect::<Vec<_>>())
        {
            Some(names) => format!("Query: {}.", names.join(", ")),
            None => "No query.".to_string(),
        };
        let body = shapes.body.map(|b| b.as_value().to_string()).unwrap_or_default();
        described.push(agent::Route {
            method: operation.method.as_str().to_string().leak(),
            path,
            what: format!("{} {query}", operation.what).leak(),
            body: body.leak(),
        });
    }
    described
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
        for (name, schema) in shapes.query.iter().flat_map(fields) {
            parameters.push(json!({ "name": name, "in": "query", "schema": schema }));
        }
        if let Some(name) = shapes.header {
            parameters.push(json!({ "name": name, "in": "header", "schema": { "type": "string" } }));
        }
        let answers = |ok: bool| {
            let schema = shapes.answer.as_ref().map(|answer| enveloped(answer, &error, ok));
            json!({ "application/json": { "schema": schema } })
        };
        let session = match operation.method.is_safe() {
            true => json!({ "session": [] }),
            false => json!({ "session": [], "csrf": [] }),
        };
        let mut described = json!({
            "description": operation.what,
            "x-smeltr-access": access(&operation.method, path),
            "security": [{ "key": [] }, session],
            "parameters": parameters,
            "responses": {
                "200": { "description": "Done. `errors` holds any warnings.", "content": answers(true) },
                "default": { "description": "Refused. `errors` says why.", "content": answers(false) },
            },
        });
        if let Some(body) = shapes.body {
            described["requestBody"] =
                json!({ "required": true, "content": { "application/json": { "schema": body } } });
        }
        let methods = paths.entry(named_path).or_insert_with(|| json!({}));
        methods[operation.method.as_str().to_lowercase()] = described;
    }
    let mut schemas = types.requests.take_definitions(true);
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
        "components": {
            "schemas": schemas,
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
fn fields(object: &Schema) -> Map<String, Value> {
    let fields = object.get("properties").and_then(Value::as_object);
    fields.cloned().unwrap_or_default()
}

/// `answer` in the envelope every JSON route answers. A refusal need not hold the route's own fields.
fn enveloped(answer: &Schema, error: &Schema, ok: bool) -> Value {
    let mut fields = fields(answer);
    fields.insert("ok".into(), json!({ "const": ok }));
    fields.insert("errors".into(), json!({ "type": "array", "items": error }));
    let own = answer.get("required").filter(|_| ok).and_then(Value::as_array);
    let required: Vec<Value> = [json!("ok"), json!("errors")]
        .into_iter()
        .chain(own.into_iter().flatten().cloned())
        .collect();
    json!({ "type": "object", "properties": fields, "required": required })
}

/// What the gate asks of whoever calls `method` on `path`, as the API reference says it.
fn access(method: &Method, path: &str) -> String {
    let called: Vec<&str> = (path.split('/'))
        .map(|part| if part.starts_with('{') { "any" } else { part })
        .collect();
    let named = |level| match level {
        Level::Viewer => "Viewer",
        Level::Editor => "Editor",
        Level::Deployer => "Deployer",
    };
    match policy::need(method, &called.join("/")) {
        Need::Area { level, .. } => format!("{} in this area", named(level)),
        Need::Somewhere(level) => format!("{} in at least one area", named(level)),
        Need::Account => "Signed-in account".to_string(),
        Need::Public => "Public".to_string(),
        Need::Administrator => "Administrator".to_string(),
    }
}
