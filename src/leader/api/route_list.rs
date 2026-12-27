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

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{ConnectInfo, DefaultBodyLimit, Extension, Multipart, Path, Query, Request, State};
use axum::handler::Handler;
use axum::http::{HeaderMap, Method, Uri};
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{MethodFilter, MethodRouter};
use axum::{Json, Router};
use schemars::generate::SchemaSettings;
use schemars::transform::{RecursiveTransform, Transform};
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde_json::{Map, Value, json};

use crate::leader::access::Level;
use crate::leader::agent;
use crate::leader::api::gate::is_safe;
use crate::leader::api::policy::{self, Need};
use crate::leader::envelope::{ApiError, Envelope, Refusal};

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
        let settings = SchemaSettings::draft2020_12().with_transform(RecursiveTransform(simplified));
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

/// Drops the descriptions, which are the code's comments, written for whoever reads the code. Writes a schema that
/// takes any value as `{}`, because some client generators refuse `true`.
fn simplified(schema: &mut Schema) {
    schema.remove("description");
    if schema.as_bool() == Some(true) {
        schema.ensure_object();
    }
}

/// `T`'s own schema, the types it holds left in `types`.
fn shape<T: JsonSchema>(types: &mut SchemaGenerator) -> Schema {
    let mut schema = T::json_schema(types);
    RecursiveTransform(simplified).transform(&mut schema);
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
    fn shape(_types: &mut Types, _shapes: &mut Shapes) {}
}

impl<T> Shaped for State<T> {}
impl<T> Shaped for Extension<T> {}
impl<T> Shaped for Path<T> {}
impl Shaped for HeaderMap {}
impl<T> Shaped for ConnectInfo<T> {}

impl<T: JsonSchema> Shaped for Query<T> {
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
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        shapes.body = Some(shape::<T>(&mut types.requests).to_value());
    }
}

impl Shaped for Multipart {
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

impl<T: Shaped, Refused> Shaped for Result<T, Refused> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

/// An argument that may be left out is described like any other. For a body, an empty object does the same as no body.
impl<T: Shaped> Shaped for Option<T> {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

/// An answer with headers of its own.
impl<Headers, T: Shaped> Shaped for (Headers, T) {
    fn shape(types: &mut Types, shapes: &mut Shapes) {
        T::shape(types, shapes);
    }
}

impl Shaped for Redirect {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.redirect = true;
    }
}

/// A handler whose arguments, `Args`, and answer all say what they add to its route's shapes.
pub(crate) trait Described<Args> {
    /// See [`refusing!`].
    fn refuses(&self) -> &'static [Cause] {
        &[]
    }

    fn shapes(types: &mut Types) -> Shapes;
}

macro_rules! described {
    ($($arg:ident)*) => {
        impl<Handling, Answering, Answer: Shaped, $($arg: Shaped),*> Described<($($arg,)*)> for Handling
        where
            Handling: Fn($($arg),*) -> Answering,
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
described!();
described!(A);
described!(A B);
described!(A B C);
described!(A B C D);
described!(A B C D E);
described!(A B C D E F);

/// A status that an operation refuses with, its cause and what to do about it.
pub(crate) type Cause = (u16, &'static str);

/// A handler, and each status that it refuses with. Each status comes with why and what to do. One status can have
/// several causes. Leave out what [`Operation::refusals`] adds.
macro_rules! refusing {
    ($handler:expr, $($status:literal => $why:expr),+ $(,)?) => {
        $crate::leader::api::route_list::Refusing {
            causes: &[$(($status, $why)),+],
            handler: $handler,
        }
    };
}
pub(crate) use refusing;

/// Made by [`refusing!`].
#[derive(Clone)]
pub(crate) struct Refusing<H> {
    pub causes: &'static [Cause],
    pub handler: H,
}

impl<T, S, H: Handler<T, S>> Handler<T, S> for Refusing<H> {
    type Future = H::Future;

    fn call(self, request: Request, state: S) -> H::Future {
        self.handler.call(request, state)
    }
}

impl<Args, H: Described<Args>> Described<Args> for Refusing<H> {
    fn refuses(&self) -> &'static [Cause] {
        self.causes
    }

    fn shapes(types: &mut Types) -> Shapes {
        H::shapes(types)
    }
}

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
#[derive(Clone)]
struct Operation {
    method: Method,
    /// What it does, in one line.
    summary: &'static str,
    /// What a caller must know to use it, or empty.
    note: &'static str,
    shapes: fn(&mut Types) -> Shapes,
    /// The names of the query parameters it takes.
    takes: Vec<String>,
    /// The status of its answer when nothing is refused.
    success: u16,
    /// The causes that [`refusing!`] names.
    refuses: &'static [Cause],
}

impl Operation {
    /// Every status it refuses with on `path`, each with its causes: those that [`refusing!`] names, and those that
    /// follow from who may call it and from its path, query and body. 500 and 503 are left out, because any operation
    /// can answer them.
    fn refusals(&self, path: &str, shapes: &Shapes) -> BTreeMap<u16, Vec<&'static str>> {
        let mut causes = self.refuses.to_vec();
        let gated = need(&self.method, path) != Need::Public;
        if gated {
            causes.extend([
                (400, "The request has both a key and a session. Send only one."),
                (
                    400,
                    "The query has a parameter that the request does not take. `errors` names it and says which ones \
                     the request takes.",
                ),
                (
                    401,
                    "The request has no key or session that the leader knows, or the session has ended. Send a valid \
                     key, or sign in again.",
                ),
                (
                    403,
                    "The account needs a role with more access, or must change its password first. With a key, the key was \
                     revoked or has expired, or its account is disabled. `errors` says why.",
                ),
            ]);
        }
        if shapes.own_session || gated && !is_safe(&self.method) {
            causes.push((
                403,
                "With a session, send the leader's address as `Origin`, and `csrf` from the sign-in as `x-smeltr-csrf`.",
            ));
        }
        if shapes.query.is_some() || path.contains('{') {
            causes.push((400, "The leader cannot read a value in the path or the query."));
        }
        if shapes.upload.is_some() {
            causes.push((
                400,
                "The leader cannot read the upload. Send the file as `multipart/form-data`, in `file`.",
            ));
        }
        if shapes.body.is_some() {
            causes.extend([
                (400, "The body is not valid JSON."),
                (
                    415,
                    "The request does not say that its body is JSON. Send `Content-Type: application/json`.",
                ),
                (
                    422,
                    "A field is missing or unknown, or the leader does not accept a value. Read `errors`.",
                ),
            ]);
        }
        if shapes.upload.is_some() || shapes.body.is_some() {
            causes.push((
                413,
                "The body is larger than the leader accepts. Send less in one request.",
            ));
        }
        let mut refusals: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (status, cause) in causes {
            refusals.entry(status).or_default().push(cause);
        }
        refusals
    }

    /// Refuses a query with a parameter that the operation does not take, so that a misspelled one is not silently
    /// ignored.
    fn only_takes(&self, uri: &Uri) -> Result<(), Refusal> {
        let Query(sent) =
            Query::<Vec<(String, String)>>::try_from_uri(uri).map_err(|e| Refusal::bad_request(e.body_text()))?;
        let Some((unknown, _)) = sent.iter().find(|(name, _)| !self.takes.contains(name)) else {
            return Ok(());
        };
        let takes = match self.takes.is_empty() {
            true => "no query parameters".to_string(),
            false => format!("`{}`", self.takes.join("`, `")),
        };
        Err(Refusal::bad_request(format!(
            "this request does not take the query parameter `{unknown}`. It takes {takes}"
        )))
    }

    /// Whether `status` is one it answers with on `path`.
    fn answers(&self, path: &str, status: u16) -> bool {
        let shapes = (self.shapes)(&mut Types::new());
        let success = if shapes.redirect { 303 } else { self.success };
        [success, 500, 503].contains(&status) || self.refusals(path, &shapes).contains_key(&status)
    }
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

    /// The method added just before this answers with `status`, instead of 200, when nothing is refused.
    pub(crate) fn succeeds(mut self, status: u16) -> Self {
        let added = self.list.last_mut().expect("a method comes before what it answers");
        added.success = status;
        self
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
        let refuses = handler.refuses();
        let query = H::shapes(&mut Types::new()).query.unwrap_or_default();
        self.router = self.router.on(filter, handler);
        self.list.push(Operation {
            method,
            summary,
            note,
            shapes: H::shapes,
            takes: fields(&query).keys().cloned().collect(),
            success: 200,
            refuses,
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
        let operations: Arc<[Operation]> = methods.list.clone().into();
        let router = methods.router.route_layer(from_fn(move |request: Request, next: Next| {
            checked(path, operations.clone(), request, next)
        }));
        self.router = self.router.route(path, router);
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

/// The answer to `request`, once its query is one that its operation takes. A public operation takes any query, because
/// an identity provider or a health check may add parameters of its own.
///
/// With debug assertions, an answer whose status its operation does not list becomes a 500, which fails the test that
/// gets it.
async fn checked(path: &'static str, operations: Arc<[Operation]>, request: Request, next: Next) -> Response {
    let method = match request.method() {
        &Method::HEAD => Method::GET,
        method => method.clone(),
    };
    let Some(operation) = operations.iter().find(|operation| operation.method == method) else {
        return next.run(request).await;
    };
    if need(&method, path) != Need::Public
        && let Err(refused) = operation.only_takes(request.uri())
    {
        return refused.into_response();
    }
    let answer = next.run(request).await;
    let status = answer.status().as_u16();
    if cfg!(debug_assertions) && !operation.answers(path, status) {
        return Refusal::internal(format!(
            "{method} {path} answered {status}, which its entry in the route list does not name"
        ))
        .into_response();
    }
    answer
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
    // An empty schema takes any value, which `object` says already.
    let values = &schema["additionalProperties"];
    if values.as_object().is_some_and(|schema| !schema.is_empty()) {
        return format!("{{ [name]: {} }}", type_in_short(values, types));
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
    let mut refusals = Map::new();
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
        let answer = shapes.answer.clone().unwrap_or_default();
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
                let description = match shapes.content_type {
                    Some(_) => "Done.",
                    None => "Done. `errors` holds any warnings.",
                };
                let done = json!({ "description": description, "content": answers(true) });
                json!({ operation.success.to_string(): done })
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
        let refusal = format!("{}{}", operation.method, named_path.replace(['/', '{', '}'], "_"));
        for (status, causes) in operation.refusals(path, &shapes) {
            described["responses"][status.to_string()] =
                json!({ "$ref": format!("#/components/responses/{refusal}"), "description": causes.join("\n\n") });
        }
        described["responses"]["default"] = json!({ "$ref": format!("#/components/responses/{refusal}") });
        refusals.insert(
            refusal,
            json!({ "description": "Refused. `errors` says why.", "content": answers(false) }),
        );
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
        "servers": [{ "url": "https://leader.example.com", "description": "Replace this address with your leader's." }],
        "paths": paths,
        "x-smeltr-types": named_types,
        "components": {
            "schemas": schemas,
            "responses": refusals,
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
    use std::collections::BTreeSet;

    use axum::http::StatusCode;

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
    fn a_field_that_takes_any_value_has_an_empty_schema() {
        #[derive(serde::Serialize, JsonSchema)]
        struct Any {
            value: Value,
            list: Vec<Value>,
        }
        let schema = shape::<Any>(&mut Types::new().answers);
        let fields = &schema.as_value()["properties"];
        assert_eq!((&fields["value"], &fields["list"]["items"]), (&json!({}), &json!({})));
    }

    #[test]
    fn only_an_answer_that_has_errors_says_so() {
        let document = openapi(&listed_routes());
        let done = |path: &str| document["paths"][path]["get"]["responses"]["200"]["description"].clone();
        assert_eq!(done("/api/metrics"), "Done.");
        assert_eq!(done("/api/workers"), "Done. `errors` holds any warnings.");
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
        assert!(login["responses"]["200"].is_object());
        let start = &paths["/api/auth/oidc/start"]["get"]["responses"];
        assert!(start["303"].is_object() && start["200"].is_null(), "{start}");
    }

    /// A script handles the statuses that an operation's text names, so its responses must name them too.
    #[test]
    fn a_status_that_a_text_names_is_among_the_responses() {
        let listed = listed_routes();
        let refusals = |Listed { path, operation }: &Listed| {
            let shapes = (operation.shapes)(&mut Types::new());
            operation.refusals(path, &shapes).into_keys().collect::<BTreeSet<_>>()
        };
        // A number that no operation refuses with, such as a port, is not taken for a status.
        let statuses: BTreeSet<u16> = listed.iter().flat_map(refusals).collect();
        let mut unnamed = Vec::new();
        for route in &listed {
            let words = route.operation.note.split(|c: char| !c.is_ascii_digit());
            let named: BTreeSet<u16> = words.filter_map(|word| word.parse().ok()).collect();
            for status in named
                .intersection(&statuses)
                .filter(|status| !refusals(route).contains(status))
            {
                unnamed.push(format!("{} {} {status}", route.operation.method, route.path));
            }
        }
        assert!(unnamed.is_empty(), "{unnamed:#?}");
    }

    #[test]
    fn an_operation_names_the_statuses_it_answers_with() {
        let document = openapi(&listed_routes());
        let statuses = |path: &str, method: &str| {
            let responses = document["paths"][path][method]["responses"].as_object().unwrap();
            responses.keys().cloned().collect::<Vec<_>>().join(" ")
        };
        // Creating an account can meet a username that is taken. The rest come from its access and its body.
        assert_eq!(
            statuses("/api/accounts", "post"),
            "201 400 401 403 409 413 415 422 default"
        );
        assert_eq!(statuses("/api/accounts", "get"), "200 400 401 403 default");
        assert_eq!(statuses("/api/auth/oidc/start", "get"), "303 default");
        // Signing out succeeds without a session, so only the headers of one can be refused.
        assert_eq!(statuses("/api/auth/session", "delete"), "200 403 default");
        // Every status that it lists says why, each cause in a paragraph of its own.
        let secret = &document["paths"]["/api/secrets"]["post"]["responses"];
        let causes = |status: &str| secret[status]["description"].as_str().unwrap().split("\n\n").count();
        assert_eq!([causes("400"), causes("409"), causes("413")], [3, 2, 1], "{secret}");
        // A save that conflicts says where, in a field of its own.
        let save = &document["paths"]["/api/areas/{area}/pipelines/{id}"]["put"]["responses"]["409"]["$ref"];
        let refusal = document
            .pointer(save.as_str().unwrap().trim_start_matches('#'))
            .unwrap();
        let fields = &refusal["content"]["application/json"]["schema"]["properties"];
        assert!(fields["conflict"].is_object(), "{refusal}");
    }

    impl Shaped for StatusCode {}

    async fn answered(status: StatusCode, method: Method) -> StatusCode {
        let handler = move || async move { status };
        let methods = Methods::<()>::new().get("Answer", "", refusing!(handler, 404 => "There is no such answer."));
        let mut router = Routes::new().route("/api/health", methods).router;
        let request = Request::builder().method(method).uri("/api/health");
        let request = request.body(axum::body::Body::empty()).unwrap();
        tower_service::Service::call(&mut router, request)
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn a_status_that_the_list_names_is_answered() {
        for status in [StatusCode::OK, StatusCode::NOT_FOUND, StatusCode::SERVICE_UNAVAILABLE] {
            assert_eq!(answered(status, Method::GET).await, status);
        }
        assert_eq!(answered(StatusCode::OK, Method::HEAD).await, StatusCode::OK);
        assert_eq!(
            answered(StatusCode::OK, Method::PUT).await,
            StatusCode::METHOD_NOT_ALLOWED
        );
    }

    #[tokio::test]
    async fn a_status_that_the_list_does_not_name_is_the_leaders_fault() {
        let answer = answered(StatusCode::CONFLICT, Method::GET).await;
        assert_eq!(answer, StatusCode::INTERNAL_SERVER_ERROR);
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
