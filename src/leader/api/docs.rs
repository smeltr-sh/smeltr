//! The user docs this build shipped with (`leader::docs`), for the GUI's docs panel and the AI agent to read, and the
//! OpenAPI file of its API, for a tool to read. Anyone may read them, signed in or not.

use std::sync::LazyLock;

use axum::extract::{Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::leader::docs;
use crate::leader::envelope::{Envelope, Refusal};

use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, Shaped, Shapes, Types, refusing};

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/docs",
            Methods::new().get(
                "Search the docs, or list their pages",
                "These are the docs of the release that the leader runs.\n\n\
                     To search, send `q`. `hits` has the sections that contain every word of `q`, \
                     at most 20. The best match comes first, but sections of the API pages come \
                     last unless `q` has the word `API`. To read a section, send its `path` and \
                     `section` to `GET /api/docs/page`. If `section` is empty, leave it out.\n\n\
                     Without `q`, `pages` has every page and its headings.",
                list,
            ),
        )
        .route(
            "/api/docs/page",
            Methods::new().get(
                "Read a page of the docs",
                "Send the `path` of a page from `GET /api/docs`, such as `/docs/api`. `text` is \
                     the opening of the page, and `headings` has an `id` for each heading.\n\n\
                     To read one heading, send its `id` as `section`. `text` is then what is under \
                     that heading, with its subheadings. To read the whole page at once, send \
                     `whole` as true. The answer then has `sections`, and each has its own `text`.",
                refusing! { page,
                    404 => "The docs have no page with this `path`, or the page has no such `section`. Look them up in \
                        `GET /api/docs`.",
                },
            ),
        )
        .route(
            "/api/openapi.json",
            Methods::new().get(
                "Download the API as an OpenAPI file",
                "Use this file with a tool that reads OpenAPI 3.1, such as a client generator. It describes the API of \
                     the release that the leader runs. `servers` has the leader's address: the first one in \
                     `SMELTR_PUBLIC_ORIGIN`. If you have not set `SMELTR_PUBLIC_ORIGIN`, check that your tool can \
                     reach the address in `servers`.",
                openapi,
            ),
        )
}

const CONTENT_TYPE: &str = "application/json";

/// An OpenAPI document, as JSON.
struct OpenApi(String);

impl IntoResponse for OpenApi {
    fn into_response(self) -> Response {
        ([(header::CONTENT_TYPE, CONTENT_TYPE)], self.0).into_response()
    }
}

impl Shaped for OpenApi {
    fn shape(_types: &mut Types, shapes: &mut Shapes) {
        shapes.content_type = Some(CONTENT_TYPE);
    }
}

/// `GET /api/openapi.json`: the route list as an OpenAPI document, with this leader's version and address.
async fn openapi(State(auth): State<Auth>) -> OpenApi {
    // Kept, because it is the same for every caller and too slow to make again for each call to a route that anyone may
    // call.
    static DOCUMENT: LazyLock<serde_json::Value> = LazyLock::new(crate::leader::api::openapi);
    let mut document = DOCUMENT.clone();
    document["info"]["version"] = crate::version::RELEASE.unwrap_or(crate::version::VERSION).into();
    document["servers"] = serde_json::json!([{ "url": auth.origin.value }]);
    OpenApi(document.to_string())
}

#[derive(Deserialize, JsonSchema)]
struct ListQuery {
    q: Option<String>,
}

/// Every page, or the sections a search matched.
#[derive(Serialize, JsonSchema)]
struct Found {
    #[serde(skip_serializing_if = "Option::is_none")]
    pages: Option<Vec<ListedPage>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hits: Option<Vec<docs::Hit>>,
}

#[derive(Serialize, JsonSchema)]
struct ListedPage {
    path: &'static str,
    title: &'static str,
    headings: Vec<Heading>,
}

#[derive(Serialize, JsonSchema)]
struct Heading {
    id: &'static str,
    level: u8,
    heading: &'static str,
}

/// `GET /api/docs`: every page with its headings as `pages`, or with `q` the sections that hold every word of it as
/// `hits`.
async fn list(Query(query): Query<ListQuery>) -> Envelope<Found> {
    if let Some(q) = query.q {
        return Envelope::ok(Found {
            hits: Some(docs::docs().search(&q)),
            pages: None,
        });
    }
    let pages = docs::docs()
        .pages()
        .iter()
        .map(|page| ListedPage {
            path: &page.path,
            title: &page.title,
            headings: headings(page),
        })
        .collect();
    Envelope::ok(Found {
        pages: Some(pages),
        hits: None,
    })
}

/// A page's headings, each with the id `section` takes.
fn headings(page: &'static docs::Page) -> Vec<Heading> {
    page.sections[1..]
        .iter()
        .map(|s| Heading {
            id: &s.id,
            level: s.level,
            heading: &s.heading,
        })
        .collect()
}

#[derive(Deserialize, JsonSchema)]
pub struct PageQuery {
    path: String,
    section: Option<String>,
    /// Every section of the page, in order, as the docs panel shows it.
    #[serde(default)]
    whole: bool,
}

/// Every section of a page, or the text of a part of it.
#[derive(Default, Serialize, JsonSchema)]
pub struct Read {
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sections: Option<&'static [docs::Section]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    /// Without a section: the page's headings, each read by its id.
    #[serde(skip_serializing_if = "Option::is_none")]
    headings: Option<Vec<Heading>>,
}

/// `GET /api/docs/page`: one page's opening and its headings, or with `section` one heading's text and what is under
/// it, or with `whole` every section of the page.
pub async fn page(Query(query): Query<PageQuery>) -> Result<Envelope<Read>, Refusal> {
    let PageQuery { path, section, whole } = query;
    let none = || Refusal::not_found("no such page or section");
    let page = docs::docs().page(&path).ok_or_else(none)?;
    if whole {
        return Ok(Envelope::ok(Read {
            path,
            title: Some(&page.title),
            sections: Some(&page.sections),
            ..Read::default()
        }));
    }
    let text = docs::docs().read(&path, section.as_deref()).ok_or_else(none)?;
    Ok(Envelope::ok(Read {
        path,
        text: Some(text),
        headings: section.is_none().then(|| headings(page)),
        ..Read::default()
    }))
}
