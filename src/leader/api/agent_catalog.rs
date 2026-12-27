//! The routes the AI agent can call, as its system prompt describes them (`leader::agent`).
//!
//! Every route on the route list is here, except the uploads, which an agent cannot send, and those in [`LEFT_OUT`].

use std::sync::LazyLock;

use crate::leader::agent::Route;
use crate::leader::api::{listed_routes, route_list};

/// Every route the agent can call.
pub static CATALOG: LazyLock<Vec<Route>> = LazyLock::new(|| {
    let mut list = listed_routes();
    list.retain(|route| !LEFT_OUT.iter().any(|(method, path)| route.is(method, path)));
    route_list::for_agent(&list)
});

/// Routes that are not the agent's to call: its person's conversations, except reading the one it works in; what a
/// person sets for their own agent, which no agent changes; the instructions its system prompt already has; signing
/// in and out; the OpenAPI file, which says what its system prompt does; and the health check.
const LEFT_OUT: &[(&str, &str)] = &[
    ("POST", "/api/agent/conversations"),
    ("GET", "/api/agent/conversations"),
    ("DELETE", "/api/agent/conversations/{id}"),
    ("POST", "/api/agent/conversations/{id}/messages"),
    ("POST", "/api/agent/conversations/{id}/stop"),
    ("POST", "/api/agent/conversations/{id}/context"),
    ("PUT", "/api/me/agent-permissions"),
    ("GET", "/api/me/agent-instructions"),
    ("PUT", "/api/me/agent-instructions"),
    ("GET", "/api/auth/oidc"),
    ("GET", "/api/auth/oidc/callback"),
    ("GET", "/api/auth/oidc/start"),
    ("GET", "/api/auth/session"),
    ("DELETE", "/api/auth/session"),
    ("POST", "/api/auth/session/activity"),
    ("POST", "/api/auth/login"),
    ("PUT", "/api/auth/password"),
    ("GET", "/api/openapi.json"),
    ("GET", "/api/health"),
];

// The routes the sources register, here to check the route list against.
#[cfg(test)]
#[path = "../../../tests/harness/routes.rs"]
mod routes;

#[cfg(test)]
mod tests {
    use super::*;

    /// The catalog entry of a search names the most hits it answers with. A string cannot be built from the constant,
    /// so this test checks that they agree.
    #[test]
    fn a_search_says_how_many_hits_it_gives() {
        let conversation = format!("the newest {} matches", crate::leader::api::chat::SEARCH_HITS);
        let docs = format!("at most {}.", crate::leader::docs::MAX_HITS);
        for (path, hits) in [("/api/agent/conversations/{id}", conversation), ("/api/docs", docs)] {
            let route = CATALOG.iter().find(|r| r.path == path).unwrap();
            assert!(route.what.contains(&hits), "{}", route.what);
        }
    }

    #[test]
    fn every_route_is_on_the_route_list() {
        let listed = listed_routes();
        let mut registered = routes::registered();
        registered.retain(|(_, path)| !path.starts_with("/api/worker/"));
        registered.retain(|(method, path)| !listed.iter().any(|route| route.is(method, path)));
        assert!(registered.is_empty(), "put these on the route list: {registered:#?}");
    }

    #[test]
    fn what_is_left_out_is_on_the_route_list() {
        let listed = listed_routes();
        for (method, path) in LEFT_OUT {
            assert!(listed.iter().any(|route| route.is(method, path)), "{method} {path}");
        }
    }
}
