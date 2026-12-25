//! The routes the AI agent can call, as its system prompt describes them (`leader::agent`).
//!
//! Every gated route is here or in [`LEFT_OUT`], which a test holds to the router. What is left out is what an agent
//! cannot send as a JSON request, and what is the person's own; the list is on [`LEFT_OUT`].

use std::sync::LazyLock;

use crate::leader::agent::Route;
use crate::leader::api::{listed_routes, route_list};

/// Every route the agent can call: those on the route list, and those not on it yet.
pub static CATALOG: LazyLock<Vec<Route>> =
    LazyLock::new(|| [route_list::for_agent(&listed_routes()), UNLISTED.to_vec()].concat());

/// The routes not on the route list.
const UNLISTED: &[Route] = &[
    // -- config --
    // -- accounts and roles --
    Route {
        method: "GET",
        path: "/api/accounts",
        what: "Every account, however it signs in (authSource local, oidc or key), with its roles and, for a key account, its keys not revoked, expired ones too, each with when it expires, never a key itself, as `accounts`. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts",
        what: "Create a local account, returning a one-time temporary password, or an enabled key account holding no key yet. Each holds the roles it is given; the administrator role holds everything. No query.",
        body: "{ authSource: 'local', username: string, displayName: string, roles?: string[] } | { authSource: 'key', displayName: string, roles?: string[] }",
    },
    Route {
        method: "PATCH",
        path: "/api/accounts/{id}",
        what: "Change any of one account's display name, enabled state and, for a local or key account, roles; when one is refused, none changes. Disabling an account revokes every key it holds. No query.",
        body: "{ displayName?: string, enabled?: boolean, roles?: string[] } (at least one)",
    },
    Route {
        method: "DELETE",
        path: "/api/accounts/{id}",
        what: "Delete a disabled account for good, with its password, provider identity, roles, keys and conversations; its username and provider identity are then free for a new account. Refused for an enabled account and for admin. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/reset-password",
        what: "Give a local account a new temporary password (returned) and end its sessions. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/revoke-sessions",
        what: "End every session an account holds; answers { ended }. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/keys",
        what: "Give a key account a new key. The answer holds the key itself, this once. No query.",
        body: "{ label?: string, expiresInDays?: number or null (1 or more; left out, 90; null, the key never expires) }",
    },
    Route {
        method: "DELETE",
        path: "/api/accounts/{id}/keys/{key}",
        what: "Revoke one of a key account's keys. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/docs",
        what: "Every page of the user docs with its headings, as `pages`, or with q the sections holding every word of q, each with a snippet, as `hits`. Query: q.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/docs/page",
        what: "One page of the user docs: its opening text, and its headings as `headings`, each with the id that `section` takes; or with section one heading's text and what is under it. Query: path (/docs/...), section (a heading's id).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/models",
        what: "The models the person can pick from, as `models`, and the default, as `default`. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/web-page",
        what: "A web page. HTML comes without scripts, styles, or any attribute but `href`. Only pages on the sites this prompt lists can be read; you cannot search the web. Long pages come in parts: to read on, send `next` as `from`. Query: url (http:// or https://), from.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/conversations/{id}",
        what: "Read back this conversation, the only one you can read, with `this` as its id, by a range of turns or a search: `items`, each with the `turn` it is of, and `turns`, how many there are. Query, at least one of: from (the first turn, counted from 0), to (stop before this turn; without it, only the `from` turn is read, or with no `from` every turn through the last), q (instead of whole turns, a snippet of each item whose text holds every word of q, within the turns from and to name: the newest 20 hits, and `found`, how many items match), skip (with q, pass over that many of the newest hits to read older ones).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/me/agent-permissions",
        what: "What the caller lets their own agent use. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/roles",
        what: "Every role by name, as `roles`, each with the provider groups that give it. The administrator role is built in. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/roles/{name}",
        what: "Create a role or replace it whole. The administrator role holds everything, so only its groups can be changed. No query.",
        body: "{ groups?: string[], areas?: { [area]: 'viewer'|'editor'|'deployer' } }",
    },
    Route {
        method: "DELETE",
        path: "/api/roles/{name}",
        what: "Delete a role. The administrator role is built in and cannot be deleted. No query.",
        body: "",
    },
];

#[cfg(test)]
/// Gated paths the agent cannot call: its person's conversations, except reading the one it works in; a file upload
/// that is no JSON request; what a person sets for their own agent, which no agent changes; and the instructions its
/// system prompt already holds.
pub const LEFT_OUT: &[(&str, &str)] = &[
    ("POST", "/api/agent/conversations"),
    ("GET", "/api/agent/conversations"),
    ("DELETE", "/api/agent/conversations/{id}"),
    ("POST", "/api/agent/conversations/{id}/messages"),
    ("POST", "/api/agent/conversations/{id}/stop"),
    ("POST", "/api/agent/conversations/{id}/context"),
    ("POST", "/api/areas/{area}/lookups/upload"),
    ("POST", "/api/areas/{area}/imports"),
    ("POST", "/api/areas/{area}/preview/imports"),
    ("PUT", "/api/me/agent-permissions"),
    ("GET", "/api/me/agent-instructions"),
    ("PUT", "/api/me/agent-instructions"),
];

// The routes the sources register, and the list of those that need no session, here to check the catalog against.
// `tests/gate-tests.rs` holds the gate to that list too.
#[cfg(test)]
#[path = "../../../tests/harness/routes.rs"]
mod routes;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// The catalog entry names the hits a search answers with. A string cannot be built from the constant, so this
    /// test holds them together.
    #[test]
    fn the_read_back_route_says_how_many_hits_a_search_gives() {
        let route = CATALOG
            .iter()
            .find(|r| r.path == "/api/agent/conversations/{id}")
            .unwrap();
        let hits = format!("the newest {} hits", crate::leader::api::chat::SEARCH_HITS);
        assert!(route.what.contains(&hits), "{}", route.what);
    }

    /// The routes still registered outside the route list. A route that moves onto the list leaves this one, and no
    /// route is added to this one.
    const NOT_LISTED: &[&str] = &[
        "GET /api/accounts",
        "POST /api/accounts",
        "DELETE /api/accounts/{id}",
        "PATCH /api/accounts/{id}",
        "POST /api/accounts/{id}/keys",
        "DELETE /api/accounts/{id}/keys/{key}",
        "POST /api/accounts/{id}/reset-password",
        "POST /api/accounts/{id}/revoke-sessions",
        "GET /api/agent/conversations",
        "POST /api/agent/conversations",
        "DELETE /api/agent/conversations/{id}",
        "GET /api/agent/conversations/{id}",
        "POST /api/agent/conversations/{id}/context",
        "POST /api/agent/conversations/{id}/messages",
        "POST /api/agent/conversations/{id}/stop",
        "GET /api/agent/models",
        "GET /api/agent/web-page",
        "POST /api/auth/login",
        "GET /api/auth/oidc",
        "GET /api/auth/oidc/callback",
        "GET /api/auth/oidc/start",
        "PUT /api/auth/password",
        "DELETE /api/auth/session",
        "GET /api/auth/session",
        "POST /api/auth/session/activity",
        "GET /api/docs",
        "GET /api/docs/page",
        "GET /api/me/agent-instructions",
        "PUT /api/me/agent-instructions",
        "GET /api/me/agent-permissions",
        "PUT /api/me/agent-permissions",
        "GET /api/roles",
        "DELETE /api/roles/{name}",
        "PUT /api/roles/{name}",
    ];

    #[test]
    fn a_new_route_goes_on_the_route_list() {
        let listed = listed_routes();
        let on_the_list = |method: &str, path: &str| listed.iter().any(|route| route.is(method, path));
        let not_listed: BTreeSet<String> = (routes::registered().iter())
            .filter(|(method, path)| !path.starts_with("/api/worker/") && !on_the_list(method, path))
            .map(|(method, path)| format!("{method} {path}"))
            .collect();
        let expected: BTreeSet<String> = NOT_LISTED.iter().map(ToString::to_string).collect();
        let new: Vec<_> = not_listed.difference(&expected).collect();
        assert!(
            new.is_empty(),
            "put these on the route list (`api::listed_routes`): {new:#?}"
        );
        let moved: Vec<_> = expected.difference(&not_listed).collect();
        assert!(moved.is_empty(), "take these out of NOT_LISTED: {moved:#?}");
    }

    #[test]
    fn every_registered_route_is_in_the_catalog_or_left_out() {
        let registered = routes::registered();
        let known = |method: &str, path: &str| {
            CATALOG.iter().any(|r| r.method == method && r.path == path)
                || LEFT_OUT
                    .iter()
                    .chain(routes::SESSIONLESS)
                    .any(|(m, p)| *m == method && *p == path)
        };
        let unknown: Vec<_> = registered.iter().filter(|(m, p)| !known(m, p)).collect();
        assert!(unknown.is_empty(), "neither in the catalog nor left out: {unknown:?}");
        let stale: Vec<_> = CATALOG
            .iter()
            .filter(|r| !registered.iter().any(|(m, p)| m == r.method && p == r.path))
            .map(|r| (r.method, r.path))
            .collect();
        assert!(stale.is_empty(), "in the catalog but registered nowhere: {stale:?}");
    }
}
