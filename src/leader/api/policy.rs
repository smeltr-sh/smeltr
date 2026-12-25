//! What each operator route needs a person to hold, decided from the request line alone.
//!
//! An area is the `{area}` of `/api/areas/{area}/...`, so the gate judges a request in one before any handler parses
//! it. A route not listed here needs an administrator: a route added without a decision about who may use it is
//! closed until somebody makes one.
//!
//! A move names the area it moves to in its body: the gate judges the area moved from, and `move_objects` the one
//! moved to.
//!
//! Some routes cannot be judged from the request line, because the area comes from the body, from a change or
//! from a capture. The gate asks for the level in at least one area, and the handler checks the rest once it knows
//! the area (`start_capture` and the captures it opened, and every route that needs [`Need::Change`]).

use axum::http::Method;

use crate::config_file::{GROUPS_DIR, SHARED_DIR, is_safe_group_id};
use crate::leader::access::{Access, Level};
use crate::leader::envelope::Refusal;

/// What a request needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Need {
    /// `level` in one area.
    Area {
        area: String,
        level: Level,
    },
    /// `level` in at least one area.
    Somewhere(Level),
    /// `level` in every area that a change touches. The areas are in the repository, so the gate checks that `level`
    /// is held in at least one area, and the handler checks each area.
    Change(Level),
    /// Any account at all: what a person sets about themselves.
    Account,
    /// Nothing: the gate lets every caller through. A sign-in route then judges the caller itself.
    Public,
    Administrator,
}

impl Need {
    pub fn met_by(&self, access: &Access) -> bool {
        match self {
            Need::Area { area, level } => access.allows(area, *level),
            Need::Somewhere(level) | Need::Change(level) => access.somewhere(*level),
            Need::Account | Need::Public => true,
            Need::Administrator => access.is_administrator(),
        }
    }

    /// The sentence a refusal answers with.
    pub fn refusal(&self) -> String {
        match self {
            Need::Area { area, level } => format!("this needs {} in {area}", level.as_str()),
            Need::Somewhere(level) | Need::Change(level) => {
                format!("this needs {} in at least one area", level.as_str())
            }
            Need::Account | Need::Public => String::new(),
            Need::Administrator => "this needs an administrator".to_string(),
        }
    }
}

/// A need the caller does not meet, as the 403 a route answers.
impl From<Need> for Refusal {
    fn from(need: Need) -> Self {
        Refusal::forbidden(need.refusal())
    }
}

/// Whether `method` on `path` is a request that changes nothing although its method could, and so owes the audit
/// nothing: a preview, a test run, a turn in a person's own conversation with their agent. What that agent then
/// changes comes through the gate as its own request. Deleting a conversation is recorded. A route not named here
/// that changes nothing is recorded by the gate as a change, and warns, until it is named.
pub fn changes_nothing(method: &Method, path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/api/") else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    let looked = segments.contains(&"preview") || segments.last() == Some(&"test-runs");
    *method == Method::POST && (looked || segments.starts_with(&["agent", "conversations"]))
}

/// What `method` on `path` needs.
pub fn need(method: &Method, path: &str) -> Need {
    let Some(rest) = path.strip_prefix("/api/") else {
        return Need::Administrator;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    if let ["areas", area, within @ ..] = segments.as_slice() {
        return match in_area(method, within) {
            Some(level) if is_area(area) => Need::Area {
                area: area.to_string(),
                level,
            },
            _ => Need::Administrator,
        };
    }

    match (method.clone(), segments.as_slice()) {
        // A preview computes from what it is given and reads no area. The standards' releases are carried in smeltr.
        (
            Method::POST,
            [
                "preview",
                "onboard" | "line-breaker" | "format" | "certificate" | "sql" | "schema-read" | "schema-export",
            ],
        )
        | (Method::GET | Method::HEAD, ["preview", "schema-standards"]) => Need::Somewhere(Level::Viewer),
        // Production records a capture reads from a group's workers, in no one area.
        (Method::POST, ["captures"] | ["captures", "paste"])
        | (Method::GET | Method::HEAD | Method::DELETE, ["captures", _])
        | (Method::POST, ["captures", _, "stop"])
        | (Method::GET | Method::HEAD, ["captures", _, "records"]) => Need::Somewhere(Level::Viewer),
        // Names, versions and where each is used, never a value: what a form's secret picker shows, which whoever
        // may read the form may read.
        (Method::GET | Method::HEAD, ["secrets"]) | (Method::GET | Method::HEAD, ["certificates"]) => {
            Need::Somewhere(Level::Viewer)
        }

        // Branches and changes. The lists leave out what the caller cannot view.
        (Method::GET | Method::HEAD, ["branches"] | ["main", "history"]) => Need::Somewhere(Level::Viewer),
        (Method::POST, ["branches"]) => Need::Somewhere(Level::Editor),
        (
            Method::GET | Method::HEAD,
            ["main", "diff"] | ["branches", _, "diff" | "schema-findings" | "tests" | "timeline"],
        )
        | (Method::POST, ["branches", _, "comments"] | ["branches", _, "threads", _]) => Need::Change(Level::Viewer),
        (Method::DELETE | Method::PATCH, ["branches", _])
        | (Method::POST, ["branches", _, "test-runs" | "open" | "close" | "bring-current"]) => {
            Need::Change(Level::Editor)
        }
        (Method::POST, ["branches", _, "reviews" | "deploy"] | ["main", "deploy"]) => Need::Change(Level::Deployer),

        // What the Status, Metrics and Map pages read, the warnings as Prometheus scrapes them, the area picker, and
        // what a source or destination form asks of the build. The workers, the streams, the series,
        // the warnings and the logs are filtered by their handlers to the groups the caller views.
        (Method::GET | Method::HEAD, ["workers"])
        | (Method::GET | Method::HEAD, ["logs"])
        | (Method::GET | Method::HEAD, ["streams"])
        | (Method::GET | Method::HEAD, ["warnings"])
        | (Method::GET | Method::HEAD, ["metrics"])
        | (Method::GET | Method::HEAD, ["flow"])
        | (Method::GET | Method::HEAD, ["series"])
        | (Method::GET | Method::HEAD, ["series", "metrics"])
        | (Method::GET | Method::HEAD, ["map"])
        | (Method::GET | Method::HEAD, ["map", "measurements"])
        | (Method::GET | Method::HEAD, ["worker-groups"])
        | (Method::GET | Method::HEAD, ["system"]) => Need::Somewhere(Level::Viewer),

        // What a person lets their own agent use, and what they tell it to do.
        (Method::GET | Method::HEAD | Method::PUT, ["me", "agent-permissions" | "agent-instructions"]) => Need::Account,
        // The models a person picks from for their agent.
        (Method::GET | Method::HEAD, ["agent", "models"]) => Need::Account,
        // A page on a site the administrator lists for agents to read.
        (Method::GET | Method::HEAD, ["agent", "web-page"]) => Need::Account,
        // A person's conversations with their agent, which their handlers keep to the person.
        (Method::GET | Method::HEAD | Method::POST, ["agent", "conversations"])
        | (Method::GET | Method::HEAD | Method::DELETE, ["agent", "conversations", _])
        | (Method::POST, ["agent", "conversations", _, "messages" | "stop" | "context"]) => Need::Account,

        // The user docs, the health check, and how a caller signs in.
        (Method::GET | Method::HEAD, ["docs"] | ["docs", "page"] | ["health"])
        | (Method::GET | Method::HEAD | Method::DELETE, ["auth", "session"])
        | (Method::POST, ["auth", "login"] | ["auth", "session", "activity"])
        | (Method::PUT, ["auth", "password"])
        | (Method::GET | Method::HEAD, ["auth", "oidc"] | ["auth", "oidc", "start" | "callback"]) => Need::Public,

        _ => Need::Administrator,
    }
}

/// What `method` on `within`, a path inside one area, needs in that area. `None` for a path no area holds.
fn in_area(method: &Method, within: &[&str]) -> Option<Level> {
    let get = *method == Method::GET || *method == Method::HEAD;
    let read = if get { Level::Viewer } else { Level::Editor };
    Some(match (method.clone(), within) {
        // The configuration.
        (
            Method::GET | Method::HEAD,
            []
            | ["unreadable"]
            | ["pipelines"]
            | ["pipeline-callers"]
            | ["pipelines", _, "export"]
            | ["pipelines", _, "export", "contents"]
            | ["tests"]
            | ["stats"]
            | ["sources", _, "past" | "chart"]
            | ["sources", _, "senders"]
            | ["sources", _, "senders", "past" | "chart"]
            | ["lookups", "file" | "mmdb" | "columns"]
            | [_, _, "connections"],
        ) => Level::Viewer,
        (
            Method::GET | Method::HEAD | Method::PUT | Method::DELETE,
            ["pipelines", _] | ["tests", _] | ["files", _, ..],
        ) => read,
        (Method::PUT, ["sources-and-routes" | "destinations" | "lookups" | "grok-patterns" | "schemas"])
        | (Method::POST, ["undo"] | ["lookups", "upload"] | ["test-runs"] | ["imports"]) => Level::Editor,
        // In the area moved from. The one moved to is in the body, and the handler judges it (`move_objects`).
        (Method::POST, ["moves"] | ["preview", "moves"]) => Level::Editor,
        // What an import would take: it lists the credentials it matches, so it needs what the import itself needs.
        (Method::POST, ["preview", "imports"]) => Level::Editor,
        // What an admin says about a source's rows warning: it changes no configuration and touches no worker.
        (Method::POST, ["sources", _, "reset-history" | "mark"])
        | (Method::PUT, ["sources", _, "preset"])
        | (Method::POST, ["sources", _, "senders", "mark"])
        | (Method::PUT, ["sources", _, "senders", "fields"]) => Level::Editor,

        // Samples, and what a preview of them shows.
        (Method::GET | Method::HEAD, ["samples"])
        | (
            Method::POST,
            [
                "preview",
                "pipeline" | "capture-filter" | "completions" | "routes" | "schema-import" | "test-lock",
            ],
        ) => Level::Viewer,
        (Method::GET | Method::HEAD | Method::PUT | Method::DELETE, ["samples", _]) => read,
        (Method::POST, ["samples"]) => Level::Editor,
        _ => return None,
    })
}

/// Whether `area` names one: `shared`, or a group id. Neither needs escaping in a path, so an escaped one is no
/// area, and the gate never judges a name the handler would decode to another.
fn is_area(area: &str) -> bool {
    area == SHARED_DIR || is_safe_group_id(area)
}

/// The area a repository path is in: `shared/…` is shared, `groups/<id>/…` is that group. `None` for a path in
/// no area.
pub fn area_of_path(path: &str) -> Option<String> {
    if let Some(rest) = path.strip_prefix(SHARED_DIR).and_then(|rest| rest.strip_prefix('/')) {
        return (!rest.is_empty()).then(|| SHARED_DIR.to_string());
    }
    let rest = path.strip_prefix(GROUPS_DIR)?.strip_prefix('/')?;
    let (group, within) = rest.split_once('/')?;
    (!group.is_empty() && !within.is_empty()).then(|| group.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn area(area: &str, level: Level) -> Need {
        Need::Area {
            area: area.into(),
            level,
        }
    }

    fn get(path: &str) -> Need {
        need(&Method::GET, path)
    }

    #[test]
    fn an_unmet_need_is_refused_as_forbidden() {
        let refused = Refusal::from(area("payments", Level::Editor));
        assert_eq!(refused.status, axum::http::StatusCode::FORBIDDEN);
        assert_eq!(refused.message(), "this needs editor in payments");
    }

    /// A turn in a conversation, a preview and a test run owe the audit nothing. Deleting a conversation, or any
    /// route nobody listed, does.
    #[test]
    fn only_what_changes_nothing_is_exempt_from_the_audit() {
        assert!(changes_nothing(&Method::POST, "/api/agent/conversations/c1/messages"));
        assert!(changes_nothing(&Method::POST, "/api/areas/shared/preview/routes"));
        assert!(changes_nothing(&Method::POST, "/api/areas/shared/preview/moves"));
        assert!(!changes_nothing(&Method::POST, "/api/areas/shared/moves"));
        assert!(changes_nothing(&Method::POST, "/api/areas/shared/test-runs"));
        assert!(!changes_nothing(&Method::DELETE, "/api/agent/conversations/c1"));
        assert!(!changes_nothing(&Method::POST, "/api/something-new"));
    }

    #[test]
    fn a_route_nobody_listed_needs_an_administrator() {
        assert_eq!(get("/api/something-new"), Need::Administrator);
        assert_eq!(need(&Method::POST, "/api/areas/payments"), Need::Administrator);
        assert_eq!(get("/api/areas/payments/"), Need::Administrator);
        assert_eq!(get("/api/areas/payments/something-new"), Need::Administrator);
        assert_eq!(get("/api/areas"), Need::Administrator);
        assert_eq!(get("/elsewhere"), Need::Administrator);
    }

    #[test]
    fn administration_needs_an_administrator() {
        for (method, path) in [
            (Method::GET, "/api/accounts"),
            (Method::POST, "/api/accounts"),
            (Method::PATCH, "/api/accounts/u_1"),
            (Method::GET, "/api/roles"),
            (Method::PUT, "/api/roles/smeltr-payments"),
            (Method::DELETE, "/api/roles/smeltr-payments"),
            (Method::GET, "/api/settings/sessions"),
            (Method::PUT, "/api/settings/oidc"),
            (Method::GET, "/api/settings/agent"),
            (Method::PUT, "/api/settings/agent"),
            (Method::GET, "/api/settings/tls"),
            (Method::POST, "/api/secrets"),
            (Method::GET, "/api/secrets/s1/versions/1"),
            (Method::POST, "/api/certificates"),
            (Method::PUT, "/api/certificates/c1"),
            (Method::POST, "/api/workers/w1/restart"),
            (Method::GET, "/api/enrollment-codes"),
            (Method::POST, "/api/worker-groups"),
            (Method::PUT, "/api/worker-groups/payments"),
            (Method::DELETE, "/api/worker-groups/payments"),
            (Method::PUT, "/api/worker-groups/payments/hue"),
            (Method::POST, "/api/branches/b/overwrite"),
        ] {
            assert_eq!(need(&method, path), Need::Administrator, "{method} {path}");
        }
    }

    #[test]
    fn a_config_read_needs_viewer_in_its_area() {
        for path in [
            "/api/areas/payments",
            "/api/areas/payments/unreadable",
            "/api/areas/payments/pipelines",
            "/api/areas/payments/pipelines/p1",
            "/api/areas/payments/pipeline-callers",
            "/api/areas/payments/pipelines/p1/export",
            "/api/areas/payments/pipelines/p1/export/contents",
            "/api/areas/payments/sources/s1/connections",
            "/api/areas/payments/tests",
            "/api/areas/payments/tests/t1",
            "/api/areas/payments/stats",
            "/api/areas/payments/lookups/file",
            "/api/areas/payments/lookups/mmdb",
            "/api/areas/payments/lookups/columns",
            "/api/areas/payments/files/sources.json",
        ] {
            assert_eq!(get(path), area("payments", Level::Viewer), "{path}");
        }
    }

    #[test]
    fn a_config_write_needs_editor_in_its_area() {
        for (method, path) in [
            (Method::PUT, "/api/areas/payments/destinations"),
            (Method::PUT, "/api/areas/payments/sources-and-routes"),
            (Method::PUT, "/api/areas/payments/lookups"),
            (Method::PUT, "/api/areas/payments/grok-patterns"),
            (Method::PUT, "/api/areas/payments/pipelines/p1"),
            (Method::DELETE, "/api/areas/payments/pipelines/p1"),
            (Method::PUT, "/api/areas/payments/tests/t1"),
            (Method::DELETE, "/api/areas/payments/tests/t1"),
            (Method::POST, "/api/areas/payments/undo"),
            (Method::POST, "/api/areas/payments/lookups/upload"),
            (Method::POST, "/api/areas/payments/imports"),
            (Method::PUT, "/api/areas/payments/files/pipelines/x.json"),
            (Method::DELETE, "/api/areas/payments/files/x.json"),
            (Method::PUT, "/api/areas/payments/schemas"),
        ] {
            assert_eq!(need(&method, path), area("payments", Level::Editor), "{method} {path}");
        }
    }

    #[test]
    fn a_mark_on_a_sources_rows_warning_needs_editor_in_its_area() {
        for path in [
            "/api/areas/payments/sources/s1/reset-history",
            "/api/areas/payments/sources/s1/mark",
            "/api/areas/payments/sources/s1/senders/mark",
        ] {
            assert_eq!(need(&Method::POST, path), area("payments", Level::Editor), "{path}");
        }
        for path in [
            "/api/areas/payments/sources/s1/preset",
            "/api/areas/payments/sources/s1/senders/fields",
        ] {
            assert_eq!(need(&Method::PUT, path), area("payments", Level::Editor), "{path}");
        }
        for path in [
            "/api/areas/payments/sources/s1/past",
            "/api/areas/payments/sources/s1/chart",
            "/api/areas/payments/sources/s1/senders",
            "/api/areas/payments/sources/s1/senders/past",
            "/api/areas/payments/sources/s1/senders/chart",
        ] {
            assert_eq!(need(&Method::GET, path), area("payments", Level::Viewer), "{path}");
        }
    }

    #[test]
    fn samples_and_previews_need_viewer_and_changing_samples_editor() {
        for (method, path) in [
            (Method::GET, "/api/areas/payments/samples"),
            (Method::GET, "/api/areas/payments/samples/s1"),
            (Method::POST, "/api/areas/payments/preview/pipeline"),
            (Method::POST, "/api/areas/payments/preview/capture-filter"),
            (Method::POST, "/api/areas/payments/preview/completions"),
            (Method::POST, "/api/areas/payments/preview/routes"),
            (Method::POST, "/api/areas/payments/preview/schema-import"),
            (Method::POST, "/api/areas/payments/preview/test-lock"),
        ] {
            assert_eq!(need(&method, path), area("payments", Level::Viewer), "{method} {path}");
        }
        for (method, path) in [
            (Method::POST, "/api/areas/payments/samples"),
            (Method::PUT, "/api/areas/payments/samples/s1"),
            (Method::DELETE, "/api/areas/payments/samples/s1"),
            (Method::POST, "/api/areas/payments/moves"),
            (Method::POST, "/api/areas/payments/preview/moves"),
            (Method::POST, "/api/areas/payments/preview/imports"),
            (Method::POST, "/api/areas/payments/test-runs"),
        ] {
            assert_eq!(need(&method, path), area("payments", Level::Editor), "{method} {path}");
        }
        for path in [
            "/api/preview/onboard",
            "/api/preview/line-breaker",
            "/api/preview/format",
            "/api/preview/certificate",
            "/api/preview/sql",
        ] {
            assert_eq!(need(&Method::POST, path), Need::Somewhere(Level::Viewer), "{path}");
        }
        assert_eq!(need(&Method::POST, "/api/preview/unlisted"), Need::Administrator);
    }

    /// The group a capture runs in is in its body or its session, so its handler judges it.
    #[test]
    fn captures_need_viewer_somewhere() {
        for (method, path) in [
            (Method::POST, "/api/captures"),
            (Method::GET, "/api/captures/c1"),
            (Method::GET, "/api/captures/mine"),
            (Method::POST, "/api/captures/paste"),
            (Method::POST, "/api/captures/c1/stop"),
            (Method::GET, "/api/captures/c1/records"),
            (Method::DELETE, "/api/captures/c1"),
        ] {
            assert_eq!(need(&method, path), Need::Somewhere(Level::Viewer), "{method} {path}");
        }
    }

    #[test]
    fn what_a_form_offers_needs_viewer_somewhere() {
        for path in ["/api/secrets", "/api/certificates"] {
            assert_eq!(get(path), Need::Somewhere(Level::Viewer), "{path}");
        }
    }

    /// The areas a change touches are in its branch, so its handler judges them.
    #[test]
    fn a_change_s_own_tests_are_judged_by_their_handler() {
        assert_eq!(get("/api/branches/b/tests"), Need::Change(Level::Viewer));
        assert_eq!(
            need(&Method::POST, "/api/branches/b/test-runs"),
            Need::Change(Level::Editor)
        );
    }

    #[test]
    fn shared_is_an_area() {
        assert_eq!(get("/api/areas/shared/pipelines"), area("shared", Level::Viewer));
    }

    /// An area needs no escaping, so an escaped one is judged as no area rather than as the name it decodes to.
    #[test]
    fn an_escaped_or_unsafe_area_is_no_area() {
        for path in [
            "/api/areas/pay%6Dents",
            "/api/areas/..",
            "/api/areas/.hidden/pipelines",
            "/api/areas/a+b",
            "/api/areas//pipelines",
        ] {
            assert_eq!(get(path), Need::Administrator, "{path}");
        }
    }

    #[test]
    fn branches_and_changes() {
        for (method, path) in [
            (Method::GET, "/api/branches"),
            (Method::GET, "/api/main/history"),
            (Method::POST, "/api/preview/schema-read"),
            (Method::POST, "/api/preview/schema-export"),
            (Method::GET, "/api/preview/schema-standards"),
        ] {
            assert_eq!(need(&method, path), Need::Somewhere(Level::Viewer), "{method} {path}");
        }
        assert_eq!(need(&Method::POST, "/api/branches"), Need::Somewhere(Level::Editor));
        for (method, path) in [
            (Method::GET, "/api/main/diff"),
            (Method::GET, "/api/branches/b/diff"),
            (Method::GET, "/api/branches/b/schema-findings"),
            (Method::GET, "/api/branches/b/timeline"),
            (Method::POST, "/api/branches/b/comments"),
            (Method::POST, "/api/branches/b/threads/t1"),
        ] {
            assert_eq!(need(&method, path), Need::Change(Level::Viewer), "{method} {path}");
        }
        for (method, path) in [
            (Method::DELETE, "/api/branches/b"),
            (Method::POST, "/api/branches/b/open"),
            (Method::PATCH, "/api/branches/b"),
            (Method::POST, "/api/branches/b/close"),
            (Method::POST, "/api/branches/b/bring-current"),
        ] {
            assert_eq!(need(&method, path), Need::Change(Level::Editor), "{method} {path}");
        }
        for (method, path) in [
            (Method::POST, "/api/branches/b/reviews"),
            (Method::POST, "/api/branches/b/deploy"),
            (Method::POST, "/api/main/deploy"),
        ] {
            assert_eq!(need(&method, path), Need::Change(Level::Deployer), "{method} {path}");
        }
    }

    #[test]
    fn the_models_are_anyone_s_to_read() {
        assert_eq!(get("/api/agent/models"), Need::Account);
        assert_eq!(get("/api/agent/web-page"), Need::Account);
    }

    #[test]
    fn a_person_s_conversations_are_anyone_s_to_have() {
        assert_eq!(get("/api/agent/conversations"), Need::Account);
        assert_eq!(get("/api/agent/conversations/c_1"), Need::Account);
        for (method, path) in [
            (Method::POST, "/api/agent/conversations"),
            (Method::DELETE, "/api/agent/conversations/c_1"),
            (Method::POST, "/api/agent/conversations/c_1/messages"),
            (Method::POST, "/api/agent/conversations/c_1/stop"),
            (Method::POST, "/api/agent/conversations/c_1/context"),
        ] {
            assert_eq!(need(&method, path), Need::Account, "{method} {path}");
        }
    }

    /// The API reference calls a route public exactly where the gate lets every caller through. A browser's session
    /// routes are among them, since each checks the session itself.
    #[test]
    fn the_reference_and_the_gate_agree_on_what_is_public() {
        let reference = include_str!("../../../website/src/lib/operator-api.json");
        let operations: Vec<serde_json::Value> = serde_json::from_str(reference).unwrap();
        let mut public = 0;
        for operation in &operations {
            // A route on the route list has its access from the table already.
            let Some(access) = operation["access"].as_str() else {
                continue;
            };
            let method = Method::from_bytes(operation["method"].as_str().unwrap().as_bytes()).unwrap();
            let path = operation["path"].as_str().unwrap();
            let open = need(&method, path) == Need::Public;
            assert_eq!(
                open,
                access.starts_with("Public") || access == "Browser session",
                "{method} {path}: {access}"
            );
            public += usize::from(open);
        }
        assert!(public >= 10, "only {public} public operations were found");
    }

    #[test]
    fn a_route_beside_a_public_one_needs_an_administrator() {
        for path in ["/api/health/other", "/api/docs/other", "/api/auth/other"] {
            assert_eq!(get(path), Need::Administrator, "{path}");
        }
        assert_eq!(need(&Method::PUT, "/api/docs/page"), Need::Administrator);
    }

    #[test]
    fn what_status_map_and_logs_read_needs_viewer_somewhere() {
        for path in [
            "/api/workers",
            "/api/warnings",
            "/api/metrics",
            "/api/logs",
            "/api/streams",
            "/api/flow",
            "/api/series",
            "/api/series/metrics",
            "/api/map",
            "/api/map/measurements",
            "/api/worker-groups",
            "/api/system",
        ] {
            assert_eq!(get(path), Need::Somewhere(Level::Viewer), "{path}");
        }
    }

    #[test]
    fn a_need_is_met_by_what_it_names() {
        use std::collections::BTreeMap;
        let access = Access::Areas(BTreeMap::from([("payments".to_string(), Level::Editor)]));
        assert!(area("payments", Level::Editor).met_by(&access));
        assert!(!area("payments", Level::Deployer).met_by(&access));
        assert!(!area("search", Level::Viewer).met_by(&access));
        assert!(area("shared", Level::Viewer).met_by(&access));
        assert!(Need::Somewhere(Level::Editor).met_by(&access));
        assert!(!Need::Administrator.met_by(&access));
        assert!(Need::Administrator.met_by(&Access::Administrator));
        assert_eq!(
            area("payments", Level::Deployer).refusal(),
            "this needs deployer in payments"
        );
    }
}
