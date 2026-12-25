//! The routes the leader serves, all three families (`docs/architecture/api.md`), with the gate around the operator
//! routes, and the GUI, which the leader serves for every other path.

use std::sync::Arc;

use axum::Router;
use axum::routing::{delete, get, patch, post, put};

use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::{self, AppState};

pub(crate) mod accounts;
pub mod acme;
pub(crate) mod agent_catalog;
pub(crate) mod agents;
pub(crate) mod alerts;
pub mod assets;
pub mod auth;
pub(crate) mod branch;
pub(crate) mod capture;
pub mod certificates;
pub mod chat;
pub mod config;
pub(crate) mod connections;
pub(crate) mod directives;
pub mod docs;
pub(crate) mod enrollment_codes;
pub(crate) mod export;
pub(crate) mod forget;
pub mod gate;
pub(crate) mod import;
pub(crate) mod key_accounts;
pub(crate) mod log_levels;
pub(crate) mod logs;
pub(crate) mod lookups;
pub(crate) mod map;
pub(crate) mod marks;
pub(crate) mod moves;
pub mod oidc;
pub(crate) mod policy;
pub(crate) mod preview;
pub(crate) mod query;
pub(crate) mod remote;
pub(crate) mod roles;
pub(crate) mod route_list;
pub(crate) mod schema;
pub(crate) mod secrets;
pub(crate) mod senders;
pub(crate) mod sql;
pub mod status;
pub mod test;
pub(crate) mod updates;
pub(crate) mod worker;
pub mod worker_groups;

/// How large a body a signed-in person may send: a bundle edited as JSON, an uploaded file to import or preview, a
/// lookup table's contents. The sign-in gate refuses a request before its body is read, so only a person the leader
/// knows can make it hold this much. Sign-in, enrollment and the worker routes keep axum's default.
const PEOPLE_BODY_LIMIT: usize = 1 << 30;

/// How long a request's body may pause before the request is refused. The time starts again whenever data arrives, so a
/// large upload over a slow link finishes.
const BODY_IDLE: std::time::Duration = std::time::Duration::from_secs(30);

/// Every route the leader serves: the operator and public routes behind `auth`'s gate, the worker routes beside them, and
/// the GUI for any path that is not an API route. `certificates` is `None` on a leader serving plain HTTP.
pub fn router(auth: gate::Auth, state: AppState, certificates: Option<Arc<certificates::Tls>>) -> Router {
    let stateful = admin_router()
        .route("/api/branches/{name}/deploy", post(branch::deploy_change))
        .route("/api/main/deploy", post(branch::deploy_commit))
        // Here for `State<AppState>`: deleting one records who did, in the store.
        .route(
            "/api/branches/{name}",
            delete(branch::delete_branch).patch(branch::retitle_change),
        )
        .route("/api/preview/sql", post(sql::sql_statement))
        .route("/api/captures", post(capture::start_capture))
        .route(
            "/api/captures/{session}",
            get(capture::capture_status).delete(capture::discard_capture),
        )
        .route("/api/captures/{session}/stop", post(capture::stop_capture))
        .route("/api/captures/{session}/records", get(capture::capture_records))
        .route("/api/captures/mine", get(capture::my_capture))
        .route("/api/captures/paste", post(capture::hold_paste))
        .merge(listed_stateful().router)
        .merge(area_configuration().router)
        .merge(saved_configuration().router)
        .layer(axum::extract::DefaultBodyLimit::max(PEOPLE_BODY_LIMIT))
        .route_layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            gate::require_principal,
        ));
    let routes = compose(state.clone(), stateful);

    let people = Router::new()
        .route("/api/preview/onboard", post(preview::onboard_propose))
        .route("/api/preview/line-breaker", post(preview::line_breaker))
        .route("/api/preview/format", post(preview::format))
        .route("/api/branches/{name}/open", post(branch::open_change))
        .route("/api/branches/{name}/close", post(branch::close_change))
        .route("/api/branches/{name}/comments", post(branch::comment_on_change))
        .route("/api/branches/{name}/threads/{id}", post(branch::resolve_thread))
        .route("/api/branches/{name}/reviews", post(branch::review_change))
        .route("/api/branches/{name}/timeline", get(branch::change_timeline))
        // `/api/branches/{name}/deploy` and `/api/main/deploy` are on `stateful` instead: both wait their turn
        // with the remote's syncs, which needs `State<AppState>`.
        .route("/api/branches/{name}/bring-current", post(branch::bring_current))
        .route("/api/main/history", get(branch::history))
        .route("/api/branches/{name}/diff", get(branch::branch_diff))
        .route("/api/branches/{name}/schema-findings", get(branch::schema_findings))
        .route("/api/main/diff", get(branch::commit_diff))
        .route("/api/branches/{name}/tests", get(test::list_change_tests))
        .route("/api/branches/{name}/test-runs", post(test::run_change_tests))
        .route(
            "/api/areas/{area}/files/{*path}",
            get(config::get_file).put(config::put_file).delete(config::delete_file),
        )
        .route("/api/preview/certificate", post(config::describe_certificates))
        .route("/api/preview/schema-read", post(schema::read))
        .route("/api/preview/schema-export", post(schema::export))
        .route("/api/preview/schema-standards", get(schema::standards));

    // Account administration needs `State<Auth>` of its own, so it is merged here rather than declared with the
    // config routes above -- and it must be inside the gate, which is what `route_layer` below covers.
    let people = people.merge(
        Router::new()
            .route(
                "/api/accounts",
                get(accounts::list_accounts).post(accounts::create_account),
            )
            .route(
                "/api/accounts/{id}",
                patch(accounts::patch_account).delete(accounts::delete_account),
            )
            .route("/api/accounts/{id}/reset-password", post(accounts::reset_password))
            .route("/api/accounts/{id}/revoke-sessions", post(accounts::revoke_sessions))
            .route("/api/accounts/{id}/keys", post(key_accounts::create_key))
            .route("/api/accounts/{id}/keys/{key}", delete(key_accounts::revoke_key))
            .route(
                "/api/me/agent-permissions",
                get(agents::get_permissions).put(agents::put_permissions),
            )
            .route(
                "/api/me/agent-instructions",
                get(agents::get_instructions).put(agents::put_instructions),
            )
            .route("/api/roles", get(roles::list_roles))
            .route("/api/roles/{name}", put(roles::put_role).delete(roles::delete_role))
            .route(
                "/api/settings/sessions",
                get(accounts::get_session_settings).put(accounts::put_session_settings),
            )
            .route("/api/settings/oidc", get(oidc::get_settings).put(oidc::put_settings))
            .route(
                "/api/settings/agent",
                get(agents::get_settings).put(agents::put_settings),
            )
            .route("/api/agent/models", get(chat::models))
            .route("/api/agent/web-page", get(agents::web_page))
            .route("/api/agent/conversations", get(chat::list).post(chat::start))
            .route("/api/agent/conversations/{id}", get(chat::read).delete(chat::delete))
            .route("/api/agent/conversations/{id}/messages", post(chat::add_message))
            .route("/api/agent/conversations/{id}/stop", post(chat::stop))
            .route("/api/agent/conversations/{id}/context", post(chat::context))
            .with_state(auth.clone()),
    );

    // Merged after the limit, so a caller nobody knows cannot send a large body.
    let people = people
        .layer(axum::extract::DefaultBodyLimit::max(PEOPLE_BODY_LIMIT))
        .merge(public_router(auth.clone()))
        .route_layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            gate::require_principal,
        ));

    let app = people
        .merge(routes)
        .merge(certificates::router(auth.clone(), certificates.clone(), state.clone()))
        .merge(acme::router(auth.clone(), certificates.clone()))
        // Before the SPA fallback, so an API path nobody serves answers as an API. Without it a mistyped route
        // returns `index.html` with a `200`, and a caller parses a login page as its data.
        .route("/api/{*rest}", axum::routing::any(unknown_api))
        .layer(axum::middleware::from_fn(gate::shape))
        .layer(axum::middleware::from_fn(gate::uncached))
        // After those two layers, which are for the API's answers.
        .fallback(assets::serve);
    // Outside `shape`, which reads a refusal's body.
    with_body_layers(app)
        // Outermost, so every answer carries the browser hardening headers, the assets and the fallback included.
        .layer(axum::middleware::from_fn(gate::harden))
        .layer(axum::middleware::from_fn(gate::traced))
}

/// The listed routes that need `State<AppState>` and the operator gate.
fn listed_stateful() -> Routes<AppState> {
    Routes::new().route(
        "/api/branches",
        Methods::new()
            .get(
                "List work branches and their review state",
                "The answer leaves out main and any branch you cannot view. Check `head`, `behind` and \
                 `touches` before you edit a branch.",
                branch::list_branches,
            )
            .post(
                "Create a work branch from main",
                "Send the returned `head` as the base commit of your first save. A name that is already \
                 taken is refused with 409.",
                branch::create_branch,
            ),
    )
}

/// The listed routes that read the fleet and act on its workers.
fn monitoring() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/system",
            Methods::new().get(
                "Read the running Smeltr version and release information",
                "`newerRelease` is there only when a newer release is published. `saslMechanisms` lists \
                 the Kafka SASL mechanisms that this leader's build offers.",
                status::system_info,
            ),
        )
        .route(
            "/api/warnings",
            Methods::new().get(
                "List current warnings",
                "Set `info=true` to add informational entries, which need no action. The answer includes \
                 only the warnings you can view.",
                status::list_warnings,
            ),
        )
        .route(
            "/api/metrics",
            Methods::new().get(
                "Scrape current warnings as Prometheus metrics",
                "The answer is text, not JSON. To read the same warnings as JSON, send `GET \
                 /api/warnings?info=true`.",
                status::warning_metrics,
            ),
        )
        .route(
            "/api/flow",
            Methods::new().get(
                "Read each source's rate against its normal range",
                "`now`, `low` and `high` are in rows per second. The answer includes only the worker \
                 groups you can view.",
                status::get_flow,
            ),
        )
        .route(
            "/api/map",
            Methods::new().get(
                "Read the topology of sources, pipelines and destinations",
                "Leave out `branch` to read main. The answer includes only the worker groups you can \
                 view.",
                map::get_map,
            ),
        )
        .route(
            "/api/map/measurements",
            Methods::new().get(
                "Read live measurements for nodes on the map",
                "If `commit` is not the commit of the map you read, read the map again. Leave out \
                 `branch` to read main. The answer includes only the worker groups you can view.",
                map::get_map_measurements,
            ),
        )
        .route(
            "/api/series",
            Methods::new().get(
                "Query a metric across a time window",
                "Take `metric` from `GET /api/series/metrics`. `filter` takes label:value pairs, \
                 separated by commas. `by` takes the labels to split the answer by, separated by commas. \
                 Leave out `by` to add everything into one series. `windowMinutes` is at most 43200, \
                 which is 30 days. `agoMinutes` ends the window that many minutes before now. A counter \
                 is drawn as a rate. Set `draw=totals` to read what each minute, hour or day added up to \
                 instead. `utcOffsetMinutes` sets where those hours and days begin.",
                query::get_series,
            ),
        )
        .route(
            "/api/series/metrics",
            Methods::new().get(
                "List the stored metrics and their label values",
                "Use a metric's name and labels to build a `GET /api/series` query. `counter` says \
                 whether the metric only counts up. The `group` label is the worker group.",
                query::get_metrics,
            ),
        )
        .route(
            "/api/streams",
            Methods::new().get(
                "Read the fields each parser produced and the keys of unmatched rows",
                "`windowMinutes` sets how far back the parser counts reach. The answer includes only the \
                 worker groups you can view.",
                status::get_streams,
            ),
        )
        .route(
            "/api/logs",
            Methods::new().get(
                "Search log messages and page through matching rows",
                "Every filter is optional. `level` takes one or more of error, warn, info, debug and \
                 trace, separated by commas. The answer's `classes` and `services` list what `class` and \
                 `service` can be. `type` matches any part of a type. Set `typeExact=true` to match the \
                 whole type. `q` matches any part of the message. `source`, `destination` and \
                 `pipelineId` take IDs, and `pipeline` takes a name. `limit` is 200 when you leave it \
                 out, and at most 1000. For older rows, send `nextBefore` as `before`. For newer rows, \
                 send `nextAfter` as `after`. Stop when that field has no value. An administrator reads \
                 every row. Anyone else reads only the rows of the worker groups they can view.",
                logs::get_logs,
            ),
        )
        .route(
            "/api/enrollment-codes",
            Methods::new()
                .get(
                    "List enrollment codes, their limits and the workers that used them",
                    "The answer never includes the code itself, which is shown only when it is issued.",
                    enrollment_codes::list,
                )
                .post(
                    "Issue a permanent or ephemeral worker enrollment code",
                    "Save the code, which is `value` in the answer. It is not shown again. `kind` is \
                     permanent when you leave it out. For a permanent code, `maxUses` is 1 and \
                     `lifetimeHours` is 24 when you leave them out. An ephemeral code takes neither. \
                     `groupId` must be a deployed worker group. It is only a label. The worker still names \
                     its own group.",
                    enrollment_codes::mint,
                ),
        )
        .route(
            "/api/enrollment-codes/{id}",
            Methods::new().delete(
                "Withdraw an enrollment code",
                "Workers that already enrolled keep their own credentials.",
                enrollment_codes::withdraw,
            ),
        )
        .route(
            "/api/workers",
            Methods::new().get(
                "List workers, their status and what each can be asked to do",
                "Check `accepts` before you ask a worker to restart or shut down. A worker is silent \
                 after `silentAfterMs` without a heartbeat. An administrator sees every worker. Anyone \
                 else sees only the workers running in a worker group they can view.",
                status::list_workers,
            ),
        )
        .route(
            "/api/workers/{worker_id}",
            Methods::new().delete(
                "Remove a worker for good",
                "You cannot undo this, and the worker's ID cannot enroll again. If the worker is online, \
                 shut it down or revoke it first.",
                forget::remove_worker,
            ),
        )
        .route(
            "/api/workers/{worker_id}/revoke",
            Methods::new().post(
                "Revoke a worker's credential",
                "Plan how to enroll a replacement first. The worker loses its access to the leader, and \
                 its single-worker sources move to another worker.",
                forget::revoke_worker,
            ),
        )
        .route(
            "/api/workers/{worker_id}/restart",
            Methods::new().post(
                "Ask a worker to restart its deployment",
                "The worker must be online. It restarts on its next heartbeat, so an accepted request \
                 does not mean that it has restarted. Watch `GET /api/workers`.",
                directives::restart_worker,
            ),
        )
        .route(
            "/api/workers/{worker_id}/shutdown",
            Methods::new().post(
                "Ask a worker to stop and exit",
                "The worker must be online. It stops on its next heartbeat, so an accepted request does \
                 not mean that it has stopped. Watch `GET /api/workers`. If a service manager runs the \
                 worker, check whether it starts the worker again.",
                directives::shutdown_worker,
            ),
        )
}

/// The listed routes that read an area whole, replace its lists, store and read its lookup files and preview its
/// pipelines and routes.
fn area_configuration() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}",
            Methods::new().get(
                "Read an area's whole configuration",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `config` \
                 has the area's sources, routes, pipelines, destinations, lookup tables, grok \
                 patterns and schemas. To replace one of those lists, start from the one here \
                 and change it. Samples and tests are not included. If a file cannot be read, \
                 the answer is 500. `errors` then names the file, and `config` has what is in \
                 the other files. Do not send an incomplete list back, as any missing objects \
                 will be removed.",
                config::get_config,
            ),
        )
        .route(
            "/api/areas/{area}/unreadable",
            Methods::new().get(
                "List an area's configuration files that cannot be read",
                "Leave out `branch` to read main. Set `at` to read a specific commit. For a \
                 worker group, the list includes the files of `shared`. `why` says what is \
                 wrong with a file. Its `path` starts with `shared/`, or with `groups/` and the \
                 worker group's ID. To read or repair the file, use \
                 `/api/areas/{area}/files/{path}`. For `groups/east/pipelines/broken.json`, \
                 `area` is `east` and `path` is `pipelines/broken.json`. You can delete the \
                 file only if `deletable` is true.",
                config::get_unreadable,
            ),
        )
        .route(
            "/api/areas/{area}/sources-and-routes",
            Methods::new().put(
                "Replace an area's sources, routes or exception answers on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send one or \
                 more of `sources`, `routes` and `exceptions`. They are saved in one commit. A \
                 part you leave out stays as it is. Each list you send replaces the whole list, \
                 so an object you leave out of it is removed. Start from the lists in `GET \
                 /api/areas/{area}`. Set `exceptions` to null to go back to the built-in \
                 answers. `shared` takes no `exceptions`. The save goes through even if it \
                 breaks something, and `errors` then says what is broken.",
                config::put_sources_and_routes,
            ),
        )
        .route(
            "/api/areas/{area}/destinations",
            Methods::new().put(
                "Replace an area's destinations on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 destination that the area should have; any omitted destinations will be \
                 removed. Start from `config.destinations` in `GET /api/areas/{area}`. The save \
                 goes through even if it breaks something, and `errors` then says what is \
                 broken.",
                config::put_destinations,
            ),
        )
        .route(
            "/api/areas/{area}/grok-patterns",
            Methods::new().put(
                "Replace an area's grok patterns on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 pattern that the area should have; any omitted patterns will be removed. Start \
                 from `config.grokPatterns` in `GET /api/areas/{area}`. The save goes through \
                 even if it breaks something, and `errors` then says what is broken.",
                config::put_grok_patterns,
            ),
        )
        .route(
            "/api/areas/{area}/schemas",
            Methods::new().put(
                "Replace an area's schemas on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 schema that the area should have, including all its fields; any omitted \
                 schemas will be removed. Start from `config.schemas` in `GET \
                 /api/areas/{area}`.",
                config::put_schemas,
            ),
        )
        .route(
            "/api/areas/{area}/lookups",
            Methods::new().put(
                "Replace an area's lookup tables on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Send every \
                 table that the area should have; any omitted tables will be removed. Start \
                 from `config.lookupTables` in `GET /api/areas/{area}`. To replace the rows of \
                 a `csv` table, send the entire file text in `contents`. For a new `csv` \
                 table, also set `path` to an empty string. To use a file you uploaded, set \
                 `path` to the path that `POST /api/areas/{area}/lookups/upload` returns.",
                config::put_lookup_tables,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/upload",
            Methods::new()
                .post(
                    "Upload a lookup file to a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send the file \
                     as `file`. It can be up to 2 GiB. A file whose name ends in `.mmdb` is a \
                     MaxMind database. Any other file is read as CSV. Set `delimiter` if the CSV \
                     does not use commas. Uploading does not create a table. To use the file, set a \
                     table's `path` to the `path` in the answer, and send the tables to `PUT \
                     /api/areas/{area}/lookups`.",
                    lookups::upload_lookup,
                )
                .up_to(crate::lookup::store::MAX_FILE_BYTES as usize),
        )
        .route(
            "/api/areas/{area}/lookups/file",
            Methods::new().get(
                "Read a CSV lookup file's text",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/sites.csv`.",
                config::get_lookup_file,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/columns",
            Methods::new().get(
                "List a lookup file's columns, with a guess at each type",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/sites.csv`. Set \
                 `delimiter` if the CSV does not use commas. A lookup step can read each column \
                 that `columns` names.",
                config::get_lookup_columns,
            ),
        )
        .route(
            "/api/areas/{area}/lookups/mmdb",
            Methods::new().get(
                "Read what a MaxMind database contains, and look up an IP address in it",
                "Leave out `branch` to read main. Set `at` to read a specific commit. `path` is \
                 the path that the lookup table has, such as `lookups/geo.mmdb`. Set `ip` to \
                 look up an address. `record` is then what the database has for it, or null if \
                 it has nothing. `networks` is how many networks the database has. `buildEpoch` \
                 is when it was built, in seconds since the Unix epoch.",
                config::get_lookup_mmdb,
            ),
        )
        .route(
            "/api/areas/{area}/preview/pipeline",
            Methods::new().post(
                "Run a pipeline over a sample, without saving",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as \
                 a JSON string. `pipeline` is the pipeline's ID. `sample` is the ID of a sample \
                 on the branch in `branch`, or on main if you leave `branch` out. To use \
                 records you captured instead, send the capture's session ID in `capture`. Each \
                 entry of `rows` is one output of the pipeline. `row` says which record it came \
                 from, counted from 0, and `json` is null if the pipeline dropped the record. \
                 If the pipeline cannot run, the answer is 422, and `stage` says where it \
                 stopped. A record can fail a step even when the request succeeds, so check \
                 `exceptions`. To check a test, set `test` to the ID of one of the pipeline's \
                 tests over this sample. `verdict.passed` then says whether it passes. To get \
                 only some rows, set `filter` to a condition on the output, such as \
                 `status >= 500`. To see which steps changed each field, set `attribution` to \
                 true and read `steps` in each row. `droppedBy` then names the step that dropped \
                 the record. To include the internal fields, whose names start with `__`, set \
                 `show_internal` to true. To list every field the pipeline can write, with its \
                 type, set `dictionary` to true. That answer is large. Leave out `after_dot`, \
                 `as_sample` and `capture_filter`, which are for the pipeline editor.",
                preview::preview,
            ),
        )
        .route(
            "/api/areas/{area}/preview/routes",
            Methods::new().post(
                "Run a sample through an area's routes, without saving",
                "Take `config` from `GET /api/areas/{area}`, make your changes, and send it as \
                 a JSON string. `sample` is the ID of a sample on the branch in `branch`, or on \
                 main if you leave `branch` out. To use records you captured instead, send the \
                 capture's session ID in `capture`. If the sample does not say which source it \
                 is from, set `source` to a source's ID. In each entry of `rows`, `matched` \
                 lists the routes that take the record. `through` says what each route's \
                 pipeline wrote, and which destinations it goes to. Look up a route's number in \
                 `route_ids`, counted from 0, and a destination's in `destination_names`. \
                 `unmatched` says what happens to a record that no route takes. To check a test, \
                 set `test` to the ID of a test over this sample that has no `pipeline`. \
                 `verdict.passed` then says whether it passes.",
                preview::route_preview,
            ),
        )
        .route(
            "/api/areas/{area}/preview/schema-import",
            Methods::new().post(
                "Make a schema from a file with a pipeline, without saving",
                "Send the file's text in `text`. Take `config` from `GET /api/areas/{area}` and \
                 send it as a JSON string. `pipeline` is the ID of the pipeline that reads the \
                 file. It gets each line as a record. If a record can span lines, set \
                 `lineBreaker` to a regular expression whose first group matches what separates \
                 two records. For each field of the schema, the pipeline must write a record \
                 with `field` and `type`, and can add `requirement` and `description`. The \
                 answer has the schema, with the `id` and `title` you sent. To save it, add it \
                 to the list you send to `PUT /api/areas/{area}/schemas`.",
                preview::import_schema,
            ),
        )
}

/// The listed routes that read and edit an area's pipelines, samples and tests, and move objects between areas and
/// leaders.
fn saved_configuration() -> Routes<AppState> {
    // An export includes its lookup files, so an import may be as large as one.
    let largest = crate::lookup::store::MAX_FILE_BYTES as usize;
    Routes::new()
        .route(
            "/api/areas/{area}/pipelines",
            Methods::new().get(
                "List an area's pipelines, with their steps",
                "Leave out `branch` to read main. The answer lists only the area's own \
                 pipelines. The routes of a worker group can also use the pipelines of \
                 `shared`. To list those, use `shared` as the area. If a file cannot be read, \
                 the answer is 500. `errors` then names the file, and the pipelines from the \
                 other files are still listed.",
                config::list_pipelines,
            ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}",
            Methods::new()
                .get(
                    "Read a pipeline by its ID, and the commit it was read at",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. A 404 with a \
                     commit means that the commit does not have the pipeline.",
                    config::get_pipeline,
                )
                .put(
                    "Create or replace a pipeline on a branch",
                    "Send the whole pipeline, with its steps in the form GET returns them. A field you leave \
                     out is removed, so send `folder`, `steps` and `produces` when you rename a pipeline. \
                     The ID in the path wins over the ID in the body.",
                    config::put_pipeline,
                )
                .delete(
                    "Delete a pipeline on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. To see which \
                     routes and pipelines use it, read `GET \
                     /api/areas/{area}/pipelines/{id}/connections` first. The pipeline is deleted \
                     even if something still uses it, and `errors` then says what is broken.",
                    config::delete_pipeline,
                ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}/export",
            Methods::new().get(
                "Download a pipeline and everything it uses, as a zip",
                "Leave out `branch` to read main. Set `at` to read a specific commit. The zip \
                 includes the pipelines it calls, its lookup tables and their files, its grok \
                 patterns and schemas, and its tests with their samples. Set `routes=true` to \
                 include the routes that run it, with their sources and destinations. To leave \
                 objects out, set `leftOut` to a JSON list such as \
                 `[{\"part\":\"test\",\"id\":\"parse-test\"}]`, URL-encoded. Before you import \
                 the zip, preview it with `POST /api/areas/{area}/preview/imports`.",
                export::export_pipeline,
            ),
        )
        .route(
            "/api/areas/{area}/pipelines/{id}/export/contents",
            Methods::new().get(
                "List what a pipeline's export would include",
                "Set `branch`, `at` and `routes` as for the export. `leftOut` changes \
                 nothing here, so the answer lists every object that you can leave out. \
                 `bytes` is the size of a lookup table's file. `credentials` names each \
                 secret and certificate that the exported sources and destinations use. \
                 Their values are never exported.",
                export::export_contents,
            ),
        )
        .route(
            "/api/areas/{area}/pipeline-callers",
            Methods::new().get(
                "List which pipelines call each pipeline",
                "Leave out `branch` to read main. `callers` maps a pipeline's ID to the IDs of \
                 the pipelines that call it directly. A pipeline that no other pipeline calls \
                 is not in `callers`. If a file cannot be read, the answer is 500, and `errors` \
                 names the file.",
                connections::pipeline_callers,
            ),
        )
        .route(
            "/api/areas/{area}/{section}/{id}/connections",
            Methods::new().get(
                "List what a change to an object would affect",
                "`section` is `sources`, `routes`, `pipelines`, `destinations`, `lookups` or \
                 `grok-patterns`. Leave out `branch` to read main. `upstream` and `downstream` \
                 list the connected objects, each with the area it is in. `groups` lists the \
                 worker groups that run the object. For an object in `shared`, the answer \
                 covers every group you can view. If both lists are empty, check the ID. Non-existent \
                 IDs also return empty lists.",
                connections::get_connections,
            ),
        )
        .route(
            "/api/areas/{area}/samples",
            Methods::new()
                .get(
                    "List an area's samples",
                    "Leave out `branch` to read main. `records` is how many records the sample has, \
                     and `source` is the source they stand for. `written` is when the sample was \
                     last saved, in seconds since the Unix epoch. `captured` is when its records \
                     were captured or pasted. If a file cannot be read, the answer is 500. `errors` \
                     then names the file, and the samples from the other files are still listed.",
                    config::list_samples,
                )
                .post(
                    "Save a finished capture as a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. `capture` is \
                     the capture's session ID. Saving ends the capture session. Read the records \
                     from the sample afterwards. A capture that is still running, or has no \
                     records, is refused with 409. `name` is also the sample's ID unless you send \
                     `id`. A sample that already has the ID is replaced. `source` names the source \
                     that the records stand for. It is used only when the capture names none.",
                    capture::save_capture,
                ),
        )
        .route(
            "/api/areas/{area}/samples/{id}",
            Methods::new()
                .get(
                    "Read a sample and its records",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. \
                     Each of `rows` is a record, with its `values` in the order of \
                     `columns`. A column with a `value` has that value in every row, and \
                     the rows leave it out. A 404 with a commit means that the commit does \
                     not have the sample.",
                    config::get_sample,
                )
                .put(
                    "Create or replace a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Send \
                     the whole sample, with `columns` and `rows` in the form GET returns \
                     them. A sample has from 1 to 1000 records. The ID in the path wins \
                     over the ID in the body. A test of the sample fails when the number \
                     of records changes.",
                    config::put_sample,
                )
                .delete(
                    "Delete a sample on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. The sample's \
                     tests cannot run without it. Delete them as well, as they will otherwise remain.",
                    config::delete_sample,
                ),
        )
        .route(
            "/api/areas/{area}/tests",
            Methods::new().get(
                "List an area's tests",
                "Leave out `branch` to read main. The answer says what each test checks, not \
                 whether it passes. To run the tests, send `POST /api/areas/{area}/test-runs`. \
                 If a file cannot be read, the answer is 500. `errors` then names the file, and \
                 the tests from the other files are still listed.",
                test::list_tests,
            ),
        )
        .route(
            "/api/areas/{area}/tests/{id}",
            Methods::new()
                .get(
                    "Read a test and the output it expects",
                    "Leave out `branch` to read main. Set `at` to read a specific commit. \
                     `table` is the output that the test expects, in the form a sample's \
                     records have.",
                    test::get_test,
                )
                .put(
                    "Create or replace a test on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Save the \
                     pipeline and the sample on the branch first. The leader runs the branch's \
                     configuration over the sample and saves the output as what the test expects. \
                     `sample` and `pipeline` are IDs. Leave out `pipeline` to send the sample \
                     through the routes instead. The sample must then have a `source`. `fields` \
                     names the output fields to check. `rows` lists the rows to check, counted from \
                     0. Leave them out to check everything.",
                    test::put_test,
                )
                .delete(
                    "Delete a test on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly.",
                    test::delete_test,
                ),
        )
        .route(
            "/api/areas/{area}/test-runs",
            Methods::new().post(
                "Run an area's tests",
                "Leave out `branch` to run them on main. Nothing is saved. `ids` names the \
                 tests to run. Leave it out to run them all. Set `touched` to true to run only \
                 the tests that the branch's changes affect. The answer's `touched` then lists \
                 each pipeline and route the changes affect, and why. The request succeeds even \
                 when tests fail, so check every result. `verdict.passed` says whether the test \
                 passed, and `error` says why it could not run.",
                test::run_tests,
            ),
        )
        .route(
            "/api/areas/{area}/undo",
            Methods::new().post(
                "Undo a branch's changes to one object or file",
                "Name a work branch in `branch`. Main cannot be edited directly. The \
                 object goes back to how it was when the branch left main, in a new \
                 commit. An object that the branch added is removed. For a sample, a \
                 test, a lookup file or a file that cannot be read, send only `path`, \
                 its path in the area, such as `samples/example.json`. If nothing \
                 changed, the answer is 409.",
                config::undo,
            ),
        )
        .route(
            "/api/areas/{area}/preview/moves",
            Methods::new().post(
                "Preview a move to another area",
                "Send what you would send to `POST /api/areas/{area}/moves`. You need Editor in \
                 both areas. Nothing is saved. `rows` lists the object, the objects it uses and \
                 the objects that use it. For each one, `ticked` says whether it moves, and \
                 `needed` whether the move needs it. `standing` compares it with the other \
                 area: `new` is not there, `same` is identical, and `taken` is a different \
                 object with the same ID, which the move replaces. `exceptions` says why the \
                 move cannot be made as sent.",
                moves::preview_move,
            ),
        )
        .route(
            "/api/areas/{area}/moves",
            Methods::new().post(
                "Move an object to another area on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. Preview the \
                 move first, because an object of the other area with the same ID is replaced. \
                 You need Editor in both areas. `to` is `shared` or a worker group's ID. The \
                 objects that the move needs go with it. Tests do not, unless you move their \
                 sample. `also` lists more objects to move, each with a `part` and an `id`. To \
                 choose exactly what goes with the object, such as its tests, list each one in \
                 `ticked`. A choice that leaves something broken is refused with 409.",
                moves::move_objects,
            ),
        )
        .route(
            "/api/areas/{area}/preview/imports",
            Methods::new()
                .post(
                    "Compare an exported pipeline with an area",
                    "Name a work branch in `branch`. Nothing is saved. Send the zip as \
                     `file`. `listed` has each object in the zip. Its `standing` is `new`, \
                     `same` for an identical object in the area, or `taken` for a \
                     different object with the same ID. `credentials` lists each secret \
                     and certificate to match with one of this leader's. Decide on each \
                     `taken` object and each credential, then send \
                     `POST /api/areas/{area}/imports`.",
                    import::preview_import,
                )
                .up_to(largest),
        )
        .route(
            "/api/areas/{area}/imports",
            Methods::new()
                .post(
                    "Import an exported pipeline into an area on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. Preview the \
                     zip first. Send it as `file`, and your decisions as JSON in `answers`. Send \
                     `{}` if there is nothing to decide. In `taken`, send an entry for each object \
                     that the preview gives the standing `taken`. Give its `part`, its `id` and \
                     `keep`: `imported` to replace the area's object, `here` to keep it, or \
                     `renamed` to import the object under the new ID in `as`. An object listed with \
                     `inShared` can only be kept or renamed. `secrets` and `certificates` map each \
                     name in the zip to a name on this leader. `leftOut` lists objects not to \
                     import, each with a `part` and an `id`. A request that misses a decision is \
                     refused with 409.",
                    import::import,
                )
                .up_to(largest),
        )
}

/// The listed routes that tune the warnings of sources and senders, read an object's counts and edit worker groups.
fn fleet_configuration() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/sources/{id}/past",
            Methods::new().get(
                "List a source's past below-normal warnings and its longest quiet spells",
                "The area is the source's worker group. `warnings` covers the past \
                 year, newest first, and includes a warning that is still up. \
                 `silences` lists the longest quiet spells of the year, longest first. \
                 `learned`, on each warning and quiet spell, says whether the source's \
                 normal range is learned from its time. `judgedFromMillis` is there \
                 while the source has less than a week of history, and says when \
                 judging starts.",
                marks::past,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/chart",
            Methods::new().get(
                "Read a source's rate over a time range, against its normal range",
                "The area is the source's worker group. `fromMillis` and `toMillis` are \
                 in milliseconds since the Unix epoch. `points` pairs the time each \
                 point began with its rows per second, and `pointMillis` is the width \
                 of a point. Set `windowMillis` to 300000, 1800000, 21600000 or \
                 86400000 to average each point over that long before the point ends. \
                 Any other value is ignored.",
                marks::chart,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/mark",
            Methods::new().post(
                "Mark one of a source's past warnings as normal or as an outage",
                "The area is the source's worker group. For `sinceMillis`, send the \
                 warning's `fromMillis` from `GET /api/areas/{area}/sources/{id}/past`. \
                 The source's normal range is learned from the time of a warning marked \
                 `normal`, and not from the time of one marked `outage`. Either mark \
                 makes the warning informational and replaces an earlier mark. If no \
                 warning of the past year began at that time, the answer is 404.",
                marks::mark,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/preset",
            Methods::new().put(
                "Choose how soon a source or its senders warn below normal",
                "The area is the source's worker group. `rows` is for the source's own \
                 rate, and is `balanced` until you choose. `senders` is for each \
                 sender's rate, and is `quiet` until you choose. A preset you leave out \
                 stays as it is. A reading is taken every 5 minutes, and the preset \
                 sets how many in a row must be below normal before a warning comes: 1 \
                 at `fast`, 3 at `sensitive`, 4 at `balanced` and 6 at `quiet`. A \
                 faster preset also warns on more dips. `off` never warns.",
                marks::put_preset,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/reset-history",
            Methods::new().post(
                "Forget a source's history and learn its normal range again",
                "The area is the source's worker group. You cannot undo a reset. Do it \
                 only after a lasting change in how much the source reads. The source \
                 gives no below-normal warnings for the next 7 days.",
                marks::reset_history,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/senders",
            Methods::new().get(
                "List a source's sender fields, and each sender's rate against its normal range",
                "The area is the source's worker group. `checked` says whether the \
                 field is watched for senders. `points` gives each sender's rows per \
                 second over the last day. `now`, `low` and `high` are in rows per \
                 second too, and are null while the sender is not judged. `watchesNew` \
                 says whether a new field is watched when it first arrives.",
                senders::get,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/senders/fields",
            Methods::new().put(
                "Choose which of a source's fields are watched for senders",
                "The area is the source's worker group. The request replaces all three \
                 lists, so send every field you want to keep in each. `unchecked` names \
                 the fields to stop watching, and `added` the fields to watch as well. \
                 To stop watching new fields, send `locked` with the fields to keep \
                 watching. To watch new fields, leave `locked` out. Workers follow the \
                 change from their next heartbeat.",
                marks::put_sender_fields,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/senders/past",
            Methods::new().get(
                "List one sender's past below-normal warnings",
                "The area is the source's worker group. `field` and `value` name the \
                 sender, as in `GET /api/areas/{area}/sources/{id}/senders`. `warnings` \
                 covers the past year, newest first, and includes a warning that is \
                 still up. `silences` is always empty for a sender.",
                marks::past_sender,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/senders/chart",
            Methods::new().get(
                "Read one sender's rate over a time range, against its normal range",
                "The area is the source's worker group. `field` and `value` name the \
                 sender, as in `GET /api/areas/{area}/sources/{id}/senders`. The times, \
                 `windowMillis` and the answer are the same as in `GET \
                 /api/areas/{area}/sources/{id}/chart`.",
                marks::chart_sender,
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/senders/mark",
            Methods::new().post(
                "Mark one of a sender's past warnings as normal or as an outage",
                "The area is the source's worker group. `field` and `value` name the \
                 sender. For `sinceMillis`, send the warning's `fromMillis` from `GET \
                 /api/areas/{area}/sources/{id}/senders/past`. The sender's normal \
                 range is learned from the time of a warning marked `normal`, and not \
                 from the time of one marked `outage`. The source's warning about \
                 senders below normal becomes informational once every sender still \
                 below normal is marked.",
                marks::mark_sender,
            ),
        )
        .route(
            "/api/areas/{area}/stats",
            Methods::new().get(
                "Read the recent counts of one source, pipeline or destination",
                "The area is the ID of a worker group. `id` is the ID of the source, \
                 pipeline or destination. `windowMinutes` can be from 1 to 43200, which \
                 is 30 days. The answer has `source`, `pipeline` or `destination`, \
                 whichever `kind` names. Leave out `branch` to read main.",
                map::get_stats,
            ),
        )
        .route(
            "/api/worker-groups",
            Methods::new()
                .get(
                    "List the worker groups on a branch, or the deployed ones",
                    "Leave out `branch` to read main. Set `deployed=true` to list the \
                     groups that the workers run now, whatever the branch. The answer \
                     includes only the groups you can view. To save on a branch, list \
                     that branch first, and send its `commit` as the base commit. \
                     `sharedHue` is the map color of the shared area.",
                    worker_groups::list_worker_groups,
                )
                .post(
                    "Create a worker group on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. \
                     Deploy the branch to start using the group. `hue` is the group's \
                     map color, from 0 to 359 degrees. Leave it out to get one of 12 \
                     default colors, one that no other group has, while any are left. \
                     An ID that is already taken is refused with 409.",
                    worker_groups::create_worker_group,
                ),
        )
        .route(
            "/api/worker-groups/{id}",
            Methods::new()
                .put(
                    "Change a worker group's display name on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. \
                     The group's ID stays the same.",
                    worker_groups::update_worker_group,
                )
                .delete(
                    "Delete a worker group and its configuration on a branch",
                    "Name a work branch in `branch`. Main cannot be edited directly. \
                     Before you deploy the branch, move the group's workers to another \
                     group or shut them down. Workers still in the group stop their \
                     pipelines and wait.",
                    worker_groups::delete_worker_group,
                ),
        )
        .route(
            "/api/worker-groups/{id}/hue",
            Methods::new().put(
                "Change a worker group's map color",
                "The change applies at once, without a branch or a deploy. `hue` is \
                 from 0 to 359 degrees. Use `shared` as the ID to change the color of \
                 the shared area.",
                worker_groups::set_group_hue,
            ),
        )
}

/// The listed routes that need no session.
fn listed_public() -> Routes<gate::Auth> {
    Routes::new().route(
        "/api/health",
        Methods::new().get(
            "Check that the leader is up and read its version",
            "503 means that the leader cannot read its database.",
            status::health,
        ),
    )
}

/// Every route on the route list.
pub(crate) fn listed_routes() -> Vec<route_list::Listed> {
    let lists = [
        listed_stateful().list,
        monitoring().list,
        fleet_configuration().list,
        area_configuration().list,
        saved_configuration().list,
        listed_public().list,
    ];
    lists.into_iter().flatten().collect()
}

/// The route list as an OpenAPI 3.1 document.
pub fn openapi() -> serde_json::Value {
    route_list::openapi(&listed_routes())
}

/// The routes [`policy::Need::Public`] names: signing in and out, the docs and the health check. Each that needs a
/// session checks for it itself.
fn public_router(auth: gate::Auth) -> Router {
    Router::new()
        .merge(listed_public().router)
        .route("/api/docs", get(docs::list))
        .route("/api/docs/page", get(docs::page))
        .route("/api/auth/session", get(auth::session).delete(auth::logout))
        .route("/api/auth/login", post(auth::login))
        .route("/api/auth/session/activity", post(auth::activity))
        .route("/api/auth/password", put(auth::password))
        .route("/api/auth/oidc", get(oidc::offered))
        .route("/api/auth/oidc/start", get(oidc::start))
        .route("/api/auth/oidc/callback", get(oidc::callback))
        .with_state(auth)
}

/// An API path nothing serves. JSON, so a caller parses a refusal rather than the SPA's HTML.
async fn unknown_api(uri: axum::http::Uri) -> axum::response::Response {
    gate::refuse(
        axum::http::StatusCode::NOT_FOUND,
        &format!("no API route at {}", uri.path()),
    )
}

/// Operator routes: groups, enrollment codes, revocation and the roster. Unauthenticated on its own;
/// [`compose`] takes this back with whatever gate the caller wrapped around it.
fn admin_router() -> Router<AppState> {
    Router::new()
        .merge(monitoring().router)
        .merge(fleet_configuration().router)
        .route(
            "/api/settings/workers",
            get(forget::get_settings).put(forget::put_settings),
        )
        .route(
            "/api/settings/log-levels",
            get(log_levels::get_settings).put(log_levels::put_settings),
        )
        .route(
            "/api/settings/updates",
            get(updates::get_settings).put(updates::put_settings),
        )
        .route("/api/settings/updates/check", post(updates::post_check))
        .route(
            "/api/settings/git-remote",
            get(remote::get_settings).put(remote::put_settings),
        )
        .route("/api/settings/alerts", get(alerts::get_settings))
        .route("/api/settings/alerts/mail", put(alerts::put_mail))
        .route("/api/settings/alerts/channels", put(alerts::put_channels))
        .route("/api/settings/alerts/test", post(alerts::post_test))
        .route("/api/settings/git-remote/sync", post(remote::post_sync))
        .route("/api/branches/{name}/overwrite", post(remote::overwrite))
        .route("/api/secrets", get(secrets::list_secrets).post(secrets::create_secret))
        .route("/api/secrets/{name}", delete(secrets::delete_secret))
        .route("/api/secrets/{name}/versions", post(secrets::store_secret_value))
        .route(
            "/api/secrets/{name}/versions/{version}",
            delete(secrets::forget_secret_version),
        )
        .route("/api/secrets/{name}/verify", post(secrets::verify_secret))
        .route("/api/secrets/{name}/references", post(secrets::point_secret))
        .route("/api/settings/encryption-key", get(secrets::encryption_key))
        .route(
            "/api/settings/encryption-key/regenerate",
            post(secrets::regenerate_encryption_key),
        )
}

/// Every leader route. `admin` is [`admin_router`], wrapped in the caller's operator gate and any routes that share it.
/// Worker and enrollment routes never carry that gate: a worker has no operator secret.
fn compose(state: AppState, admin: Router<AppState>) -> Router {
    worker::worker_router(state.clone())
        .merge(worker::enroll_router())
        .merge(admin)
        .with_state(state)
}

/// [`compose`] with no operator gate, for the integration tests. Every request is an administrator's, since the
/// handlers that answer per area read the caller's access the gate would otherwise have set.
pub fn ungated_router(state: AppState) -> Router {
    with_body_layers(compose(
        state.clone(),
        admin_router().layer(axum::Extension(leader::access::Access::Administrator)),
    ))
}

/// `app` answering in zstd or gzip to a client that takes either, zstd where it takes both, and taking a request in
/// zstd, as a worker sends one, or gzip, as the GUI does, on every route. A route's body limit holds the body as
/// inflated, so a small body cannot become a large one. A zip is already compressed, so it is sent as it is.
///
/// A request whose body pauses for [`BODY_IDLE`] is refused. Over HTTP/1 its connection closes too. Over HTTP/2 the
/// connection stays open for the client's other requests.
fn with_body_layers(app: Router) -> Router {
    use tower_http::compression::{DefaultPredicate, Predicate, predicate::NotForContentType};
    let zipped = NotForContentType::const_new("application/zip");
    app.layer(tower_http::compression::CompressionLayer::new().compress_when(DefaultPredicate::new().and(zipped)))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        // Outside decompression, so it times the bytes the client sends.
        .layer(tower_http::timeout::RequestBodyTimeoutLayer::new(BODY_IDLE))
}

#[cfg(test)]
mod compressed_tests {
    use axum::{body::Body, http::Request, routing::get};
    use tower_service::Service;

    use super::*;

    async fn encoding(content_type: &'static str, accept: &str) -> Option<String> {
        let body = "x".repeat(1000);
        let mut app = with_body_layers(Router::new().route(
            "/",
            get(move || async move { ([("content-type", content_type)], body) }),
        ));
        let req = Request::get("/")
            .header("accept-encoding", accept)
            .body(Body::empty())
            .unwrap();
        let res = app.call(req).await.unwrap();
        (res.headers().get("content-encoding")).map(|v| v.to_str().unwrap().to_string())
    }

    #[tokio::test]
    async fn a_zip_is_sent_as_it_is_and_the_rest_in_zstd_where_the_client_takes_it() {
        // What a current browser offers.
        let browser = "gzip, deflate, br, zstd";
        assert_eq!(encoding("application/json", browser).await.as_deref(), Some("zstd"));
        assert_eq!(encoding("application/json", "gzip").await.as_deref(), Some("gzip"));
        assert_eq!(encoding("application/zip", browser).await, None);
    }
}
