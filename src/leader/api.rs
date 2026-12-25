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
        // Here for `State<AppState>`: a preview may run over a capture the leader holds.
        .route("/api/areas/{area}/preview/pipeline", post(preview::preview))
        .route("/api/areas/{area}/preview/routes", post(preview::route_preview))
        // Not on `app` below with the rest of the config routes: saving a connector asks the certificate list whether
        // it holds the certificate named.
        .route(
            "/api/areas/{area}/sources-and-routes",
            put(config::put_sources_and_routes),
        )
        .route("/api/areas/{area}/destinations", put(config::put_destinations))
        .route("/api/areas/{area}/moves", post(moves::move_objects))
        .route("/api/areas/{area}/preview/moves", post(moves::preview_move))
        // Not on `app` below with the rest of the samples routes: the capture a sample is made from is held in
        // `State<AppState>`.
        .route("/api/areas/{area}/samples", post(capture::save_capture))
        // Not on `app` below with the rest of the config routes: retention after a table's saved contents and after an
        // upload keeps what the fleet runs, which the registry knows. An edited CSV travels whole in this body, so it
        // is as large as the file.
        .route("/api/areas/{area}/lookups", put(config::put_lookup_tables))
        // A lookup file is streamed to disk, so the limit is what a disk takes rather than what memory holds.
        .route(
            "/api/areas/{area}/lookups/upload",
            post(lookups::upload_lookup).layer(axum::extract::DefaultBodyLimit::max(
                crate::lookup::store::MAX_FILE_BYTES as usize,
            )),
        )
        // Not on `app` below with the rest of the config routes: matching an import's credentials reads the secret
        // list, and its lookup files go into the store. An export holds its lookup files, so it is streamed to disk
        // like one.
        .route(
            "/api/areas/{area}/imports",
            post(import::import).layer(axum::extract::DefaultBodyLimit::max(
                crate::lookup::store::MAX_FILE_BYTES as usize,
            )),
        )
        .route(
            "/api/areas/{area}/preview/imports",
            post(import::preview_import).layer(axum::extract::DefaultBodyLimit::max(
                crate::lookup::store::MAX_FILE_BYTES as usize,
            )),
        )
        .merge(listed_stateful().router)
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
        .route("/api/areas/{area}/lookups/file", get(config::get_lookup_file))
        .route("/api/areas/{area}/lookups/mmdb", get(config::get_lookup_mmdb))
        .route("/api/areas/{area}/lookups/columns", get(config::get_lookup_columns))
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
        .route("/api/areas/{area}/samples", get(config::list_samples))
        .route(
            "/api/areas/{area}/samples/{id}",
            get(config::get_sample)
                .put(config::put_sample)
                .delete(config::delete_sample),
        )
        .route("/api/areas/{area}/tests", get(test::list_tests))
        .route(
            "/api/areas/{area}/tests/{id}",
            get(test::get_test).put(test::put_test).delete(test::delete_test),
        )
        .route("/api/areas/{area}/test-runs", post(test::run_tests))
        .route("/api/branches/{name}/tests", get(test::list_change_tests))
        .route("/api/branches/{name}/test-runs", post(test::run_change_tests))
        .route("/api/areas/{area}", get(config::get_config))
        .route("/api/areas/{area}/unreadable", get(config::get_unreadable))
        .route(
            "/api/areas/{area}/files/{*path}",
            get(config::get_file).put(config::put_file).delete(config::delete_file),
        )
        .route("/api/preview/certificate", post(config::describe_certificates))
        .route("/api/areas/{area}/undo", post(config::undo))
        .route("/api/areas/{area}/grok-patterns", put(config::put_grok_patterns))
        .route("/api/areas/{area}/schemas", put(config::put_schemas))
        .route("/api/areas/{area}/preview/schema-import", post(preview::import_schema))
        .route("/api/preview/schema-read", post(schema::read))
        .route("/api/preview/schema-export", post(schema::export))
        .route("/api/preview/schema-standards", get(schema::standards))
        .route("/api/areas/{area}/pipelines", get(config::list_pipelines))
        .merge(listed().router)
        .route("/api/areas/{area}/pipelines/{id}", delete(config::delete_pipeline))
        .route("/api/areas/{area}/pipelines/{id}/export", get(export::export_pipeline))
        .route(
            "/api/areas/{area}/pipelines/{id}/export/contents",
            get(export::export_contents),
        )
        .route("/api/areas/{area}/pipeline-callers", get(connections::pipeline_callers))
        .route(
            "/api/areas/{area}/{section}/{id}/connections",
            get(connections::get_connections),
        );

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

/// The listed routes that need nothing of the leader's state.
fn listed() -> Routes<()> {
    Routes::new().route(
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
            ),
    )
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
        listed().list,
        listed_stateful().list,
        monitoring().list,
        fleet_configuration().list,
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
