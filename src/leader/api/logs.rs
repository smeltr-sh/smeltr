//! The lines the leader and its workers logged, a page at a time.

use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, codes};
use crate::leader::series::{Filed, LogFilter};
use crate::leader::store::StoreError;
use crate::leader::{AppState, access, blocking};
use axum::extract::{Query, State};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new().route(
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
            get_logs,
        ),
    )
}

/// `GET /api/logs`'s query. Every filter is optional and absent means "any", so the bare path asks for the newest
/// of everything.
#[derive(serde::Deserialize, Default, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct LogsQuery {
    /// Comma-separated: `?level=warn,error`. Levels do not nest here, so an operator wanting both names both.
    ///
    /// One key rather than a repeated one because `Query` decodes through `serde_urlencoded`, which has no
    /// notion of a repeated key and refuses a sequence outright -- a refused request rather than a wrong answer.
    pub(crate) level: Option<String>,
    worker: Option<String>,
    group: Option<String>,
    pub(crate) class: Option<String>,
    /// Matched anywhere in the type, or the whole type with `typeExact=true`.
    pub(crate) r#type: Option<String>,
    type_exact: bool,
    pub(crate) service: Option<String>,
    /// The source whose lines are asked for, by the id its author gave it. A line is returned only when it is about
    /// every source, destination and pipeline asked for.
    source: Option<String>,
    /// The destination whose lines are asked for, by the id its author gave it.
    destination: Option<String>,
    /// The pipeline whose lines are asked for, by the name it had when the line was logged.
    pipeline: Option<String>,
    /// Which pipeline of that name, by its id.
    pipeline_id: Option<String>,
    /// Matched anywhere in the message.
    q: Option<String>,
    since_millis: Option<i64>,
    until_millis: Option<i64>,
    limit: Option<usize>,
    /// Page toward the oldest: rows below this id. Set from the previous page's `nextBefore`, never
    /// typed by an operator.
    before: Option<i64>,
    /// Page toward the newest: rows above this id. Set from `nextAfter`.
    after: Option<i64>,
}

/// How many rows one read answers with unless the caller asks for fewer.
const LOGS_PAGE: usize = 200;

/// The most one read will answer with. A page is rendered in a browser, and past this the cost lands on whatever
/// has to draw it rather than on the query, which stays flat to the row cap.
const LOGS_PAGE_MAX: usize = 1000;

/// One row of [`LogsResponse`]. `fields` is the delivered list of name/value pairs, passed through as JSON rather
/// than reshaped: what a call site said is what a reader indexes.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogRow {
    id: i64,
    at_millis: i64,
    pub(crate) worker_id: String,
    pub(crate) group: Option<String>,
    thread: Option<String>,
    pub(crate) level: String,
    pub(crate) class: Option<String>,
    pub(crate) r#type: String,
    service: Option<String>,
    pub(crate) message: String,
    pub(crate) fields: serde_json::Value,
}

/// What `GET /api/logs` serves: what the fleet's workers and this leader have said, newest first.
///
/// A leader writes its own under [`LEADER_LOGS`], whether or not a worker runs in the same process (design doc,
/// Observability).
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogsResponse {
    pub(crate) rows: Vec<LogRow>,
    /// What the caller asked for, after clamping, so a page that came back short is told apart from one cut off.
    pub(crate) limit: usize,
    /// How long a delivered message may be before the heartbeat cuts it (`heartbeat::MAX_TEXT_LEN`). A
    /// search cannot match past this, and a reader should say so rather than quietly find nothing.
    pub(crate) message_limit: usize,
    /// The cursor for "older", present only while a row exists below the page. Absent means these are the
    /// last rows the filter has.
    pub(crate) next_before: Option<i64>,
    /// The cursor for "newer", present only while a row exists above the page. Absent on the head, which a
    /// page reached with no cursor already is.
    pub(crate) next_after: Option<i64>,
    /// Every class and service a line can name, for a reader to narrow by.
    classes: &'static [&'static str],
    services: Vec<&'static str>,
}

/// One page of the log, of the rows the caller may read: an administrator every row, anyone else the rows filed under
/// a group they view (`RegistryStore::record_logs`). A row filed under no group is the leader's own, about
/// the whole fleet: its accounts, secrets and sign-ins among them.
async fn get_logs(
    State(state): State<AppState>,
    axum::Extension(access): axum::Extension<access::Access>,
    Query(query): Query<LogsQuery>,
) -> Result<Envelope<LogsResponse>, Refusal<{ codes([]) }>> {
    let limit = query.limit.unwrap_or(LOGS_PAGE).clamp(1, LOGS_PAGE_MAX);
    let levels: Vec<String> = query
        .level
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    let before_id = query.before;
    let after_id = query.after;
    let registry = state.registry.clone();
    // Off the runtime's threads: this is a blocking read behind the same lock every heartbeat's write takes, and
    // at the row cap an unindexed search reads the whole table.
    let mut rows = blocking::<_, StoreError>(move || {
        let Some(store) = registry.series() else {
            return Ok(Vec::new());
        };
        let viewed = access.viewed();
        store.logs(
            &LogFilter {
                levels: &levels,
                worker_id: query.worker.as_deref(),
                group_id: query.group.as_deref(),
                filed: match &viewed {
                    _ if access.is_administrator() => Filed::Any,
                    None => Filed::InAGroup,
                    Some(groups) => Filed::In(groups),
                },
                class: query.class.as_deref(),
                r#type: query.r#type.as_deref(),
                type_exact: query.type_exact,
                service: query.service.as_deref(),
                about: [
                    ("source", &query.source),
                    ("destination", &query.destination),
                    ("pipeline", &query.pipeline),
                    ("pipeline_id", &query.pipeline_id),
                ]
                .into_iter()
                .filter_map(|(field, id)| Some((field, id.as_deref()?)))
                .collect(),
                message_contains: query.q.as_deref(),
                since_ms: query.since_millis,
                until_ms: query.until_millis,
                before_id,
                after_id,
            },
            limit + 1,
        )
    })
    .await?;

    // One row past the page: whether it came back is what tells a page cut short by `limit` from one that
    // ended on the last row, since both are the same length. A cursor offered on length alone steps onto an
    // empty page at either end.
    let more = rows.len() > limit;
    if more {
        // `more` and the extra row both belong to the edge the scan was limited on: the newest for an
        // `after_id` scan (fetched ascending, then reversed), the oldest for every other -- the bare,
        // cursor-less case included.
        if after_id.is_some() {
            rows.remove(0);
        } else {
            rows.pop();
        }
    }

    // `rows` is newest-first however it was fetched (`logs`'s doc). The edge a request arrived from
    // needs no test: a cursor came from an adjacent page, so that page still exists.
    let newest = rows.first().map(|r| r.id);
    let oldest = rows.last().map(|r| r.id);
    let (next_before, next_after) = if after_id.is_some() {
        (oldest, more.then_some(newest).flatten())
    } else {
        (
            more.then_some(oldest).flatten(),
            before_id.is_some().then_some(newest).flatten(),
        )
    };

    Ok(Envelope::ok(LogsResponse {
        rows: rows
            .into_iter()
            .map(|r| LogRow {
                id: r.id,
                at_millis: r.at_ms,
                worker_id: r.worker_id,
                group: r.group_id,
                thread: r.thread_name,
                level: r.level,
                class: r.class,
                r#type: r.r#type,
                service: r.service,
                message: r.message,
                // Stored as the delivered list; a row whose JSON will not parse carries an empty list rather
                // than failing the page it is one row of.
                fields: serde_json::from_str(&r.fields_json).unwrap_or(serde_json::Value::Array(Vec::new())),
            })
            .collect(),
        limit,
        message_limit: crate::heartbeat::MAX_TEXT_LEN,
        next_before,
        next_after,
        classes: crate::logs::levels::CLASSES,
        services: crate::logs::levels::services(),
    }))
}

#[cfg(test)]
mod logs_query_tests {
    use super::*;

    fn decode(query: &str) -> LogsQuery {
        let uri: axum::http::Uri = format!("http://leader/api/logs?{query}").parse().unwrap();
        Query::<LogsQuery>::try_from_uri(&uri)
            .unwrap_or_else(|e| panic!("{query:?} is not a query this endpoint accepts: {e}"))
            .0
    }

    /// Through the extractor a request actually uses, rather than by building the struct: `Query` decodes with
    /// `serde_urlencoded`, which has no notion of a repeated key, and a handler test that skips it would not
    /// notice a shape the wire cannot carry.
    #[test]
    fn several_severities_travel_as_one_comma_separated_key() {
        assert_eq!(decode("level=warn,error").level.as_deref(), Some("warn,error"));
        let query = decode("level=info&class=sources&type=poll&service=kafka");
        assert_eq!(
            (
                query.class.as_deref(),
                query.r#type.as_deref(),
                query.service.as_deref()
            ),
            (Some("sources"), Some("poll"), Some("kafka"))
        );
        assert!(decode("").level.is_none(), "the bare path asks for everything");
    }
}

#[cfg(test)]
mod logs_endpoint_tests {
    use crate::leader::api::logs::{LogsResponse, get_logs};
    use crate::leader::series::LEADER_LOGS;
    use crate::leader::*;
    use std::sync::Arc;

    use store::Store;

    use super::*;

    fn state() -> AppState {
        AppState {
            store: Arc::new(Store::open(std::path::Path::new(":memory:"), &test_secret_key("logs")).unwrap()),
            registry: Arc::new(Registry::open(std::path::Path::new(":memory:")).unwrap()),
            captures: Arc::new(capture::Captures::default()),
            entitlements: Arc::new(Entitlements::default()),
            verify_limiter: Arc::new(VerifyLimiter::default()),
            expiries: Default::default(),
            throughput: Default::default(),
            deploy_checks: Default::default(),
            origin_hosts: Vec::new(),
            remote: Default::default(),
            updates: Default::default(),
            alerts: Default::default(),
            directives: Default::default(),
            log_levels: Default::default(),
            data_dir: std::env::temp_dir(),
        }
    }

    /// A line of `class` and `kind`.
    fn said(seq: u64, level: &str, (class, kind): (&str, &str), message: &str) -> crate::heartbeat::LogDto {
        crate::heartbeat::LogDto {
            seq,
            timestamp_ms: 1_000 + seq as i64,
            level: level.to_string(),
            class: Some(class.to_string()),
            r#type: kind.to_string(),
            service: None,
            site: String::new(),
            message: message.to_string(),
            thread: Some("main".to_string()),
            boot_id: None,
            fields: vec![(
                "subject".to_string(),
                crate::heartbeat::FieldValueDto::Str("orders".to_string()),
            )],
        }
    }

    async fn get(state: &AppState, query: LogsQuery) -> LogsResponse {
        read_as(state, access::Access::Administrator, query).await
    }

    async fn read_as(state: &AppState, access: access::Access, query: LogsQuery) -> LogsResponse {
        get_logs(State(state.clone()), axum::Extension(access), Query(query))
            .await
            .unwrap()
            .body
    }

    /// A line of the leader's own, naming `group` in its `group` field as an issue's line does.
    fn about(seq: u64, group: &str) -> crate::heartbeat::LogDto {
        let mut line = said(seq, "info", ("status", "cleared"), "an issue cleared");
        line.fields = vec![(
            "group".to_string(),
            crate::heartbeat::FieldValueDto::Str(group.to_string()),
        )];
        line
    }

    #[tokio::test]
    async fn a_viewer_reads_the_lines_filed_under_the_groups_they_view() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[said(0, "info", ("processes", "started"), "west")],
        );
        state.registry.record_logs(
            "w-2",
            7,
            Some("east"),
            &[said(0, "info", ("processes", "started"), "east")],
        );
        let leader = [
            about(0, "east"),
            said(1, "warn", ("accounts", "sign_in_refused"), "the fleet's own"),
        ];
        state.registry.record_logs(LEADER_LOGS, 1, None, &leader);
        let messages = |answer: LogsResponse| -> Vec<String> { answer.rows.into_iter().map(|r| r.message).collect() };

        let east = access::Access::Areas([("east".to_string(), access::Level::Viewer)].into());
        assert_eq!(
            messages(read_as(&state, east.clone(), LogsQuery::default()).await),
            ["an issue cleared", "east"],
            "the worker's line, and the leader's line naming east, filed under it"
        );
        assert_eq!(
            messages(get(&state, LogsQuery::default()).await).len(),
            4,
            "an administrator reads every line"
        );
        let agent = access::Access::Administrator.for_agent(access::AgentPermissions::default());
        assert_eq!(
            messages(read_as(&state, agent, LogsQuery::default()).await),
            ["an issue cleared", "east", "west"],
            "an administrator's agent reads every group, not the fleet's own lines"
        );
        let shared = access::Access::Areas([("shared".to_string(), access::Level::Deployer)].into());
        assert!(
            read_as(&state, shared, LogsQuery::default()).await.rows.is_empty(),
            "no group, no lines"
        );
    }

    #[tokio::test]
    async fn a_workers_logs_come_back_newest_first_with_their_fields() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[
                said(0, "info", ("processes", "started"), "worker starting"),
                said(1, "error", ("pipelines", "rows_rejected"), "a destination refused rows"),
            ],
        );

        let answer = get(&state, LogsQuery::default()).await;
        assert_eq!(answer.rows.len(), 2);
        assert_eq!(
            (answer.rows[0].class.as_deref(), answer.rows[0].r#type.as_str()),
            (Some("pipelines"), "rows_rejected"),
            "newest first"
        );
        assert_eq!(answer.rows[0].group.as_deref(), Some("west"));
        assert_eq!(answer.rows[0].worker_id, "w-1");
        // The fields pass through as delivered rather than reshaped, so what a call site said is what is indexed.
        assert_eq!(answer.rows[0].fields[0][0], "subject");
        assert_eq!(answer.rows[0].fields[0][1]["value"], "orders");
        // A reader is told where search stops, rather than quietly finding nothing past it.
        assert_eq!(answer.message_limit, crate::heartbeat::MAX_TEXT_LEN);
    }

    #[tokio::test]
    async fn the_query_narrows_and_the_limit_is_clamped_rather_than_refused() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            Some("west"),
            &[
                said(0, "info", ("processes", "started"), "worker starting"),
                said(1, "error", ("pipelines", "rows_rejected"), "a destination refused rows"),
            ],
        );

        let only_errors = get(
            &state,
            LogsQuery {
                level: Some("error".to_string()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(only_errors.rows.len(), 1);
        assert_eq!(only_errors.rows[0].level, "error");

        let by_class = get(
            &state,
            LogsQuery {
                class: Some("processes".to_string()),
                r#type: Some("art".to_string()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(by_class.rows.len(), 1);
        assert_eq!(by_class.rows[0].r#type, "started");

        // Asked for more than a page may carry, and told what it was given rather than refused.
        let huge = get(
            &state,
            LogsQuery {
                limit: Some(usize::MAX),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(huge.limit, LOGS_PAGE_MAX);
        // And zero is not a way to ask for nothing.
        let zero = get(
            &state,
            LogsQuery {
                limit: Some(0),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(zero.limit, 1);
    }

    /// A leader with no durable registry has no logs to serve, which is a state rather than a failure.
    #[tokio::test]
    async fn a_leader_with_no_durable_registry_answers_empty() {
        let state = AppState {
            registry: Arc::new(Registry::default()),
            ..state()
        };
        assert!(get(&state, LogsQuery::default()).await.rows.is_empty());
    }

    /// The pager, end to end: a page with rows below it offers `before`, following it offers `after`, and
    /// `after` reconstructs the page it was reached from.
    #[tokio::test]
    async fn walking_older_then_newer_reconstructs_the_page_it_started_from() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            7,
            None,
            &[
                said(0, "info", ("logs", "a"), "row 0"),
                said(1, "info", ("logs", "a"), "row 1"),
                said(2, "info", ("logs", "a"), "row 2"),
                said(3, "info", ("logs", "a"), "row 3"),
                said(4, "info", ("logs", "a"), "row 4"),
                said(5, "info", ("logs", "a"), "row 5"),
                said(6, "info", ("logs", "a"), "row 6"),
            ],
        );
        let msgs = |r: &LogsResponse| r.rows.iter().map(|row| row.message.clone()).collect::<Vec<_>>();

        let page1 = get(
            &state,
            LogsQuery {
                limit: Some(3),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&page1), ["row 6", "row 5", "row 4"]);
        assert!(page1.next_after.is_none(), "the head page has nothing newer to page to");
        let before = page1.next_before.expect("a full page may hold more below it");

        let page2 = get(
            &state,
            LogsQuery {
                limit: Some(3),
                before: Some(before),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&page2), ["row 3", "row 2", "row 1"]);
        let after = page2
            .next_after
            .expect("reached by a cursor, so a page above it exists");

        // Walking back up reconstructs page 1's rows exactly, `next_before` included: going older from here
        // is still possible, and nothing about paging newer changes that.
        let back = get(
            &state,
            LogsQuery {
                limit: Some(3),
                after: Some(after),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(msgs(&back), msgs(&page1));
        assert_eq!(back.next_before, page1.next_before);
        // Exactly `limit` rows, the same shape it had going down, and nothing above it: the row fetched
        // past the page is what tells those apart.
        assert!(
            back.next_after.is_none(),
            "walked back to the head, so there is nothing newer to offer"
        );
    }

    /// Two pipelines may share a name, and an id tells them apart.
    #[tokio::test]
    async fn a_pipelines_id_tells_two_of_one_name_apart() {
        let state = state();
        let lines = [(0, "p-1"), (1, "p-2")].map(|(seq, id)| {
            let mut line = said(seq, "info", ("pipelines", "ran"), id);
            line.fields = [("pipeline", "Normalize"), ("pipeline_id", id)]
                .map(|(name, value)| (name.into(), crate::heartbeat::FieldValueDto::Str(value.into())))
                .into();
            line
        });
        state.registry.record_logs("w-1", 3, None, &lines);
        let query = LogsQuery {
            pipeline: Some("Normalize".into()),
            pipeline_id: Some("p-1".into()),
            ..Default::default()
        };
        let rows = get(&state, query).await.rows;
        assert_eq!(rows.iter().map(|r| &r.message).collect::<Vec<_>>(), ["p-1"]);
    }

    /// The same question at the other end: a filter whose rows number exactly one page has nothing below it,
    /// which the page's own length cannot say.
    #[tokio::test]
    async fn a_page_that_ends_on_the_last_row_offers_nothing_older() {
        let state = state();
        state.registry.record_logs(
            "w-1",
            3,
            None,
            &[
                said(0, "info", ("logs", "a"), "row 0"),
                said(1, "info", ("logs", "a"), "row 1"),
                said(2, "info", ("logs", "a"), "row 2"),
            ],
        );
        let page = get(
            &state,
            LogsQuery {
                limit: Some(3),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(page.rows.len(), 3);
        assert!(page.next_before.is_none() && page.next_after.is_none());
    }
}
