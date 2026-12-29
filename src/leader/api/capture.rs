//! Starting a capture, watching it fill, and saving what it caught.
//!
//! The leader opens no connection here. A capture is an invitation every worker picks up on its next heartbeat
//! (`leader::capture`), and this is the operator's side of it: ask, poll, then save the records as a sample like any
//! other (`config_file::sample`), which is where capture and paste meet.

use axum::Json;
use axum::extract::{Extension, Path as AxPath, Query, State};

use crate::config_file::{self, NoUnknownKeys};
use crate::leader::access::{Access, Level};
use crate::leader::accounts;
use crate::leader::api::config::{BRANCH_MOVED, NO_GROUP};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::api::samples::{ID_CLASHES, SAMPLE_IS_BROKEN};
use crate::leader::capture::{CaptureRequest, CaptureStatus, Captures, Opened};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{AppState, blocking};

use crate::leader::api;
use crate::leader::api::policy::Need;

pub(crate) const STILL_RUNNING: &str =
    "The capture is still running. Stop it with `POST /api/captures/{session}/stop`.";
const NOT_HELD: &str = "The leader has no capture with this session ID that you can view. It may have been saved, \
                        discarded or dropped. Capture or paste the records again.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/samples",
            Methods::new().post(
                "Save a finished capture as a sample on a branch",
                "Name a work branch in `branch`. Main cannot be edited directly. `capture` is \
                 the capture's session ID. Saving ends the capture session. Read the records \
                 from the sample afterwards. `name` is also the sample's ID unless you send \
                 `id`. A sample that already has the ID is replaced. `source` names the source \
                 that the records stand for. It is used only when the capture names none.",
                refusing! { save_capture,
                    404 => NOT_HELD,
                    404 => NO_GROUP,
                    409 => STILL_RUNNING,
                    409 => "The capture has no records. Capture or paste some first.",
                    409 => BRANCH_MOVED,
                    409 => ID_CLASHES,
                    409 => SAMPLE_IS_BROKEN,
                },
            ),
        )
        .route(
            "/api/captures",
            Methods::new().post(
                "Capture live records from a source or a destination",
                "Set `group` to the ID of a worker group, and set either `source` or \
                 `destination`. You need Viewer in that worker group. `destination` is the ID \
                 of a deployed destination. `source` is a whole source, in the form that \
                 `GET /api/areas/{area}` lists in `config.sources`. It does not have to be \
                 saved or deployed.\n\n\
                 To capture only some records, set `filter` to an expression. For a Kafka or \
                 Event Hubs source, `start` says where to start reading. Leave it out to \
                 capture only new records. To capture what a receiver gets before it is split \
                 into records, set `raw` to true and leave out `filter`. To capture the records \
                 that blocked a destination as they arrived at their source, set `original` to \
                 true and leave out `filter`.\n\n\
                 The capture ends when it has `maxMatches` records, when `deadlineSecs` have \
                 passed, or when every worker has stopped. A worker stops when the records it \
                 sent reach `maxBytes`. `maxMatches` is 100 records by default and 1000 at \
                 most. `maxBytes` is 64 MiB by default, which is also its maximum. `deadlineSecs` is 30 \
                 seconds by default and 300 at most. If you send a higher value, the leader \
                 uses the maximum, and the answer says which limits apply.\n\n\
                 Poll `GET /api/captures/{session}` until `done` is true. Your account has one \
                 capture at a time, so a new capture replaces the last one, even if it is still \
                 running.",
                start_capture,
            ),
        )
        .route(
            "/api/captures/mine",
            Methods::new().get(
                "Read your account's capture",
                "Use this if you no longer have the capture's session ID. If your account has \
                 no capture, `capture` is left out.",
                my_capture,
            ),
        )
        .route(
            "/api/captures/paste",
            Methods::new().post(
                "Use your own records as a capture",
                "Send up to 1000 JSON objects in `records`. Set `group` to the ID of a worker \
                 group, or to `shared`. You need Viewer there. If the records stand for a \
                 source, set `source` to its ID. To preview the records, send the answer's \
                 `capture.session` as `capture` in the preview. This replaces your account's \
                 capture, even if it is still running.",
                hold_paste,
            ),
        )
        .route(
            "/api/captures/{session}",
            Methods::new()
                .get(
                    "Read a capture's progress",
                    "Poll this until `done` is true. `records` is how many records the capture has. \
                     `waitingOn` lists the workers that have not finished yet, and `ended` says why \
                     each of the others stopped. If `truncated` is true, the combined records \
                     exceeded 64 MiB, and the leader dropped the rest.\n\n\
                     Then read the records with `GET /api/captures/{session}/records`, or save them \
                     with `POST /api/areas/{area}/samples`. Do this soon, because the leader drops \
                     a finished capture that nobody has read for 20 minutes, and every capture 12 \
                     hours after it started. It can drop the oldest captures earlier to make room \
                     for a new one. A dropped capture answers 404.",
                    refusing!(capture_status, 404 => NOT_HELD),
                )
                .delete(
                    "Discard a capture and its records",
                    "You cannot undo this. To keep the records, save them with \
                     `POST /api/areas/{area}/samples` first.",
                    refusing! { discard_capture,
                        404 => "The leader has no capture with this session ID that you can view. It may have been \
                            saved, discarded or dropped.",
                    },
                ),
        )
        .route(
            "/api/captures/{session}/records",
            Methods::new().get(
                "Read a capture's records",
                "The records are a table. A column that has a `value` has that value in every \
                 row, and the rows leave it out. A row's `values` are for the other columns, in \
                 order.\n\n\
                 To read only the new rows of a running capture, set `after` to how many rows \
                 you have, and set `order` to the `order` of the last answer. If the answer's \
                 `from` is 0, replace the rows you have. Otherwise add the new rows to them. \
                 Match the columns by `name`, because the columns, and which of them have a \
                 `value`, can differ between answers.",
                refusing!(capture_records, 404 => NOT_HELD),
            ),
        )
        .route(
            "/api/captures/{session}/stop",
            Methods::new().post(
                "Stop a capture and keep its records",
                "You can then read the records, save them as a sample or use them in a preview. \
                 A capture that has already ended does not change.",
                refusing!(stop_capture, 404 => NOT_HELD),
            ),
        )
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StartedCapture {
    session: String,
    /// What the bounds actually became, which a caller who asked past a ceiling needs to see.
    max_matches: usize,
    max_bytes: usize,
    deadline_secs: u64,
}

/// Open a capture of a source or at a destination. Answers immediately with its id: workers pick the invitation up
/// on their own heartbeats, so nothing here waits for one.
///
/// The source is validated exactly as saving one is, and a filter that will not compile is refused now rather than
/// by every worker separately -- the author is here to read the error, and the workers are not.
///
/// The gate let in anyone who views somewhere; what is captured is the group's records, so it needs viewer there.
/// Its security event says what the workers were asked to read ([`captured`]), so a capture of a source the group does
/// not run is on the record.
async fn start_capture(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
    Json(request): Json<CaptureRequest>,
) -> Result<Envelope<StartedCapture>, Refusal> {
    let need = Need::Area {
        area: request.group.clone(),
        level: Level::Viewer,
    };
    if !need.met_by(&access) {
        return Err(need.into());
    }
    // The commit the fleet ran when the capture opened, for a sample saved from it to record and for the audit to
    // compare against. A leader that cannot read its history still takes the capture, and records none.
    let (data_dir, request_read) = (state.data_dir.clone(), request.clone());
    let (config, what) = blocking(move || {
        let config = crate::leader::git::deployed(&crate::leader::git::repo_path(&data_dir));
        let what = captured(&data_dir, &request_read, config.as_deref());
        Ok::<_, String>((config, what))
    })
    .await
    .unwrap_or_else(|_| (None, captured(&state.data_dir, &request, None)));
    let store = state.store.clone();
    let dials = request
        .source
        .as_ref()
        .map(config_file::SourceDto::dials)
        .unwrap_or_default();
    // A capture reads live records out of a group, so who opened one, and on what, is recorded.
    let open = open_capture(state, request, actor.clone(), config);
    let event = move |(started, lent): &(StartedCapture, Vec<String>)| {
        let mut event = accounts::event_for(&actor, "capture-start", &with_lent(what, lent, &dials), "ok");
        event.target_id = Some(started.session.clone());
        Some(event)
    };
    let started = accounts::audited(store, open, event).await;
    started.map(|(started, _)| Envelope::ok(started))
}

/// `what` with the leader-stored credentials a capture lent its workers, and where its source sends them. This is
/// the one way a credential reaches a worker without a commit naming it, so its security event names it.
fn with_lent(what: String, lent: &[String], dials: &[String]) -> String {
    match (lent, dials) {
        ([], _) => what,
        (_, []) => format!("{what}; lent {}", lent.join(", ")),
        _ => format!("{what}; lent {} to {}", lent.join(", "), dials.join(", ")),
    }
}

/// What a capture-start's security event names: its group, then what its workers were asked to read. A destination, and
/// a source the group's deployment runs unchanged, are named by id. Any other source is written out whole, its
/// credentials by name as a bundle names them, so whoever reads the audit sees where it pointed.
fn captured(data_dir: &std::path::Path, request: &CaptureRequest, deployed: Option<&str>) -> String {
    let group = &request.group;
    match (&request.destination, &request.source) {
        (Some(destination), _) => format!("{group}: destination {destination}"),
        (None, Some(source)) if deployed.is_some_and(|commit| runs(data_dir, commit, group, source)) => {
            format!("{group}: source {} as deployed", source.id)
        }
        (None, Some(source)) => {
            let written = serde_json::to_string(source).unwrap_or_else(|e| format!("({e})"));
            format!("{group}: source {}, not as deployed: {written}", source.id)
        }
        (None, None) => group.clone(),
    }
}

/// Whether `group`'s bundle at `commit` holds `source` exactly as the request carries it, in the group's own subtree
/// or in `shared`.
fn runs(data_dir: &std::path::Path, commit: &str, group: &str, source: &config_file::SourceDto) -> bool {
    let sent = serde_json::to_value(source).ok();
    [group, config_file::SHARED_DIR].into_iter().any(|scope| {
        api::config::Reading::at_commit_in(data_dir, scope, commit).is_ok_and(|reading| {
            reading
                .raw()
                .file
                .sources
                .iter()
                .find(|s| s.id == source.id)
                .is_some_and(|s| serde_json::to_value(s).ok() == sent)
        })
    })
}

/// `owner` holds the capture in place of any other they held (`Captures::open`). Returns the capture and, beside
/// it, the leader-stored credentials it lent its workers, as `name vN`, for its security event to name.
async fn open_capture(
    state: AppState,
    request: CaptureRequest,
    owner: Actor,
    config: Option<String>,
) -> Result<(StartedCapture, Vec<String>), Refusal> {
    if !takes_its_start(&request) {
        return Err(Refusal::invalid(
            "only a Kafka or Event Hubs source capture accepts a start position",
        ));
    }
    if let Some(why) = not_takeable(&request) {
        return Err(Refusal::invalid(why));
    }
    let source = match (&request.source, &request.destination) {
        (Some(source), None) => source.clone(),
        (None, Some(destination)) => {
            let destination = destination.clone();
            return start_destination_capture(&state, request, owner, &destination, config).map(|s| (s, Vec::new()));
        }
        _ => return Err(Refusal::invalid("a capture names one source or one destination")),
    };
    // The same check a save runs (`config_file::validate`), because this source travels to workers exactly as a
    // saved one does. Without it a credential written as a literal -- which `validate_kafka_props` refuses on the
    // save path -- would be handed to every worker in the group over the wire.
    let one_source = config_file::FileConfig {
        version: config_file::CURRENT_VERSION,
        sources: vec![source.clone()],
        destinations: Vec::new(),
        pipelines: Vec::new(),
        routes: Vec::new(),
        lookup_tables: Vec::new(),
        grok_patterns: Vec::new(),
        on_exception: None,
        name: None,
        schemas: Vec::new(),
    };
    let mut invalid = config_file::validation_errors(one_source.clone());
    // Run reads an SQL source's query before its author has declared fields or chosen a mode: the worker declares
    // every column the query returns and reads every poll (`worker::capture::cold::run_sql_capture`).
    if source.kind.undeclared() {
        invalid.retain(|e| e.field != Some("fields"));
        // Nor does it refuse the query's own ORDER BY, which only orders the rows Run shows; a save still does.
        if let Some((kind, sql)) = source.kind.sql()
            && crate::io::sql::Query::parse_for_run(&sql.query, kind.dialect()).is_ok()
        {
            invalid.retain(|e| e.field != Some("query"));
        }
    }
    // A read of an SFTP server's host key signs in to nothing, so only `host` and `port` must be valid.
    if source.kind.keyless_server().is_some() {
        invalid.retain(|e| matches!(e.field, Some("host" | "port")));
    }
    if !invalid.is_empty() {
        return Err(Refusal::invalid(
            invalid.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "),
        ));
    }

    // A source whose record is known only once the worker describes its query has its filter compiled there; only
    // its syntax can be checked here.
    if let Some(filter) = request.filter.as_deref() {
        let compiled = if source.kind.undeclared() {
            crate::plan::compile::parse(filter, None)
                .map(|_| ())
                .map_err(|e| e.to_string())
        } else {
            crate::worker::capture::session::Filter::compile(Some(filter), source.kind.meta(), &source.id).map(|_| ())
        };
        compiled.map_err(Refusal::invalid)?;
    }

    let (expected, holding) = waits_for(&state, &request.group, Some(&source.id), None);
    // Named by content of its own: two captures opened in the same second must not share an id, and a worker keys
    // its sessions by this.
    let session = format!("{:016x}", rand_session());

    // The credentials this source itself names, and no others: a capture is entitled to what it asks for, where a
    // deployment is entitled to what its bundle names (design doc, Secrets boundary). Read once here rather than on
    // every heartbeat that hands the invitation on, and recorded, because this is the one way a value reaches a
    // worker without a commit on `main` naming it -- the trail the deploy path leaves for free.
    let store = state.store.clone();
    let granted = blocking(move || lent(&store, &one_source))
        .await
        .map_err(Refusal::internal)?;
    let lent = granted.iter().map(|d| format!("{} v{}", d.name, d.version)).collect();
    let invitation = state.captures.open(
        session.clone(),
        request,
        expected,
        holding,
        granted,
        Opened { owner, config },
    );
    let started = StartedCapture {
        session,
        max_matches: invitation.max_matches,
        max_bytes: invitation.max_bytes,
        deadline_secs: invitation.deadline_secs,
    };
    Ok((started, lent))
}

/// Open a capture at a deployed destination. It carries no configuration and no credentials: a worker reads only
/// what its own deployment sends there, and one that sends nothing there says so. Its filter reads each row as its
/// pipeline finished it.
fn start_destination_capture(
    state: &AppState,
    request: CaptureRequest,
    owner: Actor,
    destination: &str,
    config: Option<String>,
) -> Result<StartedCapture, Refusal> {
    if destination.is_empty() {
        return Err(Refusal::invalid("a capture at a destination names it"));
    }
    // Only its syntax can be checked here: what it reads is each route's output, which the workers' deployment
    // compiles. A filter a route's output does not resolve ends the capture there, saying which route.
    if let Some(filter) = request.filter.as_deref()
        && let Err(e) = crate::plan::compile::parse(filter, None)
    {
        return Err(Refusal::invalid(e.to_string()));
    }
    let (expected, holding) = waits_for(state, &request.group, None, Some(destination));
    let session = format!("{:016x}", rand_session());
    let invitation = state.captures.open(
        session.clone(),
        request,
        expected,
        holding,
        Vec::new(),
        Opened { owner, config },
    );
    Ok(StartedCapture {
        session,
        max_matches: invitation.max_matches,
        max_bytes: invitation.max_bytes,
        deadline_secs: invitation.deadline_secs,
    })
}

/// What a capture of `one_source` lends its workers: the secrets it names, and the certificates it names at the
/// list's newest version, as a deployment runs them. Nothing about it need be deployed.
fn lent(
    store: &crate::leader::store::Store,
    one_source: &config_file::FileConfig,
) -> Result<Vec<crate::heartbeat::SecretDelivery>, String> {
    let (wanted, certificates) = leader_stored_refs(one_source);
    if wanted.is_empty() && certificates.is_empty() {
        return Ok(Vec::new());
    }
    let newest = crate::leader::certificate_versions(store)?;
    let quoted = crate::leader::Quoted {
        secrets: wanted,
        certificates,
    };
    store
        .secrets_for_delivery(&crate::leader::at_newest(&quoted, &newest), &[])
        .map_err(|e| e.to_string())
}

/// Every leader-stored credential one source names, as the store addresses them. A worker-local one is a variable
/// on the worker's own host and is nobody's to deliver.
fn leader_stored_refs(one_source: &config_file::FileConfig) -> (Vec<(String, i64)>, Vec<String>) {
    use crate::io::settings::SecretRef;
    let Ok(json) = serde_json::to_string(one_source) else {
        return (Vec::new(), Vec::new());
    };
    let (references, certificates): (Vec<SecretRef>, Vec<String>) = match config_file::load_str(&json) {
        Ok(system) => (
            system.topology.named_secrets.into_iter().map(|s| s.reference).collect(),
            system.topology.named_certificates.into_iter().map(|c| c.name).collect(),
        ),
        // An SQL source that declares no fields yet does not load, yet the editor's Run queries it to show what it
        // returns. Its credentials are read from the connection and TLS it names, which need no loaded source.
        Err(_) => match one_source
            .sources
            .first()
            .and_then(|s| Some((config_file::sql_connection(s)?, s)))
        {
            Some((database, source)) => (
                database.password().cloned().into_iter().collect(),
                source.loaded_tls().and_then(|t| t.certificate).into_iter().collect(),
            ),
            None => (Vec::new(), Vec::new()),
        },
    };
    let mut out: Vec<(String, i64)> = references
        .into_iter()
        .filter_map(|reference| match reference {
            SecretRef::LeaderStored { name, version } => Some((name, version)),
            SecretRef::WorkerLocal(_) => None,
        })
        .collect();
    out.sort();
    out.dedup();
    (out, certificates)
}

/// Enough entropy that two captures never collide, without a dependency: a hasher keyed by `RandomState`, which the
/// OS seeds, over the clock and a counter that never repeats within the process.
fn rand_session() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hash, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    let mut hasher = RandomState::new().build_hasher();
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .hash(&mut hasher);
    NEXT.fetch_add(1, Ordering::Relaxed).hash(&mut hasher);
    hasher.finish()
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PasteRequest {
    /// The area whose previews run over the records; the caller must be able to view it.
    pub group: String,
    /// The source the records stand for, where the caller names one.
    #[serde(default)]
    pub source: Option<String>,
    pub records: Vec<crate::io::RecordObject>,
}

/// Hold records the caller pasted as the capture they hold, in place of any other, until they save or discard it or
/// it goes unused (`Captures::hold`). Answers it as a capture's status is answered.
async fn hold_paste(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
    Json(request): Json<PasteRequest>,
) -> Result<Envelope<Followed>, Refusal> {
    let need = Need::Area {
        area: request.group.clone(),
        level: Level::Viewer,
    };
    if !need.met_by(&access) {
        return Err(need.into());
    }
    let session = format!("{:016x}", rand_session());
    state
        .captures
        .hold(
            session.clone(),
            actor.clone(),
            request.group,
            request.source,
            request.records,
        )
        .map_err(Refusal::invalid)?;
    let what = state.captures.described(&session);
    record(&state, &actor, "capture-paste", what, &session).await;
    status_of(&state.captures, &access, &session)
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Followed {
    #[serde(skip_serializing_if = "Option::is_none")]
    capture: Option<CaptureStatus>,
}

/// The capture the caller holds (`Captures::open`), if the leader still holds it and they still view its group.
async fn my_capture(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
) -> Envelope<Followed> {
    let capture = state
        .captures
        .held_by(&actor.id)
        .and_then(|session| followed_status(&state.captures, &access, &session));
    Envelope::ok(Followed { capture })
}

/// A finished capture as a preview runs it in place of a saved sample: the capture named by its session, standing for
/// the source it was taken from, or the reason it cannot run. Only the person who opened the capture previews over it,
/// and only while they view its group.
pub fn held_for_preview(
    captures: &Captures,
    access: &Access,
    actor: &Actor,
    session: &str,
) -> Result<config_file::SampleDto, String> {
    let gone = || {
        "These records are no longer available because they were replaced, expired due to inactivity, or removed to \
         free up space. Capture or paste them again."
            .to_string()
    };
    if captures.owner(session).as_deref() != Some(actor.id.as_str()) {
        return Err(gone());
    }
    let status = followed_status(captures, access, session).ok_or_else(gone)?;
    if !status.done {
        return Err("this capture is still running. Stop it to use what it holds".to_string());
    }
    Ok(config_file::SampleDto {
        id: session.to_string(),
        name: session.to_string(),
        table: held_table(captures, session, &status),
        source: status.source,
        unknown: NoUnknownKeys {},
    })
}

async fn capture_status(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    AxPath(session): AxPath<String>,
) -> Result<Envelope<Followed>, Refusal> {
    status_of(&state.captures, &access, &session)
}

fn status_of(captures: &Captures, access: &Access, session: &str) -> Result<Envelope<Followed>, Refusal> {
    Followed::found(followed_status(captures, access, session))
}

/// The rows a reader of a capture already has: its first `after`, in the order it was last answered.
#[derive(serde::Deserialize, Default, schemars::JsonSchema)]
pub struct Had {
    #[serde(default)]
    after: usize,
    order: Option<u64>,
}

/// A capture's rows after those a reader has, under every column the capture holds.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HeldRows {
    #[serde(flatten)]
    table: crate::heartbeat::CaptureBatch,
    /// How many rows come before these: what the reader had, or 0 when these are all.
    from: usize,
    /// The order they are in, for the reader to send back.
    order: u64,
}

/// What `session` holds so far, running or over, after the rows the reader has. Worth reading again only once its
/// status's `revision` moves.
async fn capture_records(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    AxPath(session): AxPath<String>,
    Query(had): Query<Had>,
) -> Result<Envelope<HeldRows>, Refusal> {
    records_of(&state.captures, &access, &session, &had)
}

fn records_of(captures: &Captures, access: &Access, session: &str, had: &Had) -> Result<Envelope<HeldRows>, Refusal> {
    match followed_status(captures, access, session) {
        Some(status) => Ok(Envelope::ok(held_rows(captures, session, &status, had))),
        None => Err(Refusal::not_found(NO_CAPTURE)),
    }
}

/// Whether `access` may follow `session`: watch, stop, discard, download or save it. The gate let in anyone who views
/// somewhere; a capture holds its group's records, so it needs viewer there, and saving it needs editor where the
/// sample is saved. A capture in a group the caller does not view answers as an unknown id does, so the ids of
/// other areas' captures stay invisible.
fn followed(captures: &Captures, access: &Access, session: &str) -> bool {
    captures
        .group(session)
        .is_some_and(|group| access.allows(&group, Level::Viewer))
}

/// The status of `session`, if `access` may follow it (see [`followed`]).
fn followed_status(captures: &Captures, access: &Access, session: &str) -> Option<CaptureStatus> {
    followed(captures, access, session)
        .then(|| captures.status(session))
        .flatten()
}

impl Followed {
    fn found(capture: Option<CaptureStatus>) -> Result<Envelope<Followed>, Refusal> {
        match capture {
            Some(capture) => Ok(Envelope::ok(Followed { capture: Some(capture) })),
            None => Err(Refusal::not_found(NO_CAPTURE)),
        }
    }
}

/// What a capture the caller cannot follow is answered with, whether it never was or is not theirs.
const NO_CAPTURE: &str = "no capture by that id -- it may have been saved, or swept after finishing";

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SaveCaptureRequest {
    /// The capture whose records the sample holds.
    pub capture: String,
    /// The sample's id, minted by the GUI so a rename keeps it. Absent from a client that predates it, which gets
    /// the name as the id.
    #[serde(default)]
    pub id: Option<String>,
    /// What to call the sample.
    pub name: String,
    /// The source the records stand for where they name none, such as a capture at a destination or a paste with none.
    /// Records that name one keep their own.
    #[serde(default)]
    pub source: Option<String>,
}

impl SaveCaptureRequest {
    fn sample_id(&self) -> String {
        self.id.clone().unwrap_or_else(|| self.name.clone())
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SavedCapture {
    commit: String,
    records: usize,
}

/// How recently a worker must have heartbeated to be one a capture waits for. Several heartbeat intervals, so an
/// ordinary missed beat does not drop a live worker out of the set.
const EXPECTED_WORKER_SEEN_SECS: u64 = 15;

/// Who a capture waits for: the workers in `group` the leader has heard from, and those of them holding rows at its
/// source or destination, whose held rows come first. Fixed when it opens, so a capture cannot declare itself
/// finished before a worker that was always going to answer has even been asked.
fn waits_for(
    state: &AppState,
    group: &str,
    source: Option<&str>,
    destination: Option<&str>,
) -> (std::collections::HashSet<String>, std::collections::HashSet<String>) {
    let within = std::time::Duration::from_secs(EXPECTED_WORKER_SEEN_SECS);
    let expected = state.registry.workers_in(group, within);
    let holding = crate::leader::warnings::holding_for_capture(
        &state.registry.snapshot(),
        group,
        &expected,
        within,
        source,
        destination,
    );
    (expected, holding)
}

/// The capture `session` as a save would commit it, or why it cannot be saved.
fn savable(captures: &Captures, access: &Access, session: &str) -> Result<CaptureStatus, Refusal> {
    let status = followed_status(captures, access, session).ok_or_else(|| Refusal::not_found(NO_CAPTURE))?;
    if !status.done {
        let waiting = if status.waiting_on.is_empty() {
            String::new()
        } else {
            format!(" -- waiting on {}", status.waiting_on.join(", "))
        };
        return Err(Refusal::conflict(format!(
            "this capture is still running{waiting}. Stop it first to save what it holds"
        )));
    }
    if status.records == 0 {
        return Err(Refusal::conflict(
            "this capture caught nothing, and a sample of no records would preview as an empty pipeline \
             rather than as the problem it is",
        ));
    }
    Ok(status)
}

/// What `status`, the capture `session`, holds, as a sample of it holds it: one table of its batches' rows
/// (`config_file::sample_table`), each naming the worker that sent it, with how the capture was taken in every row,
/// as its `__source` fields are. Pasted records were not captured, so they say nothing of it.
fn held_table(captures: &Captures, session: &str, status: &CaptureStatus) -> crate::heartbeat::CaptureBatch {
    held_rows(captures, session, status, &Had::default()).table
}

/// What `session` holds after the rows `had`, as one table, with how it was taken as its last columns.
fn held_rows(captures: &Captures, session: &str, status: &CaptureStatus, had: &Had) -> HeldRows {
    let after = captures.rows_after(session, had.after, had.order);
    let (batches, from, order) = after.map_or((Vec::new(), 0, 0), |a| (a.batches, a.from, a.order));
    let mut table = config_file::sample_table(&batches);
    if !status.pasted {
        for (column, value) in captures.capture_fields(session) {
            table.columns.push(column);
            table.rows.iter_mut().for_each(|row| row.values.push(value.clone()));
        }
    }
    HeldRows { table, from, order }
}

/// Save a finished capture as a sample, and forget the session.
///
/// This is the seam the whole design turns on: a capture ends at a sample file, exactly as a paste does, and nothing
/// downstream can tell which way the records arrived. Saving is a commit on a branch like any other save.
async fn save_capture(
    State(state): State<AppState>,
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<Access>,
    at: api::config::Addressed,
    Json(request): Json<SaveCaptureRequest>,
) -> Result<Envelope<SavedCapture>, Refusal> {
    let session = request.capture.clone();
    let status = savable(&state.captures, &access, &session)?;

    let source = status.source.clone().or(request.source.clone());
    let sample = config_file::SampleDto {
        id: request.sample_id(),
        name: request.name,
        source,
        table: held_table(&state.captures, &session, &status),
        unknown: NoUnknownKeys {},
    };
    let records = sample.table.rows.len();

    let saved = blocking(move || {
        let path = config_file::sample_path(&sample.id).map_err(|e| Refusal::invalid(e.to_string()))?;
        let writing = at.open()?;
        let content = Some(config_file::sample_bytes(&sample));
        api::samples::refuse_sample_collision(&mut writing.files(), &path, &sample.id, &content)
            .map_err(Refusal::conflict)?;
        writing.commit(
            vec![crate::leader::git::FileEdit { path, content }],
            &format!("save capture as sample {}", sample.name),
            &actor,
        )
    })
    .await;

    let commit = saved?;
    // Only once it is durable: a session dropped before the commit landed would lose the records with no way to ask for
    // them again.
    state.captures.close(&session);
    Ok(Envelope::ok(SavedCapture { commit, records }))
}

/// End a capture still running, keeping what it holds for a save or a discard. Records that land after are dropped,
/// and every worker still running it lets go once its next heartbeat's answer no longer lists it -- a supervisor's
/// own capture on that beat, a runtime's on the deployer's next turn. A capture already over is answered as it ended.
async fn stop_capture(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
    AxPath(session): AxPath<String>,
) -> Result<Envelope<Followed>, Refusal> {
    let what = state.captures.described(&session);
    let found = followed(&state.captures, &access, &session);
    let stopped = stop(&state.captures, &access, &session);
    if found {
        record(&state, &actor, "capture-stop", what, &session).await;
    }
    stopped
}

/// Says that `actor` did `action` to the capture `session`, which `what` describes.
async fn record(state: &AppState, actor: &Actor, action: &str, what: Option<String>, session: &str) {
    let mut event = accounts::event_for(actor, action, &what.unwrap_or_default(), "ok");
    event.target_id = Some(session.to_string());
    accounts::record_event(state.store.clone(), event).await;
}

fn stop(captures: &Captures, access: &Access, session: &str) -> Result<Envelope<Followed>, Refusal> {
    let capture = followed(captures, access, session).then(|| captures.stop(session));
    Followed::found(capture.flatten())
}

/// Give up on a capture without saving it.
async fn discard_capture(
    State(state): State<AppState>,
    Extension(access): Extension<Access>,
    Extension(actor): Extension<Actor>,
    AxPath(session): AxPath<String>,
) -> Result<Envelope, Refusal> {
    let what = state.captures.described(&session);
    match discard(&state.captures, &access, &session) {
        true => {
            record(&state, &actor, "capture-discard", what, &session).await;
            Ok(Envelope::done())
        }
        false => Err(Refusal::not_found(NO_CAPTURE)),
    }
}

/// Whether `session` was found and forgotten.
fn discard(captures: &Captures, access: &Access, session: &str) -> bool {
    followed(captures, access, session) && captures.close(session).is_some()
}

/// Why `request` asks for what cannot be captured as sent, or for original records there are none of, where it does.
fn not_takeable(request: &CaptureRequest) -> Option<&'static str> {
    let receiver = (request.source.as_ref()).is_some_and(|s| s.kind.receiver_port().is_some());
    if request.raw && !receiver {
        return Some("only a receiver is captured as sent");
    }
    if request.original && request.destination.is_none() {
        return Some("only a destination has original records to capture");
    }
    let unfiltered = request.raw || request.original;
    (unfiltered && request.filter.is_some()).then_some("captures as sent or of original records do not accept a filter")
}

/// Whether whatever `request` captures has a position to start from, where it names a start. Anywhere else a start
/// would be read by nothing.
fn takes_its_start(request: &CaptureRequest) -> bool {
    request.start.is_none()
        || request.source.as_ref().is_some_and(|s| {
            matches!(
                s.kind,
                config_file::SourceKindDto::Kafka(_) | config_file::SourceKindDto::EventHubs(_)
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A start is a stream's: a capture of any other source, or at a destination, is refused one.
    #[test]
    fn only_a_stream_source_s_capture_takes_a_start() {
        let ask = |json: serde_json::Value| -> CaptureRequest { serde_json::from_value(json).unwrap() };
        let kafka = serde_json::json!({"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g"});
        let metrics = serde_json::json!({"id":"s","type":"metrics","bucketSeconds":5});
        let earliest = serde_json::json!({"type":"earliest"});

        assert!(takes_its_start(&ask(
            serde_json::json!({"group":"g","source":kafka,"start":earliest})
        )));
        assert!(!takes_its_start(&ask(
            serde_json::json!({"group":"g","source":metrics,"start":earliest})
        )));
        assert!(takes_its_start(&ask(serde_json::json!({"group":"g","source":metrics}))));
        assert!(!takes_its_start(&ask(
            serde_json::json!({"group":"g","destination":"es","start":earliest})
        )));
    }

    /// Only a receiver has bytes before records, and a filter reads a record, so a capture as sent is of a receiver and
    /// takes no filter.
    #[test]
    fn only_a_receiver_is_captured_as_sent_and_only_a_destination_for_its_original_records() {
        let ask = |json: serde_json::Value| -> CaptureRequest { serde_json::from_value(json).unwrap() };
        let syslog = serde_json::json!({"id":"s","type":"socketReceiver","framing":"syslog","port":1514,"allowFrom":["10.0.0.0/8"]});
        let metrics = serde_json::json!({"id":"s","type":"metrics","bucketSeconds":5});

        assert_eq!(
            not_takeable(&ask(serde_json::json!({"group":"g","source":syslog,"raw":true}))),
            None
        );
        assert_eq!(
            not_takeable(&ask(serde_json::json!({"group":"g","source":metrics}))),
            None
        );
        assert_eq!(
            not_takeable(&ask(serde_json::json!({"group":"g","source":metrics,"raw":true}))),
            Some("only a receiver is captured as sent")
        );
        assert_eq!(
            not_takeable(&ask(serde_json::json!({"group":"g","destination":"es","raw":true}))),
            Some("only a receiver is captured as sent")
        );
        assert_eq!(
            not_takeable(&ask(
                serde_json::json!({"group":"g","source":syslog,"raw":true,"filter":"true"})
            )),
            Some("captures as sent or of original records do not accept a filter")
        );
        for (what, why) in [
            (r#"{"group":"g","destination":"es","original":true}"#, None),
            (
                r#"{"group":"g","destination":"es","original":true,"filter":"true"}"#,
                Some("captures as sent or of original records do not accept a filter"),
            ),
        ] {
            assert_eq!(not_takeable(&serde_json::from_str(what).unwrap()), why);
        }
        assert_eq!(
            not_takeable(&ask(serde_json::json!({"group":"g","source":syslog,"original":true}))),
            Some("only a destination has original records to capture")
        );
    }

    /// The mechanism a leaked allocation address stood in for: many calls in a tight loop must not repeat.
    #[test]
    fn rand_session_does_not_repeat_across_many_calls() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..10_000 {
            assert!(seen.insert(rand_session()), "a session id repeated");
        }
    }

    /// The id the GUI minted names the sample, so a rename keeps it; a client that sends none gets the name.
    #[test]
    fn a_save_takes_the_id_it_is_sent_and_falls_back_to_the_name() {
        let minted: SaveCaptureRequest = serde_json::from_str(
            r#"{"capture":"c1","id":"sample-4k2p9x1a","name":"orders, ordinary hour","source":"orders"}"#,
        )
        .unwrap();
        assert_eq!(minted.sample_id(), "sample-4k2p9x1a");

        let old: SaveCaptureRequest =
            serde_json::from_str(r#"{"capture":"c1","name":"orders, ordinary hour","source":"orders"}"#).unwrap();
        assert_eq!(old.sample_id(), "orders, ordinary hour");
    }

    /// A capture is entitled to what its own source names, where a deployment is entitled to what its bundle names.
    /// A worker-local reference is a variable on the worker's own host and is nobody's to resolve or deliver.
    #[test]
    fn a_capture_asks_only_for_the_credentials_its_own_source_names() {
        let one = |json: &str| -> config_file::FileConfig {
            config_file::FileConfig {
                version: config_file::CURRENT_VERSION,
                sources: vec![serde_json::from_str(json).unwrap()],
                destinations: Vec::new(),
                pipelines: Vec::new(),
                routes: Vec::new(),
                lookup_tables: Vec::new(),
                grok_patterns: Vec::new(),
                on_exception: None,
                name: None,
                schemas: Vec::new(),
            }
        };

        let stored = one(
            r#"{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g",
                "properties":{"security.protocol":"SASL_SSL"},"credentials":{"sasl.password":{"secret":"kafka-cred","version":4}}}"#,
        );
        assert_eq!(
            leader_stored_refs(&stored),
            (vec![("kafka-cred".to_string(), 4)], Vec::new()),
            "the one it quotes, at the version it quotes"
        );

        let local = one(
            r#"{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g",
                "properties":{"security.protocol":"SASL_SSL"},"credentials":{"sasl.password":"KAFKA_PASSWORD"}}"#,
        );
        assert!(
            leader_stored_refs(&local).0.is_empty(),
            "a worker-local variable is the host's, and the leader has no value to send"
        );

        let none = one(r#"{"id":"s","type":"metrics","bucketSeconds":5}"#);
        assert_eq!(leader_stored_refs(&none), (Vec::new(), Vec::new()));

        let fieldless = one(r#"{"id":"s","type":"postgres","host":"db","database":"d","user":"u",
                "password":{"secret":"pg-cred","version":2},"query":"SELECT 1","mode":{"type":"everyPoll"},"fields":[]}"#);
        assert_eq!(
            leader_stored_refs(&fieldless),
            (vec![("pg-cred".to_string(), 2)], Vec::new()),
            "Run reads an SQL source before it declares fields, with its own password"
        );
    }

    /// A source never deployed is captured with its certificate lent for the session, at the list's newest version,
    /// chain beside key. A name the list does not hold is left out, for the worker to refuse.
    #[test]
    fn a_capture_lends_its_certificate_at_the_newest_version() {
        use crate::leader::store::Store;
        let key = std::env::temp_dir().join(format!("smeltr-capture-lent-{}.key", std::process::id()));
        let _ = std::fs::remove_file(&key);
        let store = Store::open(std::path::Path::new(":memory:"), &key).unwrap();
        store.create_certificate("cli", "", "chain-1", "key-1", None).unwrap();
        store.add_certificate_version("cli", "chain-2", "key-2", None).unwrap();
        let source = |certificate: &str| config_file::FileConfig {
            version: config_file::CURRENT_VERSION,
            sources: vec![
                serde_json::from_str(&format!(
                    r#"{{"id":"s","type":"kafka","brokers":"b:9092","topics":["t"],"groupId":"g",
                        "properties":{{"security.protocol":"SSL"}},"certificate":"{certificate}"}}"#
                ))
                .unwrap(),
            ],
            destinations: Vec::new(),
            pipelines: Vec::new(),
            routes: Vec::new(),
            lookup_tables: Vec::new(),
            grok_patterns: Vec::new(),
            on_exception: None,
            name: None,
            schemas: Vec::new(),
        };

        let lent_now = lent(&store, &source("cli")).unwrap();
        let named: Vec<_> = lent_now
            .iter()
            .map(|d| (d.name.as_str(), d.version, d.value.as_str(), d.chain.as_deref()))
            .collect();
        assert_eq!(named, vec![("cli", 2, "key-2", Some("chain-2"))]);

        assert!(lent(&store, &source("unlisted")).unwrap().is_empty());
        let _ = std::fs::remove_file(&key);
    }

    /// A capture is previewed over only by whoever opened it, once it is over, and only while they view its group.
    #[test]
    fn only_its_owner_previews_over_a_finished_capture() {
        let (captures, own, other) = payments_capture();
        let person = |id: &str| Actor {
            id: id.to_string(),
            ..Actor::system()
        };
        let gone = held_for_preview(&captures, &own, &person("alice"), "no-such-id").unwrap_err();
        assert_eq!(
            held_for_preview(&captures, &own, &person("bob"), "c1").unwrap_err(),
            gone
        );
        assert_eq!(
            held_for_preview(&captures, &other, &person("alice"), "c1").unwrap_err(),
            gone
        );
        assert!(
            held_for_preview(&captures, &own, &person("alice"), "c1")
                .unwrap_err()
                .contains("still running")
        );
        captures.stop("c1");
        assert!(held_for_preview(&captures, &own, &person("alice"), "c1").is_ok());
    }

    /// A paste is held in place of its owner's capture and reads back as written, stamped with when it was held: no
    /// columns of its own, and the source it was given.
    #[test]
    fn a_paste_replaces_its_owner_s_capture_and_runs_as_written() {
        let (captures, own, _) = payments_capture();
        let alice = Actor {
            id: "alice".to_string(),
            ..Actor::system()
        };
        let record = |raw: &str| serde_json::json!({"_raw": raw}).as_object().unwrap().clone();
        captures
            .hold(
                "p1".into(),
                Actor::account("alice", "alice"),
                "payments".into(),
                Some("orders".into()),
                vec![record("a"), record("b")],
            )
            .unwrap();
        assert_eq!(
            captures.held_by("alice").as_deref(),
            Some("p1"),
            "the paste replaced the capture"
        );
        let sample = held_for_preview(&captures, &own, &alice, "p1").unwrap();
        let held = sample.table.instant().expect("a held paste says when it was taken");
        let pasted = crate::heartbeat::CaptureBatch::pasted(vec![record("a"), record("b")]).stamped(held);
        assert_eq!(sample.table, pasted);
        assert_eq!(sample.source.as_deref(), Some("orders"));
        // The records the GUI reads are those a sample holds; a paste was sent by no worker.
        assert_eq!(
            records_of(&captures, &own, "p1", &Had::default()).unwrap().body.table,
            pasted
        );

        let too_many = vec![record("x"); config_file::MAX_SAMPLE_RECORDS + 1];
        assert!(
            captures
                .hold(
                    "p2".into(),
                    Actor::account("alice", "alice"),
                    "payments".into(),
                    None,
                    too_many
                )
                .is_err()
        );
        assert!(
            captures
                .hold(
                    "p3".into(),
                    Actor::account("alice", "alice"),
                    "payments".into(),
                    None,
                    Vec::new()
                )
                .is_err()
        );
        assert_eq!(
            captures.held_by("alice").as_deref(),
            Some("p1"),
            "a refused paste keeps what was held"
        );
    }

    /// A capture in "payments", someone who views "payments", and someone who views only "search".
    fn payments_capture() -> (Captures, Access, Access) {
        use std::collections::BTreeMap;
        let captures = Captures::default();
        let request: CaptureRequest = serde_json::from_value(serde_json::json!({
            "group": "payments",
            "source": {"id": "m", "type": "metrics", "bucketSeconds": 10}
        }))
        .unwrap();
        captures.open(
            "c1".to_string(),
            request,
            ["w1".to_string()].into(),
            Default::default(),
            Vec::new(),
            Opened {
                owner: Actor::account("alice", "alice"),
                config: None,
            },
        );
        let viewer = |area: &str| Access::Areas(BTreeMap::from([(area.to_string(), Level::Viewer)]));
        (captures, viewer("payments"), viewer("search"))
    }

    /// Following a capture needs viewer in its group. Anyone else is answered as for an id that does not exist, so
    /// the ids of other areas' captures stay invisible.
    #[test]
    fn a_capture_in_a_group_the_caller_does_not_view_answers_as_unknown() {
        let (captures, own, other) = payments_capture();
        let unknown = status_of(&captures, &own, "no-such-id").err();

        assert_eq!(status_of(&captures, &other, "c1").err(), unknown);
        assert_eq!(
            records_of(&captures, &other, "c1", &Had::default()).err(),
            records_of(&captures, &own, "no-such-id", &Had::default()).err()
        );
        assert!(records_of(&captures, &own, "c1", &Had::default()).unwrap().succeeded());
        assert_eq!(stop(&captures, &other, "c1").err(), unknown);
        assert!(
            !captures.status("c1").unwrap().stopped,
            "not stopped by the refused call"
        );
        assert!(!discard(&captures, &other, "c1"));
        assert_eq!(
            savable(&captures, &other, "c1").unwrap_err(),
            savable(&captures, &own, "no-such-id").unwrap_err()
        );
        assert!(captures.status("c1").is_some(), "not discarded by the refused call");

        assert!(status_of(&captures, &own, "c1").unwrap().succeeded());
        assert!(
            savable(&captures, &own, "c1")
                .unwrap_err()
                .message()
                .contains("still running"),
            "its own group's viewer reaches the save's own checks"
        );
        assert!(stop(&captures, &own, "c1").unwrap().body.capture.unwrap().stopped);
        assert!(status_of(&captures, &Access::Administrator, "c1").unwrap().succeeded());
        assert!(discard(&captures, &own, "c1"));
        assert!(captures.status("c1").is_none());
    }

    fn metrics_source(bucket: u64) -> config_file::SourceDto {
        serde_json::from_value(serde_json::json!({"id": "m", "type": "metrics", "bucketSeconds": bucket})).unwrap()
    }

    fn request_for(source: Option<config_file::SourceDto>, destination: Option<&str>) -> CaptureRequest {
        CaptureRequest {
            group: "payments".to_string(),
            source,
            destination: destination.map(str::to_string),
            filter: None,
            start: None,
            raw: false,
            original: false,
            max_matches: None,
            max_bytes: None,
            deadline_secs: None,
        }
    }

    /// A scratch leader whose `work` branch holds `source` in "payments", and the commit that holds it.
    fn a_repo_holding(source: &config_file::SourceDto) -> (std::path::PathBuf, String) {
        use crate::leader::git;
        let data = std::env::temp_dir().join(format!("smeltr-capture-api-{}-{}", std::process::id(), rand_session()));
        let repo = git::repo_path(&data);
        git::init_bare_repo(&repo).unwrap();
        git::ensure_main_commit(&repo).unwrap();
        let commit = api::config::Writing::open_in(&data, "work", None, "payments")
            .unwrap()
            .commit(
                vec![git::FileEdit {
                    path: "sources.json".to_string(),
                    content: Some(serde_json::to_vec(&[source]).unwrap()),
                }],
                "seed",
                &Actor::system(),
            )
            .expect("seeded");
        (data, commit)
    }

    /// The audit names a capture of the deployed source by its id, and writes out whole one that differs from it, so
    /// a capture pointed somewhere new is on the record.
    #[test]
    fn the_audit_says_what_a_capture_read() {
        let deployed = metrics_source(10);
        let (data, commit) = a_repo_holding(&deployed);

        let as_deployed = request_for(Some(deployed), None);
        assert_eq!(
            captured(&data, &as_deployed, Some(&commit)),
            "payments: source m as deployed"
        );

        let changed = request_for(Some(metrics_source(60)), None);
        let written = captured(&data, &changed, Some(&commit));
        assert!(
            written.starts_with("payments: source m, not as deployed: {"),
            "{written}"
        );
        assert!(written.contains(r#""bucketSeconds":60"#), "{written}");
        assert_eq!(
            captured(&data, &request_for(Some(metrics_source(10)), None), None),
            written.replace("60", "10"),
            "with nothing deployed, a source is written out whole"
        );

        let at = request_for(None, Some("search"));
        assert_eq!(captured(&data, &at, Some(&commit)), "payments: destination search");
        std::fs::remove_dir_all(&data).ok();
    }

    /// The security event names each credential a capture lent and every address its source connects out to, whatever
    /// the source speaks, so a credential sent somewhere new is on the record beside who sent it.
    #[test]
    fn the_audit_says_what_a_capture_lent_and_where() {
        let dials = |json: &str| serde_json::from_str::<config_file::SourceDto>(json).unwrap().dials();
        let kafka = dials(
            r#"{"id":"s","type":"kafka","brokers":"b1:9092,b2:9092","topics":["t"],"groupId":"g",
                "credentials":{"sasl.password":{"secret":"kafka-cred","version":4}}}"#,
        );
        assert_eq!(kafka, ["b1:9092,b2:9092"]);
        let hubs = dials(
            r#"{"id":"s","type":"eventHubs","namespace":"acme","eventHubs":["l"],"consumerGroup":"g",
                "connectionString":"C"}"#,
        );
        assert_eq!(hubs, ["acme.servicebus.windows.net:9093"]);
        let postgres = dials(
            r#"{"id":"s","type":"postgres","host":"db","database":"d","user":"u","query":"SELECT 1",
                "mode":{"type":"everyPoll"},"fields":[]}"#,
        );
        assert_eq!(postgres, ["db:5432"], "the kind's own port where it names none");
        let sftp = dials(r#"{"id":"s","type":"sftp","host":"h","hostKey":"k","username":"u","password":"P"}"#);
        assert_eq!(sftp, ["h:22"]);
        let azure = dials(r#"{"id":"s","type":"azureBlobList","account":"acct","container":"c"}"#);
        assert_eq!(
            azure,
            [
                "https://acct.blob.core.windows.net",
                "https://acct.dfs.core.windows.net"
            ],
            "the account's own storage services, which the default endpoint leaves unnamed"
        );
        assert!(dials(r#"{"id":"s","type":"metrics","bucketSeconds":5}"#).is_empty());

        let what = || "payments: source s as deployed".to_string();
        let lent = ["kafka-cred v4".to_string(), "ca v2".to_string()];
        assert_eq!(with_lent(what(), &[], &kafka), what(), "nothing lent, nothing added");
        assert_eq!(
            with_lent(what(), &lent, &kafka),
            "payments: source s as deployed; lent kafka-cred v4, ca v2 to b1:9092,b2:9092"
        );
        assert_eq!(
            with_lent(what(), &lent, &[]),
            "payments: source s as deployed; lent kafka-cred v4, ca v2"
        );
    }
}
