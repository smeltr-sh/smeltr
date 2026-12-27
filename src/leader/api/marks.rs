//! Marking what a source or a sender reads as normal, and the history behind it.

use crate::core::time::now_millis;
use crate::heartbeat::SenderFields;
use crate::leader::AppState;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::envelope::{Empty, Envelope, Refusal};
use crate::leader::marks::{ADDED_FIELDS, LISTED_FIELDS, Marking, Marks, Reset, SourceFields, Was};
use crate::leader::senders::Sender;
use crate::leader::store::Actor;
use crate::leader::throughput::{self, Preset, Subject};
use axum::Json;
use axum::extract::{Path, Query, State};
use serde::Deserialize;

const NOT_DEPLOYED: &str =
    "The source is not deployed in this worker group. Check the area and the ID, or deploy the source first.";

pub(crate) fn routes() -> Routes<AppState> {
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
                past,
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
                chart,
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
                 makes the warning informational and replaces an earlier mark.",
                refusing! { mark,
                    404 => NOT_DEPLOYED,
                    404 => "No warning of the past year began at `sinceMillis`. Look it up in `GET \
                        /api/areas/{area}/sources/{id}/past`.",
                },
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
                refusing!(put_preset, 404 => NOT_DEPLOYED),
            ),
        )
        .route(
            "/api/areas/{area}/sources/{id}/reset-history",
            Methods::new().post(
                "Forget a source's history and learn its normal range again",
                "The area is the source's worker group. You cannot undo a reset. Do it \
                 only after a lasting change in how much the source reads. The source \
                 gives no below-normal warnings for the next 7 days.",
                refusing!(reset_history, 404 => NOT_DEPLOYED),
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
                refusing!(put_sender_fields, 404 => NOT_DEPLOYED),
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
                past_sender,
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
                chart_sender,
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
                refusing! { mark_sender,
                    404 => NOT_DEPLOYED,
                    404 => "No warning of this sender in the past year began at `sinceMillis`. Look it up in `GET \
                        /api/areas/{area}/sources/{id}/senders/past`.",
                },
            ),
        )
}

/// The body of a save of a source's sender fields: the fields an editor unchecked, the fields they added, and, when
/// new fields are not watched, the fields kept watched.
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WatchedFields {
    #[serde(default)]
    unchecked: Vec<String>,
    #[serde(default)]
    added: Vec<String>,
    /// As [`SourceFields::locked`].
    locked: Option<Vec<String>>,
}

/// `PUT /api/areas/{area}/sources/{id}/senders/fields`: the source's sender fields an editor unchecked, added and,
/// once new fields are not watched, kept watched, whole. Its workers count them from their next heartbeat. Refused
/// for an added field that is not a field name.
async fn put_sender_fields(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(edits): Json<WatchedFields>,
) -> Result<Envelope<Empty>, Refusal> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "sender-fields",
    };
    marking
        .write(state, actor, move |marks, m, _, _| {
            let refuse = |why: String| Err(Refusal::invalid(format!("source {} in {}: {why}", m.source, m.group)));
            let kept = edits.locked.as_deref().unwrap_or_default();
            if edits.added.len() > ADDED_FIELDS {
                return refuse(format!("at most {ADDED_FIELDS} fields can be added"));
            }
            if edits.unchecked.len() > LISTED_FIELDS {
                return refuse(format!("at most {LISTED_FIELDS} fields can be left unwatched"));
            }
            if kept.len() > LISTED_FIELDS {
                return refuse(format!("at most {LISTED_FIELDS} fields can be kept watched"));
            }
            let longest = crate::heartbeat::STREAM_NAME_LEN;
            let mut named = edits.added.iter().chain(&edits.unchecked).chain(kept);
            if named.any(|name| name.len() > longest) {
                return refuse(format!("a field's name is at most {longest} bytes"));
            }
            for name in &edits.added {
                if let Err(e) = crate::plan::tree::parse_name(name) {
                    return refuse(format!("{name:?} is not a field name: {e}"));
                }
            }
            marks
                .fields
                .retain(|f| (&f.group, &f.edits.source) != (&m.group, &m.source));
            if !edits.unchecked.is_empty() || !edits.added.is_empty() || edits.locked.is_some() {
                marks.fields.push(SourceFields {
                    group: m.group.clone(),
                    edits: SenderFields {
                        source: m.source.clone(),
                        unchecked: edits.unchecked,
                        added: edits.added,
                    },
                    locked: edits.locked,
                });
            }
            Ok(())
        })
        .await
}

/// `POST /api/areas/{area}/sources/{id}/reset-history`: resets the source's history, so its normal is learned again
/// from now.
async fn reset_history(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
) -> Result<Envelope<Empty>, Refusal> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "source-rows-reset-history",
    };
    marking
        .write(state, actor, |marks, m, actor, now_ms| {
            // Only the last reset says anything: it forgets more than every one before it.
            marks.reset.retain(|r| (&r.group, &r.source) != (&m.group, &m.source));
            marks.reset.push(Reset {
                group: m.group.clone(),
                source: m.source.clone(),
                from_millis: now_ms,
                by: actor.display_name.clone(),
            });
            Ok(())
        })
        .await
}

/// The preset to pick for a source, for its senders, or for both.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Picking {
    pub(crate) rows: Option<Preset>,
    pub(crate) senders: Option<Preset>,
}

/// `PUT /api/areas/{area}/sources/{id}/preset`: picks the preset the source is judged at, the one its senders are, or
/// both. The one not named stays as it was.
pub(crate) async fn put_preset(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(picking): Json<Picking>,
) -> Result<Envelope<Empty>, Refusal> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "source-preset",
    };
    marking
        .write(state, actor, move |marks, m, actor, _| {
            marks.pick(&m.group, &m.source, picking, &actor.display_name);
            Ok(())
        })
        .await
}

/// A below-normal warning of a source, by when it began, and what an editor answered it was.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Marked {
    pub(crate) since_millis: i64,
    pub(crate) was: Was,
}

/// A below-normal warning of one sender of a source, and what an editor answered it was.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SenderMarked {
    field: String,
    value: String,
    since_millis: i64,
    was: Was,
}

/// `POST /api/areas/{area}/sources/{id}/mark`: answers what one of the source's below-normal warnings of the past year
/// was, in place of any answer before. Refused when none began then.
async fn mark(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(marked): Json<Marked>,
) -> Result<Envelope<Empty>, Refusal> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "source-rows-mark",
    };
    marking.write_mark(state, actor, marked).await
}

/// `POST /api/areas/{area}/sources/{id}/senders/mark`: [`mark`] for one sender of the source.
async fn mark_sender(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(SenderMarked {
        field,
        value,
        since_millis,
        was,
    }): Json<SenderMarked>,
) -> Result<Envelope<Empty>, Refusal> {
    let marking = Marking {
        group,
        source,
        sender: Some(Sender { field, value }),
        action: "sender-rows-mark",
    };
    let marked = Marked { since_millis, was };
    marking.write_mark(state, actor, marked).await
}

/// `GET /api/areas/{area}/sources/{id}/past`: the source's warnings and quiet spells of the past year, for an editor to
/// mark ([`throughput::past`]).
async fn past(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
) -> Result<Envelope<throughput::Past>, Refusal> {
    past_of(state, group, source, None).await
}

/// `GET /api/areas/{area}/sources/{id}/senders/past?field=&value=`: [`past`] for one sender of the source.
async fn past_sender(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(sender): Query<Sender>,
) -> Result<Envelope<throughput::Past>, Refusal> {
    past_of(state, group, source, Some(sender)).await
}

/// What [`chart`] and [`chart_sender`] are asked: a span, and for a sender, which.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ChartQuery {
    from_millis: i64,
    to_millis: i64,
    /// The width to draw the rate and its range at, as a warning that width began names it.
    window_millis: Option<i64>,
}

/// `GET /api/areas/{area}/sources/{id}/chart?fromMillis=&toMillis=&windowMillis=`: the source's rows against its range
/// over a span, as History draws it around a warning ([`throughput::chart`]).
async fn chart(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(asked): Query<ChartQuery>,
) -> Result<Envelope<throughput::Chart>, Refusal> {
    chart_of(state, group, source, None, asked).await
}

/// `GET /api/areas/{area}/sources/{id}/senders/chart?field=&value=&fromMillis=&toMillis=`: [`chart`] for one sender of
/// the source.
async fn chart_sender(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(sender): Query<Sender>,
    Query(asked): Query<ChartQuery>,
) -> Result<Envelope<throughput::Chart>, Refusal> {
    chart_of(state, group, source, Some(sender), asked).await
}

async fn chart_of(
    state: AppState,
    group: String,
    source: String,
    sender: Option<Sender>,
    asked: ChartQuery,
) -> Result<Envelope<throughput::Chart>, Refusal> {
    crate::leader::blocking(move || {
        let Some(store) = state.registry.series() else {
            return Ok(Envelope::ok(throughput::Chart::default()));
        };
        let learning = Marks::read(&state.store);
        let now_ms = now_millis();
        let chart = throughput::chart(
            store,
            throughput::Subject::new(&group, &source, sender.as_ref()),
            asked.from_millis..asked.to_millis,
            now_ms,
            asked.window_millis,
            &learning,
        )?;
        Ok(Envelope::ok(chart))
    })
    .await
}

async fn past_of(
    state: AppState,
    group: String,
    source: String,
    sender: Option<Sender>,
) -> Result<Envelope<throughput::Past>, Refusal> {
    crate::leader::blocking(move || {
        let learning = Marks::read(&state.store);
        let Some(store) = state.registry.series() else {
            return Ok(Envelope::ok(throughput::Past {
                preset: learning.presets_of(&group, &source).of(sender.as_ref()),
                ..throughput::Past::default()
            }));
        };
        let answer = || -> Result<throughput::Past, Refusal> {
            let now_ms = now_millis();
            let mut past = throughput::past(store, Subject::new(&group, &source, sender.as_ref()), now_ms, &learning)?;
            // At Off the gap never warns, so there is no limit to show.
            if sender.is_none() && learning.presets_of(&group, &source).rows.warns() {
                past.quiet_limit_millis = state
                    .throughput
                    .learned()
                    .and_then(|l| l.quiet_limit_ms(&group, &source));
            }
            Ok(past)
        };
        answer().map(Envelope::ok)
    })
    .await
}
