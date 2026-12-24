//! Marking what a source or a sender reads as normal, and the history behind it.

use crate::core::time::now_millis;
use crate::heartbeat::SenderFields;
use crate::leader::AppState;
use crate::leader::envelope::{Empty, Envelope, Refusal};
use crate::leader::marks::{ADDED_FIELDS, LISTED_FIELDS, Marking, Marks, Reset, SourceFields, Was};
use crate::leader::senders::Sender;
use crate::leader::store::Actor;
use crate::leader::throughput::{self, Preset, Subject};
use axum::Json;
use axum::extract::{Path, Query, State};
use serde::Deserialize;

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
pub(crate) async fn put_sender_fields(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(edits): Json<WatchedFields>,
) -> Envelope<Empty> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "sender-fields",
    };
    marking
        .write(state, actor, move |marks, m, _, _| {
            if edits.added.len() > ADDED_FIELDS {
                return Err(Refusal::invalid(format!(
                    "source {} in {}: at most {ADDED_FIELDS} fields can be added",
                    m.source, m.group
                )));
            }
            if edits.unchecked.len() > LISTED_FIELDS {
                return Err(Refusal::invalid(format!(
                    "source {} in {}: at most {LISTED_FIELDS} fields can be left unwatched",
                    m.source, m.group
                )));
            }
            if edits.locked.as_ref().is_some_and(|kept| kept.len() > LISTED_FIELDS) {
                return Err(Refusal::invalid(format!(
                    "source {} in {}: at most {LISTED_FIELDS} fields can be kept watched",
                    m.source, m.group
                )));
            }
            let longest = crate::heartbeat::STREAM_NAME_LEN;
            if edits
                .added
                .iter()
                .chain(&edits.unchecked)
                .chain(edits.locked.iter().flatten())
                .any(|name| name.len() > longest)
            {
                return Err(Refusal::invalid(format!(
                    "source {} in {}: a field's name is at most {longest} bytes",
                    m.source, m.group
                )));
            }
            for name in &edits.added {
                crate::plan::tree::parse_name(name).map_err(|e| {
                    Refusal::invalid(format!(
                        "source {} in {}: {name:?} is not a field name: {e}",
                        m.source, m.group
                    ))
                })?;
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
pub(crate) async fn reset_history(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
) -> Envelope<Empty> {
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
) -> Envelope<Empty> {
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
pub(crate) async fn mark(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(marked): Json<Marked>,
) -> Envelope<Empty> {
    let marking = Marking {
        group,
        source,
        sender: None,
        action: "source-rows-mark",
    };
    marking.write_mark(state, actor, marked).await
}

/// `POST /api/areas/{area}/sources/{id}/senders/mark`: [`mark`] for one sender of the source.
pub(crate) async fn mark_sender(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path((group, source)): Path<(String, String)>,
    Json(SenderMarked {
        field,
        value,
        since_millis,
        was,
    }): Json<SenderMarked>,
) -> Envelope<Empty> {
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
pub(crate) async fn past(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
) -> Envelope<throughput::Past> {
    past_of(state, group, source, None).await
}

/// `GET /api/areas/{area}/sources/{id}/senders/past?field=&value=`: [`past`] for one sender of the source.
pub(crate) async fn past_sender(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(sender): Query<Sender>,
) -> Envelope<throughput::Past> {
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
pub(crate) async fn chart(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(asked): Query<ChartQuery>,
) -> Envelope<throughput::Chart> {
    chart_of(state, group, source, None, asked).await
}

/// `GET /api/areas/{area}/sources/{id}/senders/chart?field=&value=&fromMillis=&toMillis=`: [`chart`] for one sender of
/// the source.
pub(crate) async fn chart_sender(
    State(state): State<AppState>,
    Path((group, source)): Path<(String, String)>,
    Query(sender): Query<Sender>,
    Query(asked): Query<ChartQuery>,
) -> Envelope<throughput::Chart> {
    chart_of(state, group, source, Some(sender), asked).await
}

async fn chart_of(
    state: AppState,
    group: String,
    source: String,
    sender: Option<Sender>,
    asked: ChartQuery,
) -> Envelope<throughput::Chart> {
    crate::leader::blocking_answer(move || {
        let Some(store) = state.registry.series() else {
            return Envelope::ok(throughput::Chart::default());
        };
        let learning = Marks::read(&state.store);
        let now_ms = now_millis();
        throughput::chart(
            store,
            throughput::Subject::new(&group, &source, sender.as_ref()),
            asked.from_millis..asked.to_millis,
            now_ms,
            asked.window_millis,
            &learning,
        )
        .into()
    })
    .await
}

async fn past_of(state: AppState, group: String, source: String, sender: Option<Sender>) -> Envelope<throughput::Past> {
    crate::leader::blocking_answer(move || {
        let learning = Marks::read(&state.store);
        let Some(store) = state.registry.series() else {
            return Envelope::ok(throughput::Past {
                preset: learning.presets_of(&group, &source).of(sender.as_ref()),
                ..throughput::Past::default()
            });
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
        answer().into()
    })
    .await
}
