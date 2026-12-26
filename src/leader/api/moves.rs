//! Moving objects from one area to another, the way an export and an import move them between leaders: the mover
//! sees each object the move would take or break and ticks what goes, and the move is one commit. What goes replaces
//! whatever the other area holds under its id. Asked under `preview/moves`, it writes nothing and answers what the ticks
//! would do.

use crate::leader::AppState;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use std::collections::BTreeSet;

use axum::Json;
use axum::extract::Extension;
use axum::http::StatusCode;

use crate::config_file::{self, MoveRow, Moving, Objects, Part, PartId, describe};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::store::Actor;

use crate::leader::api;
use crate::leader::api::config::{Addressed, BRANCH_MOVED, NO_GROUP, Writing};
use crate::leader::api::import::scope_objects;

const NO_OBJECT: &str = "The area has no such object. Check `part` and `id` in `GET /api/areas/{area}`. For a sample \
                         or a test, look in `GET /api/areas/{area}/samples` or `GET /api/areas/{area}/tests`.";

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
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
                refusing!(preview_move, 404 => NO_GROUP, 404 => NO_OBJECT, 409 => BRANCH_MOVED),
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
                 `ticked`.",
                refusing! { move_objects,
                    404 => NO_GROUP,
                    404 => NO_OBJECT,
                    409 => "The move cannot be made as sent, and `exceptions` says why. Change `ticked`, and preview \
                        the move again.",
                    409 => BRANCH_MOVED,
                },
            ),
        )
}

/// What the mover asks: the object, where it goes, and once the mover has chosen, what goes with it.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MoveAsk {
    pub(crate) part: Part,
    pub(crate) id: String,
    /// `shared`, or a group id.
    pub(crate) to: String,
    /// Further objects asked for beside the one moved, each with the least it takes, which the move takes too: a
    /// route card's other routes.
    #[serde(default)]
    pub(crate) also: Vec<PartId>,
    /// What goes. Absent, the least the move takes.
    #[serde(default)]
    pub(crate) ticked: Option<Vec<PartId>>,
}

/// Each object the move lists, what the ticks leave broken, the commit both areas were read at, and once written,
/// the commit the move made.
#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MoveAnswer {
    pub(crate) rows: Vec<MoveRow>,
    /// Why the ticks cannot move as they are. Empty when they can.
    exceptions: Vec<String>,
    at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
}

/// Moves what `ask` names into the other area, in one commit.
async fn move_objects(
    actor: Extension<Actor>,
    access: Extension<crate::leader::access::Access>,
    at: Addressed,
    ask: Json<MoveAsk>,
) -> Result<Envelope<MoveAnswer>, Refusal> {
    asked(actor, access, at, ask, Go::Write).await
}

/// What moving `ask` would take, and why any tick cannot move. Writes nothing: a path under `preview` changes
/// nothing (`policy::changes_nothing`), so the gate holds it to that.
async fn preview_move(
    actor: Extension<Actor>,
    access: Extension<crate::leader::access::Access>,
    at: Addressed,
    ask: Json<MoveAsk>,
) -> Result<Envelope<MoveAnswer>, Refusal> {
    asked(actor, access, at, ask, Go::List).await
}

/// Whether a move or an import is written, or only listed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Go {
    Write,
    List,
}

async fn asked(
    Extension(actor): Extension<Actor>,
    Extension(access): Extension<crate::leader::access::Access>,
    at: Addressed,
    Json(ask): Json<MoveAsk>,
    go: Go,
) -> Result<Envelope<MoveAnswer>, Refusal> {
    // The gate judged the area moved from, which the path names. The one moved to is in the body.
    let need = crate::leader::api::policy::Need::Area {
        area: ask.to.clone(),
        level: crate::leader::access::Level::Editor,
    };
    if !need.met_by(&access) {
        return Err(Refusal::from(need));
    }
    crate::leader::blocking(move || {
        let from = at.open()?;
        let to = Writing::open(&at.branch, at.base.as_deref(), &ask.to)?;
        move_between(from, to, ask, go, &actor)
    })
    .await
}

/// [`move_objects`] once both areas are open. Blocking.
pub(crate) fn move_between(
    mut from: Writing,
    mut to: Writing,
    ask: MoveAsk,
    go: Go,
    author: &Actor,
) -> Result<Envelope<MoveAnswer>, Refusal> {
    let what = format!("{} {:?}", describe(ask.part), ask.id);
    if to.area() == from.area() {
        return Err(Refusal::invalid(format!("{what} is in {} already", to.area())));
    }
    from.can_move_to(&to)?;
    let here = all_objects(&from)?;
    let asked = (ask.part, ask.id.clone());
    if !here.ids().contains(&asked) {
        return Err(Refusal::not_found(format!("{} has no {what}", from.area())));
    }
    // Out of `shared/`, the group moved to sees what moves where it is now: compared with the group's own alone.
    let there = match from.area() == config_file::SHARED_DIR {
        true => scope_of(&to, &here)?,
        false => api::import::here(&to, &here)?.0,
    };

    let (from_area, to_area) = (from.area().to_string(), to.area().to_string());
    let also = (ask.also.iter()).map(|o| (o.part, o.id.clone())).collect();
    let moving = Moving::new(&here, &there, asked, &from_area, &to_area).also(also);
    let ticked: Option<BTreeSet<(Part, String)>> =
        (ask.ticked.as_ref()).map(|t| t.iter().map(|o| (o.part, o.id.clone())).collect());
    let (rows, mut exceptions) = moving.list(ticked.as_ref());
    let going: BTreeSet<(Part, String)> = (rows.iter())
        .filter(|r| r.ticked)
        .map(|r| (r.listed.part, r.listed.id.clone()))
        .collect();

    // What moves replaces what the other area holds under the same id, so there is nothing to answer.
    let mut edits = None;
    if exceptions.is_empty() {
        match from.move_edits(&mut to, moving.going(&going)) {
            Ok(e) => edits = Some(e),
            Err(refused) => exceptions.extend(refused.errors.into_iter().map(|e| e.message)),
        }
    }

    let answer = MoveAnswer {
        rows,
        exceptions,
        at: from.parent.clone(),
        commit: None,
    };
    if go == Go::List {
        // What the move would add to the bundles it reaches, as the save would answer it.
        let added = edits
            .iter()
            .flat_map(|(_, added)| added.iter().map(ApiError::from_validation))
            .collect();
        return Ok(Envelope::with(answer, StatusCode::OK, added));
    }
    let Some(edits) = edits else {
        let errors = answer.exceptions.iter().map(ApiError::new).collect();
        return Ok(Envelope::with(answer, StatusCode::CONFLICT, errors));
    };
    let message = format!("move {} {} to {to_area}", describe(ask.part), ask.id);
    let saved = from.commit_move(edits, &message, author)?;
    match saved.body.commit() {
        Some(commit) => {
            let moved = MoveAnswer {
                commit: Some(commit.to_string()),
                ..answer
            };
            Ok(Envelope::with(moved, StatusCode::OK, saved.errors))
        }
        None => Ok(Envelope::with(answer, saved.status, saved.errors)),
    }
}

/// Every object `writing`'s area holds, its samples and tests among them.
fn all_objects(writing: &Writing) -> Result<Objects, Refusal> {
    let mut files = writing.files();
    let samples = config_file::list_samples(&mut files).0;
    let tests = config_file::list_tests(&mut files).0;
    let samples: Vec<&str> = samples.iter().map(|s| s.id.as_str()).collect();
    let tests: Vec<&str> = tests.iter().map(|t| t.id.as_str()).collect();
    scope_objects(writing, writing.prefix(), writing.read().file, &samples, &tests)
}

/// What `to`'s own area holds of the samples and tests `here` holds, beside its bundle.
fn scope_of(to: &Writing, here: &Objects) -> Result<Objects, Refusal> {
    let samples: Vec<&str> = here.samples.iter().map(|s| s.id.as_str()).collect();
    let tests: Vec<&str> = here.tests.iter().map(|t| t.id.as_str()).collect();
    scope_objects(to, to.prefix(), to.read().file, &samples, &tests)
}
