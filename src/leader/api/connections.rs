//! What a change to one object reaches, and the pipelines that call a given pipeline.

use std::collections::HashMap;

use crate::config_file;
use crate::leader::api;
use crate::leader::api::config::BAD_NAME;
use crate::leader::api::map::{group_bundles, visible_groups};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::connections::{self, ObjectConnections};
use crate::leader::envelope::{ApiError, Envelope, Refusal};
use crate::leader::{AppState, blocking};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/areas/{area}/pipeline-callers",
            Methods::new().get(
                "List which pipelines call each pipeline",
                "Leave out `branch` to read main. `callers` maps a pipeline's ID to the IDs of \
                 the pipelines that call it directly. A pipeline that no other pipeline calls \
                 is not in `callers`. If a file cannot be read, the answer is 500, and `errors` \
                 names the file.",
                refusing!(pipeline_callers, 422 => BAD_NAME),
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
                refusing! { get_connections,
                    404 => "There is no section with this name. Check the spelling of `section`.",
                    422 => BAD_NAME,
                },
            ),
        )
}

// -- connections --------------------------------------------------------------
//
// What a change to one object reaches, in each group that runs it (user story A5, blast radius): the editor's
// question before anything changes, answered from the bundles alone (`leader::connections`).

/// The kind of object a section of an area's path holds: `sources`, `pipelines`, and so on.
fn kind_of_section(section: &str) -> Option<config_file::Kind> {
    use config_file::Kind;
    Some(match section {
        "sources" => Kind::Source,
        "routes" => Kind::Route,
        "pipelines" => Kind::Pipeline,
        "destinations" => Kind::Destination,
        "lookups" => Kind::LookupTable,
        "grok-patterns" => Kind::GrokPattern,
        _ => return None,
    })
}

async fn get_connections(
    axum::Extension(access): axum::Extension<crate::leader::access::Access>,
    axum::extract::Path((area, section, id)): axum::extract::Path<(String, String, String)>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
) -> Result<Envelope<ObjectConnections>, Refusal> {
    let Some(kind) = kind_of_section(&section) else {
        return Err(Refusal::not_found(format!(
            "an area holds no section {section:?}; sections are sources, routes, pipelines, destinations, lookups, \
             grok-patterns"
        )));
    };
    let branch = q.name().to_string();
    let read = move || {
        let reading = api::config::Reading::open(&branch, &area)?;
        connections_of(&reading, &access, &config_file::Object::new(kind, &id))
    };
    Ok(Envelope::ok(blocking(read).await?))
}

/// What a change to `object` reaches in the groups that `access` may see. The area that `reading` reads is the one that
/// declares `object`.
pub(crate) fn connections_of(
    reading: &api::config::Reading,
    access: &crate::leader::access::Access,
    object: &config_file::Object,
) -> Result<ObjectConnections, Refusal> {
    let shared = reading.sibling(config_file::SHARED_DIR)?;
    // A group's own object runs in that group alone; one `shared/` declares, in every group the caller may see.
    let groups = match reading.group_id() {
        Some(group) => vec![group.to_string()],
        None => visible_groups(&shared, access)?,
    };
    Ok(connections::of(&shared.raw(), &group_bundles(&shared, groups)?, object))
}

// -- pipeline callers -------------------------------------------------------
//
// Pipeline id -> the pipelines that call it, directly: what the map's `calls:` search reads, since a call is never
// drawn. Answered from `Call` steps alone (`config_file::Links`), so a pipeline mid-edit that does not compile still
// answers it.

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PipelineCallers {
    /// Pipeline id -> the pipelines that call it, directly.
    callers: HashMap<String, Vec<String>>,
}

async fn pipeline_callers(
    axum::extract::Path(area): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<api::config::BranchQuery>,
) -> Result<Envelope<PipelineCallers>, Refusal> {
    let branch = q.name().to_string();
    blocking(move || {
        let reading = api::config::Reading::open(&branch, &area)?;
        Ok(run_pipeline_callers(reading.raw()))
    })
    .await
}

fn run_pipeline_callers(raw: config_file::RawBundle) -> Envelope<PipelineCallers> {
    let errors = raw
        .unreadable
        .iter()
        .map(|(path, message)| ApiError::new(format!("{path}: {message}")))
        .collect();
    let callers = config_file::Links::of(&raw.file)
        .callers
        .into_iter()
        .map(|(called, by)| (called, by.into_iter().collect()))
        .collect();
    Envelope::with(
        PipelineCallers { callers },
        api::config::read_status(&raw.unreadable),
        errors,
    )
}

#[cfg(test)]
mod tests {
    /// Reuses `config_file::Links` rather than a second walk over `StepDto::Call`, so a pipeline several
    /// others call reports every one of them.
    #[test]
    fn pipeline_callers_reports_every_pipeline_that_calls_one() {
        use crate::config_file::{FileConfig, PipelineDto, RawBundle, StepDto};

        let calls = |target: &str| StepDto::Call {
            id: format!("call-{target}"),
            filter: None,
            disabled: false,
            pipeline: target.to_string(),
        };
        let pipeline = |id: &str, steps: Vec<StepDto>| PipelineDto {
            folder: None,
            id: id.to_string(),
            name: id.to_string(),
            steps,
            produces: vec![],
        };
        let raw = RawBundle::current(FileConfig {
            version: crate::config_file::CURRENT_VERSION,
            sources: vec![],
            destinations: vec![],
            pipelines: vec![
                pipeline("orders", vec![calls("enrich-geo")]),
                pipeline("clicks", vec![calls("enrich-geo")]),
                pipeline("audit", vec![calls("enrich-geo")]),
                pipeline("enrich-geo", vec![]),
            ],
            routes: vec![],
            lookup_tables: vec![],
            grok_patterns: vec![],
            on_exception: None,
            name: None,
            schemas: vec![],
        });

        let response = super::run_pipeline_callers(raw);

        assert!(response.succeeded(), "{:?}", response.errors);
        assert_eq!(
            response.callers.get("enrich-geo"),
            Some(&vec!["audit".to_string(), "clicks".to_string(), "orders".to_string()])
        );
    }
}
