//! The leader's schema routes, over `crate::leader::schema_catalog`: a file in a standard's format in, and a schema
//! out in an export format.

use axum::Json;

use crate::leader::api::route_list::{Methods, Routes};
use crate::leader::envelope::{Envelope, Refusal, codes};
use crate::leader::schema_catalog::{
    self as catalog, ExportRequest, ExportedSchema, ReadRequest, ReadSchema, Standards,
};
use crate::leader::{AppState, blocking};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/preview/schema-standards",
            Methods::new().get(
                "List the built-in ECS and OCSF releases",
                "The newest release of each standard is first. For OCSF, `classes` \
                 lists the event classes of the release, each with the profiles it \
                 takes. To make a schema from one of these releases, use \
                 `POST /api/preview/schema-read`.",
                standards,
            ),
        )
        .route(
            "/api/preview/schema-read",
            Methods::new().post(
                "Make a schema from a file or a standard, without saving",
                "Send the schema's ID in `id`, and the file's text in `text`. `format` \
                 says what the file is. `json-schema` is a JSON Schema document. `ecs` \
                 is the `fields.csv` or `ecs_flat.yml` file of ECS. `ocsf` is the \
                 output of `ocsf-schema-compiler`. `csv` is a list of fields under a \
                 header row.\n\n\
                 To use a built-in release of ECS or OCSF, set `builtIn` to true and \
                 leave out `text`. `release` is one of the versions from \
                 `GET /api/preview/schema-standards`. Leave it out for the newest.\n\n\
                 For OCSF, name the event class in `class`. By default, an OCSF schema \
                 has the class's required and recommended fields, 2 levels deep, and no \
                 profiles. To change that, set `levels`, `depth` and `profiles` in \
                 `cut`.\n\n\
                 For ECS, set `requirements` to `elastic-security` to take the \
                 requirements from Elastic Security's field reference instead of from \
                 ECS.\n\n\
                 For CSV, each row needs a field name and a type. If the header does \
                 not name the columns `field` and `type`, say which columns they are in \
                 `columns`, counted from 0. Give every column you want there, because \
                 the header's names are then not used. If a type is not one that Smeltr \
                 knows, use `types` to map it to one that Smeltr knows. To see the \
                 file's columns and types first, set `preview` to true. The answer then \
                 has them in `preview`, and `schema` is empty.\n\n\
                 For the records of an OTLP receiver, set `format` to `otlp` and \
                 `signal` to `logs`, `metrics` or `traces`, and leave out `text`.\n\n\
                 To save the schema, take the list in `config.schemas` from \
                 `GET /api/areas/{area}`, add this schema, and send the whole list to \
                 `PUT /api/areas/{area}/schemas`.",
                read,
            ),
        )
        .route(
            "/api/preview/schema-export",
            Methods::new().post(
                "Convert a schema to JSON Schema or an Elasticsearch mapping",
                "Take the schema from `config.schemas` in `GET /api/areas/{area}`, and \
                 send it in `schema`. Set `format` to `json-schema` or `elasticsearch`. \
                 The answer has the result in `document`. For `elasticsearch`, \
                 `document` is the body to create an index with.",
                export,
            ),
        )
}

async fn read(Json(req): Json<ReadRequest>) -> Result<Envelope<ReadSchema>, Refusal<{ codes([422]) }>> {
    blocking(move || catalog::read(&req).map_err(Refusal::invalid))
        .await
        .map(Envelope::ok)
}

async fn export(Json(req): Json<ExportRequest>) -> Result<Envelope<ExportedSchema>, Refusal<{ codes([422]) }>> {
    blocking(move || catalog::export(&req).map_err(Refusal::invalid))
        .await
        .map(Envelope::ok)
}

async fn standards() -> Result<Envelope<Standards>, Refusal<{ codes([]) }>> {
    blocking(|| Ok::<_, Refusal<_>>(catalog::standards()))
        .await
        .map(Envelope::ok)
}
