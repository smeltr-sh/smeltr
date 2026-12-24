//! The routes the AI agent can call, as its system prompt describes them (`leader::agent`).
//!
//! Every gated route is here or in [`LEFT_OUT`], which a test holds to the router. What is left out is what an agent
//! cannot send as a JSON request, and what is the person's own; the list is on [`LEFT_OUT`].

use std::sync::LazyLock;

use crate::leader::agent::Route;
use crate::leader::api::{listed_routes, route_list};

/// Every route the agent can call: those on the route list, and those not on it yet.
pub static CATALOG: LazyLock<Vec<Route>> =
    LazyLock::new(|| [route_list::for_agent(&listed_routes()), UNLISTED.to_vec()].concat());

/// The routes not on the route list.
const UNLISTED: &[Route] = &[
    // -- config --
    Route {
        method: "GET",
        path: "/api/areas/{area}",
        what: "The whole bundle of one area on a branch, and the commit it was read at. Query: branch, at.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/unreadable",
        what: "Files in the area that do not parse, each with why and whether it can be deleted. Query: branch, at.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/files/{*path}",
        what: "One file's raw text and commit, by its path within the area. GET .../unreadable answers each file's full repository path: drop the leading shared/ or groups/<id>/. Query: branch.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/files/{*path}",
        what: "Overwrite one file's raw text on a branch (repairs an unreadable file). Query: branch.",
        body: "{ text: string }",
    },
    Route {
        method: "DELETE",
        path: "/api/areas/{area}/files/{*path}",
        what: "Delete one file on a branch. Query: branch.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/destinations",
        what: "Replace the area's whole destinations list on a branch. Query: branch.",
        body: "DestinationDto[] (each { id, exceptions?, type, ...kind fields }, as GET /api/areas/{area} returns them)",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/moves",
        what: "Moves an object from this area to another (shared or a worker group), with the objects it needs, in one commit on a branch. Without `ticked`, only the least the move needs goes, for the object and for each of `also`. What moves replaces what the other area holds under its id. Needs the editor role in both areas. Query: `branch`.",
        body: "{ part, id, to: area, also?: { part, id }[], ticked?: { part, id }[] }",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/preview/moves",
        what: "What a move would do, writing nothing: each object the move involves, whether it is ticked, whether it is needed, how it stands in the other area (`new`, `same`, or `taken`, which the move replaces), and why any tick cannot move. Takes what POST /api/areas/{area}/moves takes. Query: `branch`.",
        body: "{ part, id, to: area, also?: { part, id }[], ticked?: { part, id }[] }",
    },
    Route {
        method: "POST",
        path: "/api/preview/certificate",
        what: "Describe the certificates in a PEM (subject, expiry, fingerprint). No query.",
        body: "{ pem: string }",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/sources-and-routes",
        what: "Replace any of the area's sources list, its routes list and, in a group, its `exceptions` setting, in one commit on a branch. A part left out stays as it is; give at least one. `exceptions: null` restores the built-in answers, and `shared` takes no `exceptions`. Query: branch.",
        body: "{ sources?: SourceDto[] (each { id, type, ...kind fields }, as GET /api/areas/{area} returns sources), routes?: { id, source, condition?, pipeline, deliver?: { when?, to: string[] }[], exceptions?: OnException }[], exceptions?: { categories?: {[k]: answer}, kinds?: {[k]: answer}, tagField?: string } | null }",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/grok-patterns",
        what: "Replace the area's named grok patterns on a branch. Query: branch.",
        body: "{ id: string, pattern: string }[]",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/preview/schema-import",
        what: "A schema imported by a pipeline: pipeline of config run over the records of an uploaded file, cut where lineBreaker breaks it or a record per line, each row it writes a field. Query: branch.",
        body: "{ config: string, pipeline: string, id: string, title?: string, text: string, lineBreaker?: string }",
    },
    Route {
        method: "POST",
        path: "/api/preview/schema-read",
        what: "A file read as a schema, its table of fields: a JSON Schema document, ECS's fields.csv or ecs_flat.yml, one class of ocsf-schema-compiler's output (cut to depth keys deep, to the requirement levels named and to the attributes of the profiles named, which the class must take; by default 2, required and recommended, and no profile; with a profile named, metadata and metadata.profiles are required, whatever depth and requirements are asked for; the schema's description names the release, class, depth, requirements and profiles it was read with), or a CSV of fields under a header row. Format otlp takes no file. It describes the records of one OpenTelemetry signal (`signal`: logs, metrics or traces) as the OTLP receiver gives them, with the resource and scope the OTLP destination reads. With builtIn, ECS or OCSF is read from a release smeltr carries (GET /api/preview/schema-standards), the one `release` names by its version or else the newest, and text is not read. A CSV's columns are found by header name (field, type, and optionally required, description, example, elasticsearch) unless `columns` gives each by index; a type is smeltr's spelling, a common name for one (string, int, timestamp, ...), or as `types` says. With `preview`, a CSV is not read: the answer's `preview` holds its header, its first rows and the first row of each type value they lack (`first` counts the first rows), guessed columns, and each type value (`value`, `readsAs`, null where unknown, and `fields`, how many rows hold it). No query.",
        body: "{ id?: string, format: \"json-schema\" | \"ecs\" | \"ocsf\" | \"csv\" | \"otlp\", text?: string, builtIn?: boolean, release?: string, class?: string, cut?: { depth?: number, levels?: (\"required\" | \"recommended\" | \"optional\")[], profiles?: string[] }, signal?: \"logs\" | \"metrics\" | \"traces\", columns?: { field?: number, type?: number, required?: number, description?: number, example?: number, elasticsearch?: number }, types?: { [value: string]: string }, preview?: boolean }",
    },
    Route {
        method: "GET",
        path: "/api/preview/schema-standards",
        what: "The releases of ECS and OCSF smeltr carries, a list for each, newest first, each release with its version and where it is published, and an OCSF release with its classes, each its name, caption, category and the profiles it takes, each a name and a caption. A schema-read with builtIn reads one of them rather than a file. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/preview/schema-export",
        what: "A schema written in an export format: a JSON Schema document, or an Elasticsearch index's mapping. No query.",
        body: "{ schema: { id, title?, description?, fields: { field, type, required?, description?, example?, elasticsearch? }[] }, format: \"json-schema\" | \"elasticsearch\" }",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/schemas",
        what: "Replace the area's schemas on a branch: each a table of fields, a dotted path and a type each. Query: branch.",
        body: "{ id, title?, description?, fields: { field, type, required?, description? }[] }[]",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/lookups",
        what: "Replace the area's lookup tables on a branch; a CSV table may carry its file's new text. Query: branch.",
        body: "({ id, type: 'csv', path, delimiter } | { id, type: 'inline', headers, rows } | { id, type: 'mmdb', path }) & { contents?: string }[]",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/pipelines",
        what: "The area's pipelines on a branch. Query: branch.",
        body: "",
    },
    Route {
        method: "DELETE",
        path: "/api/areas/{area}/pipelines/{id}",
        what: "Delete a pipeline on a branch. Query: branch.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/pipelines/{id}/export",
        what: "A pipeline and what it reads, as a bundle in a zip to download: the pipelines it calls, its lookup tables with their files, its grok patterns, schemas, and the samples and tests that lock it. Query: branch, at, routes (true also includes the routes that run it, with their sources and destinations).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/pipelines/{id}/export/contents",
        what: "What that export holds, by kind and id, with each lookup table's file and its size in bytes. Query: as the export's.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/pipeline-callers",
        what: "Map of pipeline id to the pipelines that call it directly. Query: branch.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/{section}/{id}/connections",
        what: "What a change to one object reaches in each group that runs it; section is sources, routes, pipelines, destinations, lookups or grok-patterns. Query: branch.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/undo",
        what: "Put one object back as it was where the branch left main, as one save. Query: branch.",
        body: "{ section: 'sources'|'destinations'|'routes'|'lookupTables'|'grokPatterns'|'schemas'|'pipelines', id: string }",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/preview/pipeline",
        what: "Run a draft bundle's pipeline over a saved sample or a held capture and show the rows; with `dictionary: true`, also the pipeline's dictionary (large). Nothing is written. Query: branch.",
        body: "{ config: string (bundle JSON as a string), pipeline?: id, sample?: id, capture?: string (a held capture's session id, in place of sample), show_internal?: bool, dictionary?: bool, test?: id (compare the rows with this test, over its own sample: `verdict`) }",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/preview/routes",
        what: "Route a saved sample or a held capture through a draft bundle's routes and pipelines; nothing is written. Query: branch.",
        body: "{ config: string (bundle JSON as a string), sample?: id, capture?: string (a held capture's session id, in place of sample), source?: string (the source the records stand for, where the sample or capture names none) }",
    },
    Route {
        method: "POST",
        path: "/api/preview/line-breaker",
        what: "Check whether a save would accept this line-breaker pattern. No query.",
        body: "{ pattern: string }",
    },
    Route {
        method: "POST",
        path: "/api/preview/format",
        what: "Lay pipeline code out in the house style; code is null where it does not parse. No query.",
        body: "{ code: string, kind: 'expr'|'block' }",
    },
    Route {
        method: "POST",
        path: "/api/preview/onboard",
        what: "Propose first steps and a route condition for captured records. No query.",
        body: "{ records: object[], filed?: object[] (each record's __source) }",
    },
    Route {
        method: "POST",
        path: "/api/preview/sql",
        what: "Show the SQL statements an SQL source would run (first, later, run) and their binds. No query.",
        body: "{ source: SourceDto (an SQL source) }",
    },
    // -- branches and changes --
    Route {
        method: "DELETE",
        path: "/api/branches/{name}",
        what: "Delete a branch. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/branches/{name}/diff",
        what: "A branch's changed files and unified diff against main. Query: path (one file).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/branches/{name}/schema-findings",
        what: "What breaks a schema at a branch's tip, in each group its change reaches. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/main/diff",
        what: "Files and unified diff between two commits. Query: from, to, path.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/main/history",
        what: "main's history newest first, with the deployed commit and any hold. Query: limit (default 50, max 500).",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/open",
        what: "Open a branch for review against main; refused if the branch changes nothing. No query.",
        body: "{ title: string, description?: string }",
    },
    Route {
        method: "PATCH",
        path: "/api/branches/{name}",
        what: "Retitle an open change. No query.",
        body: "{ title: string, description?: string }",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/close",
        what: "Close a change without deploying; the branch stays. No query.",
        body: "{ reason?: string } (body optional)",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/comments",
        what: "Comment on a change, optionally anchored or as a reply. No query.",
        body: "{ body: string, anchor?: { kind:'object', area, section, objectId, step? } | { kind:'line', path, line }, replyTo?: commentId }",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/threads/{id}",
        what: "Resolve or reopen the thread that comment {id} started. No query.",
        body: "{ resolved: boolean }",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/reviews",
        what: "Approve a change or request changes; needs deployer over everything the change touches. No query.",
        body: "{ verdict: 'approve'|'request-changes', body?: string }",
    },
    Route {
        method: "GET",
        path: "/api/branches/{name}/timeline",
        what: "A change's events oldest first: opening, renames, comments, saves, closes. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/bring-current",
        what: "Merge main into the branch; on conflict it writes nothing and returns the conflicts. No query.",
        body: "{ choices?: { main: commit, work: commit, picks: { path, id?, side: 'main'|'work' }[] } }",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/deploy",
        what: "Approve and deploy: squash the branch onto main (or push to the remote), point the fleet at it, drop the branch. No query.",
        body: "{ confirm?: boolean (deploy even if the answer lists `problems`) }",
    },
    Route {
        method: "POST",
        path: "/api/main/deploy",
        what: "Deploy a commit already in main's history (this is also rollback). No query.",
        body: "{ commit: string, confirm?: boolean (deploy even if the answer lists `problems`) }",
    },
    // -- captures and samples --
    Route {
        method: "POST",
        path: "/api/captures",
        what: "Open a capture of one source or at one destination in a group; returns the session id and clamped bounds. No query.",
        body: "{ group, source?: SourceDto, destination?: id, filter?, start?: StartPosition, raw?: boolean (a receiver as sent, before framing; no filter), maxMatches?, maxBytes?, deadlineSecs? }",
    },
    Route {
        method: "GET",
        path: "/api/captures/{session}",
        what: "A capture's status: its workers, how many records it holds, why it ended, time left, and whether it was truncated. Poll this while it runs. It carries no records. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/captures/{session}/records",
        what: "What a capture holds so far, running or over, as one table: its columns, and each row's values under them. Read it once the capture is done, or again when the `revision` in its status moves. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/captures/{session}/stop",
        what: "End a running capture and keep what it holds. No query.",
        body: "",
    },
    Route {
        method: "DELETE",
        path: "/api/captures/{session}",
        what: "Give up on a capture without saving. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/captures/mine",
        what: "The capture the caller holds, as `capture`, while the leader still holds it and the caller views its group; otherwise no `capture`. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/captures/paste",
        what: "Keep records you write as the capture you hold, in place of any other: previews run over it and it saves as a capture does. Returns its status. No query.",
        body: "{ group, source?: id (the source the records stand for), records: object[] (each shaped as in a sample's `records`) }",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/samples",
        what: "The area's sample summaries (id, name, source, record count). Query: branch.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/samples",
        what: "Save a finished capture as a sample on a branch and forget the session. Query: branch.",
        body: "{ capture: string (the capture's session id), id?: string, name: string, source?: string (the source the records stand for where they name none) }",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/samples/{id}",
        what: "Create or replace a sample on a branch; the path's id wins. Query: branch.",
        body: "{ id, name, source?, columns?: CaptureColumn[], records: object[] }",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/samples/{id}",
        what: "One sample with its records. Query: branch, at.",
        body: "",
    },
    Route {
        method: "DELETE",
        path: "/api/areas/{area}/samples/{id}",
        what: "Delete a sample on a branch. Query: branch.",
        body: "",
    },
    // -- lookups --
    Route {
        method: "GET",
        path: "/api/areas/{area}/lookups/file",
        what: "A CSV lookup file's text and commit (path must be under lookups/). Query: branch, path, at.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/lookups/mmdb",
        what: "What an MMDB lookup file says about itself, and the record for ip when given. Query: branch, path, ip, at.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/lookups/columns",
        what: "The columns a lookup step can read from a lookup file: a CSV's header row, or the paths an MMDB file's records give a value at, and in `guessed` the type each one's values are guessed to have. Query: branch, path, type (csv | mmdb), delimiter (csv, default ','), at.",
        body: "",
    },
    // -- tests --
    Route {
        method: "GET",
        path: "/api/areas/{area}/tests",
        what: "The area's test summaries. Query: branch.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/tests/{id}",
        what: "Lock (create or replace) a test on a branch: the leader runs it and stores what the run makes of the fields and rows named. Query: branch.",
        body: "{ name, pipeline?: id (absent = end-to-end by sample source), sample: id, fields?: string[] (leaf names as the records grid names them; absent = every field the run made), rows?: number[] (absent = every row) }",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/tests/{id}",
        what: "One test. Query: branch, at.",
        body: "",
    },
    Route {
        method: "DELETE",
        path: "/api/areas/{area}/tests/{id}",
        what: "Delete a test on a branch. Query: branch.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/test-runs",
        what: "Run the area's tests on a branch and report each result; nothing is written. Query: branch.",
        body: "{ ids?: string[] (empty = all), touched?: boolean (narrow to what the change reaches) }",
    },
    Route {
        method: "GET",
        path: "/api/branches/{name}/tests",
        what: "The test summaries of every area the branch's change touches. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/test-runs",
        what: "Run the tests of every area the branch's change touches and report each result; nothing is written. No query.",
        body: "{ ids?: string[] (empty = all), touched?: boolean (narrow to what the change reaches) }",
    },
    // -- workers and the map --
    Route {
        method: "GET",
        path: "/api/areas/{area}/stats",
        what: "One node's counts in a group; the area is a worker group's id. Query: branch, kind (source|pipeline|destination), id, windowMinutes (default 10).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/worker-groups",
        what: "Worker groups on a branch (live or pending), the hue for shared, and the commit. Query: branch, or deployed=true for the groups the fleet runs.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/worker-groups",
        what: "Create a worker group's subtree on a branch. Query: branch.",
        body: "{ id: string, name: string, hue?: number (degrees) }",
    },
    Route {
        method: "PUT",
        path: "/api/worker-groups/{id}",
        what: "Rename a worker group on a branch. Query: branch.",
        body: "{ name: string }",
    },
    Route {
        method: "DELETE",
        path: "/api/worker-groups/{id}",
        what: "Delete a worker group's subtree on a branch. Query: branch.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/worker-groups/{id}/hue",
        what: "Set a group's (or shared's) display hue right away, with no branch. No query.",
        body: "{ hue: number }",
    },
    // -- accounts and roles --
    Route {
        method: "GET",
        path: "/api/accounts",
        what: "Every account, however it signs in (authSource local, oidc or key), with its roles and, for a key account, its keys not revoked, expired ones too, each with when it expires, never a key itself, as `accounts`. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts",
        what: "Create a local account, returning a one-time temporary password, or an enabled key account holding no key yet. Each holds the roles it is given; the administrator role holds everything. No query.",
        body: "{ authSource: 'local', username: string, displayName: string, roles?: string[] } | { authSource: 'key', displayName: string, roles?: string[] }",
    },
    Route {
        method: "PATCH",
        path: "/api/accounts/{id}",
        what: "Change any of one account's display name, enabled state and, for a local or key account, roles; when one is refused, none changes. Disabling an account revokes every key it holds. No query.",
        body: "{ displayName?: string, enabled?: boolean, roles?: string[] } (at least one)",
    },
    Route {
        method: "DELETE",
        path: "/api/accounts/{id}",
        what: "Delete a disabled account for good, with its password, provider identity, roles, keys and conversations; its username and provider identity are then free for a new account. Refused for an enabled account and for admin. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/reset-password",
        what: "Give a local account a new temporary password (returned) and end its sessions. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/revoke-sessions",
        what: "End every session an account holds; answers { ended }. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/accounts/{id}/keys",
        what: "Give a key account a new key. The answer holds the key itself, this once. No query.",
        body: "{ label?: string, expiresInDays?: number or null (1 or more; left out, 90; null, the key never expires) }",
    },
    Route {
        method: "DELETE",
        path: "/api/accounts/{id}/keys/{key}",
        what: "Revoke one of a key account's keys. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/docs",
        what: "Every page of the user docs with its headings, as `pages`, or with q the sections holding every word of q, each with a snippet, as `hits`. Query: q.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/docs/page",
        what: "One page of the user docs: its opening text, and its headings as `headings`, each with the id that `section` takes; or with section one heading's text and what is under it. Query: path (/docs/...), section (a heading's id).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/models",
        what: "The models the person can pick from, as `models`, and the default, as `default`. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/web-page",
        what: "A web page. HTML comes without scripts, styles, or any attribute but `href`. Only pages on the sites this prompt lists can be read; you cannot search the web. Long pages come in parts: to read on, send `next` as `from`. Query: url (http:// or https://), from.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/agent/conversations/{id}",
        what: "Read back this conversation, the only one you can read, with `this` as its id, by a range of turns or a search: `items`, each with the `turn` it is of, and `turns`, how many there are. Query, at least one of: from (the first turn, counted from 0), to (stop before this turn; without it, only the `from` turn is read, or with no `from` every turn through the last), q (instead of whole turns, a snippet of each item whose text holds every word of q, within the turns from and to name: the newest 20 hits, and `found`, how many items match), skip (with q, pass over that many of the newest hits to read older ones).",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/me/agent-permissions",
        what: "What the caller lets their own agent use. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/roles",
        what: "Every role by name, as `roles`, each with the provider groups that give it. The administrator role is built in. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/roles/{name}",
        what: "Create a role or replace it whole. The administrator role holds everything, so only its groups can be changed. No query.",
        body: "{ groups?: string[], areas?: { [area]: 'viewer'|'editor'|'deployer' } }",
    },
    Route {
        method: "DELETE",
        path: "/api/roles/{name}",
        what: "Delete a role. The administrator role is built in and cannot be deleted. No query.",
        body: "",
    },
    // -- settings --
    Route {
        method: "GET",
        path: "/api/settings/sessions",
        what: "Session idle and absolute lifetimes in force, with the allowed min and max. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/sessions",
        what: "Set session lifetimes. No query.",
        body: "{ idleSeconds: number, absoluteSeconds: number }",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/sources/{id}/reset-history",
        what: "Reset the source's history, so its normal is learned again from now: it has none, and does not warn on rows, for the first 3 days. The area is the source's worker group. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/sources/{id}/past",
        what: "The source's Rows below normal warnings of the past year, newest first, the one still up, and its longest quiet spells of the year, longest first; each with whether the normal is learned from it; the preset it is judged at; and, while either is to come, when it will first be judged (judgedFromMillis) and when its weekdays will be told apart (weekdaysFromMillis). The area is the source's worker group. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/sources/{id}/chart",
        what: "The source's rows per second from fromMillis to toMillis, and the range it was expected to read, in points as wide as a chart of that span draws them and no finer than the rows kept then. The area is the source's worker group. Query: fromMillis, toMillis.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/sources/{id}/senders",
        what: "The source's sender fields: each field with whether it is watched, what was learned of it, and its senders, each with its rows per second over the last day, its expected range and whether it is below normal; and the preset its senders are judged at. The area is the source's worker group. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/sources/{id}/senders/fields",
        what: "Set which of the source's fields are not watched for senders, which fields are added, and, to stop watching new fields, which fields stay watched (null to watch new fields), replacing all three. Its workers count them from their next heartbeat. The area is the source's worker group. No query.",
        body: "{ unchecked: string[], added: string[], locked: string[] | null }",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/sources/{id}/senders/past",
        what: "One sender's Senders below normal warnings of the past year, newest first, the one still up, each with whether the normal is learned from it, the preset the source's senders are judged at, and when it will first be judged and its weekdays told apart, as the source's answer gives them. The area is the source's worker group. Query: field, value.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/areas/{area}/sources/{id}/senders/chart",
        what: "One sender's rows per second from fromMillis to toMillis, and the range it was expected to read, as the source's chart gives them. The area is the source's worker group. Query: field, value, fromMillis, toMillis.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/sources/{id}/senders/mark",
        what: "Mark one of a sender's Senders below normal warnings Normal or Outage, as the source's mark does, with the body's field and value naming the sender. A Senders below normal warning is info once each sender that is still below normal is marked. The area is the source's worker group. No query.",
        body: "{ field: string, value: string, sinceMillis: number, was: 'normal' | 'outage' }",
    },
    Route {
        method: "POST",
        path: "/api/areas/{area}/sources/{id}/mark",
        what: "Mark one of the source's Rows below normal warnings of the past year Normal, so its normal learns from it, or Outage, so it does not. Either turns it into info, in place of any mark before. sinceMillis names the warning by when it began: its fromMillis in the source's past. A time no warning of the past year began at is refused. The area is the source's worker group. No query.",
        body: "{ sinceMillis: number, was: 'normal' | 'outage' }",
    },
    Route {
        method: "PUT",
        path: "/api/areas/{area}/sources/{id}/preset",
        what: "Pick the preset at which the source's rows are judged against their normal (rows, balanced until one is picked), the one at which its senders are judged against theirs (senders, quiet until one is picked), or both; the one not named stays as it was. A faster preset sees a stop sooner and warns on more dips: a stop is seen in about 5 minutes at fast, 15 at sensitive, 20 at balanced and 30 at quiet. The area is the source's worker group. No query.",
        body: "{ rows?: 'fast' | 'sensitive' | 'balanced' | 'quiet', senders?: 'fast' | 'sensitive' | 'balanced' | 'quiet' }",
    },
    Route {
        method: "GET",
        path: "/api/settings/updates",
        what: "Whether this leader looks for a newer smeltr release once a day. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/updates",
        what: "Turn the daily look for a newer smeltr release on or off. No query.",
        body: "{ check: boolean }",
    },
    Route {
        method: "POST",
        path: "/api/settings/updates/check",
        what: "Check for a newer smeltr release now; returns the settings once the check is recorded. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/settings/oidc",
        what: "OIDC sign-in settings (whether a secret is set, and the redirect URI). No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/oidc",
        what: "Set OIDC sign-in; turning it on checks the provider first. No query.",
        body: "{ enabled: boolean, issuer: string, clientId: string, clientSecret?: string (absent keeps, '' removes), groupsClaim?: string (absent keeps, '' = 'groups') }",
    },
    Route {
        method: "GET",
        path: "/api/settings/agent",
        what: "AI agent settings (whether an API key is set). No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/agent",
        what: "Set AI agent provider settings; turning on probes the endpoint. Only a person sets the instructions agents follow and the sites they may read. No query.",
        body: "{ enabled: boolean, provider: 'anthropic'|'openai'|'openai-compatible', endpoint: string, model: string, apiKey?: string (absent keeps, '' removes) }",
    },
    Route {
        method: "GET",
        path: "/api/settings/workers",
        what: "How long a silent ephemeral worker is kept before it is forgotten. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/workers",
        what: "Set how long a silent ephemeral worker is kept. No query.",
        body: "{ ephemeralForgetAfterSeconds: number }",
    },
    Route {
        method: "GET",
        path: "/api/settings/log-levels",
        what: "The levels the fleet keeps its log lines at, and the classes, services and levels an override may name. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/log-levels",
        what: "Set the levels the fleet keeps its log lines at. Replaces all current levels. No query.",
        body: "{ default?: 'error'|'warn'|'info'|'debug'|'trace', overrides?: [{ class?: string, type?: string, service?: string, level: 'error'|'warn'|'info'|'debug'|'trace' }] }",
    },
    Route {
        method: "GET",
        path: "/api/settings/git-remote",
        what: "Git remote settings and sync state (whether a token is set, poll bounds). No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/git-remote",
        what: "Set or clear the git remote the leader follows and pushes to. No query.",
        body: "{ url: string ('' disconnects), user?: string, token?: string (absent keeps, '' removes), pollSeconds: number (0 = manual), approvePushes?: boolean }",
    },
    Route {
        method: "POST",
        path: "/api/settings/git-remote/sync",
        what: "Fetch and follow the remote now; returns the settings. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/settings/alerts",
        what: "The mail server and the alert channels: where each sends, which issues and groups it takes, its mute, \
               and its last failed send. Passwords and secrets only as whether one is stored. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/alerts/mail",
        what: "Set the one mail server email channels send through. No query.",
        body: "{ enabled: boolean, host: string, port: number, encryption: 'startTls'|'tls', from: string, \
               username?: string, password?: string (absent keeps, '' removes) }",
    },
    Route {
        method: "PUT",
        path: "/api/settings/alerts/channels",
        what: "Replace every alert channel; one left out is removed. A new channel has id ''. No query.",
        body: "{ channels: [{ id: string, name: string, kind: { type: 'webhook', url: string, \
               format: 'genericJson'|'slack'|'teams'|'pagerDuty', secretHeader?: string } | { type: 'email', \
               to: string[] }, groups?: string[] (absent = all), includeMessage: boolean, conditions: string[], \
               mutedUntil?: number (epoch ms), secret?: string (absent keeps, '' removes) }] }",
    },
    Route {
        method: "POST",
        path: "/api/settings/alerts/test",
        what: "Send a test to one channel as given, saved or not. No query.",
        body: "one channel, as in PUT /api/settings/alerts/channels",
    },
    Route {
        method: "POST",
        path: "/api/branches/{name}/overwrite",
        what: "Force-push a branch the remote refused, leased on the tips the caller was shown. No query.",
        body: "{ tip: commit, hostTip?: commit | null }",
    },
    Route {
        method: "GET",
        path: "/api/settings/tls/acme",
        what: "Ordering the leader's certificate over ACME: the settings, and what the last order left. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/tls/acme",
        what: "Set ordering the leader's certificate over ACME. No query.",
        body: "{ enabled: boolean, directory: url, contact?: string, names?: string[], challenge: 'tls-alpn-01'|'http-01'|'dns-01', authority?: pem, eabKeyId?: string, eabHmac?: string (absent keeps, '' removes), dnsProvider?: 'cloudflare' (absent keeps), cloudflareToken?: string (absent keeps, '' removes), keyType?: 'p384'|'p256'|'rsa3072' ('p384' if left out) }",
    },
    Route {
        method: "POST",
        path: "/api/settings/tls/acme/order",
        what: "Start ordering the leader's certificate, and serve it once issued; answers at once, and GET /api/settings/tls/acme says the step it is on until it ends. No query.",
        body: "",
    },
    Route {
        method: "GET",
        path: "/api/settings/tls",
        what: "The leader's TLS state: authority, served certificate, whether supplied, any rotation. No query.",
        body: "",
    },
    Route {
        method: "PUT",
        path: "/api/settings/tls",
        what: "Serve a certificate from /api/certificates. No query.",
        body: "{ certificate: string (the certificate's name) }",
    },
    Route {
        method: "POST",
        path: "/api/settings/tls/rotation",
        what: "Start rotating the authority, waiting up to waitHours for workers to hold the new root. No query.",
        body: "{ waitHours: number (1..336), authorityValidityDays?: number, keyType?: 'p384'|'p256'|'rsa3072'|'mldsa87' ('p384' if left out) }",
    },
    Route {
        method: "DELETE",
        path: "/api/settings/tls/rotation",
        what: "Abandon an open authority rotation. No query.",
        body: "{ incoming: string (the open rotation's incoming fingerprint, from /api/settings/tls) }",
    },
    Route {
        method: "POST",
        path: "/api/settings/tls/rotation/cutover",
        what: "Sign under the incoming authority now; workers without it stop verifying. No query.",
        body: "{ incoming: string (the open rotation's incoming fingerprint, from /api/settings/tls) }",
    },
    Route {
        method: "PUT",
        path: "/api/settings/tls/rotation/deadline",
        what: "Move when an open rotation cuts over without waiting for the fleet. No query.",
        body: "{ incoming: string (as for cutover), deadlineMillis: number (after now, no later than the rotation can wait) }",
    },
    // -- secrets --
    Route {
        method: "GET",
        path: "/api/secrets",
        what: "Secret names, custody, versions and where each version is deployed, as `secrets`; never values. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/secrets",
        what: "Create a secret. No query.",
        body: "{ name: string, custody: 'worker-local'|'leader-stored', description?: string, value?: string (required for leader-stored) }",
    },
    Route {
        method: "POST",
        path: "/api/secrets/{name}/versions",
        what: "Store a new version of a secret's value; prunes versions retention no longer keeps. No query.",
        body: "{ value: string }",
    },
    Route {
        method: "DELETE",
        path: "/api/secrets/{name}",
        what: "Delete a secret or a certificate; refused while the deployed bundle or main's head names it, or the leader serves it. No query.",
        body: "",
    },
    Route {
        method: "DELETE",
        path: "/api/secrets/{name}/versions/{version}",
        what: "Forget one version of a secret; refused while it is deployed or on main. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/secrets/{name}/verify",
        what: "Check whether a candidate equals a stored version (5 tries per secret per minute); answers { matches }. No query.",
        body: "{ version: number, candidate: string }",
    },
    Route {
        method: "POST",
        path: "/api/secrets/{name}/references",
        what: "On a branch, point every reference to this secret at one version and open a change. No query.",
        body: "{ version: number, branch: string (not main) }",
    },
    Route {
        method: "GET",
        path: "/api/settings/encryption-key",
        what: "Whether the secrets encryption key is held, missing or mismatched, and which values it cannot open. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/settings/encryption-key/regenerate",
        what: "Write a new secrets encryption key in place of a missing or mismatched one; every value it lists must then be entered again. No query.",
        body: "",
    },
    // -- certificates --
    Route {
        method: "GET",
        path: "/api/certificates",
        what: "Certificates as `certificates`: name, description, versions, the newest version's chain described, and kept (issued or acme) where this leader renews it; never a key. No query.",
        body: "",
    },
    Route {
        method: "POST",
        path: "/api/certificates",
        what: "Add a certificate, either supplied with its private key, or issued by this leader under its own authority for the DNS names and IP addresses given, valid for validityDays (365 if left out) and renewed on its own. No query.",
        body: "{ kind: 'supplied', name: string, description?: string, certificate: pem, privateKey: pem } | { kind: 'issued', name: string, description?: string, names: string[], validityDays?: number, keyType?: 'p384'|'p256'|'rsa3072'|'mldsa87' ('p384' if left out) }",
    },
    Route {
        method: "PUT",
        path: "/api/certificates/{name}",
        what: "Store a new version of a certificate and its private key; where the leader serves it, the version must be one the leader can serve, and it serves it. No query.",
        body: "{ certificate: pem, privateKey: pem }",
    },
];

#[cfg(test)]
/// Gated paths the agent cannot call: its person's conversations, except reading the one it works in; a file upload
/// that is no JSON request; what a person sets for their own agent, which no agent changes; and the instructions its
/// system prompt already holds.
pub const LEFT_OUT: &[(&str, &str)] = &[
    ("POST", "/api/agent/conversations"),
    ("GET", "/api/agent/conversations"),
    ("DELETE", "/api/agent/conversations/{id}"),
    ("POST", "/api/agent/conversations/{id}/messages"),
    ("POST", "/api/agent/conversations/{id}/stop"),
    ("POST", "/api/agent/conversations/{id}/context"),
    ("POST", "/api/areas/{area}/lookups/upload"),
    ("POST", "/api/areas/{area}/imports"),
    ("POST", "/api/areas/{area}/preview/imports"),
    ("PUT", "/api/me/agent-permissions"),
    ("GET", "/api/me/agent-instructions"),
    ("PUT", "/api/me/agent-instructions"),
];

// The routes the sources register, and the list of those that need no session, here to check the catalog against.
// `tests/gate-tests.rs` holds the gate to that list too.
#[cfg(test)]
#[path = "../../../tests/harness/routes.rs"]
mod routes;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// The catalog entry names the hits a search answers with. A string cannot be built from the constant, so this
    /// test holds them together.
    #[test]
    fn the_read_back_route_says_how_many_hits_a_search_gives() {
        let route = CATALOG
            .iter()
            .find(|r| r.path == "/api/agent/conversations/{id}")
            .unwrap();
        let hits = format!("the newest {} hits", crate::leader::api::chat::SEARCH_HITS);
        assert!(route.what.contains(&hits), "{}", route.what);
    }

    /// The routes still registered outside the route list. A route that moves onto the list leaves this one, and no
    /// route is added to this one.
    const NOT_LISTED: &[&str] = &[
        "GET /api/accounts",
        "POST /api/accounts",
        "DELETE /api/accounts/{id}",
        "PATCH /api/accounts/{id}",
        "POST /api/accounts/{id}/keys",
        "DELETE /api/accounts/{id}/keys/{key}",
        "POST /api/accounts/{id}/reset-password",
        "POST /api/accounts/{id}/revoke-sessions",
        "GET /api/agent/conversations",
        "POST /api/agent/conversations",
        "DELETE /api/agent/conversations/{id}",
        "GET /api/agent/conversations/{id}",
        "POST /api/agent/conversations/{id}/context",
        "POST /api/agent/conversations/{id}/messages",
        "POST /api/agent/conversations/{id}/stop",
        "GET /api/agent/models",
        "GET /api/agent/web-page",
        "GET /api/areas/{area}",
        "PUT /api/areas/{area}/destinations",
        "DELETE /api/areas/{area}/files/{*path}",
        "GET /api/areas/{area}/files/{*path}",
        "PUT /api/areas/{area}/files/{*path}",
        "PUT /api/areas/{area}/grok-patterns",
        "POST /api/areas/{area}/imports",
        "PUT /api/areas/{area}/lookups",
        "GET /api/areas/{area}/lookups/columns",
        "GET /api/areas/{area}/lookups/file",
        "GET /api/areas/{area}/lookups/mmdb",
        "POST /api/areas/{area}/lookups/upload",
        "POST /api/areas/{area}/moves",
        "GET /api/areas/{area}/pipeline-callers",
        "GET /api/areas/{area}/pipelines",
        "DELETE /api/areas/{area}/pipelines/{id}",
        "GET /api/areas/{area}/pipelines/{id}/export",
        "GET /api/areas/{area}/pipelines/{id}/export/contents",
        "POST /api/areas/{area}/preview/imports",
        "POST /api/areas/{area}/preview/moves",
        "POST /api/areas/{area}/preview/pipeline",
        "POST /api/areas/{area}/preview/routes",
        "POST /api/areas/{area}/preview/schema-import",
        "GET /api/areas/{area}/samples",
        "POST /api/areas/{area}/samples",
        "DELETE /api/areas/{area}/samples/{id}",
        "GET /api/areas/{area}/samples/{id}",
        "PUT /api/areas/{area}/samples/{id}",
        "PUT /api/areas/{area}/schemas",
        "PUT /api/areas/{area}/sources-and-routes",
        "GET /api/areas/{area}/sources/{id}/chart",
        "POST /api/areas/{area}/sources/{id}/mark",
        "GET /api/areas/{area}/sources/{id}/past",
        "PUT /api/areas/{area}/sources/{id}/preset",
        "POST /api/areas/{area}/sources/{id}/reset-history",
        "GET /api/areas/{area}/sources/{id}/senders",
        "GET /api/areas/{area}/sources/{id}/senders/chart",
        "PUT /api/areas/{area}/sources/{id}/senders/fields",
        "POST /api/areas/{area}/sources/{id}/senders/mark",
        "GET /api/areas/{area}/sources/{id}/senders/past",
        "GET /api/areas/{area}/stats",
        "POST /api/areas/{area}/test-runs",
        "GET /api/areas/{area}/tests",
        "DELETE /api/areas/{area}/tests/{id}",
        "GET /api/areas/{area}/tests/{id}",
        "PUT /api/areas/{area}/tests/{id}",
        "POST /api/areas/{area}/undo",
        "GET /api/areas/{area}/unreadable",
        "GET /api/areas/{area}/{section}/{id}/connections",
        "POST /api/auth/login",
        "GET /api/auth/oidc",
        "GET /api/auth/oidc/callback",
        "GET /api/auth/oidc/start",
        "PUT /api/auth/password",
        "DELETE /api/auth/session",
        "GET /api/auth/session",
        "POST /api/auth/session/activity",
        "DELETE /api/branches/{name}",
        "PATCH /api/branches/{name}",
        "POST /api/branches/{name}/bring-current",
        "POST /api/branches/{name}/close",
        "POST /api/branches/{name}/comments",
        "POST /api/branches/{name}/deploy",
        "GET /api/branches/{name}/diff",
        "POST /api/branches/{name}/open",
        "POST /api/branches/{name}/overwrite",
        "POST /api/branches/{name}/reviews",
        "GET /api/branches/{name}/schema-findings",
        "POST /api/branches/{name}/test-runs",
        "GET /api/branches/{name}/tests",
        "POST /api/branches/{name}/threads/{id}",
        "GET /api/branches/{name}/timeline",
        "POST /api/captures",
        "GET /api/captures/mine",
        "POST /api/captures/paste",
        "DELETE /api/captures/{session}",
        "GET /api/captures/{session}",
        "GET /api/captures/{session}/records",
        "POST /api/captures/{session}/stop",
        "GET /api/certificates",
        "POST /api/certificates",
        "PUT /api/certificates/{name}",
        "GET /api/docs",
        "GET /api/docs/page",
        "POST /api/main/deploy",
        "GET /api/main/diff",
        "GET /api/main/history",
        "GET /api/me/agent-instructions",
        "PUT /api/me/agent-instructions",
        "GET /api/me/agent-permissions",
        "PUT /api/me/agent-permissions",
        "POST /api/preview/certificate",
        "POST /api/preview/format",
        "POST /api/preview/line-breaker",
        "POST /api/preview/onboard",
        "POST /api/preview/schema-export",
        "POST /api/preview/schema-read",
        "GET /api/preview/schema-standards",
        "POST /api/preview/sql",
        "GET /api/roles",
        "DELETE /api/roles/{name}",
        "PUT /api/roles/{name}",
        "GET /api/secrets",
        "POST /api/secrets",
        "DELETE /api/secrets/{name}",
        "POST /api/secrets/{name}/references",
        "POST /api/secrets/{name}/verify",
        "POST /api/secrets/{name}/versions",
        "DELETE /api/secrets/{name}/versions/{version}",
        "GET /api/settings/agent",
        "PUT /api/settings/agent",
        "GET /api/settings/alerts",
        "PUT /api/settings/alerts/channels",
        "PUT /api/settings/alerts/mail",
        "POST /api/settings/alerts/test",
        "GET /api/settings/encryption-key",
        "POST /api/settings/encryption-key/regenerate",
        "GET /api/settings/git-remote",
        "PUT /api/settings/git-remote",
        "POST /api/settings/git-remote/sync",
        "GET /api/settings/log-levels",
        "PUT /api/settings/log-levels",
        "GET /api/settings/oidc",
        "PUT /api/settings/oidc",
        "GET /api/settings/sessions",
        "PUT /api/settings/sessions",
        "GET /api/settings/tls",
        "PUT /api/settings/tls",
        "GET /api/settings/tls/acme",
        "PUT /api/settings/tls/acme",
        "POST /api/settings/tls/acme/order",
        "DELETE /api/settings/tls/rotation",
        "POST /api/settings/tls/rotation",
        "POST /api/settings/tls/rotation/cutover",
        "PUT /api/settings/tls/rotation/deadline",
        "GET /api/settings/updates",
        "PUT /api/settings/updates",
        "POST /api/settings/updates/check",
        "GET /api/settings/workers",
        "PUT /api/settings/workers",
        "GET /api/worker-groups",
        "POST /api/worker-groups",
        "DELETE /api/worker-groups/{id}",
        "PUT /api/worker-groups/{id}",
        "PUT /api/worker-groups/{id}/hue",
    ];

    #[test]
    fn a_new_route_goes_on_the_route_list() {
        let listed = listed_routes();
        let on_the_list = |method: &str, path: &str| listed.iter().any(|route| route.is(method, path));
        let not_listed: BTreeSet<String> = (routes::registered().iter())
            .filter(|(method, path)| !path.starts_with("/api/worker/") && !on_the_list(method, path))
            .map(|(method, path)| format!("{method} {path}"))
            .collect();
        let expected: BTreeSet<String> = NOT_LISTED.iter().map(ToString::to_string).collect();
        let new: Vec<_> = not_listed.difference(&expected).collect();
        assert!(
            new.is_empty(),
            "put these on the route list (`api::listed_routes`): {new:#?}"
        );
        let moved: Vec<_> = expected.difference(&not_listed).collect();
        assert!(moved.is_empty(), "take these out of NOT_LISTED: {moved:#?}");
    }

    #[test]
    fn every_registered_route_is_in_the_catalog_or_left_out() {
        let registered = routes::registered();
        let known = |method: &str, path: &str| {
            CATALOG.iter().any(|r| r.method == method && r.path == path)
                || LEFT_OUT
                    .iter()
                    .chain(routes::SESSIONLESS)
                    .any(|(m, p)| *m == method && *p == path)
        };
        let unknown: Vec<_> = registered.iter().filter(|(m, p)| !known(m, p)).collect();
        assert!(unknown.is_empty(), "neither in the catalog nor left out: {unknown:?}");
        let stale: Vec<_> = CATALOG
            .iter()
            .filter(|r| !registered.iter().any(|(m, p)| m == r.method && p == r.path))
            .map(|r| (r.method, r.path))
            .collect();
        assert!(stale.is_empty(), "in the catalog but registered nowhere: {stale:?}");
    }
}
