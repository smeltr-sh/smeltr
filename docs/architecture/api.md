# API

The leader answers three families of HTTP routes, all under `/api/` but the
ACME challenge, told apart by the credential a caller holds. Workers call under
`/api/worker/` with the token they enrolled for. People, through the GUI and
their AI agent, and scripts with a key call the rest of `/api/` as operators. A
few routes are public: a caller needs some of them to get a credential in the
first place, and the docs and the health check reveal nothing secret. The gate
judges an operator request from its method and path alone, against one table of
what each route needs, before any handler reads it. Every JSON answer of an
operator or public route has one shape, and its status says whether it
succeeded. What the API answers never holds a secret's value.

```mermaid
flowchart LR
  worker[Worker] -- Bearer token --> wgate{the worker's token} --> w["/api/worker/"]
  person[Person: GUI, agent] -- session cookie --> o["/api/, outside /api/worker/"]
  script[Script: key account] -- Bearer token --> o
  anyone[Anyone] --> public["public routes, outside /api/worker/"]
  o --> gate{the gate: what the route needs}
  public --> gate
  gate --> handler[handler]
```

## Families

**Public.** `/api/worker/enroll`, `/api/worker/authority`, `/api/auth/login`,
`/api/auth/oidc/*` and the ACME challenge,
`/.well-known/acme-challenge/{token}`, are how a caller gets a credential or
what it needs to trust one. `/api/docs*` is the user docs. `/api/health` reports
the leader's version and whether it can read its store. None of these return
anything a stranger shouldn't see.

The gate also lets through the routes that read, renew and end a session and
the one that changes a password. Each reads the session itself, so a person
who must choose a new password can still do that and sign out.

**Worker.** Every other route under `/api/worker/`, judged by the worker's
Bearer token from enrollment. These messages cross builds, so they follow the
rule for messages between builds
([upgrades.md](upgrades.md)): they only grow, added fields
are optional, and any field a reader doesn't recognize is ignored. They carry no
envelope: a failure is a status, with at most a line of text.

**Operator.** Everything else under `/api/`, outside `/api/worker/`. A person
calls with a session cookie, and an unsafe method also carries a matching
Origin and the CSRF header. A key account calls with one of its keys as a
Bearer token, and no request carries both a key and a session cookie.

## Who may call what

A person holds one of three levels in each area (viewer, editor, deployer), or
is an administrator ([security.md](security.md), Identity and access). Each
operator route needs one of:

- a level in the area its path names
- a level in at least one area
- a level in every area a change touches
- any account
- an administrator

The gate decides the need from the method and path alone, against one table.
The same table names the public routes, which the gate lets through without a
credential, and a route the table does not name is for administrators. For a
route whose area is in its body or its change, the gate asks for the level in
at least one area, and the handler checks the rest once it knows the area.

## How large a body may be

Each route has a limit on the body it takes:

- An operator's request may carry a large body, such as a bundle edited as
  JSON.
- A route that takes a file, such as a lookup file or an export to import,
  sets a larger limit of its own.
- A worker's heartbeat and its capture report each have a limit of their own.
- Sign-in, enrollment, a worker's git fetch and the routes for certificates
  keep a small limit.

The gate refuses a caller it does not know before it reads the body, so only a
known caller can make the leader hold a large body. The cost is memory: a
route that takes JSON reads its whole body before it answers, and parsing JSON
holds several times that, so any account, a viewer's included, can make the
leader hold gigabytes for as long as its requests run.

A request on any route is refused once its body pauses for a set time. The
limit is on each pause, not on the whole body, so a large upload over a slow
link finishes. The cost is that a client that keeps sending a little at a time
is not cut off.

## The answer

Every JSON route of the operator and public families answers
`{ok, errors[], ...fields}`. `ok` repeats the status: a 2xx answers `true`, a
4xx or 5xx `false`, and no failure is answered at 200. A refusal has the route's
own fields only when they tell the caller something, such as the two commits of
a save that conflicts. On a 2xx, `errors` holds warnings. The gate, a body that
cannot be parsed, a wrong method and an unknown path answer the same shape.

| status | means |
|---|---|
| 400 | the request could not be read |
| 401 | no session or key |
| 403 | not allowed, for any reason |
| 404 | no such route or thing |
| 405 | wrong method |
| 409 | the state refuses it: a stale base, a name that exists, another build running |
| 413 | too large |
| 415 | the request does not say it is JSON (`Content-Type: application/json`) |
| 422 | understood, and refused by validation |
| 429 | throttled; `Retry-After` says when to ask again |
| 500 | the leader's fault |
| 502 | a service the leader asked failed |
| 503 | try later |

An operator request whose body has a field the leader does not know is refused
with 422, so a misspelled field is not silently ignored. Two parts of a body are
exceptions: the rows and columns of a sample, and the page a message to an AI
agent was sent from. Workers and stored conversations use these types too, so
the types must accept a field from another build.

An operator request whose query has a parameter that its route does not take is
refused with 400. A public route ignores such a parameter, because an identity
provider or a health check may add one of its own.

Some routes answer something other than JSON:

- Under `/api/worker/`: the authority's PEM, a lookup file, the ledger stream
  and the git repository. A failure there is a status with no envelope.
- Of an operator's routes: a pipeline's export, which is a zip, and the
  warnings as Prometheus metrics. A failure there has the envelope.

An answer may add fields. Every answer under `/api/` is `Cache-Control:
no-store`. A refusal under `/api/` is logged by the layer that shapes it,
whether or not the route said anything where it failed.

## Names

A resource is a plural noun with its id in the path. An area's resources live
under `/api/areas/{area}/`. A branch is `?branch=` and a commit `?at=`: both
modify what a route reads or writes rather than name a resource of their own.
Fields are camelCase.

| method | does |
|---|---|
| GET | reads |
| PUT | replaces whole |
| PATCH | changes the fields it names |
| DELETE | removes |
| POST | creates, acts, or reads with a body |

An action that is none of these is `POST /resource/{id}/<verb>`. A list that
grows without bound takes `limit` and a cursor.

## The route list

Each route under `/api/`, outside `/api/worker/`, is one entry on the route
list: its method and path, what it does, and its handler. The router, the AI
agent's catalog and the website's API reference are all made from that entry.
The catalog leaves out the uploads, and what is not the agent's to call, such
as signing in. What the route takes and answers is read from its handler's
types, and who may call it from the gate's table.

The entry also names the statuses the route refuses with and the causes of
each, apart from those that follow from who may call it and from its path,
query and body. The leader adds those. 500 and 503 are not listed, because any
route can answer them. In a build with debug assertions, an answer whose status
is not listed becomes a 500 that names the route and the status, so a test that
gets one fails. The cost is that a missing status goes unnoticed until a test
gets it.

A test calls every listed route on a running leader and checks what it takes and
answers against that description.

Cutting a release records the whole API reference and its OpenAPI file in the
repository. The website offers both for every recorded release and opens the
reference on the newest, so script authors can check the API for the release
they run. The cost is one copy of both for each release.

## Compatibility

The GUI and the agent ship in the binary and meet no other build, so they move
with it. A script outside it does not, so within a major no field leaves
a request or an answer of the operator API, and a field added is optional.

## Secrets and files

The API answers no secret's value, sends no
[sealed credential](security.md#secrets-boundary) anywhere, and answers a worker
only files inside the repository.

## Seams

[Security](security.md) decides who holds which level where; this decides how a
route asks for one. The [control plane](control-plane.md) owns what the worker
family's messages mean; this names where they go.
