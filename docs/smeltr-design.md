# Smeltr — Design Document

A Rust stream-processing engine. Kafka in, Kafka or Elasticsearch out, JSON
records, no state between records. This document states the whole and how
its systems join; each system has a file of its own under
[`architecture/`](architecture/). What is built lives in
[`status.md`](status.md); why each shape was chosen lives in the review
documents beside it.

## The whole

Smeltr is two tiers. A **worker** moves data: it reads batches from a source,
runs each through the pipelines its routes select, delivers the results and
records progress once every destination has acknowledged them. A **leader**
holds everything that is not moving data: the git repository every
configuration lives in, the people who change it, the credentials workers
need, and a picture of the fleet assembled from what workers report. Workers
pull from the leader and never the reverse. Configuration is a directory of
files committed to `main`; a deploy points the fleet at one commit of `main`'s
history, and a worker runs exactly one at a time.

```text
  people ── GUI ──►  leader                          worker
                     repository: deployed  ◄─ fetch ─┤
                     store: credentials    ─ secrets ►│
                     registry: the fleet   ◄─ heartbeat ┘

  source ──► reader ──► transform ──► egress ──► destination
                └────── commit ◄──── acknowledgments ──┘
```

Fifteen systems make this up. Six live inside a worker, six describe how work
reaches it, three cross both tiers. [Definitions](definitions.md) gives the
one name each thing in the data path goes by.

| system | governs |
|---|---|
| **Inside a worker** | |
| [Language](architecture/language.md) | what a pipeline means: names, types, null, declarations and the expression language |
| [Columnar data model](architecture/columnar-data-model.md) | what a record is in memory: batches, columns, and the rules a step obeys |
| [Compiler](architecture/compiler.md) | turning declared configuration into executable instructions |
| [Runtime stages](architecture/runtime-stages.md) | source, reader, transform, egress, destination: what each touches and how it scales |
| [Exception taxonomy](architecture/exception-taxonomy.md) | what a stage does when a record or a batch goes wrong |
| [Destinations](architecture/destinations.md) | what a destination does besides sending: the tables it maintains and the data streams it creates |
| **How work arrives** | |
| [Control plane](architecture/control-plane.md) | what a worker is running and when it changes |
| [Config plane](architecture/config-plane.md) | the bundle, its validation, the schemas its records are held to, and how a change becomes a commit on `main` |
| [Security](architecture/security.md) | trust between worker and leader, people and their access, credentials, and the cryptography under them |
| [API](architecture/api.md) | the routes the leader answers, who may call each, and the shape of an answer |
| [AI agent](architecture/ai-agent.md) | what a person's agent may do for them: its permissions, its instructions and what it reaches |
| [Upgrades](architecture/upgrades.md) | what one build reads of what another wrote, and what a damaged store costs |
| **Cross-cutting** | |
| [Observability](architecture/observability.md) | the metrics registry and the cursors that read it, logs, and what each source's streams look like |
| [Captures](architecture/captures.md) | the records a worker copies for the leader, to preview a change over |
| [Normal detection](architecture/normal-detection.md) | how many records each source and sender normally reads, and when reading fewer warns |

A system nests inside another when it has no meaning without it: the failure
taxonomy needs stages for things to fail in, the secrets boundary needs a
bundle to keep secrets out of. The config plane is a peer of the control
plane: a bundle holds with no leader present, and the control plane owns only
which commit runs where. Observability is a peer of both, one registry read by
the heartbeat, by a smeltr metrics source and by a worker's metrics endpoint.

**One invariant holds across every system: a bundle names a credential and
never carries one.** Everything else here is the current shape and may be
redesigned.

## Seams

Each system's file ends with its seams: what it takes from the others and
what it hands them.

```mermaid
flowchart LR
  config[Config plane] -- resolved topology --> compiler[Compiler]
  language[Language] -- what a pipeline means --> compiler
  data[Columnar data model] -- column slots --> compiler
  compiler -- one plan per pipeline --> runtime[Runtime stages]
  data -- batches --> runtime
  exceptions[Exception taxonomy] -- what a bad record or batch becomes --> runtime
  runtime -- every stage records --> observability[Observability]
  config -- a commit on main --> control[Control plane]
  control -- starts and stops --> runtime
  observability -- the heartbeat --> control
  security[Security] -- what a bundle may hold --> config
  security -- tokens, roots, credentials --> control
  control -- which worker maintains a table --> destinations[Destinations]
  control -- the invitation --> captures[Captures]
  observability -- what each source and sender read --> normal[Normal detection]
  normal -- below-normal warnings --> control
  upgrades[Upgrades] -- which leader's deployments a worker takes --> control
  security -- the gate, on every agent request --> agent[AI agent]
  control -- the leader keeps its conversations --> agent
```

---

## Scope

### In v1

Sources: Kafka and Azure Event Hubs through its Kafka endpoint, their payloads as they arrived or Avro read with a schema registry's schema, the objects S3 announces on an SQS queue, the blobs Event
Grid announces on an Azure Storage queue, the objects Cloud Storage announces
on a Pub/Sub subscription, the objects under a prefix of an S3 bucket, a Cloud
Storage bucket, an Azure container or a directory on an SFTP server found by listing it, what an API answers a GET
or a POST of a fixed body with, asked on a timer, an Okta org's System Log, the rows of a Delta or Iceberg table and of each commit to it, what senders POST to a port every worker of a group listens on, what Splunk HEC clients send to one, what
Prometheus sends over remote_write to one, what
Elasticsearch clients send to one's Bulk API, smeltr metrics and smeltr logs; an object source's objects as lines, events, whole objects or Avro container files. Destinations:
Kafka and Azure Event Hubs through its Kafka endpoint, writing Avro under a schema registry's schema or as other destinations write; Elasticsearch via the Bulk API and Splunk via its HTTP Event
Collector, the destinations that refuse records rather than being
unreachable; any service taking a POST of NDJSON, a JSON array or one record per request, with the headers it asks
for; Prometheus and any store taking its remote_write; any OpenTelemetry Collector or other service taking OTLP/HTTP, one signal each; a Log Analytics workspace, through a data collection rule; S3, Google Cloud Storage, Azure Blob Storage and a directory on an SFTP server, as NDJSON, JSON, text, the bytes as they arrived, Parquet or Avro, one file per prefix across batches. Functions: Call, Code, Comment, Drop,
Eval, Lookup, Parser, Remove, Rename, Unroll. Parsers: JSON, XML, CSV, key-value, Grok.
Schemas a pipeline's records are held to, read from JSON Schema, ECS, an OCSF
class or a CSV of fields, written as JSON Schema or an Elasticsearch mapping,
or imported by a pipeline; a record that does not fit is a finding and
refuses nothing. Multiple routes per source. At-least-once delivery, metrics excepted, and a
receiver that answers requests on receipt, as one does unless set to answer
after delivery: a worker that crashes loses what it answered and had not yet
delivered, and one whose destination is down may drop it when others need the memory. JSON
output.

### Out of scope, permanently

Stateless is a hard boundary: no record's handling depends on another's. It
forecloses aggregation, suppression, deduplication and stateful sampling, and
buys no record state to store, no rebalance migration and trivially parallel
workers. What a source has delivered is progress, not record state: Kafka
keeps its offsets, and the leader keeps a single-worker source's.

### Deferred

Mask/redact, flatten/unflatten, non-JSON output. How
a destination renders a `datetime` and a `duration`: RFC 3339 or an epoch, a
count in seconds, micros or nanos, chosen per destination rather than fixed at
ISO 8601 and micros.

Learning a schema is the leader's, never a worker's: a worker reports what a
batch contained and forgets it (Observability, Streams), and the leader
accumulates. What it proposes from that -- declarations, drift, a new
stream's pipeline -- is authoring, reviewed before it runs anywhere. What a
worker makes of a record depends on that record and its pipeline alone. A
parser may remember the order keys came in, to find the next key sooner; that
changes how fast it parses, never what it makes.
