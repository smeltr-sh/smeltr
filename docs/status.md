# Smeltr — implementation status

What is built and what is not. [`smeltr-design.md`](smeltr-design.md) says
what must be true; `src/` says how. A row here names an area, says whether
it is built, and lists what is not. Names in parentheses are the design
document's systems.

## By area

### Language and compiler

| area | status |
|---|---|
| Columnar core, compiler, `Code` blocks, inlined functions, tail recursion, `while`, `break`/`continue`, early `return` (Columnar data model, Compiler, Language) | built |
| Trailing commas, shorthand object keys (Language) | built |
| `delete`, `move`, `drop()`, `unroll()`, `try`/`catch`/`finally`, `switch`, braceless `if`, `$ = e`, `Object.assign`; `json`, `kv`, `xml`, `csv`, `grok`, `lookup`, `rest` as functions (Language, Compiler) | built |
| Types: `i64`, `f64`, `variant`, exceptions, function parameter and return types (Language, Compiler) | built |
| The name tree: leaves, objects, unclaimed fields, open and closed objects (Compiler, Language, Columnar data model) | built |
| Stdlib: variadic `push`/`insert`/`concat`/`min`/`max`, `+` on arrays; address functions; Elastic's enrichments (`parseUrl`, `registeredDomain`, `parseUserAgent`, hashes, `communityId`, ...) (Language) | built |
| Bytes are not text: `decode`, `encode`, `toString(bytes, form)`, `parseBytes` (Language, Columnar data model) | built |
| Binary messages: `readInt`, `readFloat`, `readBytes` and `unpack`, which `expr::inline` expands to them (Language, Compiler) | built |
| Binary messages written: `writeInt`, `writeFloat`, `concat` on bytes and `pack`, which `expr::inline` expands to them (Language, Compiler) | built |
| Functions as values: `let`-bound arrows, `map`/`filter` (Language) | built. Not built: a function type annotation, `(x: T) => R`; a function chosen per record, `(c ? f : g)(x)`; a `let`-bound arrow calling itself |
| A key is a key; `splitDots` (Language) | built |
| Compile warnings and formatting (Compiler) | built (`Plan::warnings`, `expr::pretty`, `POST /api/preview/format`). Warnings show in the pipeline editor only; a review or a deploy does not list them |
| CSV column table, `skip` (Config plane) | built |
| Key-value `skip`; a CSV or key-value Parser rebuilding the field it reads, `csvRebuild`, `kvRebuild` (Config plane, Language, Compiler) | built |
| Grok: `.` matches a newline (Runtime stages) | built |
| Lookup: CSV, inline, MMDB; exact, CIDR, regex (Runtime stages) | built; files live in the leader's lookup store as Git LFS pointers |
| Data dictionary: a pipeline's record as an Elasticsearch mapping (Compiler, Runtime stages) | built. Each field maps by its own type. A mapping is per pipeline; an index fed by several is merged by hand |
| Schemas: a bundle's as tables of fields, a pipeline's produces (Config plane) | built (`schema`). A schema is read from JSON Schema, ECS's `fields.csv` or `ecs_flat.yml`, one OCSF class of `ocsf-schema-compiler`'s output cut by depth, requirement and the profiles chosen, or a CSV of fields (`POST /api/preview/schema-read`), or made from one OpenTelemetry signal's records (`schema::otlp`), ECS and OCSF also from a release the leader carries, one of ECS and OCSF 1.10.0 and 1.3.0, the newest unless one is named (`schema::standard`, listed by `GET /api/preview/schema-standards`, replaced by `just schemas-refresh`, adding 3.9 MB to the binary), a field carrying an optional example, and exported as JSON Schema or an Elasticsearch mapping (`POST /api/preview/schema-export`), a field's own Elasticsearch mapping laid over its type's on that export and chosen in the GUI's Elasticsearch view, and imported by a pipeline of the bundle run over an uploaded file, cut by a line breaker (`POST /api/areas/{area}/preview/schema-import`); `docs/examples.md` 9 is an importer. Findings show in the pipeline editor, in review and on the deployed commit, and refuse nothing. The GUI searches fields. The pipeline editor offers the fields of the schemas a pipeline produces, required, recommended and optional, one level at a time in the name boxes and in the Fields menu, which assigns one in an eval step. Not built: a schema's rows edited in place, tables made from a schema, a parser's fields declared from one, Collibra export, a schema read from a table or a stream, a source naming a schema; OpenTelemetry's semantic conventions, an attribute's name, type and requirement under `attributes` and `resource`, which needs a schema field path to name a key holding dots |
| Non-JSON output: Avro, CSV (Scope) | built. Avro (`io::avro`): to Kafka and Event Hubs framed as Confluent frames it, each route's record registered under `<topic>-value`; to object stores and SFTP as container files holding their schema. CSV (`io::csv`): to object stores and SFTP, a column per leaf of the route's record under a header row. Not built: CSV to any other destination; Avro over HTTP or to Splunk; lz4 in a container file, which Avro has no codec for |

### Destinations

| area | status |
|---|---|
| Elasticsearch via the Bulk API, `create` and `index` actions (Runtime stages) | built, on the HTTP destination core (`io::http`) |
| Elasticsearch data streams made from the pipelines that write them (Destinations) | built (`io::elastic_templates`) |
| Splunk HEC: event or raw endpoint, indexer acknowledgement (Runtime stages) | built (`io::splunk`) |
| Event Hubs (`eventHubs`), through its Kafka endpoint (Runtime stages, Config plane, Security) | built, as a Kafka destination signed in with a connection string, a service principal, the host's managed identity or, in an AKS pod, its workload identity. Not built: the managed identities of App Service, Container Apps and Functions, which Azure's instance metadata service does not serve; a live test of Entra sign-in, which the emulator lacks. Compression is none or gzip, which only the Premium and Dedicated tiers take; the emulator refuses gzip, so the live fuzzer checks it only as refused |
| HTTP (`http`) (Runtime stages, Config plane, Secrets boundary) | built (`io::http_post`) |
| Log Analytics workspace (`logAnalytics`), through Azure Monitor's Logs Ingestion API (Runtime stages, Config plane, Security) | built, on the HTTP destination core (`io::http_post`), signed in with Entra as a service principal, the host's managed identity or, in an AKS pod, its workload identity (`io::entra`), with its Destinations page form. Not built: a stream chosen per record; the managed identities of App Service, Container Apps and Functions; a live check in the nightly run (`just check-log-analytics` runs one by hand against a real workspace) |
| Prometheus remote_write 1.0 and 2.0 (`prometheus`) (Runtime stages, Config plane, Secrets boundary) | built (`io::remote_write`). Not built: sharding by series; SigV4 or OAuth sign-in |
| OTLP (`otlp`), logs, metrics or traces over OTLP/HTTP as protobuf (Runtime stages, Config plane, Secrets boundary) | built, on the HTTP destination core (`io::otlp::export`). Not built: gRPC; OTLP/JSON |
| Object stores: S3, GCS, Azure Blob (Runtime stages, Config plane) | built (`io::files`, `io::objects`). A batch sent again after a failure may leave a duplicate object |
| SFTP (`sftp`) (Runtime stages, Config plane, Security) | built, on the object store destinations. A write cut off may leave its hidden temporary file |
| Destination formats: JSON, Parquet, Avro, text, bytes (Runtime stages, Config plane) | built (`Payload`, `io::avro`). A Parquet object holds a variant as a string (a string as itself, any other value as its JSON), or with `variant` `native` as Parquet's variant |
| Tables: Iceberg through a REST catalog, Delta path tables and Unity Catalog external tables (Runtime stages, Config plane, Destinations, Secrets boundary) | built (`io::iceberg`, `io::delta`). An Iceberg table is created at format version 2, or version 3 if specified by `formatVersion`. Iceberg format version 3 tables are written with row lineage, write defaults and the types version 3 adds, and a new column of a `variant` is Iceberg's variant, as it is Delta's in a table with the `variantType` feature. Each Iceberg data commit adds its rows' distinct values to the table's statistics, as theta sketches of its first 100 top-level columns of a primitive type, unless `countDistinctValues` is off; rows the table held before are counted only when a query engine recounts them. A destination's `sortOrder` is the default sort order of its tables, and a pipeline can name another in `__destination.sortOrder`. A table takes its order when Smeltr creates it. With `evolve schema` on, an Iceberg table that never had one takes it later, and so does a Delta table that has none. Files written to a table with a sort order are sorted by that order. A table with two or more sort columns has its rows on a Hilbert curve once compaction has read enough of them. If Smeltr cannot apply the sort order, it logs a warning and writes the file unsorted. Compaction merges small sorted files into sorted file clusters, and merges those again until they are full. It sorts small files that are not in the table's sort order. A Delta table that Smeltr creates with a sort order and no partition columns is a clustered table. A clustered Delta table is sorted by its clustering columns, and compaction leaves the files that another engine clustered as they are. Columns without a comment are given the pipeline's `__destination.columnDescriptions`, or else the field descriptions in its schemas, and a table without one is given its records' `__destination.tableDescription`, unless `evolveSchema` is off. A table partitioned by a transform of several columns is refused, because the Iceberg spec defines no such transform and does not allow a writer to commit with a transform it does not know (https://iceberg.apache.org/spec/#partitioning). A Delta column that the record does not write takes its default if it is a literal. Not built: encrypted tables, which are refused; Delta tables Unity Catalog manages; Delta generated columns, non-literal defaults, invariants, and check constraints (which are refused); a live test against a Databricks workspace; aborting stale multipart uploads under a table |

### Sources

| area | status |
|---|---|
| Kafka, start and stop positions; changing `start` moves the source (Runtime stages, Config plane) | built |
| Avro read into declared fields, none or more, every undeclared top-level field kept as the root's unclaimed: from Kafka and Event Hubs with each writer's schema from a schema registry, from object sources as container files (Runtime stages, Config plane, Compiler) | built (`io::avro`). A container file's values are decoded twice, once to find where each ends. The GUI edits the format, the registry and the fields, and declares the fields from a capture's writer schema (`io::avro::fields_of`). Not built: Protobuf and JSON Schema |
| Event Hubs (`eventHubs`), through its Kafka endpoint (Runtime stages, Config plane, Security) | built, signed in as the destination is |
| SQS/S3 (`s3Sqs`), Queue/Azure Blob (`azureBlobQueue`), Pub/Sub/GCS (`gcsPubSub`) (Runtime stages, Config plane) | built, on the object source core (`io::object_source`). Pub/Sub reports no lag |
| Listing sources: `s3List`, `gcsList`, `azureBlobList`, `sftp` (Runtime stages, Config plane) | built (`io::listing`). Not built: a key `object_store` cannot parse fails every listing of its prefix until renamed; delete and move are not conditional, so a key overwritten between the ETag check and the delete loses its new version; SFTP does not see a file rewritten within the same second at the same size |
| HTTP API (`httpApi`) and Okta System Log (`oktaLogs`) (Runtime stages, Config plane, Secrets boundary) | built, on the API poller core (`io::api`). HTTP API asks with a GET or a POST of a fixed JSON body, and signs in as an app with OAuth client credentials, a secret or a private key, at a token URL or through an OpenID issuer (`io::app_sign_in`). Not built: a live check of Okta System Log in the nightly run (`just check-okta` runs one by hand against a real Okta org) |
| PostgreSQL (`postgres`) (Runtime stages, Config plane, Control plane, Secrets boundary) | built, on the SQL source engine (`io::sql_source`), with its website page. Not built: offering `:last` as a one-click fix, SQL Server and Oracle |
| MySQL and MariaDB (`mysql`) (Runtime stages, Config plane, Control plane, Secrets boundary) | built, on the SQL source engine through its MySQL driver (`io::mysql`), with its source form and its website page |
| Delta (`delta`) (Runtime stages, Config plane, Control plane, Secrets boundary) | built (`io::table_source`, `io::delta::source`), on the object source core, each data file a commit adds a message of its own, with its website page. A table is named by its location or as a Unity Catalog external table. A data file the source cannot read is skipped after five tries. Not built: reading a row group larger than the source can hold; a live test against a Databricks workspace |
| Iceberg (`iceberg`) (Runtime stages, Config plane, Control plane, Secrets boundary) | built (`io::table_source`, `io::iceberg::source`), as the Delta source is, over the catalog, storage and delete files the Iceberg destination reads, with its website page. It reads the main branch of a table of format version 2 or 3, without the rows its delete files and deletion vectors delete. Not built: reading a row group larger than the source can hold; data files with no field ids, such as those a migration registers, which are skipped after five tries; data files in Avro or ORC, which are skipped the same way; data files that an equality delete naming a dropped or nested column applies to, skipped the same way; the rows of commits that main gains when it is moved to a branch, where their sequence numbers are lower than one the source has read; a live test against Glue or S3 Tables |
| HTTP receiver (`httpReceiver`) (Runtime stages, Config plane, Control plane, Security) | built, on the receiver core (`io::receiver`); socket hand-over across runtimes is unix only. What a receiver has not delivered at a stop is saved for its next start (`io::receiver::saved`). A worker's heartbeat names where each receiver it runs listens, and its detail on Status shows it |
| HEC receiver (`hecReceiver`) (Runtime stages, Config plane, Security) | built |
| S2S receiver (`s2sReceiver`) (Runtime stages, Config plane, Security) | built. Not built: heartbeats to the forwarder |
| OTLP receiver (`otlpReceiver`): logs, metrics, traces over HTTP and gRPC (Runtime stages, Config plane, Security) | built |
| Prometheus receiver (`prometheusReceiver`), remote_write 1.0 and 2.0 (Runtime stages, Config plane, Security) | built |
| Socket receiver (`socketReceiver`), TCP, TLS and UDP, framed by lines, a length prefix, a fixed size or syslog's own framing (Runtime stages, Config plane, Security) | built, on the framer the object sources share (`io::framing`); delivery is best-effort, as syslog and the other socket protocols have no acknowledgement. With `syslog` framing the GUI names it a syslog receiver, and format version 2 brings a version 1 `syslogReceiver` to it. Its live fuzzer drives our own misbehaving sender (`tests/live/socket-sender`). Every receiver caps the connections it holds over TCP, closing the one idle longest, if it has idled long enough, when a new one arrives over the cap, with an optional cap per receiver, an optional cap per sender and an optional idle timeout (`io::connections`). The receivers of a worker share one cap, its open-file limit less a reserve, and a worker raises its soft open-file limit to its hard one when it starts, and times out a stalled TLS handshake. The HTTP receivers also time out a request's headers |
| Elasticsearch receiver (`elasticReceiver`), the Bulk API (Runtime stages, Config plane, Security) | built. Not built: `update` and `delete`, the single-document paths such as `/{index}/_doc`, and a `filter_path` that excludes a field or matches part of a name |
| Single-worker sources: assignments and progress (Control plane, Runtime stages) | built (`worker::assigned`, `leader::assignments`) |
| Decoding a source's text encoding, `auto` detection (Columnar data model) | built |
| The record object, `RecordFields`, `SourceMeta` (Runtime stages, Compiler) | built |

### Runtime

| area | status |
|---|---|
| Delivery: routes, exception answers, `Unmatched`/`Unprocessable`/`Refused` (Runtime stages) | built. Not built: a refused credential at a destination writing files or tables, and a failed SASL sign-in at a Kafka destination, stall the destination rather than refusing its records |
| Only transform touches a record (Runtime stages) | not built. A reader reads each record's offset and size. Egress sends record by record on its own thread. Avro and CSV with `otherKeys: each` write each key's column at the destination. Every other destination takes each payload as transform wrote it and only frames it |
| Reader/transform split, `Lane`s (Runtime stages) | built |
| Egress: one thread per destination behind a queue sized to the worker's memory (Runtime stages) | built |
| A destination paced to its link, `runtime::egress::pacing`, each queue to its share of its memory bank (Runtime stages) | built |
| Commit tracker, `runtime/commit.rs` (Runtime stages) | built |
| A worker sized to its memory, `worker::memory::fit` (Runtime stages) | built. Lookup tables are not counted: they are mapped files. The compiled regexes of pipelines, routes and lookup tables are counted, and their caches as the transform threads fill them. |
| `MemoryBudget`, split on refusal (Runtime stages) | built; chunked materialization not built |
| A batch run in slices sized to the CPU's L2, `cpu_cache` (Runtime stages) | built on Linux and Windows |
| Bundle format, `Call`, shared lookup tables (Runtime stages) | built |
| Shared grok patterns (Config plane) | built (`grok-patterns.json`) |
| Kafka client settings, derived sizes, the property passthrough (Control plane) | built |
| Kafka sources share a client (Runtime stages) | built (`io::kafka::Clients`) |
| A worker's zone, handed to connectors that can prefer their own zone (Config plane) | built for Kafka consumers, as their rack, and for Elasticsearch, Splunk HEC, HTTP POST, OTLP and Prometheus destinations, as an address per zone, and for an Elasticsearch destination that sniffs, as the nodes it sends to first |
| A receiver's listen address, from its worker (Config plane) | built |
| A Kafka consumer's static membership, from its worker (Config plane) | built for Kafka; Event Hubs sources join as dynamic members |
| Kafka topic patterns: a topic that starts with `^` (Runtime stages) | built |
| Kafka record time: the time Kafka stamped a record, as `__source.time` (Runtime stages) | built |
| Authenticating to sources and destinations (Control plane) | Kafka built (TLS, SASL/PLAIN, SASL/SCRAM, OAuth/OIDC, Kerberos/GSSAPI); Elasticsearch `auth` only |
| Self-observability: `Metrics` source, logs to the console, the leader and a `smeltr logs` source (Observability) | built |
| The leader's warnings as Prometheus scrapes them: `GET /api/metrics`, a key account's key letting a scraper in (Control plane, Security) | built (`leader::warnings::as_metrics`) |
| Alert channels: a webhook (Generic JSON, Slack, Teams, PagerDuty) or an email through one mail server, each taking the issues ticked for it and muted until a time; a channel that fails is its own warning (Control plane, Security) | built (`leader::alerts`, Admin → System → Alerts) |
| A worker's metrics endpoint: `GET /metrics` in Prometheus's text format, with optional TLS, client certificates and basic auth (Observability, Security) | built (`worker::metrics_endpoint`, `metrics::exposition`). Not built: the leader listing workers for Prometheus's HTTP service discovery |

### Control plane

| area | status |
|---|---|
| Worker groups, registry, heartbeat, `/api/workers`, Cluster page (Control plane) | built; the Cluster page is not the Status area `gui-design.md` describes. Windows does not read a container's job-object limit |
| A default worker group (Control plane) | built |
| Worker↔leader authentication, TLS, enrollment codes, authority rotation for every certificate source (Security) | built |
| A certificate ordered from a certificate authority over ACME and renewed (Security) | built: TLS-ALPN-01, HTTP-01, and DNS-01 through Cloudflare |
| One list of certificates beside the secrets, the leader serving straight from it (Security) | built (`leader::newest_certificate`, `/api/certificates`, `tls::serve`), and a connector names a certificate from it by name; workers present its newest version and restart on a new one. The leader issues entries under its own authority and renews them unattended (`leader::renew_issued`), each ACME order is a version of the `acme` entry (`acme::list`), a start that cannot serve the chosen version serves the leader's own (`tls::unserved`), and the leader's own certificate is the issued entry `leader` (`tls::own_entry`) |
| Config distribution (Control plane) | built, in-process: the leader serves, packs and pushes its repository with no `git` installed |
| One repository, one `main`, a subtree per group and `shared/` (Control plane) | built |
| Upgrades (Upgrades) | built. Not built: config file converters (there is one `system.json` version), the *Upgrade config files* action, and a supported floor |
| Damaged stores (Upgrades) | built. Not built: a copy taken while the leader runs, and rebuilding `config.git` from the host or a worker's clone |
| Worker recovery: a supervisor, the deployment in a child process (Control plane) | built. Not built: terminating a candidate that hangs during preparation |
| Worker process and offline behavior (Control plane) | built |
| The deployed pointer is what the fleet runs; rollback holds (Control plane) | built |
| Following a git remote (Config plane) | built (`leader::remote`) |
| Worker restart, shut down and remove (Control plane, S2) | built |
| All-in-one deployment (Control plane) | built |
| Branches, review, deploy, rollback (Config plane) | built, API and GUI |
| Blast radius: an editor's connections (A5, `gui-design.md`, Connections) | built (`config_file::Links`, `leader::connections`) |
| GUI pipeline editing with sample data (Control plane) | built |
| Samples and tests as bundle files (Config plane) | built |
| Moving a pipeline between leaders (Config plane) | built: export (`config_file::export`, `GET /api/areas/{area}/pipelines/{id}/export`) and import (`config_file::Objects`, `POST /api/areas/{area}/imports`), both from the pipelines list |
| Capture at a source and at a destination, and of a receiver as sent; route preview (Captures, Runtime stages) | built (`io::raw`); a capture's records download as NDJSON. A reachability check is not built |
| Routing what arrives (`gui-design.md`, Routing what arrives) | built: the map's tags and panel, the Routes page's new route, and the workspace's capture with its parser proposed (`leader::onboard`). A line of a format with no whole-line Grok pattern is not proposed |
| Warnings (Control plane, Normal detection) | built (`leader::warnings`), with info entries and the warning on a source's volume against its normal at four widths of records, learned from days of its kind where its weekdays differ, and, for a source too sparse for those, by how long it goes without a record, the gap (`leader::throughput`); an editor marks that warning Normal or Outage (either turns it into info), resets the source's history, or picks the preset the source, or its senders, is judged at (`leader::marks`); and the warning on a source's senders below their own normal, each watched sender judged at the same widths (`leader::senders`), with the source's Senders tab on the Map. |
| A newer release (Upgrades) | built (`leader::updates`, through smeltr.sh's `website/worker`), an info entry and Admin -> System -> General |
| Metrics history (Control plane, E2) | built: any stored metric over a window, narrowed, split by a label, per second or in totals (`leader::query`, `GET /api/series`), on the Status chart and Status → Metrics, which draws several metrics on one chart (a second unit on a right-hand axis) and which the agent links to; a link on its own line in an answer draws that chart in the reply |
| Streams: what each Parser produces and what arrives unmatched, summed on the leader (Observability) | built, `GET /api/streams`, which the map, the pipeline editor's declared fields and the drift warnings (`leader::warnings`) read. Retention in `leader::series` |
| Streams: senders, each value of each string field delivered and of the stream key, counted on every batch (Observability) | built (`runtime::streams::SenderTally`), summed by the leader for each five-minute bucket and kept as a day row per field and value, which for a watched value holds its records in each bucket (`leader::senders`) |
| Lag (Control plane, E6) | built |
| The map (Control plane) | built (`leader::map`), stacks included |
| The GUI from a phone to a 4K display; four text registers (Control plane) | built |
| A lookup path relative to its bundle (Config plane) | built |
| Credentials in the leader store, by name and version (Secrets boundary) | built |
| The secrets encryption key: written at first start, a failure while it is missing or does not fit, regenerated on Admin → Secrets → Encryption key (Secrets boundary) | built (`leader::secrets`, `Store::key_standing`) |
| Identity: local, OIDC and key accounts, roles per area (Security) | built. File permissions on `leader.db` are set on unix only; on Windows they are whatever the data directory inherits |
| The AI agent as a principal: a person's agent permissions (AI agent, Security) | built: agent permissions and the gate's judgment of an agent's requests (`access::AgentPermissions`, `access::ByAgent`), and their screen: My agent from a person's name. The instructions an agent follows, the administrator's for every agent and a person's for their own (`agent::Instructions`), end its system prompt. Web page reading: agents may read pages on sites an administrator lists (`leader::web`). The model endpoint: Admin → System → AI agents turns them on, and the leader's one client speaks Anthropic's Messages API, OpenAI's Responses API and OpenAI-compatible Chat Completions (`leader::model`). The agent: a person's conversations with it over `/api/agent/conversations`, each turn's calls sent through the gate to the routes its catalog names, and a conversation deleted once nobody has added to it for the days set (`leader::agent`), and the Agent page, where a person talks to it and sees each request it made, and its answer as the model writes it. Each message carries the page the person sent it from, which the model reads ahead of it and the conversation shows beside it (`model::Page`). Past three quarters of the model's context, which an administrator sets and Anthropic's Models API fills in, a summary stands in for a conversation's older turns: OpenAI's compaction; Anthropic's, which pauses to hand its summary back; or, for a model that writes none, one the leader asks it for. A summary from Anthropic or the leader is kept as a fresh start, follows one template, and keeps the last answer before it as it was. Each message may pick any model the stored key reaches and an effort, which its answer keeps and the conversation carries on with (`/api/agent/models`); OpenAI's requests carry the conversation as their cache key and a hash of the person as their safety identifier. A circle beside the model shows how full the context is, and from it a person summarizes the conversation now or clears it: the model reads on from that summary, or from nothing, while the page still shows it all. The agent reads back the turns that a summary stands in for, by a range of turns or a search, from the one conversation it works in (`api::chat::read`). The conversation also opens in a panel along the bottom of any page, from Agent in the top bar, and the panel links to the Agent page. The user docs this build shipped with, as Markdown, searched and read by section over `/api/docs` (`leader::docs`, embedded from the website's build) |
| Docs panel (`gui-design.md`, Docs) | built: `DocsPanel.svelte`, over `/api/docs/page`, which the website demo's service answers too, and the website's Pagefind index, which the leader serves at `/pagefind/` (`api::assets`) |
| Key accounts: an account a script calls the operator API as, with its keys (Security) | built: `AuthSource::Key` and its keys, kept by their hash (`Store::api_key_by_hash`), each to expire after the days asked, a default number of them, or never, a warning before one expires (`warnings::api_key_expiring`), and the gate's Bearer path, which refuses a revoked or expired key and logs a warning that names it (`gate::key_account_of`) |
| License page (Control plane) | built: Admin → System → License states who must buy a license; no feature needs one |
| Release | built, and on Windows a service. Not built: public downloads of the archives, an MSI, code signing |

## Known gaps against the architecture

### API

The API's contract (`api.md`) is ahead of its routes. Not built:

- `/api/worker/enroll` answering the envelope at its status.

### Control plane

`main` is reconciled with, not owned (Runtime stages): a deployed commit
smeltr did not make is not detected.

**Deleting a group does not look at its workers** (S3). Once the delete
deploys, a worker still serving the group runs nothing and heartbeats with a
`groupNotDeployed` warning until it is moved or shut down. Refusing the
deploy while the group has live workers would close it.

**An enrollment code does not carry the leader's address.** The Workers page
fills one in from where the browser reached the leader. A leader reached over
a bastion offers an address its workers cannot use.

### Worker recovery

- **A non-worker leader keeps its own logs only in its own store.** Nothing ships them anywhere else: no syslog emitter, and no worker to run a smeltr logs source.
- **A tree confirmed dead by its pipe's end-of-file assumes every member still holds that pipe.** A descendant that closed its copy before wedging is not waited on, so `kill_and_confirm` can report a tree gone while it remains. No runtime spawns a descendant today.
- **A capture invitation can be routed to a runtime about to be replaced.** `route_invitations` acts before the same beat's redeploy decision, so a capture racing a redeploy can be lost.
- **A runtime releases a capture session once it writes the report to its own pipe, not once the leader has it,** so a slow upload can see the session re-admitted and re-captured. Closing it needs an acknowledgment frame back from the supervisor.
- **A heartbeat's state has no share of the body limit.** Each part of a window does, and counters past theirs spread over beats, but a beat's state -- its threads, their gauges and facts -- grows with the sources and destinations deployed, which have no ceiling.
- **Capture sessions are retained without a cap; only the outbox (`CAPTURES_WAITING`) is capped.**
- **The deployment warning's grace does not cover the stop it waits through.** The stop and startup budgets add up to exactly `NOT_DEPLOYING_AFTER_MS`, leaving no slack.
- **A capture with a start other than the latest can hold a record twice.** Workers join its consumer group a beat apart, and nothing commits, so a partition the rebalance moves is read again from the start. The leader does not drop a record two workers sent.
- **A queued capture invitation can be served while the worker cannot reach its leader.**
- **An offline stop is not queued while a runtime is starting.**
- **Outside Linux, a supervisor can spawn a replacement binary,** so a rollback to a build that does not read `SMELTR_RUNTIME_CHILD` times out without explanation.

### Runtime and compiler

- **Chunked materialization is not built.** `MemoryBudget`'s split stops at a single record.
- **Some memory parts report no fill:** a Kafka client's queue, which only librdkafka's statistics measure, and a destination's senders, whose size is an estimate.
- An `if` step compiles from `Step::If` rather than lowering to a code `if`.
- **Unroll's output is not bounded at hand-over.** One poll's records can fan out without bound, and a turn's whole output for a destination is handed over in one call; only `MemoryBudget` bounds it.
- **Writes of one `_id` are not ordered.** Two versions of one `_id`, in one batch or in two, can land in either order: a batch can go out as several requests, and an item the cluster asks for again is sent again alone.
- **Elasticsearch: not attempted.** Creating a plain index, removing a template, `update`/`upsert` actions, OpenSearch-specific behavior.
- **A decode exception is not counted:** `GuessedEncoding` and `InvalidUtf8` mark the record, but no counter rates them per source.
- **Mutual recursion and escaping closures** (Language) are outside the language.
- **Scaling past one bundle** (Scope): nothing tells an operator a source is a consumer group rather than a topic.
- **Browser tests reach only what a user story names,** and none reads Kafka or Elasticsearch.
- **The functions that read an array's elements take an array of scalars** (Language). `includes`, `indexOf`, `lastIndexOf`, `sort` and `join` refuse an array of variants, of arrays or of objects.
- **A typed source's NaN or infinity reaches the language.** The language's `f64` holds neither, but Avro, Postgres, MySQL and the OTLP and Prometheus receivers write one into an `f64` field as it is (`values::column`, `otlp::columns`), so a field `x` holds it while `x + 0` is null with an exception. A source that reads text refuses it.
- **A guarded write of null under a key keeps the key's plain value** (Language). `if (g) { o.j.z = n; }`, where `n` is null and the record holds `j: 7`, leaves `o.j` at 7 on the records the `if` takes. The same write outside an `if` or a loop removes `j`.

### GUI

- **A finished capture names neither its source nor its filter.**
- **A finished capture's workers stay "filling"** (`AddSampleDialog.svelte`) until the capture is saved or discarded.
- **A capture open when a batch blocks holds its blocking records twice:** once as read, and once as held, with why.
- **A capture of a blocked source shows only the records that blocked first:** a batch stops at the first slice and route that blocks, so records a later one would have blocked are not shown.
- **A capture of original records can leave out a refused record.** A delivery unit keeps no source records when they would make it too large for its destination's account. A row that a destination writing files has taken, and is given again after a failed commit, has none either.
- **A capture of a source blocked by `Unmatched` or an exception can show too many records.** When one record of a request blocks, every record of that request is shown, each with the reason of the record that blocked.
- **A record a destination refused and keeps names no route** in a capture at it: egress knows the record, not the route that sent it.
- **A capture of a blocked source shows part of what the source keeps in memory:** up to one batch (from Kafka, up to 256 records for each transform thread), as it stands when the capture reaches the source. It leaves out what the source is reading ahead: the rest of an object, the next database page. A source that gave its memory back to other sources has nothing left to show, and a Logs or Metrics source shows only the batches it already handed over.
- **A capture open when its source's block ends can show a record twice:** once as it waited in the source's memory, and once as the source hands it over. A capture of a source that waits for a destination can also show a record twice, when a batch it was shown is handed over in parts and the rest waits again.
- **A captured record shows only its start,** so for syslog the text a filter matched is not visible.
- **A capture as sent of an OTLP receiver shows what arrives at its port for every signal,** since a read is not yet an export of any one.
- **Two routes from one source to one pipeline are told apart only by their order** (`LoadedSystem::route_name`):
  Route preview and every message call them `(1)` and `(2)`, so deleting the first renames the second.
- **History clips its last column at a 1440 px window.**
- **A worker's id is `hostname-pid-nanos`** (`worker::enroll::generate_worker_id`). No setting names a worker.
- **A leader started without a worker still seeds a worker group,** which a fleet that names its own groups carries empty until someone deletes it.
- The fold chevron (`ChevronIcon.svelte`) and other transitions do not respect the user's reduced motion preference.
