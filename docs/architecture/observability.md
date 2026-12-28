# Observability

A system of the [design document](../smeltr-design.md).

A process keeps two accounts of itself: metrics, in one registry, and logs, in
one buffer. A worker's runtime keeps a third, streams: what it saw of its data.
The heartbeat carries all three to the leader, and a bundle can route the first
two through a pipeline to any destination.

```mermaid
flowchart LR
  T[a process's threads] --> R[registry]
  T --> B[log buffer]
  TT[a runtime's transform threads] --> A[streams]
  R -- heartbeat --> L[leader]
  B -- heartbeat --> L
  A -- heartbeat --> L
  R --> MS[metrics source] --> P[a pipeline]
  B --> LS[logs source] --> P
  R --> ME[metrics endpoint]
  B --> C[console]
```

## Metrics

Every thread records counters and gauges into one registry per process.

- A counter sums. It holds a whole number, or a float where its total is not
  one, such as seconds spent.
- A gauge keeps the last write.
- A sample is a name plus a label set, recorded once per batch and never
  threaded through kernels.

A metric is named by the Prometheus standard, so every consumer reads the
name it was recorded under: a counter's name ends in _total, and a quantity
is in its base unit, seconds or bytes, named last before that, as in
`smeltr_tick_poll_seconds_total`. Whatever only goes up is a counter.

### Who reads the registry

Three consumers read it, for three audiences:

- The heartbeat carries metrics to the leader for the live view of the fleet.
- A **smeltr metrics source** turns the registry into ordinary records that
  route through a pipeline to a real destination like any other data.
- A worker's **metrics endpoint** answers a Prometheus scrape with every
  counter's total and every gauge's current value.

Consumers do not share a read position. Each reads through a **cursor** of
its own, and sees what accumulated past it:

- The heartbeat's cursor moves once the leader has answered the heartbeat.
- A metrics source's cursor moves when a batch takes the counts. If the batch
  is given up, the source adds its counts to a later batch.

Either way, a failed delivery leaves the counts pending.

A scrape reads totals, beside every cursor rather than through one, and
Prometheus takes the differences itself.

A counter that did not move reports 0, so every reader tells an idle
subject from a silent process: only a process that stopped reporting
leaves a gap, and a subject reports before its first record.

A metrics source remembers the counts each batch carried until the batch
commits. When a destination [gives up a batch](runtime-stages.md#giving-memory-back),
a later bucket carries its counts. The cost is that a destination that already
took the batch, whole or in part, gets those counts twice. A gauge's old value
is not sent again: each bucket carries the current one.

Metrics are the one place smeltr trades durability for simplicity. Counts not
yet delivered are lost when their process ends, because its registry ends with
it. A heartbeat past the leader's limit is dropped with its counts.

The metrics pipeline's own activity increments the registry, bounded because
draining is timer-driven.

## A worker's two registries

A worker is two processes, each with a registry of its own: the supervisor's
lives as long as the worker, a runtime's as long as its deployment. The leader
hears every series once, from the process that wrote it.

- A metrics source runs in the runtime and reads the whole worker, because the
  supervisor mirrors its registry to the runtime once a heartbeat.
- The metrics endpoint runs in the supervisor, which outlives every runtime,
  and reads the whole worker the other way round: the supervisor mirrors what
  each report carries.

```mermaid
flowchart LR
  S[supervisor registry] -- heartbeat --> L[leader]
  R[runtime registry] -- report, then heartbeat --> L
  S -- mirror, once a heartbeat --> M[runtime's mirror]
  R --> MS[metrics source]
  M --> MS
  R -- mirror, each report --> SM[supervisor's mirror]
  S --> MP[metrics endpoint]
  SM --> MP
```

A mirror is read by metrics sources and the metrics endpoint, never reported
onward, so nothing either process wrote reaches the leader twice.

A runtime that goes takes its gauges with it, and leaves its counters, which
the next runtime's counts add to. A counter at the endpoint so never falls
while the supervisor lives, and Prometheus reads a reset only when the
supervisor restarts.

A series both processes write, like the logs buffer's own gauges, carries a
`process` label naming the one that wrote it. A capture's carries none, since
either process may run one: the endpoint adds the two processes' counts, as the
leader does.

What the mirrors cost:

- The supervisor's series reach the runtime one heartbeat late, and the
  runtime's reach the endpoint one report late.
- At the endpoint, a counter that a removed source wrote stays at its last
  total until the supervisor restarts.
- The endpoint loses at most the runtime's last report.

## Logs

A process also logs things about itself, and they go to one buffer per
process for the same reasons the registry is one: most of what smeltr has to
report happens where no deployment exists. A log is structured like a metric
is -- a time, a level, a class and a type, a constant sentence and typed
fields -- so what reads it searches fields rather than parsing prose.

Three consumers read that buffer, each bounded its own way:

```text
                          ┌──► console       drops when full, counts per type
  every thread ──► buffer ─┼──► leader       held until acknowledged, cut to
                          │                  length, capped by row count
                          └──► smeltr logs   one queue per reader
```

A write never blocks: the console's latency belongs to whatever is reading
it, and a thread moving data must never wait on that. What the console writes
it counts per class and type, which is the only thing that can say whether one
line is drowning the rest.

A library's line is kept one step below what it says: its info is debug here
and its debug is trace, since what a library reports at those levels Smeltr
says better itself. Its warn and error are what they say.

### What a line is

Every line carries a class and a type, and a service when it talks to one.
Each is its own field wherever the line goes: the heartbeat, the leader's
store, the Logs page and the Smeltr logs source.

- The class is the part of Smeltr the line is about, one of a fixed list:
  sources, destinations, pipelines, deploy and so on.
- The type is what happened, in snake_case. It never repeats the class, the
  service or the process that logged it, since the process is on every line
  already.
- The service is the outside service the code that logged it talks to: a
  source's or destination's kind, an ACME authority, an OIDC provider, the git
  remote. A line from code that several services share has no service.

A library's lines are the one exception to every line having a class and a
type that says what happened:

- A library's line takes the class of the part of Smeltr it runs for. When it
  runs for no part of Smeltr it has no class.
- librdkafka's lines also get the service kafka.
- A library says no type of its own, so its line's type is the library's name
  (`ureq`, `librdkafka`).

### Who reads a line

The leader files each line under a group: a worker's under the worker's
group, and one of its own under the group its `group` field names. Anyone who
views a group reads the lines filed under it. A line filed under no group is
the leader's own about the whole fleet, its accounts, secrets and sign-ins
among them, and only an administrator reads it.

### Which lines are kept

The leader holds the levels for the whole fleet: a default, and overrides.
Each override names a class and a type, a service, or a class, and no two
name the same thing. A line is kept at the first of these that names it:

```mermaid
flowchart LR
  T[its class and type] -->|none| S[its service] -->|none| C[its class] -->|none| D[the default]
```

On a Kafka source's line, an override for kafka wins over one for sources. A
library's line with no class is kept at its service's level where one is set,
and at the default otherwise.

A process starts at its startup log level and keeps the leader's levels from its
next heartbeat. A line of ours below its level is skipped before it is built.

What bounds output is the call site. A loop that refuses a thousand records
reports once, with a thousand in a field; occupancy is then a property of the
code, which can be read, rather than of the traffic, which cannot.

A path about to exit prints and goes, since a buffer has nothing to offer a
process that will not outlive the handoff. An orderly exit empties the buffer
first, bounded so that logs delay an exit no more than they may block a write.

### What a line says

A line's level is what it asks of whoever reads it:

| Level | What it is |
|---|---|
| error | Data was lost or may have been, or the process cannot do its job until a person acts. |
| warn | Something failed that the process retries, degrades under or refuses, and an operator should know. |
| info | A state change an operator wants in the record: started, deployed, connected, recovered, changed by whom. |
| debug | A decision taken on the way, and a step skipped: what it chose, what it saw, what it left out. |
| trace | Per record, per frame, per request. |

What a call site writes:

- A call site names a literal class and type with one constant sentence, and
  what varies rides in fields: `source`, `destination` or `pipeline` names the
  object the line is about, `subject` names anything else it is about, and
  `error` carries what failed.
- Every line about an object names it, whoever logs the line: its threads, a
  library its client uses, and its issues' `began` and `cleared` lines.
- A line names what it is about, so a line deep in a commit names its source
  and batch.
- A failure that has a line that ends it says on that line how long it lasted,
  so a reader of the log alone can see the outage whole.
- What a loop refuses it reports once with a count.

How a failure that is retried is logged:

- It is logged at warn when it starts, and again on a timer while it lasts. A
  failure retried at least once a minute is logged often enough to stay on the
  Issues page until it ends.
- Each line gives the latest error and how many tries failed since the last
  line.
- A failure that stops something an administrator watches, such as a
  destination or a worker's heartbeat, also has a line that says when it ended
  and how long it lasted. For any other failure, the warnings stop.
- Some retries log every try: a commit that will not run, a source's ledger
  fetch, re-enrollment, the merge of a clone's packs, and a job on a timer of
  its own, such as table maintenance.

A thing that recurs and is no failure, such as a throttled request, is logged
at trace each time, and at debug when it starts and again on the same timer
while it goes on.

What the leader's API logs:

- Every refused answer the leader gives is logged by the layer that shapes
  it, and every security event by the store, once the change it records has
  committed, so neither depends on the handler remembering to. A security
  event is a `recorded` line of class `api`, and nothing else holds it.
- Every request a person or a key makes that changes something leaves a record
  of who made it: a security event, or a commit signed for them. One that left
  neither is recorded by the gate, under the method and path it came by, and
  logged at warn, so the handler that forgot is found.
- Every request and its answer are logged at trace, with who asked, the status
  and how long it took, and never a body.

A log line names a pipeline, a route or an account as the GUI does, with the
name it had when the line was logged. Two pipelines, routes or accounts may
share a name, so the line gives the ID too, in a field of its own: `pipeline`
and `pipeline_id`, `actor` and `actor_id`. An API key, an enrollment code, a
capture and a conversation have no name, so a line describes each one in place
of a name, and gives its ID in a field of its own. A line that knows only a
capture's ID gives just the ID.

## What a heartbeat carries

A heartbeat is fresh state and one window.

- The state -- what each thread is doing, what the supervisor holds, the
  commit it runs -- is read again for every beat.
- The window is what accumulates: the metric samples, logs, streams and
  progress gathered since the window before.

Each window is numbered in the worker process's life and sent again,
unchanged, until the leader answers, with what arrives meanwhile held for the
next; the leader records each number once, so a lost answer costs a round trip
and counts nothing twice. Logs keep their own sequence number and the boot id
of the process that wrote them, and progress its item, so the leader keeps each
once whichever beat carried it.

```mermaid
sequenceDiagram
  participant W as worker
  participant L as leader
  W->>L: window 4, state
  Note over L: records window 4
  L--xW: answer lost
  W->>L: window 4 again, fresh state
  Note over L: records the state, not window 4
  L->>W: answer
  W->>L: window 5, state
```

Each part of a window has its share of the leader's limit:

- Logs and progress past theirs wait in order for the windows after.
- Counters go by whole threads: past their share, a window takes threads'
  counters in turn from where the last one stopped. What the rest count
  meanwhile stays owed and arrives summed on their turn, so a deployment with
  more series than fit lands its counts a few beats late.
- Gauges go with the window, every thread's in every window, none waiting a
  turn. A window sent again carries them as first read.
- Facts are state: every beat reads them again for every thread.

What a beat that fails costs:

- A beat past the leader's limit is refused, and its window is dropped rather
  than kept, since sent again it would be refused again. Its progress goes back
  for the next window.
- A beat the leader cannot record is refused too, and its window is re-sent.
- The last heartbeat is the notice that the worker is stopping, and nothing is
  held past it: a notice that does not land costs what it carried.

A log raised while logs are being delivered reaches the console and stops
there. Otherwise a delivery that fails reports that it failed, and that report
is in the next delivery.

## Smeltr logs

Smeltr logs is the metrics source's twin: a bundle declares it, and each
event reaches a pipeline as JSON. The pipeline behind it is not delivery-local,
so a destination refusing a batch reports it, once for the batch.
A logs source never reads trace: trace describes the pipelines themselves,
and reading it would make the source log its own reads.

## A worker's two buffers

A worker holds two of these buffers, one per process, as it holds two
registries, and its logs travel the way its metrics do. The leader hears every
event once, from the process that wrote it: the runtime's by riding a report to
the supervisor and its heartbeat onward. A logs source runs in the runtime and
reads the whole worker, because the supervisor mirrors its own events to the
runtime in the same frame, once a heartbeat, as its registry.

```mermaid
flowchart LR
  S[supervisor buffer] -- heartbeat --> L[leader]
  R[runtime buffer] -- report, then heartbeat --> L
  S -- mirror, once a heartbeat --> M[runtime's readers]
  R --> M
  M --> LS[logs source or capture]
```

A mirrored event reaches the runtime's readers only, never its console or its
queue for the leader, so nothing the supervisor logged is written or delivered
twice. Its cost is one heartbeat of delay on the supervisor's events, and the
supervisor keeps them only while a runtime runs.

With no runtime, the supervisor serves a capture itself, and its buffer is then
the whole worker. In all-in-one the leader's own events are in that same
supervisor buffer.

Every reader of a buffer has a queue of its own, as every metrics reader has a
cursor of its own: a deployed logs source, a capture and the supervisor's
mirror each see every event from their opening on, and none takes from
another. Each queue is bounded on its own and refuses what does not fit,
counting it.

## Streams

A worker's third account is of the data itself: what each Parser produces,
what arrives that no route takes, and who sends it. Like the registry and the
buffer it is one per process, written by every transform thread, drained into
the report and carried on the heartbeat. Unlike them it describes records, so it
carries names and counts, and of values only those that name a stream or a
sender.

```mermaid
flowchart LR
  P[Parser, one batch per interval] -- fields, kinds, coverage --> A[account]
  U[records no route took, every batch] -- stream key --> A
  D[records delivered, every batch] -- each sender's records --> A
  A -- report, then heartbeat --> L[leader: by field and by key]
  A -- report, then heartbeat --> S[leader: each sender's records]
  L --> API["/api/streams"]
```

### What a Parser tallies

A Parser tallies one batch per route per heartbeat interval:

- which fields it produced,
- how many records held each, and as what,
- how many of an undeclared field's values read as a time: a shape the
  automatic time reading takes, or a count with an epoch's digits.

A field all of whose values did is proposed as a `datetime`, from a sample or
from production alike. The first batch to reach the route after the interval
tallies, and every other batch runs untouched, so the cost follows the
configuration and the clock rather than the traffic.

### What a record no route took is keyed by

A record no route took is keyed on every batch, representing streams formed by
unrouted records. Its key is:

- a HEC or S2S sender's sourcetype,
- an Elasticsearch sender's index,
- an object's bucket and directories,
- a table's name,
- and otherwise the record's topic, which a receiver fills with the sender's
  address.

A date, an account or a sequence number in a directory's name would make one
stream many, so each directory with a digit in it is written `*`, and `*`
directories at the end are left out: `AWSLogs/123456789012/CloudTrail/2026/10/`
is `AWSLogs/*/CloudTrail/`.

A batch that `Unmatched` blocks is keyed too, before it is held: the stream
that blocked it is the one to set up. It is held until a new config, so its
records are keyed once.

### How senders are counted

Senders are counted on every batch, since a sender that goes quiet is what they
are for: each value of each string field a route delivers at the end of the
pipeline, and the record's stream key, by the records that held it.

- A record counts once for each field, on the first route that delivers it, so
  a record two routes take is one record of its sender.
- A field is reported as counted in a window even when no record held it,
  because a sender is judged only where its field was counted.
- A field that passes its cap of values on a worker is counted no more there,
  and every report after says so.
- A value too long to name is not counted.

Which fields an editor stopped watching or added (Normal detection) reaches
each worker whole on every heartbeat answer.

### What bounds a report

What one report carries is bounded by the code:

- a cap on field names per Parser and on keys per source, with the rows past
  either counted rather than named;
- a cap on how many fields of a source have their senders counted;
- a cap on the values of each.

A field name is data, not structure, and without the caps a source that
invented names would grow a heartbeat without bound.

### What the leader accumulates

The worker keeps no baseline. It reports a window and forgets it once the
leader has it: the heartbeat's window ([What a heartbeat
carries](#what-a-heartbeat-carries)), so a beat whose answer was lost counts
nothing twice.

The leader accumulates what every worker of a group reports, by field and by
key, each with when it was first and last seen. A proposed declaration reads
production over the range its author picks. A Parser's counts, and those of
its fields, are kept as long as the registry's longest tier. The caps on field
names and keys hold at the leader too, so what it holds of Parsers and streams
grows with the configuration and not with the traffic.

That accumulated shape is what a proposed declaration, a drift warning and the
map's unrouted streams read (design doc, Deferred: runtime schema and learning
are the leader's, never a worker's).

### The warnings read from it

A drift warning says production no longer matches a step's declarations, per
pipeline of a group. It names:

- a declared field whose values failed to coerce within the drift window, or
- one no record has held while its step read records in as many five-minute
  buckets as the drift window has.

The first records after a quiet spell therefore raise nothing, and a step that
reads rarely takes longer to warn. A field is summed over every source and
route of the group that ran its step, so it is gone only once none of them
carries it. A declared field is reported on every tallied batch, present or
not, so the leader keeps when each was last present and last failed apart from
when it was last reported.

A source warns that a stream is unrouted while records no route took arrive
under it within the drift window, from workers running what its group is
deployed at now. The warning clears once a window passes with none, or at once
when a deploy changes what the group runs.

## What the leader keeps

The leader serves back what reaches it, newest first -- which is what holds a
reader steady against the cap, since the cap takes from the other end. One
loud worker can fill the leader's cap on log lines at the expense of the rest.
A worker states its group on the beat that carries them, so a log keeps the
group it was delivered under.

### A group's streams

What a group's workers saw of their streams is summed under the group, and
served whole by `/api/streams` to whoever holds viewer in it.

A sum holds only while it still describes a running pipeline:

- A step whose declared fields or types differ from what the leader holds for
  it runs another pipeline. Reported from the group's deployed commit, its sums
  start over. Reported from any other, as during a rollout, it is left out.
- A source no kept bundle version reads takes all of its streams with it.
- Whatever has not been seen for the longest series tier's window goes with
  that tier's points.
- A worker the leader forgets takes its window with it.
- An undeclared field whose type changes keeps both counts; the newest
  suggestion is the one served.

### Once a minute

Nearly every row a heartbeat changes lies on a stored page of its own. So the
leader keeps series and the counts of streams in memory, and writes them once a
minute and when it stops. It writes each worker's state once a minute.

- A chart shows what is in memory and what is on disk together.
- What a group's streams show, and the warnings read from it, run up to a minute
  behind. Only a heartbeat sets off the write, so while no worker sends one,
  they stay in memory until the next heartbeat, or until the leader stops.
  Streams that cannot be written are dropped, since they would fail the same way
  every time, and the leader logs it.
- A worker that says it is stopping has its state written at once.
- A leader that is killed loses up to a minute of statistics. Delivered
  records do not depend on them.
- After any restart, the leader shows each worker's state from up to a minute
  before, until that worker's next heartbeat.

### Series

The leader keeps every counter and gauge as a series for thirty days, finer for
the recent past and coarser for the old. Any one of them can be asked of over a
window (`GET /api/series`):

- narrowed by its labels and split by any of them,
- drawn per second, or as what each minute, hour or day added up to on the
  reader's clock,
- and over the same window a week before.

The Status page's chart and the Metrics page read it, and the agent links a
person to the view that answers their question. A reader sees only the groups
it views.

A read takes one series at a time and adds it to the answer before it takes the
next. So the memory it needs follows the size of the answer, not the number of
points it reads, and heartbeats can be recorded between two series.

### The leader's own logs

A leader writes its own logs into the same table, under the name `leader`, so
an administrator reads them where they read the fleet's, and they count against
the same cap.

- Among them is every issue's history: the fact clock that times an issue logs
  its beginning and its end, so what the Issues page no longer shows can still
  be read. Such a line is the issue itself, and the catalog's "a worker logged
  warnings" entry leaves it out.
- A failure a page shows from the leader's own state -- why the last ACME order
  failed, why the remote is not followed, why a save is not on the host, why
  the list of releases was not read -- is logged where it is recorded. A line
  that is a catalog issue's own carries the issue's name, as an issue's lines
  do, so the catalog says it once.
- A refused API call is logged by the layer that shapes every answer
  (`docs/architecture/api.md`, The answer): a 4xx at debug, since it is the
  caller's and read only when looked for, and a 5xx at error, since it is the
  leader's. A 5xx that repeats is logged once a minute, with how many times it
  repeated.

## Seams

Every [stage](runtime-stages.md) and every [exception
answer](exception-taxonomy.md) writes here. The [control
plane](control-plane.md)'s warnings are derived from what the heartbeat
carries. A Parser's tally comes from the [compiler](compiler.md)'s own
field accounting, the one a preview proposes a declaration from, so what the
leader learns of a stream is what the parser did.
