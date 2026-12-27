# Runtime stages

A system of the [design document](../smeltr-design.md). Its terms are in
[definitions](../definitions.md).

A deployment inside a worker moves each batch through five stages. A source
receives a stream and frames it into payloads, and a destination sends
payloads, each over as many connections as its system gives it. Transform,
between them, does all the work on records. A
reader for each source and an egress for each destination keep the books: what
is in flight, what to send again, what to commit. Acknowledgments flow back
the same way: destination, egress, reader, then the commit to the source.
Bounded queues join the stages, and each destination's budget bounds what is
handed to it: a full queue or a full budget is the only backpressure. A
filled source's batches take no queue: transform threads fill them from the
source once its reader's gate has room, and the reader keeps only their books.
Kafka, receivers, logs and metrics are filled sources. Every other source's
reader polls its batches into the queue.

```mermaid
flowchart LR
  S[source] -->|batches| R[reader]
  R -->|bounded queue| T[transform]
  S -->|filled batches, filled source| T
  T -.->|filled| R
  T -->|budget has room| D[destination]
  D -.->|answers| E[egress]
  E -.->|acknowledged| R
  E -.->|refused| T
  T -.->|finished| R
  R -.->|commit| S
```

| stage | threads | does | scales by |
|---|---|---|---|
| source | its own, as many as its connections need, and transform threads for a filled source | receives a stream, decompresses and frames it into payloads, hands them over in batches | connections, and hardware threads for a filled source |
| reader | one per source | tracks each batch for commit, queues it for transform, stops the source while the queue is full; for a filled source, gives transform room to fill and serves the source | nothing: one thread |
| transform | one pool, sized by hardware threads | decodes payloads into records, routes, runs pipelines, encodes records into payloads | hardware threads |
| egress | one per destination | opens the destination, paces what is handed over, prepares a hand-over that would wait, hands over again what was not delivered, reports what was | nothing: one thread |
| destination | its own, as many as its connections need | frames payloads into what its system takes, compresses, sends | connections |

Every path a record takes through these stages, and what each one commits,
is drawn in [`data-paths.md`](../data-paths.md).

## What each stage touches, and how it scales

- A source decompresses the stream it receives and frames it into payloads.
  It hands over the payloads and where each came from, and nothing else.
  A source whose system gives typed values, as a query does, hands over
  those columns.
- Only transform reads what is inside a payload, and only transform touches
  a record. A reader and an egress handle a batch as a whole, so what a batch
  costs them does not grow with its records.
- Transform encodes the payloads a destination sends. The destination's own
  threads frame them, compress them and send them. A file destination
  writing Parquet encodes it itself, since a Parquet file is built from the
  columns of many batches.
- A source and a destination work one stream at a time, so they scale by
  connections. Transform scales by hardware threads. A reader and an egress
  do not scale: each is one thread. Each delivery unit is handed to its
  destination on the transform thread that made it, so hand-overs scale with
  transform.

## Source

A source hands over a batch and, when told, commits it. A polled source holds
received items in an inbox until the reader takes them. It hands over a batch
once it holds a batch's worth or its oldest record has waited a moment, so
records arriving a few at a time still make whole batches.

### What divides a source's input

What divides a source's input among workers is one of three things:

| kind | who divides the input | when it has no room |
|---|---|---|
| shared | the source's own protocol, among a group's members | stops fetching its shards and keeps its membership |
| single-worker | the leader, which assigns the source to one worker ([control plane](control-plane.md#assignments)) | stops reading |
| receiver | the senders, or a balancer in front of the group | answers busy at once, or stops reading a streaming connection |

### A shared client

Sources of one group and connection share one client, so a worker pays for
one membership however many sources read through it.

- The client's thread serves only the group: rebalances, commits, pauses and
  wake-ups.
- Transform threads fill a source's batches themselves, side by side, and a
  shard's batches commit in order.
- A source nobody fills stops fetching, keeping what it fetched.

A shared client sizes what it fetches at once to the memory its records were
measured to take for each byte fetched. When they take more than it was sized
for, it stops fetching until every batch its sources handed over has
committed. Then it closes and is built again for what was measured, so it
reads on from what committed. The cost is that every source on it waits for
the slowest of them.

### A single-worker source

A single-worker source hands over its progress after each commit, and
whichever worker it is assigned to next resumes from there.

### A stopping object source

A stopping object source finishes objects it has already started and fetches
no new ones. An object it cannot finish before the stop's time runs out is
read again from its start.

### A receiver

A receiver answers a request once it is in the inbox, so a sender never waits
on a destination. What the inbox holds then has no other copy:

- a stop delivers it;
- a crash loses it;
- a destination that is down loses it when it [gives back its
  memory](#giving-memory-back).

Set to answer after delivery, a receiver answers once every batch holding the
request's records is done. A protocol whose answer is its acknowledgement
always does.

An S2S receiver is the exception for one case. A Splunk forwarder sends no
more of a line while its window, the bytes it has sent and not had
acknowledged, is full. So the receiver acknowledges a line longer than the
window before the line ends. The line is lost if the receiver stops before the
line ends. It is also lost if, before the line is delivered, the receiver
crashes or a destination gives back its memory.

A receiver counts everything it holds against one ceiling.

## Reader

A reader blocks when its queue is full: it stops its source, stays connected,
and keeps whatever membership the source's protocol requires. A stalled
destination never costs a source its membership.

A filled source's reader polls nothing. A transform thread takes room at the
source's gate before it fills a batch, and tells the reader of the batch
before any of its delivery units. The gate refuses past the depth that stops
a reader's polls, and each batch the reader retires gives its room back. On
each turn the reader serves the source: what only the thread that holds the
source may do, such as placing a partition or asking a registry for a
schema.

### The commit

The reader runs the source's commit tracker, the only component that knows
the at-least-once rule: a batch is committed once transform has finished with
it and every delivery unit of it is acknowledged.

These happen in this order:

1. Transform tells the reader of each delivery unit before handing it to
   egress.
2. Egress tells the reader once it is acknowledged, on the same channel, so
   the reader never reads an acknowledgment before the delivery unit it
   answers. When the answer to a refused record is drop or deliver, the
   delivery unit goes back to transform instead, which answers for the record
   first and then tells the reader. Under block, egress keeps the refused
   records, and tells the reader of the delivery unit once the destination
   has taken them.
3. A done batch goes back to its source by its id, and the source commits
   what the batch read by its own rule.

Each source commits by its own rule:

- Kafka, API and SQL sources commit in order, so a batch that finishes early
  waits for its elders.
- An object source and a receiver that answers after delivery settle each
  object or request on its own, once every batch holding its records is done.
- Smeltr's own logs and metrics, and a receiver that answers on receipt,
  commit nothing. With no commit, a record the worker holds is the only copy,
  so at-least-once ends at the source's edge.

## Transform

Transform is stateless per batch. It is the only stage running user-authored
logic, so panic isolation lives here.

Each source's batches reach transform on a lane. Whatever gives a lane work
wakes it, and a transform thread takes the lane woken first, so a thread does
not look at every lane. One batch fans out to delivery units for each
destination it touched, encoded once.

A capture taps a batch at both ends of transform: as its records arrive, and
as each route's pipeline finishes its records.

A batch runs through transform in slices sized to fit a thread's cache, since
a pipeline runs each step over all its input before the next. A batch stays
whole on either side: it is read, delivered and committed once, whatever its
slices.

### Routes

A route selects a pipeline for a source's records.

- Routes have no order: every route sees every record of its source, and
  records matching two routes run both pipelines.
- Delivery belongs to the route as a list of rules over the pipeline's
  output. Rules are additive, so a record matching two goes to both.
- Every record a pipeline finishes is delivered, dropped by a drop its author
  chose, or answered as `Unmatched`
  ([exception taxonomy](exception-taxonomy.md)).

## Egress

### Retry

Retry belongs to egress: it keeps each delivery unit until acknowledged and
hands it over again itself, so a reader carries offsets and nothing else.

- A destination that names which records were not delivered has only those
  sent again.
- A delivery unit that failed waits its own backoff, so the ones delivered
  beside it do not wait on it.
- Only a destination where nothing is delivered backs off as a whole.

### Pacing

Egress paces each destination with BBR (Bottleneck Bandwidth and Round-trip
propagation time), as the IETF draft
[draft-ietf-ccwg-bbr](https://datatracker.ietf.org/doc/draft-ietf-ccwg-bbr/)
specifies it, with a batch for a packet and for the send quantum.

- The destination's budget is the congestion window: a delivery unit is
  handed over once the window has room for it, or nothing is in flight.
- The window is never over the destination's limit. A limit under one batch
  still gives one batch.
- A delivery unit is made before it takes room, so the next one is ready
  while the last is on the wire.
- An answer that asks to be sent less (429, 503, or a full queue) counts as
  loss. Its rows come back to egress as soon as it is answered and go again
  after the wait the destination asked for. So the model hears a throttle
  within the round trip that drew it, as TCP hears a loss.
- With indexer acknowledgement, a Splunk HEC destination waits out a throttled
  acknowledgement poll itself. Splunk already has the rows, so they do not
  come back to egress. The model still hears the throttle.
- A service can also delay requests without refusing any, as a Kafka broker
  does to a producer over its quota. The destination tells egress when the last
  delay its service reported ends. The model takes the round trip of a batch
  sent before then only if it knows none yet, or if this one is shorter than
  the least it knows.
  - A quota delay does not shorten when the queue drains, so a window sized by
    it would grow to the destination's limit. The delay only lengthens a round
    trip, so a shorter one is still the path's.
  - A model that knows no round trip takes one, because the window cannot grow
    to fit the path without it. If a delay lengthened it, the first shorter
    round trip replaces it.
  - One broker's delay counts for the whole destination, because one window
    covers all its brokers and the model does not know which broker a batch
    goes to.
  - If the path gets longer while the service delays requests, the model keeps
    the shorter round trip until it expires at a moment when no delay counts. It
    expires 10 seconds after the model last took it or probed for it, so delays
    that come regularly can keep it for as long as they last.
  - The draft takes a round trip from every batch whose timing is unambiguous,
    so this departs from it. In every other way the model reads such a batch
    like any other.

### The hand-over

Every destination is handed each delivery unit by the transform thread that
made it, once the destination is open and the budget has room for it. A
hand-over never waits on the network: one that would, such as an Avro record
whose schema is not yet registered, is left to the egress thread, which
prepares it and hands it over.

The egress thread answers for what was handed over:

- it polls the destination;
- it tells the pacing model of each answer;
- it gives the memory back;
- it reports to the reader;
- it hands over again what was not delivered.

```mermaid
flowchart LR
  T[transform thread] -->|budget has room| D[destination]
  T -->|would wait| E[egress thread]
  E -->|prepared| D
  D -.->|answers| E
  E -.->|acknowledged| R[reader]
  E -.->|refused| T
  E -->|not delivered: wait, hand over again| D
```

A full budget refuses a batch at once and never holds the thread that asked.
The refused batch waits, and its lane waits for room. Once the wait outlasts
the destination's stall threshold, the source's reader is told, which stops
the source. So a stalled destination stops every source feeding it and
nothing else.

## Destination

A destination is handed a delivery unit whole, after the batch has run
clean. Its own threads send it without waiting, and it reports what was
delivered and each record refused as it learns of them.

Its egress thread opens it, and tries again until it opens, so a deployment
starts during an outage and reports it. Only a Kafka destination that signs
in with a Kerberos keytab needs to reach an external server to open (to fetch
a ticket first).

A payload on its way out carries the topic or index it is bound for, an
identity and a partition key. The last two are separate on purpose.

## Queues are the memory budget

A worker sets aside every reserve, and shares the rest through memory banks
([definitions](../definitions.md#memory)), one for sources and one for egress
queues, so a source never stops a queue from draining.

- A destination reserves one batch, and its queue borrows above it.
- The records the captures a worker serves hold are charged to the sources'
  bank, above a reserve of the most one capture may hold.
- A delivery unit takes one grant for its rows and what sending them holds,
  so it is queued only with room for its own sending.
- Pacing keeps each queue to its share of its bank, so a busy destination
  takes what idle ones leave.
- A delivery unit too large for its account goes in parts that fit. A record
  too large alone meets the `Unprocessable` answer.

### Giving memory back

A source or destination that is down gives back what it borrowed once another
that is not down is refused room in the same bank or has a claim waiting
there, and it keeps its reserve. So an outage never stops another source or
destination for good.

The exception is what a receiver's open connections have read and not yet
queued: they keep it.

A source or destination gives back nothing until it has been down for
`WANTED_FOR`. Others stopped by the same outage within that time are already
down, and it gives back nothing for them.

What counts as down:

- A source is down while it is blocked by a destination that is down, or by
  records that a route holds or a destination refused. A source that waits
  for a slow destination keeps what it has, because that wait ends.
- A destination is down once it has failed or throttled, and taken no
  records, for its stall threshold. Its queue then stays within its reserve.
  An empty queue still takes one delivery unit, whatever its size, to try the
  destination.

Records that a destination has refused and kept for its stall threshold are
given up too.

What happens to records given up depends on who else has them:

| source | its records |
|---|---|
| Kafka | it reads again from its last commit, and keeps its membership |
| object, API or SQL source | it closes, and reads again from its last progress; a single-worker source waits for the leader to assign it again |
| receiver whose sender waits for an answer | the sender hears busy, or its connection closes, and it sends them again |
| receiver that answers on receipt, and smeltr's own logs and metrics | they are lost, counted, and logged as an error |

A record is lost only when the worker held the only copy, which a restart
would lose too. There are two costs:

- A source reads again everything it had not committed, so a destination that
  is up can get a record twice.
- If an outage ends just after records are lost, keeping them would have
  delivered them.

### The table maintenance bank

When a destination maintains its table, the worker has a third bank. Only
table maintenance uses it. So maintenance never waits on a slow destination,
and a delivery never waits on maintenance.

The cost is that nothing else can use this memory while the worker maintains
no table. A worker that is assigned no table never uses it.

A worker that writes to a Delta table also keeps a reserve for table
maintenance, because a table's checkpoint is due even when no destination
maintains the table. The reserve is in the third bank, or in the egress queues'
bank when there is no third. A busy destination therefore always leaves room for
a checkpoint that fits in the reserve. A larger checkpoint borrows the rest.
Maintenance works on one table at a time, so one reserve serves every table. The
cost is that no destination can use the reserve while no checkpoint is written.

### How a worker divides its memory

The columnar budget takes half of what is left after the reserves, up to a
limit for each transform thread. A worker divides the rest by three weights:
one for its sources, one for its destinations and one for table maintenance.

Within the sources' part:

- A Kafka source's fetches count toward the sources, up to a limit for each
  transform thread.
- The other sources' bank takes what the fetches leave, or the other parts do
  when no source uses that bank.
- When memory is short, the fetches together and that bank each take half of
  the sources' part.

An admin sets the weights in a worker's startup settings.

- They apply however many sources and destinations the worker runs, and a
  part it does not run takes nothing.
- The memory still adds up to what the worker may use, so a part that gets
  more leaves less for the others.
- Workers of one worker group can be given different weights, so the size of
  a table's merges can change when another worker is assigned the table.

### What pacing does not cover

A file destination is not paced: it commits its files before what it holds
fills its share. When its codecs' state and bloom filters need more than its
account charges for open files, they hold memory no account charges, and an
open file uploads what it has encoded so far, or closes early, to make room.
So many partitions behind a codec with a large state, or with several bloom
filters, are written as more, smaller files.

Transform has one budget of its own, checked on allocation: the memory it
takes to turn one batch into another, which no queue cap can see.

The logs buffer is the one queue that drops when full, because a report of a
stall must not be stalled by it.

## Seams

The [compiler](compiler.md)'s plan is what transform runs. The
[exception taxonomy](exception-taxonomy.md) decides what each stage does with a bad
record or batch. Every stage records into the [observability](observability.md)
registry. The [control plane](control-plane.md) starts and stops the whole
assembly.
