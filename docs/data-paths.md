# Data paths

Every path a record takes through a worker, from the poll to the commit. Five stages carry it ([runtime stages](architecture/runtime-stages.md)): the source, which receives; its reader, which tracks each batch and commits the oldest run of batches every destination has acknowledged; the transform pool, which decodes, routes, runs pipelines and encodes; egress, one thread per destination behind a bounded queue; and the destination, which sends. Eight things can happen to a record on the way, and each one commits differently.

| path | where the records go | what they carry | the commit waits for |
|---|---|---|---|
| success | the destinations the route's deliver rules pick | the pipeline's record, in the format each destination writes | every destination's acknowledgment |
| unmatched | by the `Unmatched` answer, the group's for a record no route took and the route's over it for one no rule took: blocked by default, dropped, or delivered to every destination named | in each destination's format, the record object as it arrived, or the pipeline's record for one no rule took | under block, a new config; otherwise every destination's acknowledgment, the ones named included |
| pipeline exception | by the answer to each kind, the route's over the group's: tagged and placed by the deliver rules, delivered, blocked, or dropped | the pipeline's record, with its tag field, in each destination's format | under block, a new config; otherwise every destination's acknowledgment |
| unprocessable | by the `Unprocessable` answer, once a pipeline panics on the batch: blocked by default, dropped, or delivered to every destination named | in each destination's format, the record object as decoded; a record that does not decode within the memory budget alone has only its `__source.bytes`, so every destination refuses it unless it writes `__source.bytes` in format `bytes` | under block, a new config; under deliver, the acknowledgment of every destination named, and of every target a refusal reaches |
| over budget | one record that will not fit alone meets the `Unprocessable` answer; under block the whole batch is held, otherwise the rest of the batch goes on | in each destination's format, the record object as decoded; a record that does not decode within the memory budget alone has only its `__source.bytes`, so every destination refuses it unless it writes `__source.bytes` in format `bytes` | under block, a new config; otherwise every destination's acknowledgment |
| dropped | nowhere: a `Drop` step took the record | | every destination's acknowledgment, for the rest of the batch |
| refused | by the `Refused` answer, the destination's over the group's: kept and sent again, delivered to its targets, or dropped | the record, in the format each target writes | under block, the destination taking the refused records; under deliver, every target's acknowledgment; under drop, the acknowledgment that carries the refusal |
| unreachable | retried by egress until it is delivered | the same delivery unit again | holds until it is delivered |

## Success

The tracker records a batch by its id when it is polled, and the source keeps what the batch read under the same id. Once transform has finished with the batch and every delivery unit of it is acknowledged, the batch is done, and the tracker hands its id back to the source. The source commits what that batch read by its own rule: in order, so a batch that finishes early waits for its elders; each object or request on its own, once every batch holding its records is done; or not at all.

```mermaid
sequenceDiagram
  autonumber
  participant S as Source
  participant R as Reader
  participant T as Transform
  participant E as Egress
  participant D as Destination
  R->>S: poll a batch
  S-->>R: records
  R->>R: track the batch id
  R->>T: hand the batch over
  T->>T: decode: each payload into its record
  T->>T: route: which routes match each record
  T->>T: per route, run the pipeline, encode, apply the deliver rules
  T->>D: once every route has run, hand each destination its records as one delivery unit
  Note over T,E: a hand-over that would wait on the network is left to egress
  D-->>E: acknowledged
  E-->>R: the delivery unit is acknowledged
  T-->>R: transform has finished with the batch
  R->>R: transform finished and every delivery unit acknowledged? the batch is done
  R->>S: commit the done batch
```

- A destination the batch has nothing for is acknowledged at once.
- Nothing leaves before the turn ends clean. A block, a memory refusal or a panic drops the turn's records with the turn, and the batch is held or run again whole.
- The handoff queue is bounded in bytes, and one batch larger than the bound goes in alone; each egress queue is bounded in bytes too. A destination's queue holds as much as its pacing asks, and a Kafka destination's counts what its producer holds of each row with the row. Transform takes room on the queue before it hands a delivery unit over; a full queue has none, at once, and the batch waits on its lane (Unreachable, below). A delivery unit larger than its queue could ever hold goes in parts that fit.
- Egress keeps each unit until it is acknowledged. The reader holds batch ids, and at most one polled batch the handoff queue had no room for.
- A partition the group moves to another member commits nothing from the batches read before the move, however they finish: the Kafka source drops what they read there once it loses the partition. The new owner reads from the last committed offset and may already be past them, so a late commit would move it back. A record the source held from that partition is dropped.
- A commit the source refuses is counted as `smeltr_commits_dropped_total` and reading goes on: the batches are already done, the source's next commit for the same partition covers their offsets, and if none lands before the worker stops they replay from the last commit that did.

## Unmatched

No route took the record. Under block, the batch stops before any pipeline runs and is kept until a new config is deployed. Under deliver, each unmatched destination is one of the batch's destinations, so the commit waits for its acknowledgment like any other.

A record its route took and no delivery rule did meets the same answer after its pipeline, the route's over the group's, and counts in `smeltr_rows_unmatched_total` under cause `rule`, as a record no route took counts under cause `route`. Under block, the batch is held as for a marked record (Pipeline exception). Under deliver, it goes as the pipeline left it, placed like any delivered record. Under drop, it is counted under reason `unmatched`.

```mermaid
flowchart TD
  A["Transform has routed the batch"] --> B{"Did any route take this record?"}
  B -- yes --> P["Pipeline path, as in Success"]
  B -- no --> D{"The Unmatched answer"}
  D -- block --> Q["Stop before any pipeline runs. Block the source, keep the batch"]
  Q --> R["A redeploy re-reads it from the last commit"]
  D -- drop --> C["Count smeltr_rows_unmatched_total, cause route"]
  C --> X["Drop. Count smeltr_rows_dropped_total, reason unmatched"]
  D -- deliver --> C2["Count smeltr_rows_unmatched_total, cause route"]
  C2 --> F["To every destination named, in its own format, no pipeline run"]
  F --> G["Handed over with the rest of the batch's records, one unit per destination"]
  G --> H["Each destination acknowledges"]
  H --> K["Commit once every destination has acknowledged"]
  X --> K2["The commit goes on without it"]
```

- A block here, or one on a marked record (Pipeline exception), holds the batch: the pool passes the source over and never re-runs it, since the same records meet the same routes and fail the same way. A destination's own block is re-run instead, because the destination can recover by itself.
- A destination that writes the record gets the record object, the document a pipeline with no steps would write: `{"_raw": ...}` for a record decoded from text, `{}` for one whose source's `encoding` is `none`, a typed record's fields otherwise. One that writes a field as text gets that field's text, the decoded text for `_raw` and base64 for a `bytes` field. One that writes bytes (`format: "bytes"`) gets one `bytes` field of each record, `__source.bytes` unless it names another: the payload as the source read it, before decoding. A text destination naming a field the record lacks refuses the record.
- No pipeline ran, so there is no `__destination.id`: a destination that reads it sends the document with no `_id`, and Elasticsearch generates one.

## Pipeline exception

A record's exceptions are its exceptions, each of a kind in one category. The `exceptions` setting, the route's over the group's, gives each kind an answer, and the record takes the strongest of its exceptions' answers, after the pipeline's last step and before any deliver rule runs.

```mermaid
flowchart TD
  A["The route's pipeline runs"] --> B{"The record's strongest answer"}
  B -- "ignore, or no mark" --> N["The deliver rules pick destinations"]
  B -- tag --> T["Set the tag field. The record is placed like any other"]
  T --> N
  B -- drop --> D["Count smeltr_rows_dropped_total, reason exception"]
  B -- deliver --> V["Set the tag field. Send it to each destination named, in its own format, in place of the deliver rules"]
  V --> X
  B -- block --> Q["Encode nothing. Block the source, keep the batch"]
  Q --> R["A redeploy re-reads it from the last commit"]
  N --> X["Hand over, acknowledge and commit as in Success"]
  D --> X2["The commit goes on without it"]
```

- The tag field is a variant holding the route, the pipeline and each exception's step, kind and message, set on every row with an exception not ignored and null on every other. A deliver rule reads it by name, and on an untagged row reads what the row holds there, so `smeltr.exception == null` takes a healthy row whose record has no such field, and the encoder writes it beside the pipeline's fields, so a dotted name nests with them. Where a dynamic field claims the same name, or a parent of it, the tag wins on every row it is set on.
- A pipeline run through `call` is inlined; it has no answer of its own, so the route's holds.

## Unprocessable

A pipeline panicked on the batch. The same records would meet the same pipelines again, so there is no second attempt: the `Unprocessable` answer takes it. Under deliver, the batch waits on the destinations named instead, so it commits once they acknowledge it. A target one of them refuses a record into is added back as it is handed the record (Refused, below).

```mermaid
flowchart TD
  A["Transform runs the batch's pipelines"] --> B{"Panicked?"}
  B -- no --> OK["Hand-off, as in Success"]
  B -- yes --> C["Drop every record this attempt produced. Count smeltr_batches_poisoned_total"]
  C --> F{"The Unprocessable answer"}
  F -- block --> Q["Block the source, keep the batch"]
  Q --> R["A redeploy re-reads it from the last commit"]
  F -- drop --> G["Count smeltr_rows_dropped_total, reason unprocessable. The batch waits on no destination"]
  G --> K2["The commit moves past it in poll order"]
  F -- deliver --> H["The batch waits on the destinations named"]
  H --> I["To every destination named, in its own format, handed over under the batch id"]
  I --> J{"Every queue took its unit?"}
  J -- no --> W["Park the batch, marked unprocessable. Its re-run skips the pipelines and sends it again"]
  W --> I
  J -- yes --> L["Each destination acknowledges"]
  L --> K["Commit once every one of them has acknowledged"]
```

- A batch parked as unprocessable is not run again: it is sent straight on.
- A destination named here answers for what it refuses with its own `Refused` answer, so its targets take the records and the commit waits for them too.
- Over budget is the neighboring path. A range of the batch's rows that the memory budget refuses is split and run again. A single record that will not fit alone meets the `Unprocessable` answer: under block, the whole batch is held; under deliver, the record is handed over with this batch's records, so that commit waits for it.

## Refused

The destination looked and said no. Its `Refused` answer, the destination's over the group's, answers: block, the default, keeps the refused records in egress and sends them again until the destination takes them, or [gives them up](architecture/runtime-stages.md#queues-are-the-memory-budget) when another destination needs the memory they hold; deliver sends them on to every destination it names, its targets; drop lets them go. Every refusal is counted whatever the answer.

```mermaid
flowchart TD
  A["Egress delivers a unit"] --> B["The destination refuses some records. Elasticsearch names each refused item; the retryable ones go again on their own"]
  B --> C{"The Refused answer"}
  C -- "block, the default" --> K["Egress keeps the refused records and reports them held, not done"]
  K --> K1["Egress counts smeltr_rows_rejected_total and reports the block. The reader blocks the source"]
  K1 --> K2["Egress sends the records again, backing off"]
  K2 --> K3{"Taken?"}
  K3 -- no --> K1
  K3 -- "yes: egress reports the unit acknowledged" --> E["The reader hears the batch acknowledged for this destination"]
  C -- "drop or deliver" --> D["Egress gives each refusal and the document it refused back to transform"]
  D --> T["Transform counts smeltr_rows_rejected_total"]
  T -- "drop: count smeltr_rows_dropped_total, reason rejected" --> E
  T -- deliver --> Q{"Every target's queue has room?"}
  Q -- no --> Q2["Transform keeps the records and holds this destination's acknowledgment back. It offers them again, to the targets still left"]
  Q2 --> Q
  Q -- yes --> Q3["Hand the records to each target under the same batch id, and report that the batch now waits on each"]
  Q3 --> E
  Q3 --> R["The target delivers them"]
  R --> R2{"The target refuses one too?"}
  R2 -- "yes: the target's own Refused answer answers, from the top. Dropped there, the record is counted smeltr_rows_lost_total" --> C
  R2 -- no --> S["The target acknowledges the batch"]
  E --> F["Commit once every destination the batch waits on has acknowledged, the targets included"]
  S --> F
```

- Block is kept in egress because the fix for a refusal is usually the destination's own -- a mapping, a limit -- and nothing tells the worker it is done. Waiting for a redeploy would wait for a config change nobody needs to make. The kept records count against the destination's queue until they are delivered.
- Transform fills the targets, and the reader hears that the batch waits on a target before it hears this destination's acknowledgment, so it never sees the batch done while a target still has its records.
- A target is sent the record in the format it writes, kept beside the record from when it was sent, keyed on the target's own identity, which is worked out when the record is sent, while its fields are still there. A target a delivery rule already sent the record to is not sent it again. Chains that meet -- two destinations that refuse into the same target -- deliver the record there once from each: at least once, as everywhere. The target places the record by the `__destination` field it reads (`.topic`, `.index`, `.prefix` or `.table`), worked out when the record is sent, as its identity is.
- A target can owe one batch more than one unit -- its own records, and records each destination that refuses into it salvaged. The reader hears it done with the batch only once every one has come back.

## Unreachable

The destination did not answer. Nothing commits past the batch until it is delivered.

```mermaid
flowchart TD
  A["Egress delivers a unit"] --> B{"Error or timeout"}
  B --> C["Take back every unacknowledged unit. Retry with backoff. Mark the destination stalled"]
  C --> A
  C --> D["The egress queue fills"]
  D --> E["No room. The batch is parked on its lane with the records its pipelines made. The pool serves the other lanes"]
  E --> F{"Waited past the destination's stall time?"}
  F -- no --> E
  F -- yes --> G["Report Block. The reader pauses the source's partitions, those the group assigns later included, and keeps polling empty, so it stays in the group"]
  G --> H["No commit past the batch. Lag grows"]
  H --> I["Room returns. The parked records are handed to the destinations still owed them, without running the pipelines again"]
  I --> K["The tracker empties. The source is released"]
```

- A stalled destination stops only the sources that feed it.
- Room is asked for before records are handed over, since a full queue drops what it refuses. When room is taken between the asking and the handing, the records are gone, and the batch runs again from the start once there is room; destinations that already took it get duplicates: at-least-once.
- A reader whose batches stop coming back reaches its in-flight limit, or its lane's handoff queue fills, and it takes no more work. After a while without work it keeps its source's membership in place of polling, so the group's rebalances do not wait on it and it is not evicted.
- Throttling counts as unreachable: it clears on its own, and the records are sent again. A failed credential is refused: it holds until someone changes it, and the destination's `Refused` answer takes the records.
