# Definitions

One name for each thing in the data path, for every page, comment and message to use. Where the website's documentation already has a name, that name is the one.

```mermaid
flowchart LR
  P["stream<br/>(bytes as received)"] -->|"source decompresses,<br/>frames"| Q["payloads"]
  Q -->|"source puts them<br/>in a batch"| B["batch<br/>(stored as columns)"]
  B -->|decode| R["records"]
  R -->|"route, pipeline"| O["records"]
  O -->|encode| D["payloads"]
  D -->|"destination frames,<br/>compresses, sends"| X["stream<br/>(bytes as sent)"]
```

## Data

| name | what it is |
|---|---|
| value | One datum of one type: a number, text, a time, bytes. |
| field | A named, typed place for a value. `status: i64` is a field. |
| record | One value for each field. A record is what a pipeline works on and what a destination is sent. Its fields whose names begin `__` are smeltr's own and are never sent. |
| batch | Many records that travel together, stored as columns: one column for each field, and never record by record. A batch is what a source hands over, and it is committed or held whole, never in part. |
| column | Every value of one field in a batch, stored together. |
| row | One position across every column of a batch: the counterpart of a column. Each row of a batch holds one record. Say row when the subject is how a batch is stored or worked over, record when it is what is processed or sent. A database table's row is the same idea in the database, and a source reads each as one record. |
| stream | The bytes a source receives over one connection or from one object, before they are framed into payloads, and the bytes a destination sends, once its payloads are framed. |
| payload | The bytes of one thing outside smeltr: a Kafka message's value, or one line of an object in storage. A source hands over the payloads it received, and transform decodes them into records. Transform encodes records into the payloads a destination sends. A source and a destination change nothing within a payload. A received payload is a value in the batch's payload column, the field `__source.bytes`. |
| source fields | The `__source` fields of a record: where it came from. Such as its topic, partition, offset and headers, and the payload column, `__source.bytes`. |
| sorted file cluster | The files that one merge of a compaction writes, with their rows in the table's sort order, or on its Hilbert curve, within each file and from one file to the next. |

## What is done to data

| name | what it is |
|---|---|
| decompress | Undo the compression of a stream a source receives, such as a gzip object or request. A source decompresses, before it frames. |
| frame | Mark where one payload ends and the next begins in a stream of bytes: at each line, by a length prefix, or by another rule. A source frames to divide the stream it receives into payloads, by its `framing` setting. A destination frames to join payloads into the stream it sends. |
| decode | Read bytes as typed values. Transform decodes a batch's payload column into its records' fields, once for the batch, before routing: text payloads become one field, `_raw`, read in the source's text encoding, and payloads in a format with its own fields, such as Avro or OTLP, become those fields. One payload may become several records. An author can also decode in a pipeline, with `decode(bytes, encoding)`. |
| parse | A pipeline step that reads fields out of a text field, such as `json(_raw)`. |
| route | Choose which pipelines run on which records of a batch. |
| encode | Write typed values as bytes: the reverse of decode. Transform encodes a batch's records into payloads, in the format each destination sends. The one exception is a file destination writing Parquet: a Parquet file is built from the columns of many batches, so that destination encodes it on its own threads. An author can also encode in a pipeline, with `encode(text, encoding)`. |
| compress | The reverse of decompress: shrink the bytes a destination sends, such as a gzip object or request body. A destination compresses, after transform has encoded. |
| send | A destination writes the payloads of a delivery unit to its outside system. A send can fail, and is then retried. |
| deliver | A record is delivered once it is in the destination's system: a send that succeeded. |
| acknowledge | A destination says that records it sent were delivered. |
| commit | Tell a source that a batch is finished, so the source never hands it over again. A batch commits once transform has finished with it and every delivery unit of it is acknowledged. |
| hold | Keep a batch, commit nothing past it, and stop its source, until a new configuration arrives or, for refused records, the destination takes them. It is what the `block` answer to an exception does ([exception taxonomy](architecture/exception-taxonomy.md)). |
| retry | Send a delivery unit again, or the records of it a destination says were not delivered. |

## Stages

The five stages a batch passes through, as [runtime stages](architecture/runtime-stages.md) describes them.

| name | what it is |
|---|---|
| source | Receives bytes from an outside system, decompresses and frames them into payloads, and hands the payloads over as batches. Its own threads. Its work is per stream, so it scales by connections. |
| receiver | A source that senders connect to and send to, such as an HTTP endpoint. |
| reader | One per source. Tracks each batch until it commits, queues it for transform, and stops the source while the queue is full. Never touches a record. |
| transform | A pool of threads that decodes, routes, runs pipelines and encodes. The only stage that reads what is inside a payload, and the only one that touches a record. |
| egress | One per destination. Queues each delivery unit, paces it, hands it to the destination whole, retries it, and reports what was acknowledged. A destination whose client takes delivery units from many threads at once is handed each one by the transform thread that made it, and egress answers for it. Never touches a record. |
| destination | Takes a delivery unit, frames its payloads into what its outside system takes, compresses where its setting asks, and sends. A file destination also encodes Parquet itself. Its own threads. Its work is per connection, so it scales by connections. |

## Workers

| name | what it is |
|---|---|
| assignment | The leader's choice of the one worker of a group that reads a single-worker source. That worker is assigned the source, and is its assigned worker ([control plane](architecture/control-plane.md#assignments)). |
| maintainer | A worker that writes a table for a destination that maintains it. Each maintainer compacts the files that it wrote ([destinations](architecture/destinations.md#table-maintenance)). |
| writer id | What names a maintainer in the data files that it writes to one table. A worker has a different one in each table ([destinations](architecture/destinations.md#table-maintenance)). |
| caretaker | The maintainer with the lowest writer id among a table's recent files. It removes the table's orphan files, and compacts the files at least a day old that other workers and tools wrote ([destinations](architecture/destinations.md#table-maintenance)). |

## Parts of a batch

| name | what it is |
|---|---|
| slice | A run of a batch's records that transform works on at one time, sized to fit a thread's cache. Only transform knows of slices. |
| delivery unit | Payloads of one batch for one destination, handed to egress at once. What egress hands over, retries and acknowledges. A batch makes one or more for each destination it reaches. |

## Memory

| name | what it is |
|---|---|
| memory bank | The memory that one stage's sources or queues share: one bank for sources, one for egress queues. Work gets a bank of its own only when it must never wait for other work's memory, because no bank can use what another leaves free. The regexes of a deployment have a bank to themselves, for the caches that its transform threads fill as they match. Table maintenance has a third bank to itself when a destination maintains its table, and otherwise its account is on the egress queues' bank. A worker sizes each bank to the memory it may use when a deployment starts. Each source or queue borrows only from its own stage's bank, so a source never waits on a queue's memory, nor a queue on a source's. What nothing has borrowed is spare. Receivers keep copies of undelivered requests in it, and let go of the oldest ones once sources borrow that memory. |
| memory account | What one source, one source's ledger, one destination's egress queue, its extra senders, table maintenance, one regex table's caches or all other regexes' caches hold: its reserve, plus whatever it borrows from its memory bank. Open one for each user of a bank that needs a reserve of its own, or whose bytes must be counted separately. A destination's queue and its extra senders have one reserve and one share between them. It waits when the bank has no room, except that a transform thread with no room for a regex's cache empties its own caches in that account instead. A source gives its bytes back once its reader takes them, and a queue once its destination acknowledges them. One that is down gives back what it borrowed once another that is not down is refused room or has a claim waiting. A destination's queue takes what sending a delivery unit holds, such as the copies a Kafka destination's client keeps, with the delivery unit's rows, so a delivery unit is queued only with room for its own sending. |
| share | The most a memory account may borrow now, on top of its reserve. The part of the memory bank that no reserve takes is split equally among the accounts that want to borrow now. Nothing opens a share: the bank works it out each time an account borrows. While several accounts want to borrow, shares keep any one of them from taking all of what they can borrow. |
| claim | A memory account's place in its bank's line for room past its reserve, taken when it was refused that room, and the room it is then granted. Claims are served oldest first, each whole. |
| down | A source while it is blocked by a destination that is down, or by records that a route holds or a destination refused. A destination once it has failed or throttled, and taken no records, for its stall threshold. |
| turn | The one grant at a time that may grow into its account's reserve holds the reserve's turn until it is done growing; a grant taken whole holds none. |
| regex table | The table of one lookup that matches by regex, in a Lookup step or a `lookup` call. A pipeline whose sources differ in kind, record fields, encoding or format has one for each combination of these. Its patterns are compiled when the deployment loads. Each transform thread fills a cache for it with what it learns about matching the patterns. |
| ledger | What a source has read, by key, each key with the entry last kept for it: a file on the worker's disk, read through a page cache that is its memory account's reserve. |
| reserve | The bytes a memory account keeps for its owner alone: a source, a queue, table maintenance, a regex table or all other regexes. A source's reserve is the largest payload every worker takes, and a larger payload borrows the rest from the bank. A destination's reserve is one batch. Table maintenance's reserve is room for a Delta table's checkpoint. A regex table's reserve is room for a small table's caches, or for what one key adds on every transform thread where that is more. The other regexes' reserve is scaled to the size of the compiled deployment. A ledger's reserve is its page cache and what SQLite takes besides it, and a ledger borrows nothing. |

## Formats

| name | what it is |
|---|---|
| format | How bytes outside smeltr are laid out: lines of JSON, Avro, OTLP, Parquet. A source's format says how its payloads are decoded; a destination's says how its records are encoded. |
| text encoding | Which characters the bytes of text spell: UTF-8, Latin-1, or detected. Always the two words. "Encoding" alone is the work of encode. The setting and the function argument are spelled `encoding`. |

## Words these replace

Each of these has been used for something above. The name on the right is the one to use.

| word | use |
|---|---|
| document, for what a destination is sent | record. The website says document for what Elasticsearch stores. |
| ingest | decode, for bytes becoming records. Otherwise name the stage that does the work. |
| chunk | batch. The code's `RecordChunk` is a batch as a source hands it over. |
| event, message, log line | payload before decode, record after |
| byte record, row record, typed row, source record | a record, or a payload if it is not yet decoded |
| reader, for what decodes a format | decode. A reader is the stage. |
| cut, split, break, for dividing a stream | frame |
| land | deliver |
| deliver, for handing a destination what it is to send | send. The code's `Destination::deliver` hands records over and starts sending them. |
| serialize | encode |
| encoding, for UTF-8 and the like | text encoding |
| unit | delivery unit |
| hold, holder, for which worker reads a single-worker source | assignment, assigned worker |
| holdings, lend, queue pool, pool, for memory a stage shares | memory bank, or memory account for what one source or queue holds. |

## The processing model in these terms

1. A source decompresses and frames what it receives into payloads and hands them over in batches. A batch arrives with only its source fields, the payload column among them. A source whose system already gives typed values, as a database query does, hands over a batch that has its records' columns instead.
2. A reader queues each batch for transform and tracks it until it commits.
3. Transform decodes the batch, routes its records, runs their pipelines and encodes the result into payloads, in delivery units for each destination.
4. Egress queues each delivery unit and hands it whole to its destination, whose own threads frame, compress and send its payloads. A destination whose client takes delivery units from many threads at once is handed each one by the transform thread that made it instead of by egress. Egress retries until the destination acknowledges it.
5. Egress tells the reader each delivery unit a destination acknowledges. Once transform has finished with a batch and every delivery unit of it is acknowledged, the reader commits the batch to its source.

Commit and hold act on a whole batch, and retry on a delivery unit. Nothing outside transform touches a record.

These say what must hold. What is built is in [status](status.md), whose row "Only transform touches a record" reads "not built": today some sources decode before transform, and a reader and an egress each touch records.
