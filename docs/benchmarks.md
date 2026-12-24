# Benchmarks

`tests/connector-speed.rs` is one benchmark with two kinds of row. A connector row (`just connector-speed`) times one
source or one destination of smeltr alone, through the shipped worker, and says what that connector sustains and what
held it there. An engine row (`just engine-speed`) times smeltr beside Logstash, Vector and Apache NiFi doing the same
work in containers with the same cores and memory, and checks what each makes before it is timed. Every row runs on the
same clock, in the same sweep of thread counts and rounds. Each kind prints a table with the same columns and writes a
results file of the same form, and a smeltr row that does not scale fails the run.

```mermaid
flowchart LR
  subgraph connector [connector rows]
    svc1[(service)] -- link --> w1[worker] --> sink1[sink]
    sender1[sender] --> relay -- link --> w2[worker] --> sink2[sink]
    sender2[sender] --> w3[worker] -- link --> svc2[(service)]
  end
  subgraph engine [engine rows]
    sender3[sender] -- HTTP --> e1[engine] -- HTTP --> sink3[sink]
    t1[(input topic)] -- Kafka --> e2[engine] -- Kafka --> t2[(output topic)]
  end
```

## Every row

- **Rows, rounds and runs.** A row is one subject at one thread count: a connector on a link, or an engine doing one
  pipeline over one transport. A round times every row once, and a row's numbers are the median of its rounds. A run is
  one `just` invocation, every round of it.
- **Threads.** A row gets whole cores, the first ones, and counts them in hardware threads, as a cloud host counts
  vCPUs; so each count in `BENCH_THREADS` is a multiple of a core's hardware threads. The harness and the services run
  on the other cores, so they never share a core with what is timed. Unset, a connector row runs on one core's threads,
  and an engine row on one core's, then two cores'.
- **Warm-up.** The clock starts when the row has warmed: it has delivered a tenth of its records, has run for at least
  20 seconds, and has delivered in its last 5-second window a number of records within 5% of the window before. A row
  not steady after 120 seconds starts the clock anyway. This lets the JVM engines compile their hot paths first. A
  worker whose sources hold bytes also warms until what they hold has settled, full or empty: a source still filling its
  store would otherwise be timed at the speed it fills, which it does not keep once the store is full.
- **The clock** runs for 30 seconds, read in 10-second slices. A row with a slice more than 20% above or below the
  median slice is invalid: a stall or a swing would otherwise only lower its average. The count is read once a second,
  so either end of the clock is at most a second late.
- **Whole files.** A count that moves a whole file at a time, as a destination that writes files or an S3 or Azure Blob
  output does, changes in steps, so no window compares it. Its row warms without the steady check, and is timed from one
  file to the first file 30 or more seconds later, so the clock spans whole intervals.
- **Finite inputs.** A seeded input holds a quarter more than the records the same subject would read, at the rate of
  its last round at this thread count, over that round's warm-up, one more 5-second window and the clock.
  - With no such round, the rate is that of the subject's last round at any thread count, not scaled to this row's.
  - A subject's first row holds 100,000 records.
  - A row whose input runs out before its clock stops reruns, at most twice, at the rate of its median window,
    or of the whole run if that is faster.
    - The first rerun sizes for a 20-second warm-up. If that is no larger than the input that ran out, it sizes for 120
      seconds.
    - The second sizes for 120 seconds. A row that runs out on both is invalid.
  - A row whose last round ran out starts its next round sized for the 20-second warm-up.
- **Order.** `BENCH_ROUNDS` sets the rounds: two rounds by default for connector rows, three for engine rows. Each round
  starts with a different subject, the next link for a connector or the next engine, and runs the thread counts in the
  reverse of the order the round before used, so a host that slows as it warms costs every subject and thread count
  alike.
- **Leftovers.** A run stopped by a signal removes what it started. A run killed outright leaves it, so each run starts
  by stopping what a run no longer alive left: its smeltrs, and the containers it started, on the harness's host and on
  the engine host.
- **Results.** Each run prints its rows in one table, and writes them to `target/benchmarks/results.json`, in place of
  the last run's file. The file holds what a reader needs to check each number: the commit and settings, the hosts, each
  engine's image, the harness's ceilings, and each row's check and every round it was timed.

## Connector rows

`CONNECTOR` picks the rows whose name holds it. A row is one connector, and every other part of its path is a harness
end that takes whatever the worker gives it.

- **The worker** is the `smeltr` binary built with the `optimized` profile, a leader with its worker inside, deployed
  through its repository as an administrator deploys. Its one pipeline is the `json_app` reference pipeline when each
  record holds a line of the corpus in `_raw`, and passes records through unchanged otherwise (a table's rows, a syslog
  message, an OTLP log, a metric sample). A row counts the records it reads, including the ones `json_app` drops. The
  worker runs as on a c8i ([an AWS instance type](https://aws.amazon.com/ec2/instance-types/c8i/) with 2 GiB of memory
  for each vCPU): one transform thread for each hardware thread it is given (`SMELTR_WORKER_THREAD_LIMIT`), and 2 GiB of
  memory for each (`SMELTR_WORKER_MEMORY`).
- **A source row** seeds its service before the worker starts, then reads it into a sink on this host. Object sources
  read files of 5,000 lines, compressed with zstd at level 3. Uncompressed, a row's files at 2 threads came to 22 GB,
  which Azurite served from disk, so the row timed the disk: its disk reads tracked its slices. Compressed, they fit in
  the memory of a host with 15 GB. Not measured at more threads. The Kafka source reads the end of one topic that all
  its rows share; the topic grows to the largest input any row reads. A SQL source reads a table of 1 million rows over
  and over, so its input never runs out. Its query starts again at the first row after the last, and counts the laps in
  a column of its own. The Delta and Iceberg sources each use a single table shared by all benchmark rows. When a row
  needs more records than its table has, Trino adds them, with its target file size set to 16 MB. Each line in a table
  starts with a hash and a space, 33 bytes that the row's MB/s does not count. The S3 SQS source reads S3 and SQS at
  one endpoint, nginx in front of SeaweedFS and ElasticMQ.
- **A receiver row** sends from the harness's host through a relay container to the worker, which delivers to a sink on
  that host. On the shaped link the relay's link is shaped, so each request and its answer cross the link once. The S2S
  receiver takes the lines from 64 forwarders that the harness simulates, each on a connection of its own. They ask for
  no acknowledgements, which is
  [a forwarder's default](https://help.splunk.com/en/splunk-enterprise/forward-and-process-data/forwarding-and-receiving-data/10.2/perform-advanced-configuration/protect-against-loss-of-in-flight-data).
- **A destination row** sends to an HTTP receiver on this host, which answers each request once the destination has its
  records, and writes to the destination's service. The Prometheus receiver gives the remote write destination its
  metric records. The PostgreSQL destination writes to a table with a trigger that discards every row, preventing the
  test from measuring PostgreSQL disk performance. Destinations that write files close one every 5 seconds, the least
  they allow. The GCS destination row finishes each file at 4 MiB, under the 8 MiB at which an upload becomes
  multipart, because its emulator refuses multipart uploads
  ([fake-gcs-server#852](https://github.com/fsouza/fake-gcs-server/issues/852)). Because this test doesn't measure
  multipart uploads, its throughput isn't directly comparable to the S3 and Azure Blob benchmarks, which use files up
  to 512 MiB.
- **Cleanup.** When a row ends, whether it succeeds or fails, the harness deletes the topic, bucket, container, queue,
  directory, table or index that the row made. The shared topics and tables for the Kafka, Delta, and Iceberg sources
  are intentionally kept so later runs do not need to re-seed them. `just down` deletes them.
- **Services.** A run pauses every live service that none of its rows uses, and unpauses them when it ends, so only the
  services its rows use share the cores the worker is not on. When the next run starts, it unpauses the services that a
  killed run left paused.
- **The corpus** is the `json_app` reference pipeline's lines, about 330 bytes each.
- **The link.** `CONNECTOR_LINK` picks it: `bare` (unset), `shaped`, or `both`, which runs each row on each link.

### The link

`bench/network/network.env` is the link, and it is the one every live benchmark uses:

- 20 ms each way, so a 40 ms round trip;
- 2 ms of jitter;
- 0.05% loss each way;
- 1 Gbit/s.

`bench/bench-network.sh` puts it on both ends of each container's veth with `tc netem`. Segmentation offload is off on
both ends, so a loss drops one packet and not a 64 KiB segment. A kernel without `sch_netem` refuses the run rather than
measuring a perfect network.

### Not covered

- **The HTTP GET and Okta sources.** They read one page per poll, so a rate measures the poll interval.
- **The Log Analytics destination.** It has no emulator.
- **The metrics and logs sources.** They cross no network.

## Engine rows

`ENGINES`, `ENGINE_PIPELINES` and `ENGINE_TRANSPORTS` pick the rows by name. A row is one engine doing one pipeline over
one transport. Before an engine is timed, every record it makes of the first 20,000 records is compared with what the
pipeline must make; after it is timed, the records it delivered are counted against the records it took. A row that
fails either test is reported as failed, not timed.

### Engines

| Engine | Image | License |
|---|---|---|
| smeltr | the `optimized` binary on Ubuntu 24.04 | - |
| Logstash | `docker.elastic.co/logstash/logstash-oss:9.5.6` | Apache-2.0 |
| Vector | `timberio/vector:0.62.0-debian` | MPL-2.0 |
| NiFi | `apache/nifi:2.12.0` | Apache-2.0 |

NiFi has two entries. `nifi` maps records in a processor of its own, packaged as a NAR, as a NiFi shop that normalizes
its data builds one. `nifi-groovy` maps them in a Groovy script, as stock NiFi does with no code of its own. They differ
only in the mapping, and passthrough has none, so `nifi-groovy` runs `json_app` alone.

Each engine is set up for throughput with its documented settings only, at the values its documentation advises, or
where it advises none, at the value past which more stopped adding speed. Its pipelines are in `tests/engines/`, under
its name, and its transports and settings in `tests/engines/mod.rs`.

- **smeltr** runs its defaults, as one process holding its leader and a worker.
- **Logstash** runs batches of 1,000 events, larger than its default 125, as its tuning guide advises. Its heap is half
  the container's memory and at most 8 GB, the most its JVM settings guide advises. Its HTTP input lets 1,024 requests
  wait, more than the sender's 256 open, because at its default 200 it would answer the rest busy. The timeout of each
  grok covers the whole event, not each pattern (`timeout_scope => "event"`), which the grok documentation calls usually
  better.
- **Vector** runs a worker thread for each hardware thread.
- **NiFi** runs a flow the harness builds through its REST API: the transport's consumer, the mapping, and the
  transport's producer. The consumer runs a task for each hardware thread over Kafka and one over HTTP, the mapping a
  task for each hardware thread, the producer two for each hardware thread over Kafka and eight for each over HTTP, past
  which more stopped adding speed, and the thread pool has four threads for each hardware thread, the most NiFi's
  administration guide advises. A mapping that reads records is given their schema rather than inferring one. A delivery
  that fails goes back to the producer, as the other engines retry it. Its heap is half the container's memory.

### Transports

- **HTTP** is the receiver case. The harness's sender posts 2,000 records a request, or the number `ENGINE_PER_REQUEST`
  names, 256 requests at once, to each engine's HTTP listener. Every engine answers a request once it holds its records,
  before it delivers them: Logstash and NiFi cannot answer later, and smeltr and Vector answer on receipt unless told
  otherwise. A busy answer is retried after the time it names, or after a wait that doubles up to a second. Each engine
  posts what it makes to the harness's sink, which runs a thread for each of the harness's hardware threads. Every
  request is gzipped, at its sender's default level: gzip is the one encoding every engine both takes and sends over
  HTTP.
- **Kafka** is the pull case. One Apache Kafka 4.4.0 broker, or a cluster of the number `ENGINE_BROKERS` names, serves
  every run, on the harness's cores, with its log on tmpfs so the disk sets no limit, and its socket buffers sized by
  the OS so Kafka's 100 KiB default sets none either. Each pipeline's records go to one input topic, spread evenly over
  its partitions, which number one for each hardware thread the engine may have and never fewer than 16. Before each
  round of a row the harness adds the records the topic still lacks for the row's input, and commits the row's own group
  at the offset where the topic's last records of that input begin, so the engine consumes exactly those records, to the
  topic's end. Each round of a row produces to a topic of its own, which the harness counts by its offsets. Each engine
  uses its own Kafka client, with a consumer thread for each hardware thread where it has them, the producer batching as
  the client batches by default, every write acknowledged by the broker, and no transactions. Every topic has one
  replica, so a write that all its replicas acknowledge is acknowledged by one broker. Every producer, the harness's and
  each engine's, compresses its batches with zstd at level 3, which is the Java clients' own level: Logstash's and
  NiFi's Kafka outputs offer the codec but not its level.

### Pipelines

**passthrough** forwards each record as it came, and every engine sends the bytes it read with nothing of its own added.
Smeltr's destination writes each record's text, Vector encodes its events as text, and NiFi moves the bytes it took.
Logstash over Kafka writes each event's message. Over HTTP, Logstash posts many events to a request only as a JSON array
of them, so it reads each record as JSON and removes the fields its input adds before it posts them.

**json_app** is the `json_app` reference pipeline: parse the JSON, drop the debug lines, compute `event.duration` in
nanoseconds, move the application's fields to their ECS names, and leave out the rest. Each engine maps a record so:

| Engine | Pipeline |
|---|---|
| smeltr | five steps, in `tests/reference/json_app.rs`: a JSON parser typing `ts`, `level`, `attempt` and `latency_ms`; an `if` dropping debug; an `eval` computing `event.duration` and copying the fields that move; a `rename` of the typed fields; an `eval` setting the fields left out to null |
| Logstash | `tests/engines/logstash/json_app.conf`: `json`, a conditional `drop`, `date`, one Ruby filter line for `event.duration`, which no core filter can compute, and a `mutate` renaming and removing |
| Vector | `tests/engines/vector/json_app.vrl`, one `remap` |
| NiFi | `tests/engines/nifi/nar/`, a Java processor reading and writing records through NiFi's JSON reader and writer |
| NiFi Groovy | `tests/engines/nifi/json_app.groovy`, a ScriptedTransformRecord, with the reader's schema in `json_app.avsc` |

**suricata** is the Suricata reference pipeline, over Suricata's EVE events: parse the JSON, keep what Suricata sent
under `suricata.eve`, map each event type's fields to ECS, and enrich both ends of the connection from four lookup
tables. Every engine reads the same four files, mounted read-only:

| File | Holds | Looked up by |
|---|---|---|
| `city.mmdb` | a City database of the corpus's public addresses | address: country, city, location |
| `networks.mmdb` | the company's networks | address, the network that holds it: site, tier, business unit |
| `domains.csv` | listed domains | exact name: category, owner |
| `domain-patterns.csv` | domain regexes, in order | the first that matches: verdict, reason |

Both databases are synthetic, written by the harness from the corpus (`tests/reference/mmdb.rs`), so no licensed
database is needed. The City database carries the type tag `GeoIP2-City`, since Logstash's `geoip` filter and Vector's
`geoip` table read only MaxMind's own database types.

| Engine | Pipeline |
|---|---|
| smeltr | the steps in `tests/reference/suricata.rs`, with an `mmdb` table for each database and a `csv` table for each list |
| Logstash | `tests/engines/logstash/suricata.conf`: `json`, `mutate` and conditionals for the mapping, `geoip` for each end, and a Ruby filter for the timestamps, the sums and the three company tables. The `date` filter keeps only milliseconds, `geoip` refuses a non-MaxMind database type, and `translate` takes a two-column CSV and matches its regexes leftmost, not first; the Ruby filter reads the networks with the MaxMind reader the `geoip` filter ships |
| Vector | `tests/engines/vector/suricata.vrl`, one `remap`, over the enrichment tables in `suricata.tables.json`: `geoip`, `mmdb` and a CSV `file` table. VRL compiles only regexes written in the program, so the five patterns are written there, in the file's order. Over Kafka it runs its log namespace, which is in beta: in its default namespace, its Kafka source writes the message's time over EVE's own `timestamp` |
| NiFi | `tests/engines/nifi/nar/`, a Java processor that reads each line as a JSON tree, since `suricata.eve` keeps objects of whatever shape each event type gives them, and reads the tables with MaxMind's reader and Commons CSV. Its properties are in `tests/engines/nifi/suricata.json` |

### Checking a row

Each engine is checked once for each pipeline and transport, on the fewest cores a row gives it. The check sends it the
first 20,000 records and compares the records that arrive with those the pipeline must make, as a multiset: no record
missing, none extra, none different. A passthrough record must arrive as it was sent. A `json_app` or `suricata` record
must be the reference's, each instant in it the same instant written in UTC to any precision.

Each timed round is counted when it ends. Over HTTP the sender stops and the sink must receive, record for record, what
the engine accepted. Over Kafka the engine reads the whole input topic and the output topic must hold every record it
keeps. More is a duplicate and less is a loss, and either fails the row.

### What a row runs

- **A host of its own.** Published rows give the engine a host of its own, named by `ENGINE_DOCKER_HOST`, so the harness
  has every core of the other.
- **The harness's ceiling.** Before any engine runs, the harness measures, for each way input reaches an engine, the
  most records a second it can supply. A stand-in for an engine, on the engine's cores, takes the input and does nothing
  else with it:
  - pushed over HTTP, the harness's own sink answers each request. A request costs it what it costs an engine, so its
    rate is scaled to every harness core busy;
  - over syslog, a listener counts the lines;
  - over Kafka, a consumer and a producer for each hardware thread copy the input topic to another, every write
    acknowledged. Each record costs it what it costs an engine's client, so its rate is scaled to every harness core
    busy;
  - over S3 and SQS, eight readers for each hardware thread take each announcement, fetch its object and delete it.

  A row faster than 70% of its ceiling may be the harness's speed, so it is reported as harness-bound, not as the
  engine's.
- **Memory.** Every container gets the same limit, 8 GB unless `ENGINE_MEMORY_GB` says more.
- **Disk.** A run fails when less than 5 GB of the disk is free, before or while it runs: NiFi keeps its queues on the
  disk and slows as it fills.
- **The S3 bucket** starts with `ENGINE_ROWS` records, and a row that needs more fills the bucket to that number first.

### Differences that remain

The engines are built differently, and some of the difference cannot be set away. The results do not account for these:

- **NiFi keeps its data on disk.** Its flowfile, content and provenance repositories are written to the container's
  disk, so what it accepts survives a restart. The other engines hold what is in flight in memory. This can cost NiFi
  speed, and its page cache counts toward its container's memory and its peak.
- **NiFi's HTTP listener takes requests without credentials.** ListenHTTP authenticates only TLS client certificates.
  The other engines check a password or a token on every request, which favours NiFi a little.
- **Kafka offsets are committed differently.** Smeltr, and Vector with its sink acknowledging, commit an offset once its
  records are delivered. NiFi commits once they are in its repositories, and Logstash commits on its client's interval,
  whatever became of them, which favours Logstash a little.
- **NiFi's passthrough moves blobs.** A Kafka message or a request body passes through NiFi as one piece of content,
  while the other engines read it as records, one event each. This favours NiFi in passthrough.
- **Smeltr's container runs its leader as well as its worker**, as a standalone smeltr does, and the cores and memory
  counted include both. This costs smeltr a little.

## Reading a row

- **records/s** is input records a second between the end of a round's warm-up and the end of its clock, as the median
  of the rounds. **Spread** is the fastest round minus the slowest, divided by the median.
- **MB/s in** is the bytes the harness put in for the records read, in MB of 10^6 bytes: the lines it seeded, or the
  request bodies it sent. **MB/s out** is the bytes the harness received, at its sink or its object store. A connector
  destination writes to its service, and an engine row to Kafka to the broker, which the harness does not count, so that
  cell is empty.
- **records/thread-s** is records/s divided by the hardware threads the worker or the engine was given; time spent
  waiting lowers it. **vs fewest threads** is that as a share of the mean, over every round, of the same row's at its
  fewest threads.
- **Cores used** is the CPU seconds the worker or the engine's container used for each second of the row, and **Peak
  memory** the most memory it held, an engine's page cache included, as its cgroup counts it.
- **Service cores** is the CPU seconds the service at the other end used for each second of the row, so 2.0 means two
  cores busy: a connector's service, the relay, the Kafka broker, or the object store. It counts every process its
  containers ran, including those that ended during the row.
- **Harness busy** is the share of the cores the harness and the services share that were busy.
- **Of harness ceiling** is an engine row's records/s as a share of the harness's ceiling for its input. Over 70%, the
  row reads harness-bound.
- **Bound by** names the resource that saturated, at 90% busy. `smeltr` in a label is the worker, and an engine row puts
  the engine's name in its place. `smeltr transform` is the worker's transform threads, on average; `smeltr <thread>` is
  its busiest other thread; and `<service> thread`, such as `postgres thread`, is the busiest thread in the service's
  containers. Each of those is measured against one core. Failing those it says `harness cores` when the cores the
  harness and the services share were busy, and `smeltr cores` when the cores the worker runs on were. `nothing
  saturated` means no resource did: the row waited on round trips, polls or acknowledgements, which a slower link
  lengthens. A service that spreads its work over many threads or processes saturates none of them. Its **Service
  cores** then shows how busy the service was: a value near the cores it can use means the service was the slow side.
- **A peer that saturates**, the service at the other end, measures the emulator, not the connector. The services are
  single-node test fixtures, so a `<service> thread` row says how fast the fixture goes, not how fast the connector can.
  The S3, Delta and Iceberg rows use SeaweedFS, which uses every core.
- The results file also holds each engine row's **gzip ratio**: the bytes the engine's compressor took in for each byte
  it delivered, on a row that delivers over HTTP or to an object store, where every engine gzips at its own default
  level.

## Scaling

With more than one count in `BENCH_THREADS`, a smeltr row fails the run when its **vs fewest threads** is more than 20%
from 100%. A worker that scales moves the same number of records for each second of each hardware thread, within 20%, at
any thread count. The check stops at the first count at which the peer or the harness's cores saturate, or the row is
harness-bound, because from there the service or the harness sets the speed. Another engine's rows show their scaling
and fail nothing. `just connector-scaling` runs connector rows at 2, 4, 8 and 16 threads, one to eight cores.
