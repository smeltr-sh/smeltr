# Engine benchmarks

`just engine-speed` times smeltr beside Logstash, Vector and Apache NiFi doing the same work on the same machine. Each
engine runs in a container with the same cores and the same memory. It takes the same records, either pushed to it
over HTTP or pulled from a Kafka topic, and delivers what its pipeline makes the same way. Before an engine is timed,
every document it makes of the first 20,000 records is compared with what the pipeline must make; after it is timed,
the records it delivered are counted against the records it took. A run is one engine doing one pipeline over one
transport on some number of cores. A run that fails either test is reported as failed, not timed.

```mermaid
flowchart LR
  subgraph harness [the other cores]
    sender
    sink
    t1[(input topic)]
    t2[(output topic)]
  end
  subgraph container [the engine's cores and memory]
    e1[engine]
    e2[engine]
  end
  sender -- HTTP --> e1 -- HTTP --> sink
  t1 -- Kafka --> e2 -- Kafka --> t2
```

## Engines

| Engine | Image | License |
|---|---|---|
| smeltr | the `optimized` binary on Ubuntu 24.04 | - |
| Logstash | `docker.elastic.co/logstash/logstash-oss:9.5.6` | Apache-2.0 |
| Vector | `timberio/vector:0.62.0-debian` | MPL-2.0 |
| NiFi | `apache/nifi:2.12.0` | Apache-2.0 |

NiFi has two entries. `nifi` maps records in a processor of its own, packaged as a NAR, as a NiFi shop that normalizes
its data builds one. `nifi-groovy` maps them in a Groovy script, as stock NiFi does with no code of its own. They
differ only in the mapping, and passthrough has none, so `nifi-groovy` runs `json_app` alone.

Each engine is set up for throughput with its documented settings only, at the values its documentation advises, or
where it advises none, at the value past which more stopped adding speed. Its pipelines are in `tests/engines/`, under
its name, and its transports and settings in `tests/engines/mod.rs`.

- **smeltr** runs its defaults, as one process holding its leader and a worker.
- **Logstash** runs batches of 1,000 events, larger than its default 125, as its tuning guide advises. Its heap is half
  the container's memory and at most 8 GB, the most its JVM settings guide advises. Its HTTP input lets 1,024 requests
  wait, more than the sender's 256 open, because at its default 200 it would answer the rest busy. The timeout of each grok covers the whole event, not each pattern (`timeout_scope => "event"`),
  which the grok documentation calls usually better.
- **Vector** runs a worker thread for each hyperthread.
- **NiFi** runs a flow the harness builds through its REST API: the transport's consumer, the mapping, and the
  transport's producer. The consumer runs a task for each hyperthread over Kafka and one over HTTP, the mapping a task
  for each hyperthread, the producer two for each hyperthread over Kafka and eight for each over HTTP, past which more
  stopped adding speed, and the thread pool has four threads for each hyperthread, the most NiFi's administration guide
  advises. A mapping that reads records is given their schema rather than inferring one. A delivery that fails goes back to
  the producer, as the other engines retry it. Its heap is half the container's memory.

## Transports

- **HTTP** is the receiver case. The harness's sender posts 2,000 records a request, or the number `ENGINE_PER_REQUEST` names, 256 requests at once, to each
  engine's HTTP listener. Every engine answers a request once it holds its records, before it delivers them: Logstash
  and NiFi cannot answer later, and smeltr and Vector answer on receipt unless told otherwise. A busy answer is
  retried after the time it names, or after a wait that doubles up to a second. Each engine posts what it makes to the
  harness's sink, which runs a thread for each of the harness's hyperthreads. Every request is gzipped, at its sender's
  default level: gzip is the one encoding every engine both takes and sends over HTTP.
- **Kafka** is the pull case. One Apache Kafka 4.4.0 broker, or a cluster of the number `ENGINE_BROKERS` names, serves
  every run, on the harness's cores, with its log on tmpfs so the disk sets no limit, and its socket buffers sized by the OS so Kafka's 100 KiB default sets none either. Each pipeline's records go to one input topic, spread
  evenly over its partitions, which number one for each hyperthread the engine may have and never fewer than 16. Before
  each run the harness adds the records the topic still lacks for two runs' worth, and commits the run's own group at
  the offset where the last two runs' worth begins, so the run consumes exactly those records, to the topic's end. Each run produces to a topic of its own,
  which the harness counts by its offsets.
  Each engine uses its own Kafka client, with a consumer thread for each hyperthread where it has them, the producer
  batching as the client batches by default, every write acknowledged by the broker, and no transactions. Every topic
  has one replica, so a write that all its replicas acknowledge is acknowledged by one broker. Every producer, the
  harness's and each engine's, compresses its batches with zstd at level 3, which
  is the Java clients' own level: Logstash's and NiFi's Kafka outputs offer the codec but not its level.

## Pipelines

**passthrough** forwards each record as it came, and every engine sends the bytes it read with nothing of its own
added. Smeltr's destination writes each record's text, Vector encodes its events as text, and NiFi moves the bytes it
took. Logstash over Kafka writes each event's message. Over HTTP, Logstash posts many events to a request only as a
JSON array of them, so it reads each record as JSON and removes the fields its input adds before it posts them.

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

## Checking a run

Each engine is checked once for each pipeline and transport, on the fewest cores a run gives it. The check sends it
the first 20,000 records and compares the documents that arrive with those the pipeline must make, as a multiset: no
document missing, none extra, none different. A passthrough document must be the record itself. A `json_app` or
`suricata` document must be the reference's, each instant in it the same instant written in UTC to any precision.

Each timed run is counted when it ends. Over HTTP the sender stops and the sink must receive, record for record, what
the engine accepted. Over Kafka the engine reads the whole input topic and the output topic must hold every record it
keeps. More is a duplicate and less is a loss, and either fails the run.

## What a run runs

- **Threads.** A row is measured in hardware threads, set by `BENCH_THREADS`. The engine's container gets them as
  whole physical cores, the first ones, so the count is a multiple of a core's threads. The harness runs on the other
  cores, so it never shares a core with the engine. Published runs give the engine a host of its own, named by
  `ENGINE_DOCKER_HOST`, so the harness has every core of the other.
- **The harness's ceiling.** Before any engine runs, the harness measures, for each way input reaches an engine, the
  most records a second it can supply. A stand-in for an engine, on the engine's cores, takes the input and does
  nothing else with it:
  - pushed over HTTP, the harness's own sink answers each request. A request costs it what it costs an engine, so its
    rate is scaled to every harness core busy;
  - over syslog, a listener counts the lines;
  - over Kafka, a consumer and a producer for each hyperthread copy the input topic to another, every write
    acknowledged. Each record costs it what it costs an engine's client, so its rate is scaled to every harness core
    busy;
  - over S3 and SQS, eight readers for each hyperthread take each announcement, fetch its object and delete it.

  A row faster than 70% of its ceiling may be the harness's speed, so it is reported as harness-bound, not as the
  engine's.
- **Memory.** Every container gets the same limit, 8 GB unless `ENGINE_MEMORY_GB` says more.
- **Disk.** A run fails when less than 5 GB of the disk is free, before or while it runs: NiFi keeps its queues on the
  disk and slows as it fills.
- **The clock** starts when the engine has warmed: it has delivered a tenth of the run's records, has run for at least
  20 seconds, and has delivered in its last 5-second window a number of records within 5% of the window before. An
  engine not steady after 120 seconds starts the clock anyway. This lets the JVM engines compile their hot paths
  first. The clock runs for 30 seconds, read in 10-second slices. A run with a slice more than 20% above or below the
  median slice is invalid: a stall or a swing would otherwise only lower its average. An S3 or Azure Blob output's
  count moves a whole object at a time, which no 5- or 10-second window can compare, so its run warms as above
  without the steady check, and is timed from one object to the first object 30 or more seconds later, so the clock
  spans whole intervals. The count is read once a second, so either end of the clock is at most a second late.
- **Finite inputs.** Kafka, syslog and S3 hold a quarter more than what the same engine's last run of the same
  pipeline and transport delivered over that run's warm-up, one more 5-second window and the clock, scaled to this
  run's cores; the first such run holds 100,000 records. A run whose input runs out before its clock stops runs again
  once. The rerun is sized the same way, from the longest warm-up and the speed the run reached: its fastest window's,
  or the whole run's if that is faster. A run that runs out again is invalid. A case whose last run ran out starts its
  next round sized that way. The S3 bucket starts with `ENGINE_ROWS` records, and a run that needs more fills the bucket
  to that number first.
- **Order.** Each of `BENCH_ROUNDS` rounds, three by default, does every run. Each round starts with a different engine
  and runs the thread counts in the reverse of the order the round before used, so a host that slows as it warms costs
  every engine alike.

## Differences that remain

The engines are built differently, and some of the difference cannot be set away. The runs do not show these:

- **NiFi keeps its data on disk.** Its flowfile, content and provenance repositories are written to the container's
  disk, so what it accepts survives a restart. The other engines hold what is in flight in memory. This can cost NiFi
  speed, and its page cache counts toward its container's memory and its peak.
- **NiFi's HTTP listener takes requests without credentials.** ListenHTTP authenticates only TLS client
  certificates. The other engines check a password or a token on every request, which favours NiFi a little.
- **Kafka offsets are committed differently.** Smeltr, and Vector with its sink acknowledging, commit an offset once
  its records are delivered. NiFi commits once they are in its repositories, and Logstash commits on its client's
  interval, whatever became of them, which favours Logstash a little.
- **NiFi's passthrough moves blobs.** A Kafka message or a request body passes through NiFi as one piece of content,
  while the other engines read it as records, one event each. This favours NiFi in passthrough.
- **Smeltr's container runs its leader as well as its worker**, as a standalone smeltr does, and the cores and memory
  counted include both. This costs smeltr a little.

## Reading a run

- **records/s** is input records a second, the median of the rounds. **Spread** is the fastest round minus the
  slowest, divided by the median.
- **MB/s in** is the bytes the harness put in for the records read, in MB of 10^6 bytes: the lines it seeded, or the
  request bodies it sent. **MB/s out** is the bytes the harness received, at its sink or its object store. A row to
  Kafka delivers to the broker, which the harness does not count, so that cell is empty.
- **records/thread-s** divides records/s by the hardware threads the engine was given. **vs fewest threads** is that
  as a share of the same row's at its fewest threads. A smeltr row more than 20% from 100% fails the run, as a
  connector row does; another engine's row only shows it.
- **Cores used** is the CPU the container used, in cores, as its cgroup counts it.
- **Peak memory** is the most the container held, page cache included, as its cgroup counts it.
- **Service cores** is what the service at the other end used: the Kafka broker, or the object store. Near the number
  of cores the harness has, the service set the run's speed.
- **Harness busy** is how busy the harness's cores were, the broker included.
- **gzip ratio** is the bytes the engine's compressor took in for each byte it delivered, on a row that delivers over
  HTTP or to an object store; there every engine gzips at its own default level.
- **Of harness ceiling** is the row's records/s as a share of the harness's ceiling for its input. Over 70%, the row
  reads harness-bound.
- **Bound by** names the resource that saturated, at nine tenths busy, as
  [connector-benchmarks.md](connector-benchmarks.md) describes it, with the engine's name in place of `smeltr`.

## Results

RESULTS
