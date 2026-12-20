# Connector benchmarks

`just connector-speed` times each source and each destination alone, through the shipped worker on one core's hardware
threads by default, over a bare link. `CONNECTOR_LINK` runs it instead, or as well, over a link with the latency and
loss of a path between cloud regions.
A row is one connector, and every other part of its path is a harness end that takes whatever the worker gives it, so
the row says what that connector sustains, and what held it there.

```mermaid
flowchart LR
  subgraph source
    svc1[(service)] -- link --> w1[worker] --> sink
  end
  subgraph receiver
    sender --> relay -- link --> w2[worker] --> sink2[sink]
  end
  subgraph destination
    sender2[sender] --> w3[worker] -- link --> svc2[(service)]
  end
```

## What a row runs

- **The worker** is the `smeltr` binary built with the `dist` profile, a leader with its worker inside, deployed
  through its repository as an administrator deploys. Its one pipeline is the `json_app` reference pipeline when
  each record holds a line of the corpus in `_raw`, and passes records through unchanged otherwise (a table's rows, a
  syslog message, an OTLP log, a metric sample). A row counts the records it reads, including the ones `json_app`
  drops.
- **Threads.** A row is measured in hardware threads, as a cloud host counts vCPUs, and in whole cores. The worker
  runs as on a c8i of one core (c8i, an AWS instance type with 2 GiB of memory for each vCPU): all of its threads on
  both hardware threads of the first core, one transform thread for each (`SMELTR_WORKER_THREAD_LIMIT`), and 2 GiB of
  memory for each (`SMELTR_WORKER_MEMORY`). The harness and every container share the remaining cores.
  `BENCH_THREADS=2,4,8` gives the worker that many hardware threads, and each count must be a multiple of the
  hardware threads in a core.
- **A source row** seeds its service before the worker starts, then reads it into a sink on this host. Object
  sources read files of 5,000 lines. The Kafka source reads the end of one topic that all its rows share; the topic
  grows to the largest input any row reads.
- **A receiver row** sends from the machine running the test through a relay container to the worker, which
  delivers to a sink on that machine. On the shaped link the relay's link is shaped, so each request and its answer
  cross the link once.
- **A destination row** sends to an HTTP receiver on this host, which answers each request once the destination has
  its records, and writes to the destination's service. The Prometheus receiver gives the remote write destination its
  metric records. Destinations that write files close one every 5 seconds, the
  least they allow.
- **Cleanup.** When a row ends, whether it succeeds or fails, the harness deletes the topic, bucket, container, queue,
  directory, table or index that the row made. The Kafka source's shared topic is kept on purpose, so later runs do not
  seed it again.
- **Services.** A run pauses every live service that none of its rows uses, and unpauses them when it ends, so
  only the services its rows use share the cores the worker is not on. When the next run starts, it removes a relay that
  a killed run left and unpauses the services that the killed run left paused.
- **The corpus** is the `json_app` reference pipeline's lines, about 330 bytes each.
- **The clock.** A row runs on the same clock as the engine benchmark (`tests/clock.rs`). It warms until two windows
  in a row agree on its speed and the bytes the worker's sources hold have settled, full or empty, then is timed in
  slices. A source that is still filling its store would otherwise be timed at the speed it fills, which it does not
  keep once the store is full. A row fails when its slices differ by more than the limit in `tests/clock.rs`. A
  source's input is sized from the speed of the row before it, and a row whose input runs out before its clock stops
  runs again on a larger input. A destination that writes files is timed from one commit to a later commit, not in
  slices, so each timed span covers whole file intervals.
- **Order.** Each of `BENCH_ROUNDS` rounds, two by default, runs each row at each thread count, and every other round
  runs the thread counts in the opposite order. A host that slows as it warms costs each thread count the same.
  `CONNECTOR_LINK` picks the link: `bare` (unset), `shaped`, or `both`, which runs each row on each link at each thread
  count, each round starting from the other link.

## The link

`bench/network/network.env` is the link, and it is the one every live benchmark uses:

- 20 ms each way, so a 40 ms round trip;
- 2 ms of jitter;
- 0.05% loss each way;
- 1 Gbit/s.

`bench/bench-network.sh` puts it on both ends of each container's veth with `tc netem`. Segmentation offload is
off on both ends, so a loss drops one packet and not a 64 KiB segment. A kernel without `sch_netem` refuses the run
rather than measuring a perfect network.

## Reading a row

- **records/s** is the records read each second between the end of a round's warm-up and its last record, as the
  median of the rounds. **Spread** is the fastest round minus the slowest, divided by the median.
- **MB/s in** is the bytes the harness put in for the records read: the lines it seeded, or the request bodies it sent.
  **MB/s out** is the bytes the harness received at its sink. A destination row's output goes to the service, which
  the harness does not count, so that cell is empty.
- **records/thread-s** is the records moved for each second of each hardware thread the worker runs on; time the
  worker spends waiting lowers it. **vs fewest threads** is that as a share of the mean, over every round, at the
  same connector's fewest threads on the same link.
- **Cores used** is the CPU seconds the worker used for each second of the row, and **Peak memory** the most memory
  it held. **Harness busy** is the share of the cores the harness and the services share that were busy.
- **Service cores** is the CPU seconds the service's containers used for each second of the row, so 2.0 means two
  cores busy. It counts every process they ran, including those that ended during the row.
- **Bound by** names the resource that saturated, at nine tenths busy. `smeltr` in a label is the worker.
  `smeltr transform` is the worker's transform threads, on average; `smeltr <thread>` is the worker's busiest other
  thread; and `<service> thread`, such as `postgres thread`, is the busiest thread in the service's containers. Each
  of those is measured against one core. Failing those it says `harness cores` when the cores the harness and the
  services share were busy, and `smeltr cores` when the cores the worker runs on were. `nothing saturated` means no
  resource did: the row waited on round trips, polls or acknowledgements, which a slower link lengthens. A service
  that spreads its work over many threads or processes saturates none of them. Its **Service cores** then shows how
  busy the service was: a value near the cores it can use means the service was the slow side.
- **A peer that saturates** measures the emulator, not the connector. The services are single-node test fixtures,
  so a `<service> thread` row says how fast the fixture goes, not how fast the connector can. The S3, Delta and
  Iceberg rows use SeaweedFS, which uses every core.

## Scaling

With more than one count in `BENCH_THREADS`, a row fails when its **vs fewest threads** is more than 20% from 100%.
A worker that scales moves the same number of records for each second of each hardware thread, within 20%, at any thread
count. The check stops at the first count at which the peer or the harness's cores saturate, because from there the
service or the harness sets the speed. `just connector-scaling` runs 2, 4, 8 and 16 threads, one to eight cores.

## Not covered

- **The S2S receiver.** Only a universal forwarder speaks S2S, and the one in `tests/live/compose.live.yaml` clones to three test
  receivers.
- **The S3 SQS source.** It takes S3 and SQS at one endpoint, and SeaweedFS has no SQS. The S3 list source's row
  times how it fetches objects.
- **The HTTP GET and Okta sources.** They read one page per poll, so a rate measures the poll interval.
- **The Log Analytics destination.** It has no emulator.
- **The metrics and logs sources.** They cross no network.

## Results

Run on an Intel Core i7-8650U, 4 cores and 8 threads, Linux Mint 22.3.

| Connector | Link | Threads | rows/s | MB/s | Bound by |
|---|---|---:|---:|---:|---|
