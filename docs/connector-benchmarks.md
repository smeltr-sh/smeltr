# Connector benchmarks

`just connector-speed` times each source and each destination alone, through the shipped worker on one core by
default, over a bare link. `CONNECTOR_LINK` runs it instead, or as well, over a link with the latency and loss of a
path between cloud regions.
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
  through its repository as an administrator deploys. Its one pipeline passes records through unchanged.
- **Cores.** The worker runs as on a host of one core: all its threads on the first core, with that core's
  hyperthread sibling left idle, and one transform thread (`SMELTR_WORKER_THREAD_LIMIT=1`). The harness and every
  container share the remaining cores. `CONNECTOR_THREADS=1,2,4` gives the worker that many cores, and a transform
  thread for each.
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
- **The corpus** is the `json_app` reference pipeline's lines, about 330 bytes each.
- **The clock.** A row runs on the same clock as the engine benchmark (`tests/clock.rs`). It warms until two windows
  in a row agree on its speed, then is timed in slices. A row fails when its slices differ by more than the limit in
  `tests/clock.rs`. A source's input is sized from the speed of the row before it, and a row whose input runs out
  before its clock stops runs again on a larger input.
- **Order.** Each row runs at each thread count, then again in the opposite order. A host that slows as it warms
  costs each thread count the same. `CONNECTOR_LINK` picks the link: `bare` (unset), `shaped`, or `both`, which runs
  each row on each link in every round.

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

- **rows/s and MB/s** are what the row moved between the end of its warm-up and its last record. MB counts the
  records' bytes as the harness sent or received them.
- **records/core-s** is the records moved for each second of each core the worker runs on; time the worker spends
  waiting lowers it. **vs fewest threads** is that as a share of the mean, over both rounds, at the same connector's
  fewest threads on the same link.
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
- **A file destination** answers a file's records when it closes the file, so the end of a row waits up to 5 seconds
  after the last record. That makes its rate a floor, closer to the truth the more records the row moves.
- **A peer that saturates** measures the emulator, not the connector. The services are single-node test fixtures,
  so a `<service> thread` row says how fast the fixture goes, not how fast the connector can. The S3, Delta and
  Iceberg rows use SeaweedFS, which uses every core.

## Scaling

With more than one count in `CONNECTOR_THREADS`, a row fails when its **vs fewest threads** is more than 20% from
100%. A worker that scales moves the same number of records for each second of each core, within 20%, at any thread
count. The check stops at the first count at which the peer or the harness's cores saturate, because from there the
service or the harness sets the speed. `just connector-scaling` runs 1, 2, 4 and 8 threads.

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
