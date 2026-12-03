<script lang="ts">
  import { onMount } from 'svelte';
  import Explorer from '#lib/components/benchmarks/Explorer.svelte';
  import RunPanel from '#lib/components/benchmarks/RunPanel.svelte';
  import Configs from '#lib/components/benchmarks/Configs.svelte';
  import {
    at,
    decodeLines,
    encodeLines,
    engineLabel,
    featured,
    MEASURES,
    PIPELINE_NAMES,
    points,
    presets,
    RESULTS,
    rowOf,
    SOURCE,
    smeltrCommits,
    TRANSPORT_NAMES,
    type Host,
    type Line,
    type Picked,
  } from '#lib/benchmarks.ts';

  const PRESETS = presets();
  const lead = featured();
  const leadLines: Line[] = PRESETS['Engines on one pipeline'] ?? [];
  let lines: Line[] = $state(leadLines.map((l) => ({ ...l })));
  let picked: Picked = $state({ line: 0, threads: lead?.point.threads ?? 0 });

  // A shared view comes in the link's query, and the link follows the view, so it can be copied at any time.
  onMount(() => {
    const shared = decodeLines(new URLSearchParams(location.search).get('lines') ?? '');
    if (shared.length) lines = shared;
  });
  $effect(() => {
    const url = new URL(location.href);
    url.searchParams.set('lines', encodeLines(lines));
    history.replaceState(history.state, '', url);
  });

  const line = $derived(lines[Math.min(picked.line, lines.length - 1)]);
  const row = $derived(line && rowOf(line));
  const runThreads = $derived.by(() => {
    const ps = row ? points(row) : [];
    return ps.find((p) => p.threads === picked.threads)?.threads ?? ps.at(-1)?.threads;
  });

  const fmt = (n: number) => Math.round(n).toLocaleString('en-US');
  const measured = new Date(RESULTS.finished_unix_s * 1000).toISOString().slice(0, 10);
  const commits = smeltrCommits();
  // Which build ran over which transports, where they differ: "410213a for Kafka and 43eecc1 for HTTP".
  const builds = commits
    .map((c) => {
      const over = (RESULTS.sources ?? [])
        .filter((s) => s.commit.startsWith(c))
        .map((s) => TRANSPORT_NAMES[s.transport] ?? s.transport);
      return `${c} for ${[...new Set(over)].join(' and ')}`;
    })
    .join(' and ');
  const gib = (b: number | null) => b && `${Math.round(b / 2 ** 30)}\u00a0GiB`;
  const host = (h: Host) =>
    [
      h.machine,
      h.cpu,
      h.threads && `${h.threads} hardware threads`,
      gib(h.memory_bytes),
      h.os,
      h.kernel && `kernel ${h.kernel}`,
      h.docker && `Docker ${h.docker}`,
    ]
      .filter(Boolean)
      .join(' · ');
  const twoHosts = 'ENGINE_DOCKER_HOST' in RESULTS.settings;
  const machines = !twoHosts
    ? RESULTS.engine_host.machine
    : RESULTS.engine_host.machine === RESULTS.harness_host.machine
      ? `${RESULTS.engine_host.machine} × 2`
      : `${RESULTS.engine_host.machine} for the engines, ${RESULTS.harness_host.machine} for the harness`;
  const rounds = Number(RESULTS.settings.ENGINE_ROUNDS ?? 3);
  const brokers = Number(RESULTS.settings.ENGINE_BROKERS ?? 1);
  const MOD_RS = `${SOURCE}/blob/main/tests/engines/mod.rs`;
  const NIFI_ADMIN =
    'https://nifi.apache.org/docs/nifi-docs/html/administration-guide.html#system_requirements';
  const LISTEN_HTTP =
    'https://nifi.apache.org/components/org.apache.nifi.processors.standard.ListenHTTP/';
  const CONSUME_KAFKA =
    'https://nifi.apache.org/components/org.apache.nifi.kafka.processors.ConsumeKafka/';
  const LOGSTASH_KAFKA =
    'https://www.elastic.co/guide/en/logstash/current/plugins-inputs-kafka.html#plugins-inputs-kafka-auto_commit_interval_ms';
  const CGROUP = 'https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-interface-files';
  // The settings in which the merged runs differ.
  const differing = [...new Set((RESULTS.sources ?? []).flatMap((s) => Object.keys(s.settings)))]
    .filter((k) => new Set(RESULTS.sources!.map((s) => s.settings[k])).size > 1)
    .sort();
  const failed = RESULTS.rows.filter((r) => r.check_failed);

  function openLead() {
    lines = leadLines.map((l) => ({ ...l }));
    picked = {
      line: Math.max(
        0,
        lines.findIndex((l) => l.engine === 'smeltr'),
      ),
      threads: lead!.point.threads,
    };
    document.getElementById('explore')?.scrollIntoView();
  }
</script>

<svelte:head>
  <title>Benchmarks — smeltr</title>
  <meta
    name="description"
    content="smeltr, Vector, Logstash and NiFi on the same pipelines, machines and records, with every configuration file and every run."
  />
</svelte:head>

<div class="marketing bench">
  <section class="page-hero">
    <p class="eyebrow">Benchmarks</p>
    <h1>How fast smeltr runs real pipelines.</h1>
    {#if lead}
      {@const m = lead.point.median}
      {@const t = TRANSPORT_NAMES[lead.row.transport]}
      <button class="featured" onclick={openLead}>
        <span class="tag"
          >{PIPELINE_NAMES[lead.row.pipeline]} · {t} source to {t} destination · {lead.point
            .threads} threads</span
        >
        <span class="kpis">
          <span><b>{fmt(m.records_per_sec!)}</b>records/s</span>
          <span><b>{fmt(MEASURES.perThread.of(m, lead.row))}</b>records/s per thread used</span>
          <span><b>{fmt(MEASURES.mbps.of(m, lead.row))}</b>MiB/s of records</span>
          <span><b>{fmt(m.peak_bytes! / 2 ** 20)} MiB</b>peak memory</span>
        </span>
        <span class="more">Explore this run →</span>
      </button>
    {/if}
    <p class="meta">
      {machines} · {commits.length === 1 ? 'commit' : 'commits'}
      {#each commits as c, i (c)}{i ? ', ' : ''}<a href="{SOURCE}/commit/{c}">{c}</a>{/each} · measured
      {measured}
    </p>
  </section>

  <section id="explore">
    <Explorer bind:lines bind:picked presets={PRESETS} />
    {#if row && runThreads !== undefined && !row.check_failed}
      <RunPanel {line} {row} threads={runThreads} />
    {/if}
  </section>

  <section id="configurations">
    <h2>Every engine's configuration</h2>
    <Configs />
  </section>

  <section class="facts">
    <details open>
      <summary>Setup</summary>
      <div class="two">
        <div class="box">
          <b>Engine host</b>
          <p>{host(RESULTS.engine_host)}</p>
          <p>
            One engine runs at a time, in a container. Docker pins the container to the run's
            hardware threads with <code>--cpuset-cpus</code>, taking both hardware threads of each
            physical core it uses. Docker limits its memory to
            {RESULTS.settings.ENGINE_MEMORY_GB ?? 4} GiB, with no swap.
          </p>
        </div>
        <div class="box">
          <b>Harness host</b>
          <p>{host(RESULTS.harness_host)}</p>
          <p>
            {brokers === 1 ? 'One Kafka broker' : `${brokers} Kafka brokers`},
            <code>{RESULTS.kafka_image}</code>, with
            {brokers === 1 ? 'its log' : 'their logs'} on tmpfs, the HTTP sender and the sink.
          </p>
        </div>
      </div>
      <table>
        <thead><tr><th>Engine</th><th>Image</th></tr></thead>
        <tbody>
          {#each RESULTS.engines as e (e.engine)}
            <tr>
              <td>{engineLabel(e.engine)}</td>
              <td
                >{#if e.engine === 'smeltr'}{#if commits.length === 1}the <code>optimized</code>
                    build of {commits[0]}{:else}<code>optimized</code> builds of {builds}{/if}{:else}<code
                    >{e.image}</code
                  >{/if}</td
              >
            </tr>
          {/each}
        </tbody>
      </table>
    </details>
    <details>
      <summary>Method</summary>
      <ul>
        <li>
          Every engine takes the same records and must deliver the same records for them. Before it
          is timed, every record it delivers for the first 20,000 is compared with the pipeline's:
          none missing, none extra, none different.
        </li>
        <li>
          After it is timed, the engine must have delivered exactly what it makes of every input
          record it took. Any other count fails the run.
        </li>
        <li>
          An engine's first run of a pipeline and transport times 1,000,000 input records. Each
          later run times as many as the engine's last run of the same pipeline and transport made
          in 30 seconds, times this run's threads over that run's.
          {#if RESULTS.rows.some((r) => r.transport.startsWith('s3-sqs'))}
            A run from an S3 bucket times at most what the bucket holds, {fmt(
              Number(RESULTS.settings.ENGINE_ROWS ?? 2_000_000),
            )} input records.
          {/if}
        </li>
        <li>
          The clock starts once 20 seconds have passed since the engine started and it has delivered
          what it makes of a tenth of the records the run times, to give the JVM engines time to
          compile their hot paths. When the input is a Kafka topic, a syslog stream or an S3 bucket,
          it holds twice the records the run times. There the clock also starts, before the 20
          seconds pass, once the engine has delivered what it makes of half of them.
        </li>
        {#if RESULTS.rows.some((r) => r.transport === 'http')}
          <li>
            Over HTTP, the harness gzips every request at level 6, the default of its gzip library,
            flate2. Each engine gzips what it posts at its own default level.
          </li>
        {/if}
        <li>
          {#if rounds === 1}
            One round runs every engine at every thread count, from the fewest threads to the most.
          {:else}
            Each of {rounds} rounds runs every engine at every thread count. Each round starts with a
            different engine and runs the thread counts in the reverse order of the round before, so a
            host that slows as it warms costs every engine alike.
          {/if}
        </li>
        <li>
          Each engine is set up for throughput with its own documented settings. Its configuration
          is under Configuration, as it ran.
        </li>
        <li>
          Threads used and peak memory are what the engine's container measured, not what was
          configured.
        </li>
      </ul>
      <p>
        The whole method is in <a href={at('docs/engine-benchmarks.md')}
          >docs/engine-benchmarks.md</a
        >.
      </p>
    </details>
    <details>
      <summary>Differences that remain</summary>
      <p>
        No setting removes these differences. The runs do not measure how much each one changes a
        result.
      </p>
      <ul>
        <li>
          <b>NiFi keeps the data it is processing on disk</b>, in its FlowFile, content and
          provenance repositories (<a href={NIFI_ADMIN}>NiFi's Administration Guide</a>). The other
          engines, as configured here, hold what is in flight in memory (<a href={MOD_RS}
            >tests/engines/mod.rs</a
          >). Linux counts NiFi's page cache toward its container's memory (<a href={CGROUP}
            >cgroup v2</a
          >), and so toward its peak memory. This counts against NiFi's peak memory.
        </li>
        <li>
          <b>NiFi's HTTP listener takes requests without credentials.</b> ListenHTTP authenticates
          only TLS client certificates (<a href={LISTEN_HTTP}>ListenHTTP</a>), and these runs use
          plain HTTP. The other engines check a password or a token on every request (<a
            href={MOD_RS}>tests/engines/mod.rs</a
          >). This favors NiFi.
        </li>
        <li>
          <b>Logstash commits a Kafka offset before its records are delivered.</b> Its Kafka input
          commits the offsets of the messages its consumer has returned, every 5,000 ms by default (<a
            href={LOGSTASH_KAFKA}>Logstash's Kafka input</a
          >), and these runs keep that default. smeltr commits an offset once its records are
          delivered. This favors Logstash.
        </li>
        <li>
          <b>NiFi's passthrough moves content, not records.</b> Over HTTP each request body is one
          FlowFile. Over Kafka, ConsumeKafka joins the messages of each poll into one FlowFile, a
          line each (<a href={CONSUME_KAFKA}>ConsumeKafka</a>, Processing Strategy DEMARCATOR), and
          PublishKafka splits it into messages again (<a href={MOD_RS}>tests/engines/mod.rs</a>).
          The other engines read each record as an event. This favors NiFi in passthrough.
        </li>
        <li>
          <b>smeltr's container runs its leader as well as its worker</b>, as a standalone smeltr
          does (<a href={MOD_RS}>tests/engines/mod.rs</a>). The threads used and the memory counted
          include both. This counts against smeltr.
        </li>
      </ul>
    </details>
    <details>
      <summary>Every run, raw</summary>
      <p>
        <a href="/benchmarks/results.json" download>results.json</a> holds every run this page shows,
        the hosts, the settings and every file the engines ran with. This page draws everything it shows
        from it.
      </p>
      {#if RESULTS.sources}
        <p>
          It merges {RESULTS.sources.length} runs of the harness, on the same hosts. Each harness ceiling
          is the lowest of the runs' ceilings for that pipeline and input. Each file below is given with
          its commit and the settings in which the runs differ.
        </p>
        <ul>
          {#each RESULTS.sources as s (s.file)}
            <li>
              <a href="/benchmarks/runs/{s.file}" download>{s.file}</a>, commit {s.commit.slice(
                0,
                7,
              )}: the page shows its {TRANSPORT_NAMES[s.transport] ?? s.transport} runs at
              {s.threads.join(', ')} threads, with {differing
                .map((k) => `${k}=${s.settings[k] ?? 'unset'}`)
                .join(', ')}. {s.note ?? ''}
            </li>
          {/each}
        </ul>
      {/if}
      {#if failed.length}
        <p>Runs that failed their check, so were not timed:</p>
        <ul>
          {#each failed as r (r.engine + r.pipeline + r.transport)}
            <li>
              {engineLabel(r.engine, r.transport)} · {PIPELINE_NAMES[r.pipeline] ?? r.pipeline} ·
              {TRANSPORT_NAMES[r.transport] ?? r.transport}: {r.check_failed}
            </li>
          {/each}
        </ul>
      {/if}
    </details>
  </section>
</div>

<style>
  .bench .page-hero {
    padding-bottom: 1.5rem;
  }
  .featured {
    display: block;
    width: 100%;
    text-align: left;
    margin-top: 2rem;
    padding: 1.4rem 1.6rem;
    border: 1px solid var(--border);
    background: var(--panel);
    border-radius: var(--radius-card);
    cursor: pointer;
    color: var(--ink);
    font: inherit;
  }
  .featured:hover {
    border-color: var(--accent);
  }
  .tag,
  .meta {
    color: var(--dim);
    font-size: 0.88rem;
  }
  .kpis {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 1rem;
    margin-block: 0.8rem;
  }
  @media (max-width: 50rem) {
    .kpis {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }
  .kpis span {
    color: var(--dim);
    font-size: 0.9rem;
  }
  .kpis b {
    display: block;
    color: var(--ink);
    font-family: var(--font-display);
    font-size: 2.3rem;
  }
  .more {
    color: var(--accent);
    font-weight: 600;
  }
  #explore {
    padding-top: 1rem;
  }
  .two {
    display: grid;
    grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
    gap: 1.5rem;
  }
  @media (max-width: 50rem) {
    .two {
      grid-template-columns: minmax(0, 1fr);
    }
  }
  .box {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    padding: 0.8rem 1.2rem;
  }
  .facts {
    border-top: 1px solid var(--border);
    margin-top: 2rem;
  }
  .facts details {
    border-bottom: 1px solid var(--border);
    padding: 0.9rem 0;
  }
  .facts summary {
    font-weight: 600;
    cursor: pointer;
    font-size: 1.1rem;
  }
  table {
    border-collapse: collapse;
    margin-top: 1rem;
    font-size: 0.92rem;
  }
  th,
  td {
    padding: 0.3rem 0.8rem;
    border-bottom: 1px solid var(--border);
    text-align: left;
  }
</style>
