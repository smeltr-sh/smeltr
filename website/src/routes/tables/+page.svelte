<script lang="ts">
  // Dedicated product page for Smeltr's Apache Iceberg and Delta Lake write + maintenance use cases.
</script>

<svelte:head>
  <title>Iceberg and Delta tables — smeltr</title>
  <meta
    name="description"
    content="Write, evolve, compact, cluster and clean up Apache Iceberg and Delta Lake tables from one self-hosted binary, with no Spark cluster."
  />
</svelte:head>

<div class="marketing">
  <section class="page-hero">
    <p class="eyebrow">Iceberg &amp; Delta tables</p>
    <h1>Write and maintain open tables. No Spark cluster.</h1>
    <p class="lede">
      Writing Parquet rows is only half the job. Smeltr parses, types and streams records into
      Apache Iceberg and Delta Lake tables, then compacts small files, clusters multi-column sort
      orders, writes Bloom filters and distinct-value statistics, and cleans up old snapshots — all
      from the same workers.
    </p>
    <p class="preview-note">
      Compaction, Hilbert sort order, Bloom filters, distinct-value statistics and reading tables as
      sources ship in Smeltr 1.5.1.
    </p>
    <div class="actions">
      <a class="btn large primary" href="/get">Get smeltr</a>
      <a class="btn large" href="/docs/destinations/iceberg">Iceberg docs</a>
      <a class="btn large" href="/docs/destinations/delta">Delta Lake docs</a>
    </div>
  </section>

  <section aria-labelledby="one-tool-heading">
    <h2 id="one-tool-heading">One tool for ingestion and table maintenance.</h2>
    <p>
      Most lakehouse pipelines split the work across three systems: one collector to write small
      streaming files, a Spark or Flink cluster to compact and sort them, and a scheduler to expire
      snapshots and remove orphan files. Smeltr does all of it in one Rust binary. Every worker
      writes Parquet files and compacts its own files; the lowest active writer handles older files
      and daily cleanup, with no leader coordination and no external compute cluster.
    </p>
    <figure class="diagram-card">
      <svg
        viewBox="0 0 920 212"
        role="img"
        aria-label="Smeltr replaces separate ingestion, compaction, and cleanup clusters by writing and maintaining Iceberg and Delta tables directly for downstream query engines."
      >
        <defs>
          <marker
            id="tbl-arrow"
            viewBox="0 0 10 10"
            refX="8"
            refY="5"
            markerWidth="6"
            markerHeight="6"
            orient="auto"
          >
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--accent)" />
          </marker>
        </defs>

        <!-- Sources -->
        <rect
          x="12"
          y="24"
          width="176"
          height="164"
          rx="4"
          fill="var(--field)"
          stroke="var(--border)"
          stroke-width="1.5"
        />
        <text x="26" y="48" font-size="11" font-weight="700" fill="var(--dim)">SOURCES</text>
        <text x="26" y="76" font-size="12" fill="var(--ink)">Kafka &amp; Event Hubs</text>
        <text x="26" y="100" font-size="12" fill="var(--ink)">Syslog, HEC &amp; OTLP</text>
        <text x="26" y="124" font-size="12" fill="var(--ink)">S3, GCS &amp; Azure Blob</text>
        <text x="26" y="148" font-size="12" fill="var(--ink)">Databases &amp; HTTP APIs</text>
        <text x="26" y="172" font-size="11" fill="var(--dim)">+ Iceberg / Delta tables</text>

        <line
          x1="188"
          y1="106"
          x2="228"
          y2="106"
          stroke="var(--accent)"
          stroke-width="2"
          marker-end="url(#tbl-arrow)"
        />

        <!-- Smeltr Workers -->
        <rect
          x="236"
          y="16"
          width="246"
          height="180"
          rx="4"
          fill="var(--panel)"
          stroke="var(--accent)"
          stroke-width="2"
        />
        <text x="252" y="42" font-size="12" font-weight="700" fill="var(--accent)"
          >SMELTR WORKERS (ONE BINARY)</text
        >
        <rect
          x="252"
          y="56"
          width="214"
          height="54"
          rx="3"
          fill="var(--field)"
          stroke="var(--border)"
        />
        <text x="264" y="76" font-size="11.5" font-weight="700" fill="var(--ink)"
          >1. Streaming Write</text
        >
        <text x="264" y="96" font-size="10.5" fill="var(--dim)"
          >Parse, type, evolve schema, commit</text
        >

        <rect
          x="252"
          y="122"
          width="214"
          height="58"
          rx="3"
          fill="var(--field)"
          stroke="var(--border)"
        />
        <text x="264" y="142" font-size="11.5" font-weight="700" fill="var(--ink)"
          >2. Built-In Maintenance</text
        >
        <text x="264" y="160" font-size="10.5" fill="var(--dim)"
          >Compact, Hilbert sort, Bloom, Puffin,</text
        >
        <text x="264" y="174" font-size="10.5" fill="var(--dim)"
          >expire snapshots &amp; clean orphans</text
        >

        <line
          x1="482"
          y1="106"
          x2="522"
          y2="106"
          stroke="var(--accent)"
          stroke-width="2"
          marker-end="url(#tbl-arrow)"
        />

        <!-- Open Tables -->
        <rect
          x="530"
          y="24"
          width="174"
          height="164"
          rx="4"
          fill="var(--field)"
          stroke="var(--counter)"
          stroke-width="1.8"
        />
        <text x="544" y="48" font-size="11" font-weight="700" fill="var(--counter)"
          >OPEN TABLES</text
        >
        <text x="544" y="78" font-size="12.5" font-weight="700" fill="var(--ink)"
          >Apache Iceberg</text
        >
        <text x="544" y="96" font-size="10.5" fill="var(--dim)">REST · Glue · Polaris</text>
        <text x="544" y="112" font-size="10.5" fill="var(--dim)">S3 Tables · Lakekeeper</text>
        <line x1="544" y1="126" x2="690" y2="126" stroke="var(--border)" />
        <text x="544" y="148" font-size="12.5" font-weight="700" fill="var(--ink)">Delta Lake</text>
        <text x="544" y="166" font-size="10.2" fill="var(--dim)">Direct path · Unity</text>
        <text x="544" y="180" font-size="10.2" fill="var(--dim)">S3 · GCS · Azure Blob</text>

        <line
          x1="704"
          y1="106"
          x2="740"
          y2="106"
          stroke="var(--accent)"
          stroke-width="2"
          marker-end="url(#tbl-arrow)"
        />

        <!-- Query Engines -->
        <rect
          x="748"
          y="24"
          width="160"
          height="164"
          rx="4"
          fill="var(--field)"
          stroke="var(--border)"
          stroke-width="1.5"
        />
        <text x="762" y="48" font-size="11" font-weight="700" fill="var(--dim)">QUERY FAST</text>
        <text x="762" y="78" font-size="12" fill="var(--ink)">Databricks</text>
        <text x="762" y="102" font-size="12" fill="var(--ink)">Snowflake</text>
        <text x="762" y="126" font-size="12" fill="var(--ink)">Trino &amp; Presto</text>
        <text x="762" y="150" font-size="12" fill="var(--ink)">Amazon Athena</text>
        <text x="762" y="174" font-size="12" fill="var(--ink)">DuckDB &amp; Spark</text>
      </svg>
      <figcaption>
        One self-hosted fleet handles streaming writes and background table maintenance, writing
        standard Parquet files and metadata any engine can query immediately.
      </figcaption>
    </figure>
  </section>

  <section aria-labelledby="typed-heading">
    <h2 id="typed-heading">Typed tables, ready on arrival.</h2>
    <p>
      Because every Smeltr pipeline is compiled and statically typed, the destination already knows
      each column's exact type before a single record is written.
    </p>
    <div class="feature-grid">
      <article>
        <h3>Auto-create &amp; schema evolution</h3>
        <p>
          Create missing tables automatically and add new optional columns as fields appear — or
          turn either switch off to enforce strict pre-approved table schemas.
        </p>
      </article>
      <article>
        <h3>Save-time validation</h3>
        <p>
          Conflicting record types across routes or invalid <code>partitionBy</code> transforms are
          caught when you save the configuration, before deployment ever touches a worker.
        </p>
      </article>
      <article>
        <h3>Dynamic table routing &amp; comments</h3>
        <p>
          Route records to tables named in <code>__destination.table</code>, and carry column and
          table descriptions straight from your Smeltr schemas into catalog metadata.
        </p>
      </article>
    </div>
  </section>

  <section aria-labelledby="fast-heading">
    <h2 id="fast-heading">Maintained so analytical queries skip files.</h2>
    <p>
      Frequent streaming commits (every five minutes by default) make rows visible quickly, but left
      alone they leave thousands of tiny, unsorted Parquet files that force full scans. Smeltr's
      built-in maintenance keeps every table's layout fast to query:
    </p>
    <div class="feature-grid">
      <article>
        <h3>Decentralized compaction</h3>
        <p>
          Each worker merges its own small files into larger sorted clusters without a central
          coordinator, isolating compaction RAM in a dedicated table-maintenance memory bank.
        </p>
      </article>
      <article>
        <h3>Hilbert clustering + KLL sketches</h3>
        <p>
          Tables with two or more sort columns cluster rows along a Hilbert curve using 32
          equal-row quantile ranges learned from compact Karnin–Lang–Liberty (KLL) sketches in
          Parquet footers, so queries filtering on any sort column skip non-matching files.
        </p>
      </article>
      <article>
        <h3>Parquet Bloom filters</h3>
        <p>
          Add Split Block Bloom Filters to high-cardinality columns such as <code>trace_id</code> or
          <code>user_id</code> so point lookups skip row groups in O(1) even when min/max ranges
          overlap.
        </p>
      </article>
      <article>
        <h3>Puffin distinct-value stats</h3>
        <p>
          For Iceberg tables, Smeltr unions compact Apache DataSketches Theta Sketches across
          writers into standard <code>.puffin</code> statistics files so query planners get accurate
          Number of Distinct Values (NDV) estimates.
        </p>
      </article>
      <article>
        <h3>Snapshot, log &amp; orphan cleanup</h3>
        <p>
          Expires old Iceberg snapshots and Delta log entries, removes unreferenced orphan files,
          and writes compacted Delta JSON commits and V2 Parquet checkpoints automatically.
        </p>
      </article>
      <article>
        <h3>Zero vendor lock-in</h3>
        <p>
          Every file is standard Parquet with standard Iceberg v2/v3 or Delta Lake metadata. Turn
          <code>maintainTable</code> off at any time if another engine manages maintenance.
        </p>
      </article>
    </div>
  </section>

  <section aria-labelledby="sources-heading">
    <h2 id="sources-heading">Read tables back as streaming sources.</h2>
    <p>
      Smeltr does not stop at writing tables. Its
      <a href="/docs/sources/iceberg">Apache Iceberg</a> and
      <a href="/docs/sources/delta">Delta Lake</a> sources read a table's existing rows and then
      stream every new commit as it lands — letting you replay historical security data into a SIEM,
      feed downstream services, or bridge Iceberg and Delta tables with the same pipelines.
    </p>
    <p>
      <a href="/docs/destinations/iceberg">Apache Iceberg destination →</a> ·
      <a href="/docs/destinations/delta">Delta Lake destination →</a> ·
      <a href="/docs/sources/iceberg">Apache Iceberg source →</a> ·
      <a href="/docs/sources/delta">Delta Lake source →</a>
    </p>
  </section>

  <section class="next-step">
    <h2>Start with one stream and one table.</h2>
    <div class="actions">
      <a class="btn large primary" href="/get">Get smeltr</a>
      <a class="btn large" href="/docs/destinations/iceberg">Configure Iceberg</a>
      <a class="btn large" href="/docs/destinations/delta">Configure Delta Lake</a>
    </div>
  </section>
</div>

<style>
  .diagram-card {
    margin: 1.5rem 0 0;
    padding: 1.25rem;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
  }
  .diagram-card svg {
    display: block;
    width: 100%;
    height: auto;
    font-family: var(--font-body);
  }
  .diagram-card figcaption {
    margin-top: 0.9rem;
    font-size: 0.9rem;
    color: var(--dim);
  }
  .feature-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 1.75rem 2rem;
    margin-top: 1.5rem;
  }
  .feature-grid article {
    padding-top: 0.9rem;
    border-top: 1px solid var(--border);
  }
  .feature-grid h3 {
    margin: 0 0 0.5rem;
    font-size: 1.05rem;
    letter-spacing: -0.01em;
  }
  .feature-grid p {
    margin: 0;
    font-size: 0.94rem;
    color: var(--dim);
    line-height: 1.55;
  }
  @media (max-width: 56rem) {
    .feature-grid {
      grid-template-columns: 1fr 1fr;
    }
  }
  @media (max-width: 36rem) {
    .feature-grid {
      grid-template-columns: 1fr;
    }
  }
</style>
