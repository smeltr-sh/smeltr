<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import {
    at,
    configFiles,
    deployed,
    engineLabel,
    harnessBound,
    PIPELINE_NAMES,
    points,
    rerun,
    samples,
    cards,
    TRANSPORT_NAMES,
    type Line,
    type Row,
  } from '#lib/benchmarks.ts';

  let { line, row, threads }: { line: Line; row: Row; threads: number } = $props();

  const point = $derived(points(row).find((p) => p.threads === threads));
  let tab: 'config' | 'data' | 'rerun' = $state('config');
  let file = $state('steps');
  let nth = $state(0);
  let copied = $state('');

  const isSmeltr = $derived(row.engine === 'smeltr');
  const files = $derived(
    isSmeltr
      ? ['steps', ...deployed(row).map((d) => d.file), 'lookups', 'docker-run.txt']
      : configFiles(row),
  );
  const shown = $derived(files.includes(file) ? file : files[0]);
  const paste = $derived(deployed(row).find((d) => d.file === shown));
  const sample = $derived(samples(row));
  const record = $derived(sample[nth % Math.max(1, sample.length)]);
  const lookups = $derived(
    JSON.parse(row.published['deployed-lookup-tables.json'] ?? '[]').map((t: { path: string }) =>
      t.path.split('/').at(-1),
    ),
  );
  const pretty = (v: unknown) => JSON.stringify(v, null, 2);
  const nameOf = (f: string) => deployed(row).find((d) => d.file === f)?.name ?? f;

  async function copy(name: string, text: string) {
    try {
      await navigator.clipboard.writeText(text);
      copied = name;
    } catch {
      copied = '';
    }
  }
</script>

<div class="run">
  <header>
    <span
      ><b>{engineLabel(row.engine, row.transport)}</b> · {PIPELINE_NAMES[row.pipeline] ??
        row.pipeline} ·
      {TRANSPORT_NAMES[row.transport] ?? row.transport} · {threads} threads</span
    >
    {#if point}
      <span class="ok">output checked</span>
      {#if harnessBound(row, point)}<span class="warn">near the harness's ceiling</span>{/if}
      <span class="dim"
        >{point.rounds.length === 1 ? '' : 'rounds '}{point.rounds
          .map((r) => Math.round(r.records_per_sec!).toLocaleString('en-US'))
          .join(' · ')} records/s, timed {point.rounds
          .map((r) => `${r.seconds!.toFixed(1)}\u00a0s`)
          .join(' · ')}, {point.rounds.map((r) => r.threads_used!.toFixed(2)).join(' · ')} of {threads}
        threads used</span
      >
    {/if}
  </header>
  <div class="tabs" role="tablist">
    <button
      role="tab"
      aria-selected={tab === 'config'}
      class:on={tab === 'config'}
      onclick={() => (tab = 'config')}>Configuration</button
    >
    <button
      role="tab"
      aria-selected={tab === 'data'}
      class:on={tab === 'data'}
      onclick={() => (tab = 'data')}>Input and output</button
    >
    <button
      role="tab"
      aria-selected={tab === 'rerun'}
      class:on={tab === 'rerun'}
      onclick={() => (tab = 'rerun')}>Rerun this</button
    >
  </div>

  {#if tab === 'config'}
    <div class="files">
      {#each files as f (f)}
        <button class:on={shown === f} onclick={() => (file = f)}
          >{f === 'steps' ? 'Steps' : f === 'lookups' ? 'Lookup files' : nameOf(f)}</button
        >
      {/each}
      {#if isSmeltr}
        <a
          rel="external"
          href="/demo/try/#/build/pipelines/benchmark-{row.pipeline.replaceAll('_', '-')}"
          >Open in the demo ↗</a
        >
      {:else}
        <a href={at(`tests/engines/${row.engine.split('-')[0]}`)}>Its source on GitHub ↗</a>
      {/if}
    </div>
    {#if shown === 'steps'}
      <div class="cards">
        {#each cards(row) as st, k (k)}
          <details open={k === 0} style:margin-left="{st.depth * 1.5}rem">
            <summary><b>{k + 1}.</b> {st.type} <code>{st.id}</code></summary>
            {#each ['light', 'dark'] as theme (theme)}
              <img
                class:shot-light={theme === 'light'}
                class:shot-dark={theme === 'dark'}
                src="/benchmarks/{row.pipeline}-{k}-{theme}.png"
                alt="Step {k + 1}, {st.id}, in the pipeline editor"
                loading="lazy"
              />
            {/each}
          </details>
        {/each}
      </div>
    {:else if shown === 'lookups'}
      <ul class="dl">
        {#each lookups as f (f)}<li>
            <a href="/benchmarks/lookups/{row.pipeline}/{f}" download>{f}</a>
          </li>{/each}
      </ul>
      <p class="hint">Upload each under Build › Lookup Tables before pasting the tables.</p>
    {:else}
      {@const text = row.published[shown]}
      <div class="paste">
        <span
          >{#if paste}Paste into <b>{paste.pasteInto}</b>{:else}{text.split('\n').length} lines{/if}</span
        >
      </div>
      <div class="copy-bar">
        <button type="button" class="compact" onclick={() => copy(shown, text)}
          >{copied === shown ? 'Copied' : 'Copy'}</button
        >
      </div>
      <pre class="code">{#if shown.endsWith('.json')}{@html highlight(text)}{:else}{text}{/if}</pre>
    {/if}
  {:else if tab === 'data'}
    {#if record}
      <div class="files">
        <button onclick={() => (nth = (nth + sample.length - 1) % sample.length)}>‹ Previous</button
        >
        <button onclick={() => (nth = (nth + 1) % sample.length)}>Next ›</button>
        <span class="dim">record {(nth % sample.length) + 1} of the first {sample.length} sent</span
        >
      </div>
      <div class="two">
        <figure>
          <figcaption>The record, as sent</figcaption>
          <pre class="code">{@html highlight(pretty(record.sent))}</pre>
        </figure>
        <figure>
          <figcaption>The record every engine must deliver for it</figcaption>
          {#if record.expected === null}<p class="hint">None: the pipeline drops this record.</p>
          {:else}<pre class="code">{@html highlight(pretty(record.expected))}</pre>{/if}
        </figure>
      </div>
      <p class="hint">
        Before it is timed, every record an engine delivers for the first 20,000 is compared with
        what the pipeline must make: none missing, none extra, none different. The records come from
        a seeded corpus in
        <a href={at(`tests/reference/${row.pipeline}.rs`)}>tests/reference</a>, so anyone can make
        the same ones.
      </p>
    {/if}
  {:else}
    <div class="paste">
      <span>On the harness host, with the engine host's Docker reachable at ENGINE_DOCKER_HOST</span
      >
    </div>
    <div class="copy-bar">
      <button type="button" class="compact" onclick={() => copy('rerun', rerun(line, threads))}
        >{copied === 'rerun' ? 'Copied' : 'Copy'}</button
      >
    </div>
    <pre>{rerun(line, threads)}</pre>
    <p class="hint">
      It runs the thread counts before this one too, because each run times what the engine's run
      before it made in 30 seconds. What each setting does is in <a
        href={at('docs/engine-benchmarks.md')}>docs/engine-benchmarks.md</a
      > at the commit these runs were made at.
    </p>
  {/if}
</div>

<style>
  .run {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    padding: 1rem 1.4rem;
    margin-top: 2rem;
  }
  header {
    margin-bottom: 0.8rem;
    display: flex;
    flex-wrap: wrap;
    gap: 0.4rem 1rem;
    align-items: baseline;
  }
  .ok {
    color: var(--added);
    font-size: 0.9rem;
  }
  .warn {
    color: var(--accent);
    font-size: 0.9rem;
  }
  .dim,
  .hint {
    color: var(--dim);
    font-size: 0.88rem;
  }
  .tabs,
  .files {
    display: flex;
    gap: 0.3rem;
    align-items: center;
    flex-wrap: wrap;
    margin-bottom: 0.8rem;
  }
  .tabs button,
  .files button {
    border: 1px solid var(--border);
    background: var(--field);
    color: var(--ink);
    padding: 0.35rem 0.7rem;
    font: inherit;
    font-size: 0.88rem;
    cursor: pointer;
    border-radius: var(--radius);
  }
  .tabs button.on,
  .files button.on {
    background: var(--ink);
    color: var(--bg);
  }
  .files a {
    margin-left: auto;
    font-size: 0.88rem;
  }
  .cards details {
    border: 1px solid var(--border);
    border-radius: var(--radius);
    margin-bottom: 0.4rem;
    padding: 0.4rem 0.8rem;
  }
  .cards summary {
    cursor: pointer;
  }
  /* Display is app.css's, which shows only the shot of the page's theme. */
  .cards img {
    max-width: 560px;
    width: 100%;
    margin: 0.6rem 0;
  }
  .dl {
    columns: 2;
  }
  .paste {
    display: flex;
    align-items: center;
    gap: 1rem;
    margin-bottom: 0.5rem;
    font-size: 0.9rem;
  }
  pre {
    overflow-x: auto;
    border: 1px solid var(--border);
    background: var(--panel);
    padding: 1rem;
    border-radius: var(--radius);
    font-size: 0.82rem;
  }
  pre.code {
    max-height: 34rem;
    overflow: auto;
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
  /* Side by side, so neither takes the site's space between stacked figures. */
  .two figure {
    margin: 0;
    min-width: 0;
  }
  figcaption {
    color: var(--dim);
    font-size: 0.88rem;
    margin-bottom: 0.4rem;
  }
</style>
