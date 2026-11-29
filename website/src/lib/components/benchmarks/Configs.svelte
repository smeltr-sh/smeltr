<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import { ENGINE_NAMES, PIPELINE_NAMES, RESULTS, SOURCE } from '#lib/benchmarks.ts';

  // Each competitor's pipelines, as the harness hands them to it. Read at build time from the repository, so the
  // page shows them whether or not the engine has run yet.
  const raw = import.meta.glob(
    [
      '../../../../../tests/engines/{vector,logstash,nifi}/*.{vrl,json,conf,groovy,avsc}',
      '../../../../../tests/engines/nifi/nar/processors/src/main/java/sh/smeltr/bench/*.java',
    ],
    { query: '?raw', import: 'default', eager: true },
  ) as Record<string, string>;

  type File = { engine: string; pipeline: string; path: string; text: string };
  const pipelineOf = (name: string) =>
    name.startsWith('json_app') || name === 'NormalizeJsonApp.java'
      ? 'json_app'
      : name.startsWith('suricata') || name === 'NormalizeSuricata.java'
        ? 'suricata'
        : undefined;
  const files: File[] = Object.entries(raw).flatMap(([key, text]) => {
    const path = key.slice(key.indexOf('tests/engines/'));
    const name = path.split('/').at(-1)!;
    const pipeline = pipelineOf(name);
    return pipeline ? [{ engine: path.split('/')[2], pipeline, path, text }] : [];
  });

  // smeltr's pipelines are steps, shown as deployed where a run published them, else in the reference's source.
  const deployed = (pipeline: string) =>
    RESULTS.rows.find((r) => r.engine === 'smeltr' && r.pipeline === pipeline)?.published[
      `deployed-pipelines-${pipeline}.json`
    ];

  const pipelines = ['suricata', 'json_app'];
  const engines = ['smeltr', 'vector', 'logstash', 'nifi'];
  let pipeline = $state('suricata');
  let engine = $state('vector');
  let chosen = $state('');

  const shown = $derived.by((): File[] => {
    // The pipeline itself first, then the files it reads.
    const side = (f: File) => Number(/\.(json|avsc)$/.test(f.path));
    if (engine !== 'smeltr')
      return files
        .filter((f) => f.engine === engine && f.pipeline === pipeline)
        .sort((a, b) => side(a) - side(b));
    const text = deployed(pipeline);
    return text ? [{ engine, pipeline, path: `pipelines/${pipeline}.json`, text }] : [];
  });
  const file = $derived(shown.find((f) => f.path === chosen) ?? shown[0]);
  const blob = (path: string) => `${SOURCE}/blob/main/${path}`;

  let copied = $state('');
  async function copy(f: File) {
    try {
      await navigator.clipboard.writeText(f.text);
      copied = f.path;
    } catch {
      copied = '';
    }
  }
</script>

<div class="configs">
  <div class="row">
    {#each pipelines as p (p)}
      <button class:on={pipeline === p} onclick={() => (pipeline = p)}>{PIPELINE_NAMES[p]}</button>
    {/each}
  </div>
  <div class="row">
    {#each engines as e (e)}
      <button class:on={engine === e} onclick={() => (engine = e)}>{ENGINE_NAMES[e]}</button>
    {/each}
  </div>
  <div class="row">
    {#each shown as f (f.path)}
      <button class:on={file?.path === f.path} onclick={() => (chosen = f.path)}
        >{f.path.split('/').at(-1)}</button
      >
    {/each}
    {#if file}
      {#if engine !== 'smeltr'}<a href={blob(file.path)}>{file.path} on GitHub ↗</a>{/if}
    {/if}
  </div>
  {#if file}
    <div class="copy-bar">
      <button type="button" class="compact" onclick={() => copy(file)}
        >{copied === file.path ? 'Copied' : 'Copy'}</button
      >
    </div>
    <pre class="code">{#if file.path.endsWith('.json')}{@html highlight(
          file.text,
        )}{:else}{file.text}{/if}</pre>
  {:else}
    <p class="hint">
      smeltr's steps for this pipeline are in <a href={blob(`tests/reference/${pipeline}.rs`)}
        >tests/reference/{pipeline}.rs</a
      >.
    </p>
  {/if}
  <p class="hint">
    These are each engine's pipelines. Its settings, such as workers, batch sizes and threads, are
    set in
    <a href={blob('tests/engines/mod.rs')}>tests/engines/mod.rs</a>, and each run's Configuration
    shows every file the engine read, as it read it.
  </p>
</div>

<style>
  .configs {
    margin-top: 1rem;
  }
  .row {
    display: flex;
    gap: 0.3rem;
    align-items: center;
    flex-wrap: wrap;
    margin-bottom: 0.6rem;
  }
  .row button {
    border: 1px solid var(--border);
    background: var(--field);
    color: var(--ink);
    padding: 0.35rem 0.7rem;
    font: inherit;
    font-size: 0.88rem;
    cursor: pointer;
    border-radius: var(--radius);
  }
  .row button.on {
    background: var(--ink);
    color: var(--bg);
  }
  .row a {
    margin-left: auto;
    font-size: 0.88rem;
  }
  pre {
    overflow: auto;
    max-height: 34rem;
    border: 1px solid var(--border);
    background: var(--panel);
    padding: 1rem;
    border-radius: var(--radius);
    font-size: 0.82rem;
  }
  .hint {
    color: var(--dim);
    font-size: 0.88rem;
  }
</style>
