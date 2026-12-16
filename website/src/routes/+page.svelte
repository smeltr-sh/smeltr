<script lang="ts">
  import EditorScreenshot from '#lib/components/EditorScreenshot.svelte';
</script>

<svelte:head>
  <title>smeltr — self-hosted telemetry pipelines</title>
  <meta
    name="description"
    content="Build self-hosted telemetry pipelines in your browser. Filter, enrich, and route logs, metrics, and events. Test changes on real samples and deploy with Git."
  />
</svelte:head>

<div class="marketing">
  <section class="page-hero" aria-labelledby="smeltr-heading">
    <h1 id="smeltr-heading">Build telemetry pipelines visually.</h1>
    <p class="lede">
      Use Smeltr’s browser editor to filter, enrich, and route logs, metrics, and events.
      Test changes on real samples and deploy to your own infrastructure with Git.
    </p>
    <div class="actions">
      <a class="btn large primary" href="/demo/try/" rel="external">Try the demo</a>
      <a class="btn large secondary" href="/get">Get smeltr</a>
    </div>
    <p class="free">Free for individuals and organizations with fewer than 250 employees.</p>
  </section>

  <div id="pipeline">
    <EditorScreenshot focused />
    <a class="more" href="/how-it-works">How Smeltr works →</a>
  </div>
</div>

<style>
  .marketing .page-hero {
    text-align: center;
    padding-block: clamp(2.5rem, 6vw, 5rem);
  }
  .page-hero h1,
  .page-hero p {
    margin-inline: auto;
    text-wrap: balance;
  }
  .page-hero .actions {
    justify-content: center;
    margin-top: 1.75rem;
  }
  .free {
    margin-block: 1rem 0;
    font-size: 0.9rem;
    color: var(--dim);
  }
  #pipeline {
    border-top: 1px solid var(--border);
    padding-block: clamp(2rem, 4vw, 3rem);
  }
  .more {
    display: inline-block;
    padding-block: 0.75rem;
  }
  @media (max-width: 30rem) {
    .page-hero .actions {
      flex-direction: column;
      align-items: stretch;
    }
  }
</style>
