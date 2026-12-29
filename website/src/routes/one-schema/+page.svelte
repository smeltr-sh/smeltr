<script lang="ts">
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import example from '#lib/one-schema-example.json';
</script>

<svelte:head
  ><title>One schema — smeltr</title><meta
    name="description"
    content="Map each vendor's logs to ECS, OCSF or your own schema, so one search covers every source."
  /></svelte:head
>
<div class="marketing">
  <section class="page-hero">
    <p class="eyebrow">One schema</p>
    <h1>Every source in the same fields.</h1>
    <p class="lede">
      Each vendor writes its logs its own way. A pipeline you write for each source maps them to
      ECS, OCSF or your own schema on the way in, so one search covers every source.
    </p>
    <div class="actions">
      <a class="btn large primary" href="/demo/try/" rel="external">Try the demo</a>
      <a class="btn large" href="/get">Get smeltr</a>
    </div>
  </section>
  <section aria-labelledby="two-heading">
    <h2 id="two-heading">Two firewalls, one shape.</h2>
    <p>A Palo Alto Networks firewall and a FortiGate each log a denied connection their own way.</p>
    <div class="reading raw">
      <p class="label">Palo Alto Networks, as sent</p>
      <pre><code>{example.panos}</code></pre>
      <p class="label">FortiGate, as sent</p>
      <pre><code>{example.fortigate}</code></pre>
    </div>
    <p>After Smeltr, both are ECS, and the same field means the same thing:</p>
    <article>
      <div class="table-scroll">
        <table>
          <thead><tr><th>ECS field</th><th>Palo Alto Networks</th><th>FortiGate</th></tr></thead>
          <tbody>
            {#each example.rows as row (row.field)}
              <tr><td><code>{row.field}</code></td><td>{row.panos}</td><td>{row.fortigate}</td></tr>
            {/each}
          </tbody>
        </table>
      </div>
    </article>
  </section>
  <section aria-labelledby="fit-heading">
    <h2 id="fit-heading">Produce your schema. See what doesn't fit.</h2>
    <p>
      Set a pipeline to produce ECS. Each field that doesn't fit shows on the step that writes it,
      with the fix.
    </p>
    <ProductScreenshot
      source="schema-findings-editor"
      height={2000}
      crop={{ x: 490, y: 420, width: 2350, height: 1000 }}
      alt="The panos-threats pipeline produces ecs. Its rename step writes user as str, where ECS has an object with fields such as user.id."
      caption="The PAN-OS threats pipeline writes user as text, where ECS has an object."
    />
    <p>Review counts the findings beside Approve &amp; deploy, before the change runs.</p>
    <ProductScreenshot
      source="schema-findings-review"
      width={2400}
      height={1400}
      crop={{ x: 0, y: 1300, width: 2400, height: 100 }}
      alt="A change's review bar: 1 of 1 test passing, 1 schema finding, and Approve & deploy."
      caption="The change that sends PAN-OS threats to ECS has 1 schema finding."
    />
    <p>
      The same typed schema and field descriptions also flow straight into
      <a href="/tables">Apache Iceberg and Delta Lake tables</a> — auto-creating columns, carrying column
      comments into your catalog, and catching type conflicts when you save.
    </p>
    <p>
      <a href="/how-it-works">How it works →</a> ·
      <a href="/tables">Iceberg &amp; Delta tables →</a>
    </p>
  </section>
  <section class="next-step">
    <h2>Start with two sources.</h2>
    <div class="actions">
      <a class="btn large primary" href="/get">Get smeltr</a><a
        class="btn large"
        href="/docs/getting-started">Read the getting-started guide</a
      >
    </div>
  </section>
</div>

<style>
  .raw {
    max-width: none;
  }
  .label {
    margin: 1rem 0 0.4rem;
    font-weight: 600;
    color: var(--ink);
  }
  /* A log line is one long line; wrapping shows it whole without a scrollbar. */
  pre {
    margin: 0;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }
</style>
