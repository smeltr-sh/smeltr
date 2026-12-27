<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import Prose from '#lib/components/Prose.svelte';
  import RequestType from '#lib/components/RequestType.svelte';
  const sections = [
    { id: 'access', title: 'Accounts and sign-in' },
    { id: 'admin', title: 'Administration' },
    { id: 'docs', title: 'Agent and documentation' },
    { id: 'configuration', title: 'Configuration and sources' },
    { id: 'monitoring', title: 'Fleet and monitoring' },
    { id: 'deployment', title: 'Review and deployment' },
    { id: 'preview', title: 'Samples and previews' },
  ];
  import { opening, slug, type Operation } from '#lib/api-reference.ts';
  import { afterNavigate, goto } from '$app/navigation';
  import { tick } from 'svelte';

  let { data } = $props();
  const methods = ['GET', 'POST', 'PUT', 'PATCH', 'DELETE'];
  const entries = $derived(
    data.operations.map((op) => ({
      ...op,
      id: slug(op),
      search: [
        op.method,
        op.path,
        op.summary,
        op.access,
        op.queryFields,
        op.query,
        op.schema,
        op.note,
      ]
        .join(' ')
        .toLowerCase(),
    })),
  );
  let method = $state('');
  let query = $state('');
  let ready = $state(false);
  const words = $derived(query.toLowerCase().trim().split(/\s+/));
  const matches = $derived(
    entries.filter(
      (op) => (!method || method === op.method) && words.every((word) => op.search.includes(word)),
    ),
  );
  const groups = $derived(
    sections
      .map((section) => ({ ...section, rows: matches.filter((op) => op.group === section.id) }))
      .filter((group) => group.rows.length),
  );
  function clear() {
    query = '';
    method = '';
  }
  async function reveal() {
    const id = location.hash.slice(1);
    if (!entries.some((op) => op.id === id)) return;
    if (!matches.some((op) => op.id === id)) clear();
    await tick();
    await document.fonts.ready;
    if (location.hash.slice(1) !== id) return;
    const heading = document.getElementById(id);
    const panel = heading?.closest('details');
    if (panel) {
      panel.open = true;
      requestAnimationFrame(() => panel.scrollIntoView({ block: 'start' }));
    }
  }
  function open(release: string, hash = '') {
    return goto(`/docs/api/${release}/routes${hash}`, { replace: !data.release, reset: false });
  }
  afterNavigate(() => {
    // The site's search and permalinks can link to an operation the newest release does not have yet.
    if (!data.release)
      return open(opening(location.hash.slice(1), data.choices[0], data.newest), location.hash);
    ready = true;
    void reveal();
  });
  const ids: Record<string, string> = {
    area: 'east',
    section: 'pipelines',
    id: 'OBJECT_ID',
    name: 'NAME',
    path: 'pipelines/broken.json',
    session: 'SESSION',
    worker_id: 'WORKER_ID',
    key: 'KEY_ID',
    version: '2',
  };
  const leader = 'https://leader.example.com';
  function examplePath(op: Operation, query = op.query) {
    return op.path.replace(/\{(\w+)\}/g, (_, key: string) => ids[key]) + (query ? '?' + query : '');
  }
  function command(op: Operation, query = op.query) {
    const args = ['curl --fail-with-body -sS'];
    if (op.method !== 'GET') args.push('-X ' + op.method);
    if (op.path.startsWith('/api/auth/')) {
      if (op.path.endsWith('/login')) args.push('-c cookies.txt', `-H "Origin: ${leader}"`);
      else if (!op.path.includes('/oidc')) {
        args.push('-b cookies.txt');
        if (op.method !== 'GET') args.push(`-H "Origin: ${leader}"`, '-H "x-smeltr-csrf: $csrf"');
      }
    } else if (op.access !== 'Public') args.push('-H "Authorization: Bearer $SMELTR_KEY"');
    if (op.save) args.push('-H "x-smeltr-base-commit: $base"');
    if (op.file) args.push('-F "file=@' + op.file + '"');
    if (op.answers) args.push("-F 'answers={}'");
    if (op.body !== undefined) args.push('--json @request.json');
    if (op.format === 'zip') args.push('-o export.zip');
    if (op.format === 'openapi') args.push('-o openapi.json');
    args.push('"' + leader + examplePath(op, query) + '"');
    return args.join(' \\\n  ');
  }
  function related(op: Operation) {
    const peers = entries.filter(
      (x) =>
        x.group === op.group &&
        x.path !== op.path &&
        x.path.split('/')[2] === op.path.split('/')[2],
    );
    const siblings = entries.filter((x) => x.path === op.path && x.method !== op.method);
    const parent = op.path.slice(0, op.path.lastIndexOf('/'));
    return [
      ...siblings,
      ...peers.filter((x) => x.path === parent || x.path.startsWith(op.path + '/')),
      ...peers.filter((x) => x.path.startsWith(parent + '/')),
    ]
      .filter((v, i, a) => a.indexOf(v) === i)
      .slice(0, 2);
  }
</script>

<svelte:window onhashchange={reveal} />
<GuideLayout
  title="API reference"
  description="Search Smeltr operator API methods, permissions, parameters and examples."
  sections={groups}
  indexed={!data.release}
>
  <h1>API reference</h1>
  <p>
    Choose an operation to see its permissions and examples. <a href="/docs/api#key"
      >Set up your leader and key</a
    >
    first. Replace sample IDs and uppercase placeholders, and URL-encode individual path segments. Keep
    directory separators in <code>&#123;path&#125;</code>.
  </p>
  <p>
    Save edited JSON examples as <code>request.json</code> in a private directory. In the query and
    body fields, <code>?</code> marks an optional field. Review writes before running them against a
    live leader. See
    <a href="/docs/api/access">authentication and HTTP errors</a>.
  </p>
  <p>
    To use the API in a tool that reads OpenAPI, <a href="#get-openapi.json"
      >download the OpenAPI file from your leader</a
    >.
  </p>
  {#if ready}
    <div class="filters" data-pagefind-ignore>
      <label
        >Release<select value={data.release} onchange={(event) => open(event.currentTarget.value)}
          >{#each data.choices as version (version)}<option value={version}>{version}</option
            >{/each}</select
        ></label
      >
      <label
        >Search operations<input
          type="search"
          placeholder="Path, task or permission"
          bind:value={query}
        /></label
      >
      <label
        >Method<select bind:value={method}
          ><option value="">All methods</option>{#each methods as verb}<option value={verb}
              >{verb}</option
            >{/each}</select
        ></label
      >
      <button onclick={clear} disabled={!method && !query}>Reset</button>
    </div>
    <p class="count" role="status">
      {matches.length} of {entries.length} operations{matches.length
        ? ''
        : ' · Try another search or reset the filters.'}
    </p>
  {/if}
  {#each groups as group (group.id)}
    <h2 id={group.id}>{group.title}</h2>
    {#each group.rows as op (op.id)}
      <details>
        <summary>
          <h3 id={op.id}>
            <span class="verb" data-method={op.method}>{op.method}</span> <code>{op.path}</code>
          </h3>
          <span class="description">{op.summary}</span>
        </summary>
        <div class="detail">
          <p>
            {#if data.release}<strong>Release</strong> · {data.release} ·{/if}
            <strong>Access</strong> · {op.access} ·
            <a href={'#' + op.id} aria-label={'Permanent link to ' + op.method + ' ' + op.path}
              >Permalink</a
            >
          </p>
          {#if op.path.includes('{')}
            <p>
              <strong>Path</strong> · {#each op.path.match(/\{\w+\}/g) ?? [] as key}<code
                  >{key}</code
                >
                → <code>{ids[key.slice(1, -1)]}</code>
              {/each}
            </p>
          {/if}
          {#if op.queryFields}<p>
              <strong>Query fields</strong> · <code>{op.queryFields}</code>
            </p>{/if}
          {#if op.query}<p><strong>Query example</strong> · <code>{op.query}</code></p>{/if}
          {#if op.save}<p>
              Choose a work branch. Set <code>base</code> to its last read commit. On 409, compare your
              edits with the new revision before retrying.
            </p>{/if}
          {#each op.note?.split('\n\n') ?? [] as paragraph (paragraph)}
            <p><Prose text={paragraph} /></p>
          {/each}
          {#if op.body !== undefined}
            <p><strong>Request body</strong></p>
            <RequestType text={op.schema ?? ''} types={data.types} release={data.release} />
            <p><strong>Example request body</strong></p>
            <pre><code>{JSON.stringify(op.body, null, 2)}</code></pre>
          {:else if op.file}<p>
              Use multipart form data with a <code>file</code> part{#if op.answers}&nbsp;and an
                <a href={`/docs/api/${data.release ? data.release + '/' : ''}types#Answers`}
                  ><code>answers</code></a
                > part{/if}.
            </p>
          {:else}<p>No request body.</p>{/if}
          {#if op.format === 'redirect'}
            <p><strong>Browser redirect</strong> · <code>{examplePath(op)}</code></p>
          {:else}
            <p><strong>Example request</strong></p>
            <pre><code>{command(op)}</code></pre>
            {#if op.format === 'zip'}<p>
                Success returns an <code>application/zip</code> download. Check the HTTP status before
                extracting it.
              </p>
            {:else if op.format === 'openapi'}<p>Success returns the file.</p>
            {:else if op.format === 'metrics'}<pre><code># TYPE smeltr_warning gauge</code></pre>
            {:else}
              <p><strong>Example success response</strong></p>
              <pre><code>{JSON.stringify({ ok: true, errors: [], ...op.result }, null, 2)}</code
                ></pre>
              {#if op.nextPart}
                <p><strong>Example request for the next part</strong></p>
                <pre><code>{command(op, op.nextPart.query)}</code></pre>
                <p><strong>Example success response for the next part</strong></p>
                <pre><code
                    >{JSON.stringify(
                      { ok: true, errors: [], ...op.nextPart.result },
                      null,
                      2,
                    )}</code
                  ></pre>
              {/if}
            {/if}
          {/if}
          {#if op.refusals.length}
            <p><strong>Errors</strong> · <a href="/docs/api/access#errors">Status reference</a></p>
            <ul class="refusals">
              {#each op.refusals as { status, causes } (status)}
                <li>
                  <strong>{status}</strong>
                  {#if causes.length > 1}
                    <ul>
                      {#each causes as cause (cause)}<li><Prose text={cause} /></li>{/each}
                    </ul>
                  {:else}<Prose text={causes[0]} />{/if}
                </li>
              {/each}
            </ul>
          {/if}
          <p>
            <a href={'/docs/api/' + group.id}>Read the guide</a>{#each related(op) as link}
              · <a href={'#' + link.id}>{link.method} {link.path}</a>{/each}
          </p>
        </div>
      </details>
    {/each}
  {/each}
</GuideLayout>

<style>
  .filters {
    display: flex;
    flex-wrap: wrap;
    align-items: end;
    gap: 0.75rem;
  }
  label {
    display: grid;
    gap: 0.4rem;
    font-size: 0.88rem;
    font-weight: 600;
  }
  label:has(input) {
    flex: 1 1 14rem;
    min-width: 0;
  }
  input,
  select,
  button {
    min-width: 0;
    max-width: 100%;
    color: var(--ink);
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    font: inherit;
    font-weight: 400;
    padding: 0.6rem;
    height: 2.7rem;
  }
  button {
    cursor: pointer;
    background: var(--panel);
  }
  button:disabled {
    opacity: 0.6;
    cursor: default;
  }
  .count {
    color: var(--dim);
    font-size: 0.9rem;
  }
  details {
    border-top: 1px solid var(--border);
    scroll-margin-top: calc(var(--site-header-height, 5rem) + 1rem);
    overflow-wrap: anywhere;
  }
  details[open] {
    background: var(--panel);
  }
  summary {
    cursor: pointer;
    padding: 1rem 0.65rem;
    list-style: none;
    position: relative;
  }
  summary::-webkit-details-marker {
    display: none;
  }
  summary::after {
    content: '+';
    position: absolute;
    right: 0.6rem;
    top: 1rem;
    font-size: 1.15rem;
  }
  details[open] summary::after {
    content: '−';
  }
  summary:hover {
    background: var(--panel);
  }
  summary h3 {
    display: flex;
    align-items: baseline;
    gap: 0.7rem;
    margin: 0;
    padding-right: 1.2rem;
    font-size: 1rem;
    letter-spacing: normal;
    scroll-margin-top: calc(var(--site-header-height, 5rem) + 2rem);
  }
  summary h3 code {
    background: none;
    padding: 0;
    white-space: normal;
    min-width: 0;
  }
  .verb {
    flex: 0 0 4.2rem;
    text-align: center;
    font: 700 0.78rem/1.8 monospace;
    border-radius: 0.25rem;
    background: #d7ebff;
    color: #174b83;
  }
  [data-method='POST'] {
    background: #d4f5e1;
    color: #115836;
  }
  [data-method='PUT'] {
    background: #fff0c4;
    color: #734500;
  }
  [data-method='PATCH'] {
    background: #eadfff;
    color: #532789;
  }
  [data-method='DELETE'] {
    background: #ffe1dd;
    color: #942920;
  }
  .description {
    display: block;
    margin: 0.35rem 1.25rem 0 4.9rem;
    color: var(--dim);
    line-height: 1.5;
    font-size: 0.95rem;
  }
  .detail {
    padding: 0.1rem 1rem 1rem;
  }
  .detail :global(pre) {
    background: var(--bg);
    max-width: 100%;
    overflow: auto;
  }
  .refusals strong {
    float: left;
    margin-right: 0.35rem;
  }
  .refusals ul {
    display: flow-root;
    margin: 0;
    padding-left: 1.1rem;
  }
  @media (max-width: 40rem) {
    .description {
      margin-left: 0;
    }
    summary h3 {
      font-size: 0.9rem;
    }
    .detail {
      padding-inline: 0.6rem;
    }
  }
</style>
