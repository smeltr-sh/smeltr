<!--
  A lookup table's rows, editable in place: an inline table's own, or a CSV file's read into the
  page. Paged and searchable, so a file of many thousand rows draws one page of inputs. A row whose
  field count is not the header's is a problem the compiler refuses, listed under the grid.
  Buttons, inputs and the bar take the page's styles.
-->
<script lang="ts">
  import SearchBox from './SearchBox.svelte';
  import Button, { FIRST_PAGE, LAST_PAGE } from './Button.svelte';
  import InlineError from './InlineError.svelte';
  import { count } from './time';
  import { tick } from 'svelte';
  import CrossButton from './CrossButton.svelte';
  import ShowAll from './ShowAll.svelte';
  import Locked from './Locked.svelte';
  import { editable } from './access';
  import TypePicker from './TypePicker.svelte';
  import { LOOKUP_COLUMN_TYPE_GROUPS } from './pipeline';
  import { columnStats, typed, typeOf } from './lookups';

  let {
    headers = $bindable(),
    rows = $bindable(),
    fields = $bindable(),
    onedit,
  }: {
    headers: string[];
    rows: string[][];
    /** The table's type for each column it names. */
    fields: { name: string; type: unknown }[] | undefined;
    onedit: () => void;
  } = $props();

  const readOnly = !editable();

  /** Each column's type, kept by the column's position while the grid edits, so renaming or removing a column changes no other column's type. */
  let types = $state(headers.map((h) => fields?.find((f) => f.name === h)?.type));
  function save() {
    fields = headers.flatMap((name, c) =>
      types[c] === undefined ? [] : [{ name, type: types[c] }],
    );
  }

  const PAGE = 100;
  let q = $state('');
  let page = $state(0);
  let focus = $state(-1);
  let grid: HTMLElement | undefined = $state();

  let matches = $derived.by(() => {
    const needle = q.trim().toLowerCase();
    const all = rows.map((_, r) => r);
    return needle ? all.filter((r) => rows[r].some((v) => v?.toLowerCase().includes(needle))) : all;
  });
  let pages = $derived(Math.max(1, Math.ceil(matches.length / PAGE)));
  let shown = $derived(matches.slice(page * PAGE, (page + 1) * PAGE));
  let stats = $derived(columnStats(headers, rows));
  let ragged = $derived(rows.flatMap((r, i) => (r.length === headers.length ? [] : [i])));
  /** The ragged rows listed before a button lists the rest. */
  const RAGGED_NAMED = 5;
  let raggedAll = $state(false);

  function edit(f: () => void) {
    f();
    onedit();
  }

  /** Adds a column at the end, or removes column `at`, in the header and every row. */
  function column(at?: number) {
    if (at === undefined) headers.push(`col${headers.length + 1}`);
    else headers.splice(at, 1);
    if (at === undefined) types.push(undefined);
    else types.splice(at, 1);
    save();
    for (const r of rows) {
      if (at === undefined) r.push('');
      else r.splice(at, 1);
    }
    onedit();
  }

  function addRow() {
    edit(() => rows.push(headers.map(() => '')));
    void show(rows.length - 1);
  }

  async function show(r: number) {
    q = '';
    page = Math.floor(r / PAGE);
    focus = r;
    await tick();
    grid?.querySelector('tr.focus')?.scrollIntoView({ block: 'nearest' });
  }
</script>

<div class="bar">
  <SearchBox
    bind:query={() => q, (typed) => ((q = typed), (page = 0))}
    placeholder="Search {count(rows.length, 'row')}"
    label="Search {count(rows.length, 'row')}"
  />
  {#if q}<span class="dim">{matches.length} match</span>{/if}
  <span class="grow"></span>
  {#if !readOnly}
    <button type="button" onclick={() => column()}>+ column</button>
    <button type="button" onclick={addRow}>+ row</button>
  {/if}
</div>

<div class="scroll" bind:this={grid}>
  <Locked>
    <table>
      <thead>
        <tr>
          <th class="rn">#</th>
          {#each headers as _, c (c)}
            <th>
              <span class="cell">
                <input
                  aria-label="column name"
                  bind:value={headers[c]}
                  oninput={() => {
                    save();
                    onedit();
                  }}
                />
                {#if !readOnly}
                  <span class="reveal"
                    ><CrossButton
                      removes
                      label="Remove column {headers[c]}"
                      onclick={() => column(c)}
                    /></span
                  >
                {/if}
              </span>
            </th>
          {/each}
        </tr>
        <tr class="types">
          <th class="rn"></th>
          {#each headers as h, c (c)}
            <th>
              <TypePicker
                value={typeOf(types[c] === undefined ? [] : [{ name: h, type: types[c] }], h)}
                groups={LOOKUP_COLUMN_TYPE_GROUPS}
                disabled={readOnly}
                ariaLabel={`${h} type`}
                onpick={(key) => {
                  types[c] = typed([], h, key)[0]?.type;
                  save();
                }}
              />
              <span class="stats">{stats[c]?.[1]} distinct · {stats[c]?.[2]} empty</span>
            </th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#each shown as r (r)}
          <tr class:focus={r === focus}>
            <td class="rn">
              {r + 1}
              {#if !readOnly}
                <span class="reveal"
                  ><CrossButton
                    removes
                    label="Remove row {r + 1}"
                    onclick={() => edit(() => rows.splice(r, 1))}
                  /></span
                >
              {/if}
            </td>
            {#each headers as _, c (c)}
              <td class:missing={c >= rows[r].length}>
                <input
                  aria-label="row {r + 1} {headers[c]}"
                  value={rows[r][c] ?? ''}
                  oninput={(e) => edit(() => (rows[r][c] = e.currentTarget.value))}
                />
              </td>
            {/each}
          </tr>
        {/each}
      </tbody>
    </table>
  </Locked>
</div>

<div class="bar dim">
  <Button type="button" disabled={page === 0 ? FIRST_PAGE : ''} onclick={() => page--}>‹</Button>
  page {page + 1} of {pages}
  <Button type="button" disabled={page >= pages - 1 ? LAST_PAGE : ''} onclick={() => page++}
    >›</Button
  >
  <span class="grow"></span>
  {count(rows.length, 'row')} · {count(headers.length, 'column')}
</div>

{#each raggedAll ? ragged : ragged.slice(0, RAGGED_NAMED) as r (r)}
  <p class="bar">
    <InlineError inline
      >row {r + 1} has {count(rows[r].length, 'field')}; the header has {headers.length}.</InlineError
    >
    <button type="button" class="quiet" onclick={() => show(r)}>show</button>
  </p>
{/each}
{#if !raggedAll && ragged.length > RAGGED_NAMED}
  <p class="bar">
    <ShowAll more={ragged.length - RAGGED_NAMED} what="row" onshowall={() => (raggedAll = true)} />
  </p>
{/if}

<style>
  .scroll {
    max-height: 32rem;
    overflow: auto;
    border: 1px solid var(--border);
    background: var(--field);
  }

  table {
    min-width: 100%;
  }

  th,
  td {
    padding: 0;
    border: solid var(--border);
    border-width: 0 1px 1px 0;
  }

  /* The head sticks whole, so its type row stays under the names. */
  thead {
    position: sticky;
    top: 0;
    z-index: 1;
  }

  thead th {
    background: var(--panel);
  }

  .scroll input {
    width: 100%;
    min-width: 9ch;
    border: 0;
    border-radius: 0;
    background: transparent;
    padding: 0.3rem 0.55rem;
    font-size: var(--text-note);
  }

  th input {
    font-family: var(--font-body);
    font-weight: 600;
  }

  .scroll input:focus {
    outline: none;
    box-shadow: inset 0 0 0 2px var(--accent);
  }

  .rn {
    vertical-align: middle;
    white-space: nowrap;
    padding: 0 0.3rem;
    background: var(--panel);
    color: var(--dim);
  }

  .cell {
    display: flex;
    align-items: center;
    justify-content: flex-end;
  }

  /* A field this row does not have: the texture an invalid input takes. */
  td.missing {
    background-image: repeating-linear-gradient(
      135deg,
      color-mix(in oklch, var(--error) 14%, transparent) 0 4px,
      transparent 4px 8px
    );
  }

  /* The type row closes the head, so what types a column reads as part of its name. */
  .types th {
    font-weight: 400;
    padding-bottom: 0.2rem;
    border-bottom: 2px solid var(--accent);
  }

  .stats {
    display: block;
    color: var(--dim);
    font-size: var(--text-note);
  }

  tr.focus td {
    background-color: color-mix(in oklab, var(--ink) 8%, var(--field));
  }

  /* Remove controls appear on hover; a touch screen has none, so it shows them. */
  .reveal {
    display: inline-grid;
    vertical-align: middle;
    opacity: 0;
  }

  /* A text action beside a row's error, quiet so the error leads. */
  .quiet {
    padding: 0.3rem 0.55rem;
    border-color: transparent;
    background: none;
    color: var(--dim);
    font-size: var(--text-note);
  }

  tr:hover .reveal,
  th:hover .reveal,
  .reveal:focus-within {
    opacity: 1;
  }

  @media (hover: none) {
    .reveal {
      opacity: 1;
    }
  }
</style>
