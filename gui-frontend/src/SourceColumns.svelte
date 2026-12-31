<!--
  The columns of an SQL source's query or a table source's table, each with the type of the field it
  becomes, and the first rows a worker read (`ColumnRun`). Before any read, the declared fields.
-->
<script module lang="ts">
  import type { SqlField } from './api/types';
  import type { SqlColumn } from './api/capture';

  /** The columns to show: those `read`, or before any read, the declared `fields`. */
  export const shownColumns = (read: SqlColumn[], fields: SqlField[]): SqlColumn[] =>
    read.length > 0
      ? read
      : fields.map((f) => ({ name: f.name, databaseType: '', suggested: f.type, unique: false }));
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import { FIELD_TYPES } from './api/types';
  import { cellText } from './capture';

  let {
    fields = $bindable(),
    columns,
    rows,
    role = () => undefined,
    help,
  }: {
    fields: SqlField[];
    columns: SqlColumn[];
    /** Each row's values, in the order of `columns`. */
    rows: unknown[][];
    /** What a column does for the source, beside its type. */
    role?: (column: string) => string | undefined;
    help: Snippet;
  } = $props();

  /** How many rows it shows. */
  const SHOWN_ROWS = 3;

  /** Whether the result reads more than one table, so a column says which it comes from. */
  let joined = $derived(new Set(columns.flatMap((c) => (c.table ? [c.table] : []))).size > 1);

  const typeOf = (name: string) => fields.find((f) => f.name === name)?.type;

  /** Declare `name` as `type`, or stop reading it. A field keeps its place in the columns' order. */
  function setType(name: string, type: string) {
    const rest = fields.filter((f) => f.name !== name);
    if (type === 'off') {
      fields = rest;
      return;
    }
    const order = columns.map((c) => c.name);
    fields = [...rest, { name, type }].sort(
      (a, b) => order.indexOf(a.name) - order.indexOf(b.name),
    );
  }
</script>

<Field field="fields" label="columns, as fields of the record" group {help}>
  <div class="table">
    <table>
      <thead>
        <tr>
          {#each columns as c (c.name)}
            {@const type = typeOf(c.name)}
            {@const does = role(c.name)}
            <th class:off={type === undefined}>
              <span class="name">{c.name}</span>
              {#if c.databaseType}<span class="dbtype"
                  >{c.databaseType}{joined && c.table ? ` · ${c.table}` : ''}</span
                >{/if}
              <span class="chips">
                <select
                  class="chip"
                  aria-label="{c.name} type"
                  value={type ?? 'off'}
                  onchange={(e) => setType(c.name, e.currentTarget.value)}
                >
                  {#each FIELD_TYPES as t (t)}<option value={t}>{t}</option>{/each}
                  <option value="off">off</option>
                </select>
                {#if does}<span class="role">{does}</span>{/if}
              </span>
            </th>
          {/each}
        </tr>
      </thead>
      {#if rows.length > 0}
        <tbody>
          {#each rows.slice(0, SHOWN_ROWS) as row, r (r)}
            <tr>
              {#each row as value, i (i)}
                <td class:off={typeOf(columns[i].name) === undefined} class:null={value === null}
                  >{value === null || value === undefined ? 'null' : cellText(value)}</td
                >
              {/each}
            </tr>
          {/each}
        </tbody>
      {/if}
    </table>
  </div>
</Field>

<style>
  td,
  .name {
    font-family: var(--mono);
  }

  .table {
    overflow-x: auto;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--field);
  }

  table {
    width: 100%;
    border-collapse: collapse;
    font-size: var(--text-note);
    font-variant-numeric: tabular-nums;
  }

  th,
  td {
    text-align: left;
    padding: 0.35rem 0.6rem;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
    vertical-align: top;
  }

  tr:last-child td {
    border-bottom: 0;
  }

  th {
    font-weight: 400;
  }

  th .name {
    display: block;
    font-weight: 500;
  }

  th .dbtype {
    display: block;
    color: var(--dim);
    font-size: var(--text-micro);
  }

  .chips {
    display: flex;
    gap: 0.4rem;
    align-items: center;
    margin-top: 0.2rem;
  }

  .chip {
    padding: 0 0.2rem;
    font-size: var(--text-micro);
    width: auto;
  }

  th .role {
    font-size: var(--text-micro);
    font-weight: 700;
    color: var(--accent);
  }

  th.off .name,
  td.off {
    color: var(--dim);
    text-decoration: line-through;
  }

  td.null {
    color: var(--dim);
    font-style: italic;
  }
</style>
