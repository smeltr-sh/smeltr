<!--
  A map edited as rows: each row a key and the columns `cells` draws for its value. A list of names is rows
  with a key and no value. The rows are the editing state
  and the caller rebuilds its map from them on `onchange`: a key mid-edit is briefly blank or a duplicate, and must
  not lose its row. A row whose key an earlier row already names is not written, and says so under the row, where
  `refusal` says why else a row cannot be saved.
-->
<script module lang="ts">
  /** Whether `rows[i]` names a key an earlier row already names, and so is not written. */
  export function shadowed(rows: { key: string }[], i: number): boolean {
    const key = rows[i].key.trim();
    return key !== '' && rows.slice(0, i).some((r) => r.key.trim() === key);
  }
</script>

<script lang="ts" generics="R extends { key: string }">
  import Field from './Field.svelte';
  import CrossButton from './CrossButton.svelte';
  import Ticked from './Ticked.svelte';
  import type { Snippet } from 'svelte';
  import { editable } from './access';

  let {
    rows,
    noun,
    field,
    label,
    keyLabel,
    keyPlaceholder,
    add,
    blank,
    help,
    cells,
    refusal,
    below,
    onchange,
  }: {
    /** The rows, a `$state` array this adds to and removes from. */
    rows: R[];
    /** What one row is called in its duplicate's refusal. */
    noun: string;
    field: string;
    label: string;
    /** The key input's accessible name. */
    keyLabel: string;
    keyPlaceholder: string;
    /** The add button's text. */
    add: string;
    /** A new row. */
    blank: () => R;
    help: Snippet;
    /** The value's columns for `row`, after its key. */
    cells?: Snippet<[R]>;
    /** Why row `i` cannot be saved other than for a repeated key, or nothing. */
    refusal?: (i: number) => string | undefined;
    /** What else to say under `row`, when it is not refused. */
    below?: Snippet<[R]>;
    /** Called after any row changes. */
    onchange?: () => void;
  } = $props();

  const readOnly = !editable();
</script>

<Field {field} {label} group optional {help}>
  <div class="rows">
    {#each rows as row, i (i)}
      <div class={['row', !cells && 'alone']}>
        <input
          type="text"
          class="key"
          placeholder={keyPlaceholder}
          value={row.key}
          oninput={(e) => {
            row.key = e.currentTarget.value;
            onchange?.();
          }}
          aria-label={keyLabel}
        />
        {@render cells?.(row)}
        {#if !readOnly}<CrossButton
            removes
            label="remove"
            onclick={() => {
              rows.splice(i, 1);
              onchange?.();
            }}
          />{/if}
      </div>
      {@const refused = shadowed(rows, i)
        ? `Another ${noun} above has this name, so this one is not saved.`
        : refusal?.(i)}
      {#if refused}
        <div class="refused"><Ticked text={refused} /></div>
      {:else if below}
        {@render below(row)}
      {/if}
    {/each}
  </div>
  {#if !readOnly}
    <button type="button" class="add-small" onclick={() => rows.push(blank())}>{add}</button>
  {/if}
</Field>

<style>
  .rows {
    display: flex;
    flex-direction: column;
    gap: 0.3rem;
    max-width: 100%;
    overflow-x: auto;
  }

  .row {
    display: flex;
    gap: 0.35rem;
    align-items: center;
    width: max-content;
  }

  .row > :global(input) {
    flex: none;
    font-family: var(--mono);
  }

  /* A key with no value beside it takes the field's width. */
  .alone {
    width: auto;
  }

  .alone > :global(input) {
    flex: 1;
  }

  /* What the save would refuse or leave out, said in the row that caused it. */
  .refused {
    color: var(--error);
    font-size: var(--text-note);
    line-height: 1.4;
    max-width: 34rem;
  }

  /* Dashed to read as adding rather than acting on what is already there. */
  .add-small {
    align-self: flex-start;
    /* A grid stretches a child across its column; the button stays its own width. */
    justify-self: start;
    background: none;
    border: 1px dashed var(--dim);
    padding: 0.2rem 0.55rem;
    font-size: var(--text-note);
  }
</style>
