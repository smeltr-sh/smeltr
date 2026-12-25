<!--
  What a pipeline's rows break that no one step did, in a box under its steps, and after it the fields its schemas
  recommend and the rows lack. The pipeline editor and review's pipeline card both show them here. The
  pipeline editor also suggests bloom filters and a sort order here.
-->
<script lang="ts">
  import WarningLine from './WarningLine.svelte';
  import Button from './Button.svelte';
  import FieldNames from './FieldNames.svelte';
  import Help from './Help.svelte';
  import PickOrNew from './PickOrNew.svelte';
  import Recommends from './Recommends.svelte';

  let {
    warnings,
    recommended,
    bloomFilters = [],
    onbloomfilters,
    sortFields = [],
    onsortorder,
  }: {
    warnings: string[];
    /** By schema title, the fields it recommends and the rows lack. */
    recommended: { schema: string; fields: string[] }[];
    bloomFilters?: string[];
    /** Asks for a bloom filter on each of `bloomFilters`. */
    onbloomfilters?: () => void;
    /** The fields worth sorting a table by. */
    sortFields?: string[];
    /** Asks for the table to be sorted by `fields`, the most important first. */
    onsortorder?: (fields: string[]) => void;
  } = $props();

  let chosen = $state<string[]>([]);
  /** The fields chosen, without any that a later run no longer offers. */
  let sortBy = $derived(chosen.filter((f) => sortFields.includes(f)));
</script>

{#if warnings.length > 0}
  <div class="warnings" role="status">
    {#each warnings as message, n (n)}
      <WarningLine {message} />
    {/each}
  </div>
{/if}

{#if recommended.length > 0 || bloomFilters.length > 0 || sortFields.length > 0}
  <div class="recommended" role="status">
    {#each recommended as r (r.schema)}
      <div class="recommended-note">
        <span aria-hidden="true">ⓘ</span>
        <span><Recommends schema={r.schema} fields={r.fields} /></span>
      </div>
    {/each}
    {#if bloomFilters.length > 0}
      <div class="recommended-note offer">
        <span aria-hidden="true">ⓘ</span>
        <span
          >Add bloom filters so that a search for one exact value in <FieldNames
            fields={bloomFilters}
          /> can run faster.
          <Help label="Bloom filters">
            Before you deploy, remove any field from the list that people do not search by exact
            value. Each filter makes the table's files larger, and Smeltr never removes one. To hide
            this suggestion, set <code>__destination.bloomFilters</code>
            to <code>[] as array&lt;str&gt;</code>.
          </Help></span
        >
        <Button type="button" onclick={onbloomfilters}>Add</Button>
      </div>
    {/if}
    {#if sortFields.length > 0}
      <div class="recommended-note">
        <span aria-hidden="true">ⓘ</span>
        <div class="sort">
          <span
            >Sort the table by the field that most queries filter on, so that those queries can read
            fewer files.
            <Help label="Sort order">
              <p>
                Choose carefully, because Smeltr never changes a sort order that a table already
                has.
              </p>
              <ul>
                <li>First, choose the field that most queries on this table filter on.</li>
                <li>Choose a second field only if many queries filter on it too.</li>
                <li>
                  To sort by a field that is not listed, choose any field, select <b>Add</b>, then
                  change the name in the new step.
                </li>
              </ul>
              <p>
                To ask for no sort order and hide this suggestion, set
                <code>__destination.sortOrder</code> to <code>[] as array&lt;str&gt;</code>.
              </p>
            </Help></span
          >
          <div class="picks">
            <PickOrNew
              label="sort by"
              mono
              value={sortBy[0] ?? ''}
              choices={sortFields.filter((f) => f !== sortBy[1])}
              placeholder="sort by"
              onpick={(f) => (chosen = [f, ...sortBy.slice(1)])}
            />
            {#if sortBy.length > 0 && sortFields.length > 1}
              <PickOrNew
                label="then by"
                mono
                value={sortBy[1] ?? ''}
                choices={sortFields.filter((f) => f !== sortBy[0])}
                placeholder="then by (optional)"
                none="no second field"
                onpick={(f) => (chosen = [sortBy[0], f])}
              />
            {/if}
            <Button
              type="button"
              disabled={sortBy.length > 0 ? '' : 'Choose a field first.'}
              onclick={() => onsortorder?.(sortBy)}>Add</Button
            >
          </div>
        </div>
      </div>
    {/if}
  </div>
{/if}

<style>
  .warnings {
    display: flex;
    flex-direction: column;
    gap: 0.4rem;
    margin-top: 0.6rem;
    padding: 0.55rem 0.7rem;
    background: color-mix(in oklab, var(--warn) 12%, var(--panel));
    border-radius: var(--radius);
  }

  /* What the schemas recommend and the rows lack: told under the warnings, and no warning itself. */
  .recommended {
    display: flex;
    flex-direction: column;
    gap: 0.4rem;
    margin-top: 0.4rem;
    padding: 0.55rem 0.7rem;
    border: 1px solid var(--border);
    border-radius: var(--radius);
  }

  .recommended-note {
    display: flex;
    gap: 0.5rem;
    align-items: flex-start;
    font-size: var(--text-note);
    color: var(--dim);
    line-height: 1.45;
  }

  .offer {
    align-items: center;
  }

  .sort {
    flex: 1;
  }

  .picks {
    display: flex;
    flex-wrap: wrap;
    gap: 0.5rem;
    margin-top: 0.4rem;
  }
</style>
