<!--
  A Lookup step's outputs, ticked in a tree of its table's fields: a CSV or inline table's columns, or the paths an
  MMDB file's records hold. Each ticked value is written at its own path under the step's `into`, at the type the table
  gives it. Ticking an object ticks every value under it.
-->
<script lang="ts">
  import FieldTree, { pathTree, type TreeNode as Node } from './FieldTree.svelte';
  import { declaredPath, type Step } from './pipeline';
  import { typeOf } from './lookups';
  import type { LookupTableDto } from './api';

  let {
    step,
    columns,
    table,
    readOnly,
  }: {
    step: Extract<Step, { type: 'lookup' }>;
    /** The table's columns, or an MMDB file's paths; null where they are not known. */
    columns: string[] | null;
    table: LookupTableDto | undefined;
    readOnly: boolean;
  } = $props();

  let query = $state('');
  let collapsed = $state<Set<string>>(new Set());

  /** An output the table has no column for stays a row of its own, so it can be unticked. */
  let { all, sources } = $derived(
    pathTree([...(columns ?? []), ...step.outputs.filter((o) => !columns?.includes(o))]),
  );

  const leaves = (n: Node): string[] =>
    n.children.length ? n.children.flatMap(leaves) : [sources.get(n.path) ?? n.path];
  const ticked = (n: Node) => leaves(n).every((s) => step.outputs.includes(s));

  function tick(n: Node, on: boolean) {
    const under = leaves(n);
    step.outputs = on
      ? [...step.outputs, ...under.filter((s) => !step.outputs.includes(s))]
      : step.outputs.filter((s) => !under.includes(s));
  }
</script>

<FieldTree
  {all}
  bind:query
  bind:collapsed
  {readOnly}
  {ticked}
  partial={(n) => leaves(n).some((s) => step.outputs.includes(s))}
  ontick={tick}
>
  {#snippet actions()}
    <span class="dim"
      >{step.outputs.length}
      {step.outputs.length === 1 ? 'value' : 'values'} written</span
    >
  {/snippet}
  {#snippet tag(n)}
    {@const name = sources.get(n.path)}
    {#if name !== undefined && name === step.keyColumn}<span class="key-tag uppercase-label"
        >key</span
      >{/if}
    {#if name !== undefined && columns && !columns.includes(name)}<span class="field-error"
        >&nbsp;(not in this table)</span
      >{/if}
  {/snippet}
  {#snippet trail(n)}
    {@const name = sources.get(n.path)}
    <span class="trail">
      {#if name !== undefined && step.outputs.includes(name)}
        <span class="mono ellipsis" title={declaredPath(step, name)}
          >→ {declaredPath(step, name)}</span
        >
      {:else}
        <span></span>
      {/if}
      {#if !n.children.length}<span class="mono">{typeOf(table?.fields, name ?? n.path)}</span>{/if}
    </span>
  {/snippet}
</FieldTree>

<style>
  .dim,
  .trail {
    color: var(--dim);
    font-size: var(--text-label);
  }

  .trail {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    gap: 1rem;
  }

  /* Body face, though it sits inside the mono name: it labels the value, it is not part of it. */
  .key-tag {
    margin-left: 0.35rem;
    font-family: var(--font-body);
  }
</style>
