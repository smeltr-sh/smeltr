<!--
  The description of the column a field makes, beside the field in an opened record: the pipeline's own, or else its
  schemas'. A click edits the pipeline's own. One that a step gives in code is changed there, so it links to the step.
-->
<script lang="ts">
  import type { Describing } from './columnDescriptions';
  import { producedSchemas } from './producedSchemas.svelte';

  let { path, describing }: { path: string; describing: Describing } = $props();

  const produced = producedSchemas();
  let given = $derived(describing.descriptions.get(path));
  let inSchemas = $derived(produced?.tree?.description(path));
  let text = $derived(given?.text ?? inSchemas);
  let editable = $derived(describing.ondescribe !== undefined && (!given || given.own));
  let editing = $state(false);

  function keep(typed: string) {
    if (!editing) return;
    editing = false;
    if (typed !== (given?.text ?? '')) describing.ondescribe?.(path, typed);
  }

  function onkeydown(e: KeyboardEvent & { currentTarget: HTMLInputElement }) {
    if (e.key === 'Enter') keep(e.currentTarget.value.trim());
    else if (e.key === 'Escape') {
      // Leaves the text as it was, and the editor open.
      e.stopPropagation();
      editing = false;
    }
  }
</script>

{#if editing}
  <!-- svelte-ignore a11y_autofocus -->
  <input
    type="text"
    class="described"
    aria-label={`description of ${path}`}
    placeholder={inSchemas}
    value={given?.text ?? ''}
    autofocus
    onblur={(e) => keep(e.currentTarget.value.trim())}
    {onkeydown}
  />
{:else if text}
  <span class="described">
    {#if editable}
      <button type="button" class="text" title="Edit" onclick={() => (editing = true)}
        >{text}</button
      >
    {:else}{text}{/if}
    {#if given && !given.own}
      <button type="button" class="link" onclick={() => describing.onjump(given.step)}
        >Show step</button
      >
    {/if}
  </span>
{:else if editable}
  <button
    type="button"
    class="link add"
    aria-label={`describe ${path}`}
    onclick={() => (editing = true)}>+ describe</button
  >
{/if}

<style>
  .described {
    flex: 0 0 42%;
    min-width: 0;
    margin: 0;
    font-family: var(--font-body);
    font-size: var(--text-label);
    line-height: 1.35;
    color: var(--dim);
    overflow-wrap: anywhere;
  }

  /* As a flex box it meets the field's name on its first line, however many lines the text takes. */
  span.described {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    column-gap: 0.5rem;
  }

  input.described {
    padding: 0.1rem 0.4rem;
    color: var(--ink);
  }

  .text {
    border: 0;
    background: none;
    padding: 0;
    font: inherit;
    color: inherit;
    text-align: left;
    cursor: text;
  }

  .text:hover {
    color: var(--ink);
  }

  .add {
    flex-shrink: 0;
    font-family: var(--font-body);
    font-size: var(--text-label);
    color: var(--dim);
  }
</style>
