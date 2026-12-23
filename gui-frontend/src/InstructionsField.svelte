<!--
  Instructions an agent follows in every conversation: the administrator's for every agent, or a person's for their
  own. The leader refuses text over its limit, so the field says so before a save does.
-->
<script module lang="ts">
  /** The most bytes of instructions the leader keeps (`api/agents.rs`). */
  const MOST = 16 * 1024;

  export function tooLong(instructions: string): boolean {
    return new TextEncoder().encode(instructions).length > MOST;
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';

  let {
    label,
    value = $bindable(),
    help,
  }: { label: string; value: string; help: Snippet } = $props();
</script>

<Field
  {label}
  {help}
  optional
  error={tooLong(value) ? 'Shorten these instructions to 16 KiB or less.' : null}
>
  <textarea rows="12" bind:value></textarea>
</Field>

<style>
  textarea {
    width: 100%;
    box-sizing: border-box;
    resize: vertical;
  }
</style>
