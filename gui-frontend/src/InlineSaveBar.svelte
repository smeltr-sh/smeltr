<!--
  Discard and Save at the foot of a settings panel, shown only while it holds a change. The panel is the form: Save
  submits it. A page that edits the config takes `SaveBar.svelte` instead, which shows the branch and group that its
  Save writes to.
-->
<script lang="ts">
  import Button, { BUSY } from './Button.svelte';
  import type { Snippet } from 'svelte';

  let {
    dirty,
    label,
    disabled = '',
    ondiscard,
    children,
  }: {
    dirty: boolean;
    /** The Save button's text. */
    label: string;
    /** Why saving is disabled, or `''` when it is not. `BUSY`, which means a save is running, disables Discard too. */
    disabled?: string;
    ondiscard: () => void;
    /** What saving would do that the person should know first, beside the buttons. */
    children?: Snippet;
  } = $props();
</script>

{#if dirty}
  <div class="savebar">
    {@render children?.()}
    <div class="buttons">
      <Button type="button" onclick={ondiscard} disabled={disabled === BUSY ? BUSY : ''}
        >Discard</Button
      >
      <Button class="primary" type="submit" {disabled}>{label}</Button>
    </div>
  </div>
{/if}

<style>
  .savebar {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.8rem;
    border-top: 1px solid var(--border);
    padding-top: 0.9rem;
  }

  .savebar :global(p) {
    margin: 0;
    font-size: var(--text-note);
  }

  .buttons {
    display: flex;
    gap: 0.5rem;
  }
</style>
