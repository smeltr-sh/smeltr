<!--
  Files one row of a list (`ObjectList`) under a folder: one of the folders the list already has, a new one, or none.
  A folder is only a name the rows carry, so a new one is made by naming it here.
-->
<script lang="ts">
  import Button from './Button.svelte';
  import Dialog from './Dialog.svelte';
  import Field from './Field.svelte';
  import PickOrNew from './PickOrNew.svelte';

  let {
    open,
    name,
    folder,
    folders,
    onfile,
    oncancel,
  }: {
    open: boolean;
    /** The row's name, for the title. */
    name: string;
    /** The row's folder now: '' for none. */
    folder: string;
    /** The folders the list already has. */
    folders: string[];
    /** The folder picked: '' for none. */
    onfile: (folder: string) => void;
    oncancel: () => void;
  } = $props();

  let picked = $state('');
  let naming = $state(false);
  $effect(() => {
    if (!open) return;
    picked = folder;
    naming = false;
  });
  const file = () => onfile(picked.trim());
</script>

<Dialog {open} title={`folder for ${name}`} {oncancel} onsubmit={file}>
  <Field label="folder">
    {#if naming}
      <input type="text" bind:value={picked} aria-label="new folder" />
    {:else}
      <PickOrNew
        value={picked}
        choices={folders}
        none="no folder"
        newLabel="+ New folder…"
        onnew={() => ((picked = ''), (naming = true))}
        onpick={(f) => (picked = f)}
        label="folder"
      />
    {/if}
  </Field>
  {#snippet actions()}
    <Button type="button" onclick={oncancel}>Cancel</Button>
    <Button type="submit" class="primary">Set folder</Button>
  {/snippet}
</Dialog>
