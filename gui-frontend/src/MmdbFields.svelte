<!--
  An MMDB table's Fields: the paths its file's records hold, as a tree, each value with the type the table gives it.
-->
<script lang="ts">
  import FieldTree, { pathTree } from './FieldTree.svelte';
  import TypePicker from './TypePicker.svelte';
  import InlineError from './InlineError.svelte';
  import Help from './Help.svelte';
  import { LOOKUP_COLUMN_TYPE_GROUPS } from './pipeline';
  import { typed, typeOf } from './lookups';
  import { errorMessage, errorText } from './api/client';
  import type { LookupTableDto } from './api/types';
  import { getLookupColumns } from './api/config';

  let {
    table,
    fields = $bindable(),
    readOnly,
  }: {
    table: Extract<LookupTableDto, { type: 'mmdb' }>;
    /** The table's type for each path it names. */
    fields: { name: string; type: unknown }[] | undefined;
    readOnly: boolean;
  } = $props();

  let read = $state<{ path: string; paths?: string[]; error?: string } | null>(null);
  $effect(() => {
    const path = table.path;
    if (!path || read?.path === path) return;
    read = { path };
    const done = (r: { paths?: string[]; error?: string }) => {
      if (read?.path === path) read = { path, ...r };
    };
    getLookupColumns(table).then(
      (r) =>
        done(
          r.ok
            ? { paths: r.columns ?? [] }
            : { error: errorText(r.errors) || 'the file could not be read' },
        ),
      (e) => done({ error: errorMessage(e) }),
    );
  });
  let tree = $derived(pathTree(read?.paths ?? []));
  let query = $state('');
  let collapsed = $state<Set<string>>(new Set());
</script>

{#if !table.path}
  <p class="dim">No file uploaded yet. Upload one under File.</p>
{:else if read?.error}
  <InlineError message={read.error} />
{:else if !read?.paths}
  <p class="dim">Reading the file&hellip;</p>
{:else}
  <FieldTree all={tree.all} bind:query bind:collapsed {readOnly}>
    {#snippet actions()}
      <span class="dim">Types</span>
      <Help label="Types"
        >The type each value is written as. <code>variant</code> where none is set.</Help
      >
    {/snippet}
    {#snippet trail(n)}
      {@const name = tree.sources.get(n.path)}
      {#if name !== undefined}
        <TypePicker
          value={typeOf(fields, name)}
          groups={LOOKUP_COLUMN_TYPE_GROUPS}
          disabled={readOnly}
          ariaLabel={`${name} type`}
          onpick={(key) => (fields = typed(fields, name, key))}
        />
      {:else}
        <span></span>
      {/if}
    {/snippet}
  </FieldTree>
{/if}
