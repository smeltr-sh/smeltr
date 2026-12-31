<!--
  The schemas a pipeline produces, listed by id as chips that link to the Schemas page, with
  a choice of the other schemas to add. New schema makes one there and then, saves it with the scope's schemas at
  once, and names it in the list.
-->
<script lang="ts">
  import type { FileConfigDto, SchemaDto } from './api/types';
  import type { ReadAt } from './api/branch';
  import { getConfig, putSchemas } from './api/config';
  import RemovableChip from './RemovableChip.svelte';
  import PickOrNew from './PickOrNew.svelte';
  import NewSchema, { schemaOf, type SchemaDraft } from './NewSchema.svelte';

  let {
    ids = $bindable(),
    shared,
    own,
    config,
    readAt,
    importers,
    adding,
    onmade,
    readOnly = false,
  }: {
    ids: string[];
    /** `shared/`'s schemas, offered to add. */
    shared: SchemaDto[];
    /** The scope's schemas, offered to add. */
    own: SchemaDto[];
    /** The scope's bundle as the leader reads it, which a schema import's pipeline runs in. */
    config: FileConfigDto | null;
    /** The page under the chips, whose commit moves when a new schema is saved. */
    readAt: ReadAt;
    /** The pipelines an import may run. */
    importers: { id: string; name: string }[];
    /** The add choice's name, read out: "Add a schema it produces". */
    adding: string;
    /** Called with the schema that New schema made. */
    onmade: (schema: SchemaDto) => void;
    readOnly?: boolean;
  } = $props();

  const declared = $derived([...shared, ...own]);
  const offered = $derived(declared.filter((d) => !ids.includes(d.id)));
  let making = $state(false);

  async function make(draft: SchemaDraft) {
    const schema = await schemaOf(draft, config);
    // The save replaces the whole list, so the list is read again: someone may have added a schema since the page was
    // read.
    const read = await getConfig();
    if (!read.config) throw new Error(read.errors.map((e) => e.message).join(' '));
    const base = read.commit === readAt.readAtCommit ? readAt : read.commit;
    const saved = await putSchemas([...(read.config.schemas ?? []), schema], base);
    if (!saved.ok) throw new Error(saved.errors.map((e) => e.message).join(' '));
    onmade(schema);
    ids = [...ids, schema.id];
    making = false;
  }
</script>

{#each ids as id (id)}
  <RemovableChip
    removeLabel="remove {id}"
    onremove={readOnly ? undefined : () => (ids = ids.filter((p) => p !== id))}
  >
    <a class="mono" href="#/build/schemas?open={encodeURIComponent(id)}">{id}</a>
  </RemovableChip>
{/each}
{#if !readOnly && offered.length === 0}
  <button type="button" class="add link" aria-label={adding} onclick={() => (making = true)}
    >+ New schema…</button
  >
{:else if !readOnly}
  <PickOrNew
    class="adds"
    label={adding}
    value=""
    placeholder="+ Add schema"
    choices={offered.map((d) => d.id)}
    newLabel="+ New schema…"
    onnew={() => (making = true)}
    onpick={(id) => (ids = [...ids, id])}
  />
{/if}
{#if !readOnly}
  <NewSchema
    open={making}
    unavailable={declared.map((d) => d.id)}
    {importers}
    onadd={make}
    oncancel={() => (making = false)}
  />
{/if}

<style>
  .add {
    color: var(--accent);
    font-size: var(--text-note);
  }
</style>
