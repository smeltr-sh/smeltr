<!--
  Adding a source or a destination: its type is picked first (after its kind, where the catalog has kinds), then
  its fields, in a dialog. Given one to start from, it opens on the fields, filled in as that one's. Where it goes
  on Add is the caller's: its own page lists it and saves it with the page, the Routes page saves it there and then.
-->
<script lang="ts" generics="O extends { id: string; type: T }, T extends string, K extends string">
  import { Busy } from './busy.svelte';
  import Button, { BUSY, INCOMPLETE } from './Button.svelte';
  import type { Snippet } from 'svelte';
  import Dialog from './Dialog.svelte';
  import { docsOfType } from './docs.svelte';
  import TypeCatalog, { type CatalogKind, type CatalogType } from './TypeCatalog.svelte';
  import Field from './Field.svelte';
  import { untrack } from 'svelte';
  import { freeName, idProblem } from './ids';
  import { pageValidation } from './validation.svelte';

  let {
    open,
    noun,
    unavailable,
    types,
    kinds,
    blank,
    typeLabel,
    typeOf = (o) => o.type,
    ready = () => true,
    fields,
    from,
    onadd,
    oncancel,
  }: {
    /** Kept mounted and closed rather than removed, so the dialog closes and focus goes back to what opened it. */
    open: boolean;
    /** What is being added, in the dialog's title: `source`, `destination`. */
    noun: string;
    /** Every id the new one may not take. */
    unavailable: string[];
    types: CatalogType<T, K>[];
    kinds?: CatalogKind<K>[];
    /** A new object of a type, clear of every id in `taken`. */
    blank: (type: T, taken: string[]) => O;
    /** A type, in the title as `new <label> <noun>`. A label that names the noun itself is the title alone. */
    typeLabel: (type: T) => string;
    /** The type a draft is labelled by, when it is not the draft's own. */
    typeOf?: (draft: O) => T;
    /** Whether a draft with a good id can be added. */
    ready?: (draft: O) => boolean;
    /** The draft's fields, under its id. */
    fields: Snippet<[O]>;
    /** An object to copy: the dialog opens on its fields, every one as it is but the id. */
    from?: O;
    /** Takes the new object. The dialog stays open until its owner closes it. */
    onadd: (made: O) => void | Promise<void>;
    oncancel: () => void;
  } = $props();

  const validation = pageValidation();
  let kind: K | null = $state(null);
  let draft: O | null = $state(null);
  const busy = new Busy();
  // Each opening starts at the catalog, or on a copy of `from`.
  $effect(() => {
    if (!open) {
      kind = null;
      draft = null;
    } else if (from) {
      const original = from;
      // Taken once, on opening: the copy is the person's to edit from there.
      untrack(
        () =>
          (draft = { ...$state.snapshot(original), id: freeName(original.id, unavailable) } as O),
      );
    }
  });

  const heading = (label: string) => (label.includes(noun) ? label : `${label} ${noun}`);

  async function add() {
    if (!draft || busy.on || idProblem(draft.id, unavailable) || !ready(draft)) return;
    await busy.run(async () => {
      await onadd($state.snapshot(draft) as O);
    });
  }
</script>

<Dialog
  {open}
  title={draft ? `new ${heading(typeLabel(typeOf(draft)))}` : `add ${noun}`}
  wide
  docsPath={draft ? docsOfType(noun, typeOf(draft)) : undefined}
  {oncancel}
  onback={from ? undefined : draft ? () => (draft = null) : kind ? () => (kind = null) : undefined}
  onsubmit={add}
>
  {#if draft}
    <div class="form-body">
      <Field required label="id" error={idProblem(draft.id, unavailable)}>
        <input type="text" class="mono" bind:value={draft.id} />
      </Field>
      {@render fields(draft)}
    </div>
  {:else}
    <TypeCatalog
      {types}
      {kinds}
      {kind}
      onkind={(k) => (kind = k)}
      onpick={(type) => (draft = blank(type, unavailable))}
    />
  {/if}
  {#snippet actions()}
    <button type="button" onclick={oncancel}>Cancel</button>
    {#if draft}
      <Button
        type="submit"
        class="primary"
        disabled={busy.on
          ? BUSY
          : (idProblem(draft.id, unavailable) ??
            (ready(draft) && !validation?.marked ? '' : INCOMPLETE))}>Add</Button
      >
    {/if}
  {/snippet}
</Dialog>

<style>
  /* Its fields, stacked as a row's are. */
  .form-body {
    display: flex;
    flex-direction: column;
    gap: 0.7rem;
  }
</style>
