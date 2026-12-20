<!--
  A page's list of configured objects -- its routes, its pipelines, its destinations -- as one
  table: a search, a chip per type when the list mixes types, column heads that sort
  (`sort.svelte.ts`), and rows that fold open in place to edit, or link to the page that edits
  them. What `shared/` declares sits among this scope's own, marked, and is edited in `shared/`.
  When the scope is not the person's to change (`access.ts`), nothing is offered to add, edit as
  JSON or remove, and the rows open to read.

  A row keeps its place while it is edited. The order is taken when the sort, the search, a chip,
  the list's length or the list the caller hands over changes, not as a field is typed, so renaming
  an open row does not move it out from under the cursor.
-->
<script lang="ts" module>
  import type { SortValue } from './sort.svelte';

  export type ObjectColumn<T> = {
    key: string;
    label: string;
    /** What the column sorts by. */
    value: (item: T) => SortValue;
    /** What the cell shows, where that is not the value itself. */
    text?: (item: T) => string;
    /** The column's grid track. */
    width?: string;
    /** Where the cell links to, if anywhere. */
    href?: (item: T) => string | undefined;
  };
</script>

<script lang="ts" generics="T">
  import SearchBox from './SearchBox.svelte';
  import ErrorCount from './ErrorCount.svelte';
  import EditInShared from './EditInShared.svelte';
  import FolderDialog from './FolderDialog.svelte';
  import CarriedChip from './CarriedChip.svelte';
  import { hold, type Point } from './heldDrag';
  import type { Attachment } from 'svelte/attachments';
  import type { Snippet } from 'svelte';
  import { tick, untrack } from 'svelte';
  import { SvelteSet } from 'svelte/reactivity';
  import Chips from './Chips.svelte';
  import Collapsible from './Collapsible.svelte';
  import RowMenu from './RowMenu.svelte';
  import OnlyNotice from './OnlyNotice.svelte';
  import { Narrowing } from './narrowing.svelte';
  import SortButton from './SortButton.svelte';
  import ValidationItem from './ValidationItem.svelte';
  import { TableSort } from './sort.svelte';
  import { editable } from './access';
  import type { Validation } from './validation.svelte';

  let {
    items,
    shared = [],
    fromShared = () => false,
    noun,
    idLabel = 'id',
    idOf,
    nameOf = idOf,
    href,
    folderOf,
    onfolder,
    typeOf,
    typeLabel,
    columns,
    anchor,
    highlight,
    empty,
    toolbar,
    extra,
    body,
    rowActions,
    sharedActions,
    onduplicate,
    validation,
    only,
    opened = new SvelteSet<T>(),
    errorIds,
  }: {
    /** This scope's own, in the file's order. */
    items: T[];
    /** What `shared/` declares, which this scope runs too. */
    shared?: T[];
    /** Whether `item` is one that `shared/` declares. Such a row carries the `shared/` dot, as a `shared/` row does,
     * but opens like the others. */
    fromShared?: (item: T) => boolean;
    /** One of them, for the search's placeholder: `source`. */
    noun: string;
    /** The heading of the first column. */
    idLabel?: string;
    idOf: (item: T) => string;
    /** What the first column shows in place of the id; left out, it shows the id. */
    nameOf?: (item: T) => string;
    /** Where a row opens, for objects edited on a page of their own. Such a row does not fold, and a `shared/` row's
     * link switches to `shared/` (`EditInShared`). A row's menu shows even when the person cannot edit, so
     * `rowActions` must offer only what they may do. */
    href?: (item: T) => string;
    /** The folder a row is listed under: '' or `undefined` for none. Rows fall into bands once a row of this scope has a
     * folder or a row comes from `shared/`. */
    folderOf?: (item: T) => string | undefined;
    /** Called with a row of this scope and the `folder` to file it under ('' for none). The row's menu offers it as
     * Folder…. */
    onfolder?: (item: T, folder: string) => void;
    typeOf?: (item: T) => string;
    typeLabel?: (type: string) => string;
    columns: ObjectColumn<T>[];
    /** The row's element id, so a link from elsewhere lands on it. */
    anchor: (item: T) => string;
    /** The id of a row to show and mark: one a link landed on, or one just added. */
    highlight?: string;
    empty: string;
    /** Before the search: the add button. */
    toolbar: Snippet;
    /** At the far end of the toolbar. */
    extra?: Snippet;
    /** A row of this scope's, open. `i` is its index in `items`. */
    body?: Snippet<[T, number]>;
    /** A row's menu: `.pick` buttons (`RowMenu`). */
    rowActions: Snippet<[T, number]>;
    sharedActions: Snippet<[T]>;
    /** Offered first in every row's menu, `shared/`'s too: starts a new one as a copy of the row. */
    onduplicate?: (item: T) => void;
    /** The page's save errors, which open the row they name. */
    validation?: Validation;
    /** The ids the list is narrowed to (`?only=`), where it is. */
    only?: string[];
    /** The items whose rows are open, for a caller that keeps them itself, as it must when its items are made anew on
     * every edit. Without it, the list keeps its own set. */
    opened?: SvelteSet<T>;
    /** The ids a row's save errors are filed under, when they are not the row's own id. Without it, a row's errors
     * are those filed under its own id. */
    errorIds?: (item: T) => string[];
  } = $props();

  const readOnly = !editable();
  const ID = '#id';
  const TYPE = '#type';
  const sort = new TableSort<string>();
  let query = $state('');
  let chip = $state<string | null>(null);
  /** The row whose menu is open. */

  const all = $derived([...shared, ...items]);
  const narrowing = new Narrowing(() => only);
  const kept = (item: T) => narrowing.keeps(idOf(item));
  const types = $derived.by(() => {
    if (!typeOf) return [];
    const counts = new Map<string, number>();
    for (const item of all) counts.set(typeOf(item), (counts.get(typeOf(item)) ?? 0) + 1);
    return [...counts].sort(([a], [b]) => label(a).localeCompare(label(b)));
  });

  const label = (type: string) => typeLabel?.(type) ?? type;
  const idsOf = (item: T) => errorIds?.(item) ?? [idOf(item)];

  function matches(item: T, q: string): boolean {
    if (q === '') return true;
    const texts = [
      nameOf(item),
      ...columns.map((c) => c.text?.(item) ?? String(c.value(item) ?? '')),
    ];
    if (typeOf) texts.push(label(typeOf(item)));
    texts.push(folderIn(item));
    return texts.some((t) => t.toLowerCase().includes(q));
  }

  type Row = { item: T; i: number };
  const order: Row[] = $derived.by(() => {
    const q = query.trim().toLowerCase();
    // A remembered chip whose type is no longer in the list is ignored: it would hide every row with no way back.
    const wanted = types.some(([t]) => t === chip) ? chip : null;
    void [sort.key, sort.dir, items, items.length, shared.length, narrowing.ids];
    return untrack(() => {
      const rows: Row[] = [
        ...shared.map((item) => ({ item, i: -1 })),
        ...items.map((item, i) => ({ item, i })),
      ].filter(
        ({ item }) =>
          kept(item) && (wanted === null || typeOf?.(item) === wanted) && matches(item, q),
      );
      const by: Record<string, (r: Row) => SortValue> = {
        [ID]: (r) => nameOf(r.item),
        [TYPE]: (r) => (typeOf ? label(typeOf(r.item)) : undefined),
      };
      for (const c of columns) by[c.key] = (r) => c.value(r.item);
      return sort.apply(rows, by);
    });
  });

  const folderIn = (item: T) => folderOf?.(item) ?? '';
  const isShared = (item: T) => shared.includes(item) || fromShared(item);
  /** The band `item` is listed in: `shared/`'s rows are kept apart from this scope's rows, folder by folder. */
  const bandOf = (item: T) => ({ shared: isShared(item), folder: folderIn(item) });
  const bandKey = ({ shared, folder }: { shared: boolean; folder: string }) =>
    `${shared}/${folder}`;
  const folders = $derived(
    [...new Set(items.filter((item) => !fromShared(item)).map(folderIn))]
      .filter((f) => f !== '')
      .sort(),
  );
  const NO_FOLDER = 'no folder';
  type Band = { shared: boolean; folder: string; name: string; rows: Row[] };
  /** Returns the rows grouped into bands, in the order of the bands' names, or `null` when this scope has no folder and
   * no row comes from `shared/`. */
  const bands = $derived.by(() => {
    if (folders.length === 0 && !all.some(isShared)) return null;
    const by = new Map<string, Band>();
    for (const row of order) {
      const { shared, folder } = bandOf(row.item);
      const name = shared ? `shared/${folder}` : folder || NO_FOLDER;
      const band = by.get(bandKey({ shared, folder })) ?? { shared, folder, name, rows: [] };
      band.rows.push(row);
      by.set(bandKey(band), band);
    }
    return [...by.values()].sort((a, b) => a.name.localeCompare(b.name));
  });
  const folded = new SvelteSet<string>();
  let filing = $state<T | null>(null);
  /** Returns whether a person may file the row `item` at `i`: it is one of this scope's rows, in a list that can
   * file. */
  const filable = (item: T, i: number) => i >= 0 && !!onfolder && !readOnly && !fromShared(item);
  /** The row being dragged into a band, and where the pointer is; null when no row is. */
  let carried = $state<{ item: T; at: Point } | null>(null);
  /** The folder of this scope's band the carried row would drop into; null when it is over none. */
  let target = $state<string | null>(null);

  /** Makes an element the handle of `item`: holding it picks the row up, and dropping it on one of this scope's
   * bands files it there (`hold`). */
  const holds =
    (item: T): Attachment<HTMLElement> =>
    (el) => {
      const down = (e: PointerEvent) => {
        if (!bands) return;
        hold(e, el, 'a, .actions, .collapsible.row > .body', {
          lift: (at) => (carried = { item, at }),
          aim: (at) => {
            carried = { item, at };
            const head = document
              .elementFromPoint(at.x, at.y)
              ?.closest('.collapsible.band')
              ?.querySelector<HTMLElement>(':scope > .head [data-folder]');
            target = head?.dataset.folder ?? null;
          },
          land: (drop) => {
            if (drop && target !== null && target !== folderIn(item)) onfolder?.(item, target);
            carried = null;
            target = null;
          },
        });
      };
      el.addEventListener('pointerdown', down);
      return () => el.removeEventListener('pointerdown', down);
    };

  const template = $derived(
    [
      'minmax(10rem, 1.2fr)',
      ...(typeOf ? ['8rem'] : []),
      ...columns.map((c) => c.width ?? 'minmax(6rem, 1fr)'),
    ].join(' '),
  );

  /** A save error on a row the search, a chip or `?only=` hides: show the whole list again, then the row. */
  async function reveal(item: T) {
    if (!order.some((r) => r.item === item)) {
      query = '';
      chip = null;
      if (!kept(item)) narrowing.widen();
    }
    folded.delete(bandKey(bandOf(item)));
    opened.add(item);
    await tick();
  }

  // Clears the search and the chips when the caller opens a row they hide, so that row shows. A row a person opens
  // is on screen already, so a person's search is never cleared.
  let wasOpen = new Set<T>();
  $effect(() => {
    const now = new Set(opened);
    const hidden = [...now].find(
      (item) => !wasOpen.has(item) && !untrack(() => order).some((r) => r.item === item),
    );
    wasOpen = now;
    if (hidden !== undefined) untrack(() => void reveal(hidden));
  });

  // Every row of this scope's opens to its errors, shown or not: one the search or a chip hides
  // has no `ValidationItem` on screen to do it.
  $effect(() => {
    if (!validation) return;
    const offs = items.flatMap((item) =>
      idsOf(item).map((id) => validation.opener(id, () => void reveal(item))),
    );
    return () => offs.forEach((off) => off());
  });

  $effect(() => {
    const id = highlight;
    if (!id) return;
    const item = untrack(() => all.find((x) => idOf(x) === id));
    if (!item) return;
    untrack(() => reveal(item)).then(() =>
      document.getElementById(anchor(item))?.scrollIntoView({ block: 'center' }),
    );
  });
</script>

<OnlyNotice {narrowing} ids={all.map(idOf)} />
<div class="toolbar">
  {#if !readOnly}{@render toolbar()}{/if}
  <SearchBox
    bind:query
    placeholder="Search {all.length} {noun}{all.length === 1 ? '' : 's'}"
    label="Search {noun}s"
  />
  {#if typeOf}
    <Chips
      items={types.map(([type, n]) => ({ key: type, label: label(type), count: n }))}
      bind:value={chip}
      label="Type"
      allCount={all.length}
      toggles
    />
  {/if}
  <span class="gap"></span>
  {#if !readOnly}{@render extra?.()}{/if}
</div>

{#snippet menu(item: T, i: number)}
  <RowMenu label="More actions for {nameOf(item)}">
    {#if onduplicate}
      <button type="button" class="pick" onclick={() => onduplicate(item)}>Duplicate</button>
    {/if}
    {#if filable(item, i)}
      <button type="button" class="pick" onclick={() => (filing = item)}>Folder&hellip;</button>
    {/if}
    {#if i < 0}{@render sharedActions(item)}{:else}{@render rowActions(item, i)}{/if}
  </RowMenu>
{/snippet}

{#if all.length === 0}
  <p class="dim">{empty}</p>
{:else}
  <div class="list" style:--columns={template}>
    <div class="head uppercase-label">
      <div>
        <SortButton {sort} key={ID}>{idLabel}</SortButton>
      </div>
      {#if typeOf}
        <div>
          <SortButton {sort} key={TYPE}>type</SortButton>
        </div>
      {/if}
      {#each columns as c (c.key)}
        <div>
          <SortButton {sort} key={c.key}>{c.label}</SortButton>
        </div>
      {/each}
    </div>
    {#if bands}
      {#each bands as band (bandKey(band))}
        <Collapsible
          variant="band"
          bind:open={
            () => !folded.has(bandKey(band)),
            (v) => (v ? folded.delete(bandKey(band)) : folded.add(bandKey(band)))
          }
        >
          {#snippet summary()}<span
              class="band"
              class:drop-here={!band.shared && target === band.folder}
              data-folder={band.shared ? undefined : band.folder}
              >{#if band.shared}<span class="shared-dot" title="from shared/"
                ></span>{/if}{#if !band.shared && !band.folder}<em>{NO_FOLDER}</em
                >{:else}{band.name}{/if}
              <span class="dim">{band.rows.length}</span></span
            >{/snippet}
          {@render rows(band.rows)}
        </Collapsible>
      {/each}
    {:else}
      {@render rows(order)}
    {/if}
    {#if order.length === 0}
      <p class="none">No {noun} matches.</p>
    {/if}
  </div>
{/if}
<FolderDialog
  open={filing !== null}
  name={filing === null ? '' : nameOf(filing)}
  folder={filing === null ? '' : folderIn(filing)}
  {folders}
  onfile={(folder) => {
    if (filing !== null) onfolder?.(filing, folder);
    filing = null;
  }}
  oncancel={() => (filing = null)}
/>
{#if carried}
  <CarriedChip at={carried.at}><span class="ellipsis">{nameOf(carried.item)}</span></CarriedChip>
{/if}

{#snippet rows(list: Row[])}
  {#each list as { item, i } (item)}
    {@const id = idOf(item)}
    {#snippet cells()}
      <span class="row-cells">
        <span class="cell id ellipsis">
          {#if i < 0 || fromShared(item)}<span class="shared-dot" title="from shared/"
            ></span>{/if}{#if href && i < 0}<EditInShared
              hash={href(item)}
              label={nameOf(item)}
            />{:else if href}<a href={href(item)}>{nameOf(item)}</a>{:else}{nameOf(item)}{/if}
        </span>
        {#if typeOf}<span class="cell type ellipsis">{label(typeOf(item))}</span>{/if}
        {#each columns as c (c.key)}
          {@const text = c.text?.(item) ?? c.value(item) ?? ''}
          {@const to = c.href?.(item)}
          <span class="cell ellipsis"
            >{#if to}<a href={to}>{text}</a>{:else}{text}{/if}</span
          >
        {/each}
      </span>
    {/snippet}
    <div
      class="row"
      class:highlight={highlight === id}
      class:carried={carried?.item === item}
      id={anchor(item)}
      {@attach filable(item, i) && holds(item)}
    >
      {#if i < 0 || href}
        <Collapsible variant="row" fixed>
          {#snippet summary()}{@render cells()}{/snippet}
          {#snippet actions()}{@render menu(item, i)}{/snippet}
        </Collapsible>
      {:else}
        <ValidationItem {id} open={() => void reveal(item)}>
          <Collapsible
            variant="row"
            bind:open={() => opened.has(item), (v) => (v ? opened.add(item) : opened.delete(item))}
          >
            {#snippet summary()}{@render cells()}{/snippet}
            {#snippet actions()}
              <ErrorCount
                errors={validation?.placed.filter((e) => idsOf(item).includes(e.item.id)).length ??
                  0}
              />
              {#if !readOnly}{@render menu(item, i)}{/if}
            {/snippet}
            {@render body?.(item, i)}
          </Collapsible>
        </ValidationItem>
      {/if}
    </div>
  {/each}
{/snippet}

<style>
  .toolbar {
    display: flex;
    flex-wrap: wrap;
    gap: 0.5rem 0.6rem;
    align-items: center;
    margin: 1.2rem 0 0.8rem;
  }

  .gap {
    flex: 1;
  }

  .list {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
  }

  /* The heads and every row's cells share one set of tracks, so the columns line up down the list;
     the heads are indented past the caret each row starts with. */
  .head,
  .row-cells {
    display: grid;
    grid-template-columns: var(--columns);
    gap: 0.7rem;
    align-items: center;
  }

  .row-cells {
    flex: 1;
    min-width: 0;
  }

  /* Past the caret on the left and the row's menu on the right, so the heads sit over their cells. */
  .head {
    padding: 0.4rem calc(0.7rem + 0.5rem + 1.6rem) 0.4rem 1.85rem;
    border-bottom: 1px solid var(--border);
  }

  .row {
    position: relative;
  }

  .row + .row {
    border-top: 1px solid var(--border);
  }

  /* Landed on from the map, or just added. Drawn above the row, whose open head paints a panel. */
  .row.highlight::before {
    content: '';
    position: absolute;
    inset: 0 auto 0 0;
    z-index: 1;
    width: 3px;
    background: var(--accent);
  }

  .cell {
    min-width: 0;
    font-family: var(--mono);
    font-size: var(--text-micro);
    color: var(--dim);
  }

  .cell.id {
    font-size: var(--text-label);
    font-weight: 600;
    color: var(--ink);
  }

  .cell.type {
    font-family: inherit;
  }

  .none,
  .dim {
    margin: 0;
    color: var(--dim);
  }

  .none {
    padding: 0.6rem 0.7rem;
  }

  .band {
    font-weight: 600;
  }

  /* The band a carried row would drop into. */
  :global(.collapsible.band:has(> .head .drop-here)) {
    position: relative;
  }

  /* Drawn over the band's rows, which would hide the band's own outline. */
  :global(.collapsible.band:has(> .head .drop-here))::after {
    content: '';
    position: absolute;
    inset: 0;
    z-index: 1;
    border: 2px solid var(--accent);
    pointer-events: none;
  }

  .row.carried {
    opacity: 0.35;
  }
</style>
