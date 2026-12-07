<!--
  A Remove step's fields: the record before the step as a tree, each field and object ticked while it is kept. Unticking
  an object removes everything under it, so its fields show struck through with their ticks locked. Remove all and Keep
  all act on what the search shows, as the Fields menu's Select all does. A name that matches no field can still be
  removed, from a link under the search box.
-->
<script lang="ts">
  import { untrack } from 'svelte';
  import type { DictionaryOut } from './api';
  import { declaredRecord, type Declared } from './recordDiff';
  import { keySpans, pushKey } from './names';
  import FieldTree, { flat, matching, type TreeNode as Node } from './FieldTree.svelte';

  let {
    fields = $bindable(),
    record,
    readOnly,
  }: {
    /** The names the step removes, in the order the record holds them. */
    fields: string[];
    /** The record before the step, as the preview's data dictionary lists it. */
    record?: () => Promise<DictionaryOut | null>;
    readOnly: boolean;
  } = $props();

  function nodes(d: Declared, prefix: string, depth: number): Node[] {
    if (d.kind !== 'struct') return [];
    return [...d.fields].map(([key, child]) => {
      const path = pushKey(prefix, key);
      return { path, key, depth, children: nodes(child, path, depth + 1) };
    });
  }

  let roots = $state<Node[]>([]);
  let query = $state('');
  let collapsed = $state<Set<string>>(new Set());
  /** Whether the record has been shown once, after which what is open is the author's. */
  let opened = false;
  /** Rows past which a record opens with its objects closed. */
  const LONG = 40;

  // Asked again each time the steps ahead of it settle; the answer before stays until the next comes.
  $effect(() => {
    const ask = record;
    let current = true;
    untrack(() => ask?.())?.then(
      (d) => {
        // The sample's side also holds the keys only its rows know, which a parser read without declaring.
        const listed = d?.sampled ?? d?.compiled;
        if (!current || !listed) return;
        roots = nodes(declaredRecord(listed.fields), '', 0);
        // A long record opens with its objects closed, but for those holding a removed name, so the list starts short.
        if (!opened && flat(roots).length > LONG) {
          const holds = (n: Node): boolean => removed.has(n.path) || n.children.some(holds);
          collapsed = new Set(
            flat(roots)
              .filter((n) => n.children.length && !holds(n))
              .map((n) => n.path),
          );
        }
        opened = true;
      },
      // With no answer the list is the step's own fields; the search box still removes by name.
      () => {},
    );
    return () => {
      current = false;
    };
  });

  let tree = $derived(flat(roots));
  let known = $derived(new Set(tree.map((n) => n.path)));
  // A removed name the record does not list stays a row of its own, so it can be kept again.
  let all = $derived([
    ...tree,
    ...fields
      .filter((f) => !known.has(f))
      .map((path) => ({ path, key: path, depth: 0, children: [] })),
  ]);
  let removed = $derived(new Set(fields));

  /** The names above `path`, nearest last. */
  function ancestors(path: string): string[] {
    const keys = keySpans(path).map((k) => k.key);
    return keys.slice(0, -1).map((_, i) => keys.slice(0, i + 1).reduce(pushKey, ''));
  }
  /** The removed object `path` goes with, if any. */
  function removedWith(path: string): string | undefined {
    return ancestors(path).find((a) => removed.has(a));
  }
  function gone(path: string): boolean {
    return removed.has(path) || removedWith(path) !== undefined;
  }
  function someInside(n: Node): boolean {
    return n.children.some((c) => removed.has(c.path) || someInside(c));
  }
  function leaves(n: Node): Node[] {
    return n.children.length ? n.children.flatMap(leaves) : [n];
  }
  let allLeaves = $derived(all.filter((n) => !n.children.length));
  let goneLeaves = $derived(allLeaves.filter((n) => gone(n.path)).length);

  /** Removes or keeps each of `names`. A removed object takes what is under it, so a name under it leaves the list. */
  function set(names: string[], remove: boolean) {
    let next = new Set(fields);
    for (const n of names) {
      if (remove) next.add(n);
      else for (const f of next) if (f === n || ancestors(f).includes(n)) next.delete(f);
    }
    next = new Set([...next].filter((f) => !ancestors(f).some((a) => next.has(a))));
    const order = all.map((n) => n.path);
    fields = [...order, ...names].filter((f, i, every) => next.has(f) && every.indexOf(f) === i);
  }

  let typed = $derived(query.trim());
  let matches = $derived(matching(all, query));
  // A field inside a removed object is kept again only by keeping the object.
  let keepable = $derived(matches.filter((n) => !removedWith(n.path)));

  function status(n: Node): string {
    const with_ = removedWith(n.path);
    if (with_) return `removed with ${keySpans(with_).at(-1)?.key ?? with_}`;
    if (removed.has(n.path)) return 'removed';
    return someInside(n) ? 'some removed' : 'kept';
  }
</script>

<FieldTree
  {all}
  bind:query
  bind:collapsed
  {readOnly}
  ticked={(n) => !gone(n.path)}
  partial={(n) => someInside(n)}
  locked={(n) => !!removedWith(n.path)}
  dim={(n) => !!removedWith(n.path)}
  ontick={(n, on) => set([n.path], !on)}
>
  {#snippet actions()}
    {#if !readOnly}
      {#if matches.length}
        <button
          type="button"
          onclick={() => set(typed ? matches.map((n) => n.path) : roots.map((n) => n.path), true)}
          >Remove all{typed ? ` ${matches.length}` : ''}</button
        >
      {/if}
      {#if keepable.length}
        <button
          type="button"
          onclick={() =>
            set(
              keepable.map((n) => n.path),
              false,
            )}>Keep all{typed ? ` ${keepable.length}` : ''}</button
        >
      {/if}
      <span class="dim">{goneLeaves} of {allLeaves.length} fields removed</span>
    {/if}
  {/snippet}
  {#snippet tag(n)}
    {@const count = leaves(n).length}
    {#if n.children.length}<span class="dim"
        >&nbsp;· {count} {count === 1 ? 'field' : 'fields'}</span
      >{/if}
  {/snippet}
  {#snippet trail(n)}
    <span class="dim">{status(n)}</span>
  {/snippet}
  {#snippet after()}
    {#if typed && !matches.length && !readOnly}
      <button
        type="button"
        class="link-button add"
        onclick={() => (set([typed], true), (query = ''))}
        >Remove <span class="mono">{typed}</span></button
      >
    {/if}
  {/snippet}
</FieldTree>

<style>
  .dim {
    color: var(--dim);
    font-size: var(--text-label);
  }

  .add {
    padding: 0.25rem;
    font-size: var(--text-label);
  }
</style>
