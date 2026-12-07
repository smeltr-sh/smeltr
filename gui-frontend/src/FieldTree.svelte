<!--
  Fields as a tree, each with a tick where the caller gives `ontick`: a search box that shows each match and the
  objects above it, twisties that close an object, and a partial tick on an object some of whose fields are ticked.
  What a tick means is the caller's.
-->
<script lang="ts" module>
  import { keySpans, pushKey } from './names';

  export type TreeNode = { path: string; key: string; depth: number; children: TreeNode[] };

  export function flat(ns: TreeNode[]): TreeNode[] {
    return ns.flatMap((n) => [n, ...flat(n.children)]);
  }

  /** `names` as rows, each split at its dots. `sources` maps a row's path to the name it stands for. */
  export function pathTree(names: string[]): { all: TreeNode[]; sources: Map<string, string> } {
    const roots: TreeNode[] = [];
    const sources = new Map<string, string>();
    for (const name of names) {
      let level = roots;
      let path = '';
      name.split('.').forEach((key, depth) => {
        path = pushKey(path, key);
        let node = level.find((n) => n.key === key);
        if (!node) level.push((node = { path, key, depth, children: [] }));
        level = node.children;
      });
      sources.set(path, name);
    }
    return { all: flat(roots), sources };
  }

  /** The rows of `all` the search `query` matches, or every row. */
  export function matching(all: TreeNode[], query: string): TreeNode[] {
    const q = query.trim().toLowerCase();
    return q ? all.filter((n) => n.path.toLowerCase().includes(q)) : all;
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';

  let {
    all,
    query = $bindable(''),
    collapsed = $bindable(new Set()),
    readOnly,
    ticked = () => false,
    partial = () => false,
    locked = () => false,
    ontick,
    actions,
    tag,
    trail,
    after,
    dim = () => false,
  }: {
    /** Every row, each object before what is under it. */
    all: TreeNode[];
    query?: string;
    /** The paths of the objects that are closed. */
    collapsed?: Set<string>;
    readOnly: boolean;
    ticked?: (n: TreeNode) => boolean;
    /** Whether the unticked object `n` holds a ticked field. */
    partial?: (n: TreeNode) => boolean;
    /** Whether `n`'s tick cannot change. */
    locked?: (n: TreeNode) => boolean;
    /** What a tick does; without it a row has no tick. */
    ontick?: (n: TreeNode, on: boolean) => void;
    actions?: Snippet;
    /** What follows a row's name. */
    tag?: Snippet<[TreeNode]>;
    /** A row's last column. */
    trail: Snippet<[TreeNode]>;
    /** What follows the rows. */
    after?: Snippet;
    /** Whether a row's name shows struck through. */
    dim?: (n: TreeNode) => boolean;
  } = $props();

  /** The paths of the objects above `path`, the nearest last. */
  function ancestors(path: string): string[] {
    const keys = keySpans(path).map((k) => k.key);
    return keys.slice(0, -1).map((_, i) => keys.slice(0, i + 1).reduce(pushKey, ''));
  }

  let q = $derived(query.trim().toLowerCase());
  let matches = $derived(matching(all, query));
  /** Under a search, each match and the objects above it; otherwise all but what a closed object hides. */
  let rows = $derived.by(() => {
    if (q) {
      const keep = new Set(matches.flatMap((m) => [...ancestors(m.path), m.path]));
      return all.filter((n) => keep.has(n.path));
    }
    return all.filter((n) => !ancestors(n.path).some((a) => collapsed.has(a)));
  });

  function toggleOpen(path: string) {
    const next = new Set(collapsed);
    if (!next.delete(path)) next.add(path);
    collapsed = next;
  }

  /** `name` around the search's match, so the match can be marked. */
  function parts(name: string): [string, string, string] {
    const at = q ? name.toLowerCase().indexOf(q) : -1;
    if (at < 0) return [name, '', ''];
    return [name.slice(0, at), name.slice(at, at + q.length), name.slice(at + q.length)];
  }
</script>

<div class="picker">
  <input type="search" bind:value={query} placeholder="Find a field" aria-label="Find a field" />
  {#if actions}<div class="actions">{@render actions()}</div>{/if}
  <div class="list" role="group" aria-label="Fields">
    {#each rows as n (n.path)}
      {@const [before, match, rest] = parts(n.key)}
      {@const on = ticked(n)}
      <div class="row" class:dim-name={dim(n)}>
        <span class="lead" style:padding-left="{n.depth * 1.1}rem">
          {#if n.children.length}
            <button
              type="button"
              class="twisty"
              aria-label={`${collapsed.has(n.path) ? 'Open' : 'Close'} ${n.path}`}
              aria-expanded={!collapsed.has(n.path)}
              onclick={() => toggleOpen(n.path)}>{collapsed.has(n.path) && !q ? '▸' : '▾'}</button
            >
          {:else}
            <span></span>
          {/if}
          <label class="tick">
            {#if ontick}<input
                type="checkbox"
                aria-label={n.path}
                checked={on}
                indeterminate={!on && partial(n)}
                disabled={readOnly || locked(n)}
                onchange={(e) => ontick(n, e.currentTarget.checked)}
              />{/if}
            <span class="mono name ellipsis" title={n.path}
              >{before}<mark>{match}</mark>{rest}{#if tag}{@render tag(n)}{/if}</span
            >
          </label>
        </span>
        {@render trail(n)}
      </div>
    {/each}
    {#if after}{@render after()}{/if}
  </div>
</div>

<style>
  .picker {
    display: flex;
    flex-direction: column;
    gap: 0.4rem;
    padding: 0.5rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    background: var(--panel);
  }

  .actions {
    display: flex;
    align-items: center;
    gap: 0.4rem;
  }

  /* The rows share the list's columns, so every row's `trail` starts in the same column. */
  .list {
    display: grid;
    grid-template-columns: minmax(0, 1fr) fit-content(60%);
    align-content: start;
    column-gap: 0.4rem;
    max-height: 20rem;
    overflow-y: auto;
    border-top: 1px solid var(--border);
  }

  .list > :global(*) {
    grid-column: 1 / -1;
  }

  .row {
    display: grid;
    grid-template-columns: subgrid;
    align-items: center;
    padding: 0.1rem 0.25rem;
    font-size: var(--text-label);
  }

  .lead {
    display: grid;
    grid-template-columns: 1rem minmax(0, 1fr);
    align-items: center;
    gap: 0.4rem;
  }

  .tick {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr);
    align-items: center;
    gap: 0.4rem;
    margin: 0;
    font-weight: 400;
    cursor: pointer;
  }

  .dim-name .name {
    color: var(--dim);
    text-decoration: line-through;
  }

  .twisty {
    border: 0;
    background: none;
    padding: 0;
    color: var(--dim);
    cursor: pointer;
    font: inherit;
  }

  mark {
    background: color-mix(in srgb, var(--accent) 25%, transparent);
    color: inherit;
  }
</style>
