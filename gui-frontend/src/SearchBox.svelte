<!--
  A search box that, focused, folds open to what it offers for the text as typed. Arrow keys move
  through the list, Enter picks, Escape folds it. The map's search and the workspace's find box
  are both one. Given nothing to offer, it is the search above a list: it draws no suggestions, and
  the caller narrows its list by the text as typed.
-->
<script lang="ts" generics="T extends { section?: string }">
  import type { Snippet } from 'svelte';
  import { float } from './float';
  import CrossButton from './CrossButton.svelte';

  let {
    query = $bindable(),
    items,
    pickable = () => true,
    onpick,
    onleave,
    id,
    label,
    placeholder,
    mono = false,
    picker = false,
    enterSearches = false,
    disabled = false,
    invalid = false,
    pinned = () => false,
    chosen = () => false,
    before,
    after,
    option,
  }: {
    query: string;
    /** What the box offers, in order, grouped by `section`. */
    items?: T[];
    /** One that cannot be picked is a note in the list. */
    pickable?: (item: T) => boolean;
    /** An item was picked. True folds the list; otherwise it stays open for another pick. */
    onpick?: (item: T) => boolean | void;
    /** Focus left the box: whatever is typed is what was meant. */
    onleave?: () => void;
    /** Unique on the page: the list's options are named from it. */
    id?: string;
    label: string;
    placeholder: string;
    /** The text is code. */
    mono?: boolean;
    /** The box picks one of its items rather than searching: it has no search mark and no clear button. */
    picker?: boolean;
    /** Enter searches for the text as typed, and picks only an item reached with an arrow key or the pointer. */
    enterSearches?: boolean;
    disabled?: boolean;
    /** The box's text is not valid, so the box is marked as an error. */
    invalid?: boolean;
    /** An item that stays at the list's bottom edge while the rest scroll under it. */
    pinned?: (item: T) => boolean;
    /** Whether `item` is the one the box holds now. The list highlights that item while it is listed, so Enter keeps it;
     * when it is not listed, the first row is highlighted. */
    chosen?: (item: T) => boolean;
    /** Inside the box, ahead of the text: what already narrows the search. */
    before?: Snippet;
    /** Inside the box, after the text. */
    after?: Snippet;
    /** An item's row in the list. */
    option?: Snippet<[T]>;
  } = $props();

  let input: HTMLInputElement | undefined = $state();
  let field: HTMLLabelElement | undefined = $state();
  let open = $state(false);

  let picks = $derived((items ?? []).filter(pickable));
  let first = $derived(enterSearches ? -1 : 0);
  let active = $derived(Math.max(first, picks.findIndex(chosen)));
  let shown = $derived(open && (items?.length ?? 0) > 0);

  function pick(item: T) {
    active = first;
    if (onpick?.(item) === true) open = false;
    else input?.focus();
  }

  function onkeydown(e: KeyboardEvent) {
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (!open) open = true;
      else active = (active + 1) % Math.max(1, picks.length);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      active = (Math.max(active, 0) - 1 + picks.length) % Math.max(1, picks.length);
    } else if (e.key === 'Enter' && shown && picks[active]) {
      e.preventDefault();
      pick(picks[active]);
    } else if (e.key === 'Escape' && items && open) {
      e.preventDefault();
      e.stopPropagation();
      open = false;
    } else if (e.key === 'Escape' && !items) {
      query = '';
    }
  }
</script>

<div class="search-wrap" class:list={!items}>
  <label class="field" bind:this={field}>
    {#if !picker}<span aria-hidden="true">⌕</span>{/if}
    {@render before?.()}
    <input
      bind:this={input}
      bind:value={query}
      class:mono
      type="text"
      role={items ? 'combobox' : 'searchbox'}
      aria-expanded={items ? shown : undefined}
      aria-controls={items ? `${id}-list` : undefined}
      aria-autocomplete={items ? 'list' : undefined}
      aria-activedescendant={shown && picks[active] ? `${id}-${active}` : undefined}
      aria-label={label || undefined}
      aria-invalid={invalid}
      {placeholder}
      {disabled}
      autocomplete="off"
      spellcheck="false"
      onfocus={() => (open = true)}
      onclick={() => (open = true)}
      onblur={() => {
        open = false;
        onleave?.();
      }}
      oninput={() => {
        open = true;
        active = first;
      }}
      {onkeydown}
    />
    {@render after?.()}
    {#if query && !picker}
      <CrossButton
        label="Clear the search"
        onclick={() => {
          query = '';
          input?.focus();
        }}
      />
    {/if}
  </label>
  {#if items && shown}
    <!-- Pressing anywhere in the list, its scrollbar included, keeps focus in the box. -->
    <ul
      class="suggestions"
      id="{id}-list"
      role="listbox"
      aria-label="Suggestions"
      popover="manual"
      {@attach float(() => field?.getBoundingClientRect(), { matchWidth: true })}
      onmousedown={(e) => e.preventDefault()}
    >
      {#each items as item, i (i)}
        {#if item.section && item.section !== items[i - 1]?.section}
          <li class="section" role="presentation">{item.section}</li>
        {/if}
        {#if !pickable(item)}
          <li class="none" role="presentation">{@render option?.(item)}</li>
        {:else}
          {@const index = picks.indexOf(item)}
          <li
            id="{id}-{index}"
            role="option"
            aria-selected={index === active}
            class:highlighted={index === active}
            class:pinned={pinned(item)}
            onclick={(e) => {
              // A label around the box would pass this click on to the box, which would open the list again.
              e.preventDefault();
              pick(item);
            }}
            onkeydown={(e) => e.key === 'Enter' && pick(item)}
            onmousemove={() => (active = index)}
          >
            {@render option?.(item)}
          </li>
        {/if}
      {/each}
    </ul>
  {/if}
</div>

<style>
  .search-wrap {
    flex: 1;
    min-width: 0;
  }

  .search-wrap.list {
    min-width: 12rem;
    max-width: 28rem;
  }

  /* The box is the label, so what sits in it beside the text reads as part of it. */
  .field {
    display: flex;
    align-items: center;
    gap: 0.4rem;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--field);
    padding: 0 0.3rem 0 0.55rem;
    color: var(--dim);
    font-weight: 400;
  }

  .field:focus-within {
    border-color: var(--accent);
  }

  .field:has([aria-invalid='true']) {
    border-color: var(--error);
  }

  input {
    flex: 1;
    min-width: 0;
    border: 0;
    outline: 0;
    background: transparent;
    padding: 0.45rem 0;
  }

  input.mono {
    font-family: var(--mono);
  }

  /* Placed by `float`, over whatever box holds the search. */
  .suggestions {
    color: var(--ink);
    max-height: 26rem;
    padding: 0.25rem;
    list-style: none;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    box-shadow: 0 4px 14px rgba(0, 0, 0, 0.18);
  }

  .suggestions li[role='option'] {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr) auto;
    gap: 0.6rem;
    align-items: baseline;
    padding: 0.3rem 0.5rem;
    border-radius: var(--radius-card);
    cursor: pointer;
  }

  .suggestions li.highlighted {
    background: color-mix(in srgb, var(--ink) 12%, var(--panel));
  }

  /* Rows fade out above a pinned item while more rows are scrolled out of sight below. The fade is gone once the list
     is scrolled to its end. */
  .suggestions li.pinned {
    position: sticky;
    bottom: -0.25rem;
    background: var(--panel);
    border-top: 1px solid var(--border);
  }

  .suggestions li.pinned::before {
    opacity: 0;
    content: '';
    position: absolute;
    inset: auto 0 100% 0;
    height: 1.5rem;
    background: linear-gradient(transparent, var(--panel));
    pointer-events: none;
    animation: more-below linear both;
    animation-timeline: scroll();
  }

  @keyframes more-below {
    from,
    95% {
      opacity: 1;
    }
    to {
      opacity: 0;
    }
  }

  .section {
    padding: 0.5rem 0.5rem 0.2rem;
    font-size: var(--text-micro);
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--dim);
  }

  .none {
    padding: 0.4rem 0.5rem;
    font-size: var(--text-label);
    color: var(--dim);
  }
</style>
