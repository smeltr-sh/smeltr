<!--
  A picker whose last choice makes a new one: `+ New source…` and the like. That choice is never the value, so the
  picker is controlled: a pick goes to `onpick`, and the picker shows `value` again until the caller changes it.
-->
<script lang="ts">
  import SearchBox from './SearchBox.svelte';
  let {
    value,
    choices,
    choiceLabel = (v) => v,
    placeholder = '',
    none,
    newLabel,
    onnew,
    onpick,
    label,
    invalid = false,
    empty = 'nothing to choose yet',
    class: className,
  }: {
    value: string;
    choices: string[];
    choiceLabel?: (v: string) => string;
    /** The blank choice's text, shown while nothing is picked. */
    placeholder?: string;
    /** The text of a choice that picks nothing, offered in place of the placeholder and kept once something is
     * picked: picking it gives `onpick` ''. */
    none?: string;
    /** The text of the choice that runs `onnew`, offered only with it. */
    newLabel?: string;
    onnew?: () => void;
    onpick: (v: string) => void;
    /** The picker's name, for a screen reader, where no field label names it. */
    label?: string;
    /** Marks the picker `aria-invalid` when its value would make the save refused. The caller draws the mark. */
    invalid?: boolean;
    /** Why there is nothing to choose, said in place of the placeholder while the picker has neither a choice nor
     * `onnew`, and is disabled. */
    empty?: string;
    class?: string;
  } = $props();

  type Item = { value: string; text: string; section?: string };
  const NEW = '\u0000new';
  const uid = $props.id();

  let nothing = $derived(choices.length === 0 && !onnew);
  let shown = $derived(value ? choiceLabel(value) : (none ?? ''));
  let query = $state('');
  let typing = $state(false);
  $effect(() => {
    if (!typing) query = shown;
  });
  let items: Item[] = $derived.by(() => {
    const q = typing ? query.trim().toLowerCase() : '';
    const all = [
      ...(none !== undefined ? [{ value: '', text: none || placeholder }] : []),
      ...choices.map((c) => ({ value: c, text: choiceLabel(c) })),
    ].filter((it) => !q || it.text.toLowerCase().includes(q) || it.value.toLowerCase().includes(q));
    return onnew ? [...all, { value: NEW, text: newLabel ?? '' }] : all;
  });
</script>

<div
  class="pick {className ?? ''}"
  class:nothing
  aria-invalid={invalid}
  onfocusin={(e) => {
    if (e.target instanceof HTMLInputElement) e.target.select();
  }}
  oninput={() => (typing = true)}
>
  <SearchBox
    bind:query
    {items}
    id="pick-{uid}"
    label={label ?? ''}
    placeholder={nothing ? empty : placeholder}
    mono
    onpick={(it) => {
      typing = false;
      query = shown;
      if (it.value === NEW) onnew?.();
      else onpick(it.value);
      return true;
    }}
    onleave={() => {
      typing = false;
      query = shown;
    }}
  >
    {#snippet option(it)}<span class:new={it.value === NEW}>{it.text}</span>{/snippet}
    {#snippet after()}<span class="caret" aria-hidden="true">&#9662;</span>{/snippet}
  </SearchBox>
</div>

<style>
  .pick {
    display: flex;
    flex: 1 1 0;
    min-width: 0;
  }
  .pick :global(.field) {
    border-color: transparent;
    background: transparent;
  }
  .pick :global(.field > span[aria-hidden]:first-child) {
    display: none;
  }
  /* A pick is cleared by picking, not by the search's clear button. */
  .pick :global(.field > button) {
    display: none;
  }
  .caret {
    color: var(--dim);
    font-size: 0.8em;
  }
  .new {
    color: var(--accent);
  }
  /* "+ New …" stays in reach at the list's bottom edge however long the list. */
  :global(.suggestions li:has(.new)) {
    position: sticky;
    bottom: -0.25rem;
    background: var(--panel);
    border-top: 1px solid var(--border);
    border-radius: 0;
    margin: 0 -0.25rem;
    padding-inline: 0.75rem;
  }
  /* Rows fade out above it while more are below, and stop fading at the end of the list. */
  :global(.suggestions li:has(.new))::before {
    content: '';
    position: absolute;
    inset: auto 0 100% 0;
    height: 1.5rem;
    background: linear-gradient(transparent, var(--panel));
    pointer-events: none;
    animation: pick-more linear both;
    animation-timeline: scroll();
  }
  @keyframes -global-pick-more {
    from,
    95% {
      opacity: 1;
    }
    to {
      opacity: 0;
    }
  }
</style>
