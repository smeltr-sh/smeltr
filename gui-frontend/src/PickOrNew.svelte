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
    mono = false,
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
    /** The choices are shown as code. */
    mono?: boolean;
    class?: string;
  } = $props();

  type Item = { value: string; text: string; section?: string };
  /** No id is ever this, since it is not a word. */
  const NEW = '\u0000new';
  const id = $props.id();

  let nothing = $derived(choices.length === 0 && !onnew);
  /** What the box shows while no one types in it: the chosen item, or the label for choosing nothing. */
  let shown = $derived(value ? choiceLabel(value) : (none ?? ''));
  let query = $derived(shown);
  let items: Item[] = $derived.by(() => {
    // Text that differs from `shown` was typed by a person, and narrows the list.
    const q = query === shown ? '' : query.trim().toLowerCase();
    const all = [
      ...(none !== undefined ? [{ value: '', text: none || placeholder }] : []),
      ...choices.map((c) => ({ value: c, text: choiceLabel(c) })),
    ].filter((c) => `${c.text}\n${c.value}`.toLowerCase().includes(q));
    return onnew ? [...all, { value: NEW, text: newLabel ?? '' }] : all;
  });
</script>

<!-- Focused, the text is selected, so typing replaces it and narrows the list. -->
<div
  class="pick-or-new {className ?? ''}"
  data-why={nothing ? empty : undefined}
  onfocusin={(e) => e.target instanceof HTMLInputElement && e.target.select()}
>
  <SearchBox
    bind:query
    {items}
    {id}
    label={label ?? ''}
    placeholder={nothing ? empty : placeholder}
    {mono}
    picker
    disabled={nothing}
    {invalid}
    pinned={(c) => c.value === NEW}
    chosen={(c) => c.value === value}
    onpick={(c) => {
      query = shown;
      if (c.value === NEW) onnew?.();
      else onpick(c.value);
      return true;
    }}
    onleave={() => (query = shown)}
  >
    {#snippet option(c)}<span class:new={c.value === NEW} data-value={c.value}>{c.text}</span
      >{/snippet}
    {#snippet after()}<span class="caret" aria-hidden="true">&#9662;</span>{/snippet}
  </SearchBox>
</div>

<style>
  .pick-or-new {
    display: flex;
    min-width: 0;
  }
  .pick-or-new:has(:global(input:disabled)) {
    opacity: 0.6;
  }
  .caret {
    color: var(--dim);
    font-size: 0.8em;
  }
  /* An inert picker never opens, so it shows no sign of a list. */
  :global([inert]) .caret {
    visibility: hidden;
  }
  .new {
    color: var(--accent);
  }
</style>
