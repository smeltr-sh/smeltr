<!--
  A dropdown that is searched by typing. Its last choice can make a new one: `+ New source…` and the like. That choice
  is never the value, so the picker is controlled: a pick goes to `onpick`, and the picker shows `value` again until
  the caller changes it.
-->
<script lang="ts">
  import SearchBox from './SearchBox.svelte';
  import { finds } from './finds';
  let {
    value,
    choices,
    choiceLabel = (v) => v,
    choiceSection,
    choiceDetail,
    placeholder = '',
    none,
    newLabel,
    onnew,
    onpick,
    repicks = false,
    label,
    invalid = false,
    disabled = false,
    empty = 'nothing to choose yet',
    mono = false,
    class: className,
  }: {
    value: string;
    choices: string[];
    choiceLabel?: (v: string) => string;
    /** The heading a choice is listed under. Choices under one heading are next to each other in `choices`. */
    choiceSection?: (v: string) => string;
    /** What a choice is, listed under its name. The search finds a choice by it too. */
    choiceDetail?: (v: string) => string;
    /** The blank choice's text, shown while nothing is picked. */
    placeholder?: string;
    /** The text of a choice that picks nothing, offered in place of the placeholder and kept once something is
     * picked: picking it gives `onpick` ''. */
    none?: string;
    /** The text of the choice that runs `onnew`, offered only with it. */
    newLabel?: string;
    onnew?: () => void;
    onpick: (v: string) => void;
    /** Picking the choice that is already picked gives it to `onpick` again, for a caller that keeps more than the
     * choice: a secret's version. */
    repicks?: boolean;
    /** The picker's name, for a screen reader, where no field label names it. */
    label?: string;
    /** Marks the picker when its value would make the save fail. */
    invalid?: boolean;
    disabled?: boolean;
    /** Why there is nothing to choose, said in place of the placeholder while the picker has neither a choice nor
     * `onnew`, and is disabled. */
    empty?: string;
    /** The choices are shown as code. */
    mono?: boolean;
    class?: string;
  } = $props();

  type Item = { value: string; text: string; section?: string; detail?: string };
  /** No id is ever this, since it is not a word. */
  const NEW = '\u0000new';
  const id = $props.id();
  let root: HTMLElement | undefined = $state();

  let nothing = $derived(choices.length === 0 && !onnew && !value);
  /** What the box shows while no one types in it: the chosen item, or the label for choosing nothing. */
  let shown = $derived(value ? choiceLabel(value) : (none ?? ''));
  let query = $derived(shown);
  let items: Item[] = $derived.by(() => {
    // Text that differs from `shown` was typed by a person, and narrows the list.
    const typed = query === shown ? '' : query;
    const all = [
      ...(none !== undefined ? [{ value: '', text: none || placeholder }] : []),
      ...choices.map((c) => ({
        value: c,
        text: choiceLabel(c),
        section: choiceSection?.(c),
        detail: choiceDetail?.(c),
      })),
    ].filter((c: Item) => finds(typed, `${c.text}\n${c.value}\n${c.detail ?? ''}`));
    return onnew ? [...all, { value: NEW, text: newLabel ?? '' }] : all;
  });
</script>

<!-- Focused, the text is selected, so typing replaces it and narrows the list. -->
<div
  bind:this={root}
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
    disabled={disabled || nothing}
    {invalid}
    pinned={(c) => c.value === NEW}
    chosen={(c) => c.value === value}
    onpick={(c) => {
      query = shown;
      if (c.value === NEW) onnew?.();
      else if (repicks || c.value !== value) {
        onpick(c.value);
        // As a select does, so the field around it drops an error the pick answers.
        root?.dispatchEvent(new Event('change', { bubbles: true }));
      }
      return true;
    }}
    onleave={() => (query = shown)}
  >
    {#snippet option(c)}<span class:new={c.value === NEW} data-value={c.value}
        >{c.text}{#if c.detail}<small>{c.detail}</small>{/if}</span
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
  /* An inert picker never opens, so it shows no sign of a list. One that only adds reads as its words alone. */
  :global([inert]) .caret,
  .adds .caret {
    visibility: hidden;
  }
  .new {
    color: var(--accent);
  }
  small {
    display: block;
    color: var(--dim);
    font-size: var(--text-micro);
  }
  .adds :global(.field) {
    border-color: transparent;
    background: none;
    font-size: var(--text-note);
  }
  .adds :global(input::placeholder) {
    color: var(--accent);
  }
</style>
