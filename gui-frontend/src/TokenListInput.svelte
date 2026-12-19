<!--
  A chip field for a list of names. Enter, comma or blur commits the draft;
  a chip's text renames it in place; Backspace on an empty draft removes
  the last chip. `comma` false leaves a comma in the draft, for values that
  hold one. Every edit hands the parent a new list, so a binding through a
  getter and setter sees it.
-->
<script lang="ts">
  import RemovableChip from './RemovableChip.svelte';

  let {
    values = $bindable([]),
    placeholder = '',
    comma = true,
    required = false,
  }: {
    values: string[];
    placeholder?: string;
    comma?: boolean;
    /** As `PasswordField`'s, said of the input a new value is typed in. */
    required?: boolean;
  } = $props();

  let draft = $state('');
  let editingIndex = $state<number | null>(null);
  let editDraft = $state('');

  function commitDraft() {
    const v = draft.trim();
    if (v !== '') values = [...values, v];
    draft = '';
  }
  function onDraftKeydown(e: KeyboardEvent) {
    if (e.key === 'Enter' || (comma && e.key === ',') || e.key === 'Tab') {
      // Tab with nothing typed moves focus; a comma never reaches the draft.
      if (e.key !== 'Tab' || draft.trim() !== '') e.preventDefault();
      commitDraft();
    } else if (e.key === 'Backspace' && draft === '' && values.length > 0) {
      values = values.slice(0, -1);
    }
  }

  function startEdit(i: number) {
    editingIndex = i;
    editDraft = values[i];
  }
  function commitEdit(i: number) {
    const v = editDraft.trim();
    values = v !== '' ? values.with(i, v) : values.toSpliced(i, 1);
    editingIndex = null;
  }
  function onEditKeydown(e: KeyboardEvent, i: number) {
    if (e.key === 'Enter') {
      // Inside a dialog's form, Enter would also submit it.
      e.preventDefault();
      commitEdit(i);
    } else if (e.key === 'Escape') {
      // Leaves the rename only: inside a dialog, Escape would also close it.
      e.preventDefault();
      editingIndex = null;
    }
  }

  function removeAt(i: number) {
    if (editingIndex === i) editingIndex = null;
    values = values.toSpliced(i, 1);
  }
</script>

<div class="token-field">
  {#each values as v, i (i + ':' + v)}
    {#if editingIndex === i}
      <input
        class="chip-edit"
        bind:value={editDraft}
        onblur={() => commitEdit(i)}
        onkeydown={(e) => onEditKeydown(e, i)}
      />
    {:else}
      <RemovableChip removeLabel="remove {v}" onremove={() => removeAt(i)}>
        <button
          type="button"
          class="chip-label"
          onclick={() => startEdit(i)}
          aria-label="rename {v}">{v}</button
        >
      </RemovableChip>
    {/if}
  {/each}
  <input
    class="chip-draft"
    bind:value={draft}
    placeholder={values.length === 0 ? placeholder : ''}
    aria-required={required || undefined}
    onkeydown={onDraftKeydown}
    onblur={commitDraft}
  />
</div>

<style>
  .token-field {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.3rem;
    background: var(--field);
    color: var(--ink);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 0.3rem 0.4rem;
    font-family: var(--mono);
    font-size: var(--text-label);
  }

  .chip-label {
    background: none;
    border: none;
    color: var(--ink);
    font-family: var(--mono);
    font-size: var(--text-label);
    padding: 0;
    cursor: text;
    /* A value longer than its field, such as a fingerprint, breaks rather than spills past it. */
    min-width: 0;
    white-space: normal;
    word-break: break-all;
    text-align: start;
  }

  .chip-edit {
    width: 6rem;
    background: var(--panel);
    color: var(--ink);
    border: 1px solid var(--accent);
    border-radius: 999px;
    padding: 0.1rem 0.5rem;
    font-family: var(--mono);
    font-size: var(--text-label);
  }

  .token-field .chip-draft {
    flex: 1;
    min-width: 5rem;
    background: none;
    border: none;
    color: var(--ink);
    font-family: var(--mono);
    font-size: var(--text-label);
    padding: 0.15rem 0.2rem;
  }

  .token-field .chip-draft:focus {
    outline: none;
  }
</style>
