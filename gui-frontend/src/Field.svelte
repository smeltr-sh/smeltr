<!--
  A named value (STYLE_GUIDE.md, "Text" and "Controls"): the label, an
  optional `?` explainer, the control, then a note or an error under it.
  A warning sits where the note would: the value saves, but something about it
  deserves a second look.
  The name and the control are one `<label>`, so a click on the name
  reaches the control. `group` makes it a `role="group"` named by its label instead,
  for a field made of several controls, where no one of them owns the name.
  `field` names the setting by its name in the file; inside a `ValidationItem`
  it shows that setting's save errors (`validation.svelte.ts`).
  Where the page is not the person's to change (`access.ts`), the control is
  shown disabled: every form on such a page is read through this.
  `icon` is a glyph before the name, for a field that picks one of the things the glyph stands for.
  `bare` hides the name from sight, for a field in a table cell whose column
  head shows it; it still names the control.
  `required` is a field the save refuses empty: a `*` after its name, and
  `aria-required` on its control. `optional` is one that may be left empty.
  Either one opens the `?` with "Required." or "Optional.". A field that
  always holds a value, such as a toggle or a select, is neither.
  `overriddenBy` names the `__destination` field a row sets to replace this
  setting. The label shows the override glyph after its name, and the `?` says the same.
-->
<script module lang="ts">
  let seq = 0;
</script>

<script lang="ts">
  import Ticked from './Ticked.svelte';
  import type { Snippet } from 'svelte';
  import GlyphMark from './GlyphMark.svelte';
  import Help from './Help.svelte';
  import Locked from './Locked.svelte';
  import OverrideIcon from './OverrideIcon.svelte';
  import StateMark from './StateMark.svelte';
  import type { Glyph } from './stepGlyphs';
  import { validationContext } from './validation.svelte';

  let {
    label,
    icon,
    help,
    note,
    error = null,
    warning = null,
    field,
    group = false,
    readable = false,
    bare = false,
    required = false,
    optional = false,
    overriddenBy,
    children,
  }: {
    label: string;
    icon?: Glyph;
    help?: Snippet | string;
    note?: Snippet | string;
    error?: string | null;
    warning?: string | null;
    field?: string;
    group?: boolean;
    /** Set where a viewer still uses part of the group, such as its search: the group is not locked, and its caller
     * locks what a viewer may not change. */
    readable?: boolean;
    bare?: boolean;
    required?: boolean;
    optional?: boolean;
    /** The `__destination` field a row sets to replace this setting. */
    overriddenBy?: string;
    children: Snippet;
  } = $props();

  const nameId = `field-${++seq}`;

  const context = validationContext();
  let root: HTMLDivElement;
  const message = $derived(
    error ?? (context && field ? context.validation.message(context.id(), field) : null),
  );
  const control = () => root.querySelector<HTMLElement>('input, select, textarea');
  $effect(() => {
    if (!context || !field) return;
    return context.validation.mount(context.id(), field, () => {
      // A control before a button: the label's own `?` is a button too.
      const target = control() ?? root.querySelector<HTMLElement>('button:not(.ask)');
      if (target) target.focus();
      else root.scrollIntoView({ block: 'center' });
    });
  });
  // A screen reader hears this rather than the `*`. A group's first control is not the group, so it gets
  // none: the control that is takes `required` where the group writes it.
  $effect(() => {
    const c = control();
    if (!c || group) return;
    if (required) c.setAttribute('aria-required', 'true');
    else c.removeAttribute('aria-required');
    // Named by the label's text alone: the `?` inside the `<label>` would add "About …" to the name.
    if (!c.getAttribute('aria-label')) c.setAttribute('aria-labelledby', nameId);
  });
  // The item's id before an edit reaches the control. An edit to the id
  // field renames the item, and the item's errors go with it.
  let before = '';
  function editing() {
    if (context && field) before = context.id();
  }
  function edited() {
    if (!context || !field) return;
    const id = context.id();
    if (id !== before) context.validation.renamed(before, id);
    context.validation.edited(id, field);
  }
</script>

{#snippet name()}
  <span class="name" class:bare class:required
    >{#if icon}<GlyphMark glyph={icon} />{/if}<span id={nameId}>{label}</span
    >{#if overriddenBy}<OverrideIcon />{/if}{#if help || overriddenBy}<Help {label} {field}
        >{#if required}<strong>Required.</strong>{' '}{:else if optional}<strong>Optional.</strong
          >{' '}{/if}{#if overriddenBy}A pipeline that sets <code>{overriddenBy}</code> on a row
          overrides this setting for that row.{' '}{/if}{#if typeof help === 'string'}{help}{:else if help}{@render help()}{/if}</Help
      >{/if}</span
  >
{/snippet}

<!-- The note and the error sit outside the `<label>`, so they describe the
     control rather than becoming part of its name. -->
<div
  class="field"
  class:invalid={!!message}
  role={group ? 'group' : undefined}
  aria-labelledby={group ? nameId : undefined}
  bind:this={root}
  oninputcapture={editing}
  onchangecapture={editing}
  oninput={edited}
  onchange={edited}
>
  {#if group}
    {@render name()}
    {#if readable}{@render children()}{:else}<Locked>{@render children()}</Locked>{/if}
  {:else}
    <!-- The lock holds the label rather than sit in it: a `<label>` may not hold a `<fieldset>`.
         The `?` is no form control, so it stays open. -->
    <Locked><label>{@render name()}{@render children()}</label></Locked>
  {/if}
  {#if message}
    <span class="error" role="alert"><StateMark state="error" /> <Ticked text={message} /></span>
  {:else if warning}
    <span class="warning" role="status"
      ><StateMark state="warning" /> <Ticked text={warning} /></span
    >
  {:else if note}
    <span class="note"
      >{#if typeof note === 'string'}{note}{:else}{@render note()}{/if}</span
    >
  {/if}
</div>

<style>
  .field,
  label {
    display: grid;
    /* An auto track grows to an input's default `size` and spills past a narrow field. */
    grid-template-columns: minmax(0, 1fr);
    /* Beside a taller field in a row, the control stays under its label rather than stretching. */
    align-content: start;
    gap: 0.3rem;
    min-width: 0;
  }

  .name {
    display: flex;
    align-items: center;
    gap: 0.3rem;
    font-size: var(--text-label);
    font-weight: 600;
  }

  /* Drawn rather than written, with no alt text: a screen reader hears `aria-required`
     instead, and the field's name stays its label. */
  .required::after {
    content: '\2009*' / '';
    margin-left: -0.3rem;
    color: var(--error);
  }

  /* After the star, which comes last in the name. */
  .name > :global(.ask) {
    order: 1;
  }

  .name.bare {
    position: absolute;
    width: 1px;
    height: 1px;
    overflow: hidden;
    clip-path: inset(50%);
    white-space: nowrap;
  }

  /* What stays under a field is what must be known, so it reads in the accent. */
  .note {
    color: var(--accent);
    font-size: var(--text-note);
  }

  .warning {
    color: var(--warn);
    font-size: var(--text-note);
    white-space: pre-line;
  }

  .error {
    font-size: var(--text-note);
    white-space: pre-line;
  }

  .invalid :global(:is(input, select, textarea, .search-wrap > .field)) {
    border-color: var(--error);
  }
</style>
