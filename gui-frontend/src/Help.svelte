<!--
  The explainer register (STYLE_GUIDE.md, "Text"): a `?` beside a label
  that opens the long form on demand, in a `Popover`. A warning's mark opens the warning the same way.
  Under a `?`'s text, Read more opens the docs of where it stands, at the entry for `field` where they have one.

  The `?` is a span with a button's role, not a `<button>`: a button is
  labelable, so inside a `<label>` it would become the label's control,
  taking the field's name and its clicks. A span leaves the label to the
  field. Without `popovertarget` the platform no longer toggles the
  popover from it, so the handlers below do.
-->
<script module lang="ts">
  let seq = 0;
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Popover from './Popover.svelte';
  import StateMark from './StateMark.svelte';
  import { docsHere, follow, SITE } from './docs.svelte';

  let {
    label,
    warning = false,
    field,
    children,
  }: {
    label: string;
    /** Shows a warning's mark in place of the `?`; `label` names it. */
    warning?: boolean;
    /** The setting's name in the file, where the `?` is about one. */
    field?: string;
    children: Snippet;
  } = $props();

  const id = `help-${++seq}`;
  const path = docsHere();
  let ask: HTMLSpanElement;
  let pop: Popover;
  let open = $state(false);

  // Light dismiss closes an open popover on the press that lands on the `?`, before its click,
  // so the click must not open it again.
  let openAtPress = false;
</script>

<span
  bind:this={ask}
  role="button"
  tabindex="0"
  class={warning ? 'warning' : 'ask'}
  aria-label={warning ? label : `About ${label}`}
  aria-controls={id}
  aria-expanded={open}
  onpointerdown={() => (openAtPress = open)}
  onclick={(e) => {
    // Inside a label or a summary, a click would also focus the field or fold the section.
    e.preventDefault();
    pop.toggle(!openAtPress);
    openAtPress = false;
  }}
  onkeydown={(e) => {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    e.preventDefault();
    pop.toggle();
  }}
  >{#if warning}<StateMark state="warning" size={15} />{:else}?{/if}</span
>
<Popover bind:this={pop} bind:open {id} anchor={() => ask}>
  {@render children()}
  {#if !warning && path()}
    <a
      class="link"
      href="{SITE}{path()}"
      onclick={(e) => {
        follow(e, field);
        pop.toggle(false);
      }}>Read more</a
    >
  {/if}
</Popover>

<style>
  .ask {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    box-sizing: border-box;
    flex: none;
    width: 1.15em;
    height: 1.15em;
    padding: 0;
    margin-left: 0.3rem;
    border: 1px solid var(--border);
    border-radius: 999px;
    background: none;
    color: var(--dim);
    font: inherit;
    font-size: var(--text-note);
    font-weight: 400;
    line-height: 1;
    cursor: help;
  }

  a {
    display: block;
    width: fit-content;
    margin-top: 0.4rem;
  }

  .ask:hover {
    color: var(--ink);
    border-color: var(--ink);
  }

  .warning {
    display: inline-flex;
    align-items: center;
    padding: 0 0.25rem;
    cursor: pointer;
  }

  /* No outline of its own, so the accent border is the focus ring. */
  .ask:focus-visible {
    color: var(--accent);
    border-color: var(--accent);
  }
</style>
