<!--
  One declared field: its name, its type, and its own actions. A parser's fields, an object's own fields and a
  parser's suggested fields are each a list of these, so a field looks and is typed the same in all three. A datetime,
  or an array of them, carries its format folded under the row, and an object its fields, indented under the row.

  Every row has the same tracks, so the rows of one list line up without sharing a grid.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import ChipPicker from './ChipPicker.svelte';
  import GlyphMark from './GlyphMark.svelte';
  import { ICONS } from './icons';
  import TypePicker from './TypePicker.svelte';
  import DatetimeFormat from './DatetimeFormat.svelte';
  import Nested from './Nested.svelte';
  import Button from './Button.svelte';
  import Help from './Help.svelte';
  import Ticked from './Ticked.svelte';
  import { objectOf, typeKey, withTypeKey, type DataTypeSpec, type TypeKey } from './pipeline';

  let {
    ty = $bindable(),
    groups,
    number,
    disabled = false,
    label,
    name,
    actions,
    end,
    nested,
    fix,
  }: {
    ty: DataTypeSpec;
    groups: TypeKey[][];
    /** A CSV column's position, counted from 1. */
    number?: number;
    disabled?: boolean;
    /** What the row's type picker and menu are named for: `<label> type`, `<label> actions`. */
    label: string;
    /** The name's box. */
    name: Snippet;
    /** The row's menu, as `.pick` buttons. Choosing one closes it. */
    actions?: Snippet;
    /** What stands in the menu's place, when the row has a single action of its own. */
    end?: Snippet;
    /** Shown under the row, indented, when the row's type is an object or array of objects (its fields) or an array of
     * arrays (its element). */
    nested?: Snippet;
    /** A warning the field's type answers: a mark on the row opens it, with a button that writes the type. */
    fix?: { message: string; label: string; onfix: () => void };
  } = $props();

  let menuOpen = $state(false);
  /** The type a datetime's format belongs to: the row's own, or its array's element. */
  const dt = $derived(ty.kind === 'array' ? ty.of : ty);
</script>

<div class="field-row" class:numbered={number !== undefined}>
  {#if number !== undefined}<span class="number">{number}</span>{/if}
  {@render name()}
  <TypePicker
    value={typeKey(ty)}
    {groups}
    {disabled}
    ariaLabel={`${label} type`}
    onpick={(key) => (ty = withTypeKey(ty, key))}
  />
  <span class="end">
    {#if fix && !disabled}
      <Help label={fix.message} warning>
        <Ticked text={fix.message} />
        <div class="fix">
          <Button type="button" class="compact" onclick={fix.onfix}>{fix.label}</Button>
        </div>
      </Help>
    {/if}
    {#if end}
      {@render end()}
    {:else if actions && !disabled}
      <ChipPicker kind="row" compact ariaLabel={`${label} actions`} bind:open={menuOpen}>
        {#snippet face()}<GlyphMark glyph={ICONS.more} />{/snippet}
        <!-- Choosing closes the menu (`ChipPicker` leaves that to its caller). -->
        <div onclick={() => (menuOpen = false)} role="presentation">{@render actions()}</div>
      </ChipPicker>
    {/if}
  </span>
</div>
{#if dt.kind === 'datetime'}
  <div class="under" class:numbered={number !== undefined}>
    <DatetimeFormat bind:format={dt.format} {disabled} />
  </div>
{/if}
{#if nested && (objectOf(ty) || (ty.kind === 'array' && ty.of.kind === 'array'))}
  <Nested numbered={number !== undefined}>{@render nested()}</Nested>
{/if}

<style>
  .field-row {
    --columns: minmax(4rem, 1fr) minmax(0, var(--width-type)) minmax(1.6rem, auto);
    display: grid;
    grid-template-columns: var(--columns);
    align-items: center;
    gap: 0.4rem;
  }

  .field-row.numbered {
    grid-template-columns: 1.3rem var(--columns);
  }

  .number {
    font-family: var(--mono);
    font-size: var(--text-note);
    color: var(--dim);
    text-align: right;
  }

  .end {
    display: flex;
    justify-content: center;
  }

  .under {
    margin-top: -0.1rem;
  }

  .under.numbered {
    margin-left: 1.7rem;
  }
</style>
