<!--
  A picker whose last choice makes a new one: `+ New source…` and the like. That choice is never the value, so the
  picker is controlled: a pick goes to `onpick`, and the picker shows `value` again until the caller changes it.
-->
<script lang="ts">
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

  /** No id is ever this, since it is not a word. */
  const NEW = '\u0000new';

  let nothing = $derived(choices.length === 0 && !onnew);
</script>

<select
  class={className}
  aria-label={label}
  aria-invalid={invalid}
  disabled={nothing}
  data-why={nothing ? empty : undefined}
  {value}
  onchange={(e) => {
    const el = e.currentTarget;
    const v = el.value;
    el.value = value;
    if (v === NEW) onnew?.();
    else if (v !== '' || none !== undefined) onpick(v);
  }}
>
  {#if !value || none !== undefined}
    <option value="">{nothing ? empty : (none ?? placeholder)}</option>
  {/if}
  {#each choices as c}<option value={c}>{choiceLabel(c)}</option>{/each}
  {#if onnew}<option value={NEW}>{newLabel}</option>{/if}
</select>

<style>
  select:disabled {
    opacity: 0.6;
    cursor: default;
  }
</style>
