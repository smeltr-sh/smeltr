<!--
  A whole number within `limit`. What is typed is rounded and held to the limit, and the field shows what is kept.
  It is read once the number is typed, on `change`: held to a least above 1 at each keystroke, it could not be typed
  into. Emptied, it is `undefined`, the default.
-->
<script lang="ts">
  import { numberOrUnset } from './page';

  let {
    value,
    limit,
    placeholder,
    onchange,
  }: {
    /** Absent shows `limit.default`, or nothing with `placeholder`. */
    value: number | undefined;
    /** A `LIMITS` entry; absent `max` has none. */
    limit: { min: number; max?: number; default?: number };
    placeholder?: string;
    onchange: (n: number | undefined) => void;
  } = $props();
</script>

<input
  type="number"
  min={limit.min}
  max={limit.max}
  value={value ?? limit.default ?? ''}
  {placeholder}
  onchange={(e) => {
    const input = e.currentTarget;
    const n = numberOrUnset(input);
    if (n === undefined) return onchange(undefined);
    const kept = Math.min(limit.max ?? Infinity, Math.max(limit.min, Math.round(n)));
    if (kept !== n) input.valueAsNumber = kept;
    onchange(kept);
  }}
/>

<style>
  input {
    font-family: var(--mono);
  }
</style>
