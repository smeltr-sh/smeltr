<!--
  A number within a limit: a count, or with `bytes` a size (`64 MiB`, `4 GB`, or bare bytes) which it shows in the
  form the bundle will carry. Every number typed is written, so the bundle holds what the field shows, even once the
  fold holding it is closed. A number outside the limit is named under the field and holds back the page's Save and
  Add while it is on screen; the leader refuses it on save. Text that cannot be read as a number, or a required field
  emptied, is named and not written. Emptied, an optional field puts the value back to absent, the default, shown as
  an empty field with the default, or `placeholder`, as a hint. The hint is never text, so a field left alone is never
  written.
-->
<script lang="ts" generics="Required extends boolean = false">
  import { untrack } from 'svelte';
  import { type ByteCount, byteCount, exactBytes, parseBytes } from './bytes';
  import { pageValidation } from './validation.svelte';

  let {
    value,
    limit,
    bytes = false,
    required,
    placeholder,
    onchange,
  }: {
    /** What the bundle holds: absent means `limit.default`. */
    value: ByteCount | undefined;
    /** The least and most the load takes, and the default where absent has one: a `LIMITS` entry. With no `max`, the
     * most is the largest whole number held exactly, `Number.MAX_SAFE_INTEGER`. */
    limit: { min: number; max?: number; default?: number };
    /** A size in bytes, rather than a count. */
    bytes?: boolean;
    /** Never absent: an emptied field is refused and not written, so `onchange` is always called with a number. */
    required?: Required;
    /** The hint an absent value shows, in place of the default. */
    placeholder?: string;
    /** Called with the number typed, or with `undefined` when the field is emptied or reads as the default, which is
     * what absent means. */
    onchange: (n: Required extends true ? number : number | undefined) => void;
  } = $props();

  // Above this a whole number is no longer held exactly, so it is the most where there is no `max`.
  const max = $derived(limit.max ?? Number.MAX_SAFE_INTEGER);

  const show = (n: number) => (bytes ? exactBytes(n) : String(n));
  /** The number `t` reads as, or `undefined`: a size, or a whole count. */
  const read = (t: string): number | undefined => {
    if (bytes) return parseBytes(t);
    const n = Number(t);
    return Number.isInteger(n) ? n : undefined;
  };
  const held = (v: ByteCount | undefined) =>
    v === undefined ? undefined : bytes ? byteCount(v, limit.default ?? 0) : Number(v);

  // Seeded once: the field is the reader's while it is being typed in, and a store that rewrote it to `64 MiB` under
  // a half-typed `6` would fight the keyboard.
  let text = $state(untrack(() => (value === undefined ? '' : show(held(value)!))));
  /** A number input gives no text for what it cannot read, so this flag records that. */
  let garbled = $state(false);
  let cleared = $derived(!garbled && text.trim() === '');
  let n = $derived(cleared || garbled ? undefined : read(text));
  let refusal = $derived(
    cleared
      ? required
        ? 'Required.'
        : undefined
      : n === undefined
        ? bytes
          ? 'Not a size. Bytes, or a number with B, KB, MB, GB, TB, KiB, MiB, GiB or TiB. Empty is the default.'
          : 'Not a whole number.'
        : n < limit.min || n > max
          ? limit.max === undefined
            ? n < limit.min
              ? `At least ${show(limit.min)}.`
              : 'Too large.'
            : `From ${show(limit.min)} to ${show(max)}.`
          : undefined,
  );

  const validation = pageValidation();
  $effect(() => {
    if (refusal !== undefined && validation) return untrack(() => validation.mark());
  });

  // The store moved under the field -- a list keyed by index slid another item in, or a reload put the saved value
  // back -- and the text does not say what it holds. Text that already reads as the value is left alone, so typing
  // is never fought.
  $effect(() => {
    const v = held(value);
    const typed = untrack(() =>
      garbled ? undefined : text.trim() === '' ? undefined : read(text),
    );
    if ((typed ?? limit.default) !== (v ?? limit.default)) {
      garbled = false;
      text = v === undefined ? '' : show(v);
    }
  });
</script>

<input
  type={bytes ? 'text' : 'number'}
  inputmode={bytes ? 'decimal' : 'numeric'}
  spellcheck="false"
  min={bytes ? undefined : limit.min}
  max={bytes ? undefined : limit.max}
  aria-invalid={refusal !== undefined}
  class:bad={refusal !== undefined}
  value={text}
  placeholder={placeholder ?? (limit.default === undefined ? undefined : show(limit.default))}
  oninput={(e) => {
    garbled = e.currentTarget.validity.badInput;
    text = e.currentTarget.value;
    // A required field never calls `onchange` with `undefined`, as its type says.
    if (n !== undefined || (cleared && !required))
      onchange((n === limit.default ? undefined : n) as Parameters<typeof onchange>[0]);
  }}
/>
{#if refusal}
  <small class="note refused">{refusal}</small>
{/if}

<style>
  input {
    font-family: var(--mono);
  }

  .bad {
    border-color: var(--error);
  }

  .refused {
    color: var(--error);
    font-size: var(--text-note);
    font-weight: 400;
    line-height: 1.4;
  }
</style>
