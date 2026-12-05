<!--
  A byte figure as a size: `64 MiB`, `4 GB`, or bare bytes. The field shows the exact form the bundle will carry and
  takes whatever `parseBytes` reads within its limit. Text the parser refuses, or a size outside the limit, stays in
  the field and is named under it; the stored value does not move until the text reads again. Emptied, the field puts the value back to absent, which is the
  default. An absent value shows as an empty field with the default as a hint in it. The hint is never text, so a
  field left alone is never written.
-->
<script lang="ts">
  import { untrack } from 'svelte';
  import { type ByteCount, byteCount, exactBytes, parseBytes } from './bytes';

  let {
    value,
    limit,
    onchange,
  }: {
    /** What the bundle holds: absent means `limit.default`. */
    value: ByteCount | undefined;
    /** The least and most the load takes, and the default, in bytes: a `LIMITS` entry. */
    limit: { min: number; max: number; default: number };
    /** `undefined` clears the field back to absent, which is the default. */
    onchange: (bytes: number | undefined) => void;
  } = $props();

  /** The text `value` reads as: nothing when absent. */
  const shown = (v: ByteCount | undefined) =>
    v === undefined ? '' : exactBytes(byteCount(v, limit.default));

  // Seeded once: the field is the reader's while it is being typed in, and a store that rewrote it to `64 MiB` under
  // a half-typed `6` would fight the keyboard.
  let text = $state(untrack(() => shown(value)));
  /** An emptied field is the default, not a refusal. */
  const unset = (t: string) => t.trim() === '';
  let cleared = $derived(unset(text));
  /** A size `text` reads as within the limit, or `undefined`. */
  const within = (t: string) => {
    const n = parseBytes(t);
    return n !== undefined && n >= limit.min && n <= limit.max ? n : undefined;
  };
  let unread = $derived(!cleared && parseBytes(text) === undefined);
  let bad = $derived(!cleared && within(text) === undefined);
  /** What the limit takes, as the refusal under an out-of-range size says it. */
  let range = $derived(
    limit.max >= Number.MAX_SAFE_INTEGER
      ? `At least ${exactBytes(limit.min)}.`
      : `From ${exactBytes(limit.min)} to ${exactBytes(limit.max)}.`,
  );

  // The store moved under the field -- a list keyed by index slid another item in, or a reload put the saved value
  // back -- and the text does not say what it holds. Text that already reads as the value is left alone, so typing
  // is never fought.
  $effect(() => {
    const held = value === undefined ? undefined : byteCount(value, limit.default);
    const typed = untrack(() => text);
    if (unset(typed) ? held !== undefined : parseBytes(typed) !== held) text = shown(value);
  });
</script>

<input
  type="text"
  inputmode="decimal"
  spellcheck="false"
  aria-invalid={bad}
  class:bad
  value={text}
  placeholder={exactBytes(limit.default)}
  oninput={(e) => {
    text = e.currentTarget.value;
    if (unset(text)) {
      onchange(undefined);
      return;
    }
    const n = within(text);
    if (n !== undefined) onchange(n);
  }}
/>
{#if unread}
  <small class="note refused"
    >Not a size. Bytes, or a number with B, KB, MB, GB, TB, KiB, MiB, GiB or TiB. Empty is the
    default.</small
  >
{:else if bad}
  <small class="note refused">{range}</small>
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
