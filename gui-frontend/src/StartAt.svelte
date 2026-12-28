<!--
  Where a stream starts reading: the source form's start, and a capture's. Each says what reading
  from nowhere in particular means to it, so `fallback` is what an absent `start` is, and choosing it
  writes nothing.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import type { StartPosition } from './kafka';
  import TimePicker from './TimePicker.svelte';

  let {
    start = $bindable(),
    label,
    fallback,
    time = {
      option: 'a time',
      label: 'from',
      help: "Each partition starts at its first record whose Kafka timestamp is this time or later. A time written in the record's data is not used.",
    },
    help,
    note: said,
  }: {
    start: StartPosition | undefined;
    /** In the case of the form it sits in. */
    label: string;
    /** What an absent `start` reads from. */
    fallback: 'earliest' | 'latest';
    /** What a start at a time is called, and the time's own label and `?`. */
    time?: { option: string; label: string; help: string };
    /** The label's `?`. */
    help?: Snippet;
    /** Under the field: what must be known about the position chosen. */
    note?: Snippet;
  } = $props();

  let kind = $derived(start?.type ?? fallback);

  function choose(next: string) {
    if (next === fallback) start = undefined;
    else if (next === 'earliest') start = { type: 'earliest' };
    else if (next === 'latest') start = { type: 'latest' };
    else start = { type: 'timestamp', millis: Date.now() };
  }
</script>

<div class="pair">
  <Field {label} {help} note={said}>
    <select value={kind} onchange={(e) => choose(e.currentTarget.value)}>
      <option value="earliest">earliest</option>
      <option value="latest">latest</option>
      <option value="timestamp">{time.option}</option>
    </select>
  </Field>
  {#if start?.type === 'timestamp'}
    <Field required label={time.label} help={time.help}>
      <TimePicker
        value={start.millis}
        onchange={(millis) => (start = { type: 'timestamp', millis })}
      />
    </Field>
  {/if}
</div>

<style>
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }
</style>
