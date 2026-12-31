<!--
  Where one record ends and the next starts in an object, in what a socket receiver's sender sends, in an HTTP
  receiver's request body or in an HTTP API's answer. The two HTTP kinds' own framing is `object`.
-->
<script lang="ts">
  import Field from './Field.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import LineBreakerField from './LineBreakerField.svelte';
  import Nested from './Nested.svelte';
  import type { Framing, FramingSettings } from './api/types';
  import { setFraming } from './sources';

  let { source, kindDefault = 'lines' }: { source: FramingSettings; kindDefault?: Framing } =
    $props();
  let framing = $derived(source.framing ?? kindDefault);
</script>

<Field field="framing" label="framing">
  {#snippet help()}
    <code>lines</code>: one record per line, or per event where a line breaker cuts them.<br />
    <code>object</code>: all of a stream is one record, such as a JSON document a pipeline unrolls.
    A stream is an object source's object, a request's body, an answer, or all a sender sends before
    it hangs up.<br />
    <code>escapedLines</code>: one record per line, with <code>\n</code>, <code>\r</code> and
    <code>\\</code> read back as a newline, a carriage return and a backslash. It reads back text or
    bytes a smeltr destination wrote.<br />
    <code>lengthPrefix</code>: one record per message, each carrying its own length.<br />
    <code>fixed</code>: one record per so many bytes.<br />
    <code>syslog</code>: one record per syslog message, counted by the length before it or ended by
    a line end, as syslog senders send it.
  {/snippet}
  <select
    value={framing}
    onchange={(e) => setFraming(source, e.currentTarget.value as Framing, kindDefault)}
  >
    <option value="lines">lines</option>
    <option value="object">object</option>
    <option value="escapedLines">escapedLines</option>
    <option value="lengthPrefix">lengthPrefix</option>
    <option value="fixed">fixed</option>
    <option value="syslog">syslog</option>
  </select>
</Field>
{#if framing === 'lines' || framing === 'syslog'}
  <Nested>
    <LineBreakerField value={source.lineBreaker} onchange={(v) => (source.lineBreaker = v)} />
  </Nested>
{:else if framing === 'lengthPrefix' && source.lengthPrefix}
  {@const prefix = source.lengthPrefix}
  <Nested>
    <Field field="lengthPrefix" label="length size">
      {#snippet help()}
        How many bytes the length takes.
      {/snippet}
      <select value={prefix.bytes} onchange={(e) => (prefix.bytes = Number(e.currentTarget.value))}>
        {#each [1, 2, 3, 4, 5, 6, 7, 8] as n (n)}
          <option value={n}>{n} {n === 1 ? 'byte' : 'bytes'}</option>
        {/each}
      </select>
    </Field>
    <Field optional field="lengthPrefix" label="length offset">
      {#snippet help()}
        How many bytes of each message come before its length.
      {/snippet}
      <LimitedInput
        value={prefix.offset}
        limit={{ min: 0, default: 0 }}
        onchange={(n) => (prefix.offset = n)}
      />
    </Field>
    <Field field="lengthPrefix" label="byte order">
      {#snippet help()}
        <code>big</code>: the most significant byte first, as most network protocols send it.<br />
        <code>little</code>: the least significant byte first.
      {/snippet}
      <select
        value={prefix.order ?? 'big'}
        onchange={(e) => {
          const v = e.currentTarget.value as 'big' | 'little';
          prefix.order = v === 'big' ? undefined : v;
        }}
      >
        <option value="big">big</option>
        <option value="little">little</option>
      </select>
    </Field>
    <Field field="lengthPrefix" label="length counts">
      {#snippet help()}
        <code>rest</code>: the bytes after the length.<br />
        <code>message</code>: the whole message, the length and what comes before it included.
      {/snippet}
      <select
        value={prefix.counts ?? 'rest'}
        onchange={(e) => {
          const v = e.currentTarget.value as 'rest' | 'message';
          prefix.counts = v === 'rest' ? undefined : v;
        }}
      >
        <option value="rest">rest</option>
        <option value="message">message</option>
      </select>
    </Field>
  </Nested>
{:else if framing === 'fixed'}
  <Nested>
    <Field field="fixedBytes" label="record size">
      {#snippet help()}
        How many bytes every record is.
      {/snippet}
      <LimitedInput
        required
        value={source.fixedBytes}
        limit={{ min: 1 }}
        onchange={(n) => (source.fixedBytes = n)}
      />
    </Field>
  </Nested>
{/if}

<style>
  select {
    font-family: var(--mono);
  }
</style>
