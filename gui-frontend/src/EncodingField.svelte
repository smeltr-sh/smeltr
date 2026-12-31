<!--
  The text encoding of a source whose bytes may be any text.
-->
<script lang="ts">
  import Field from './Field.svelte';

  let { source }: { source: { encoding?: string; format?: string } } = $props();
</script>

<!-- Avro's strings are UTF-8: the load refuses an encoding beside it. -->
{#if source.format !== 'avro'}
  <Field optional field="encoding" label="encoding">
    {#snippet help()}
      <code>auto</code> is recommended: it detects each payload's text encoding. Otherwise, name the
      one the data is in, such as <code>utf-8</code> or <code>shift_jis</code>. With
      <code>auto</code>, only a payload it does not recognize, read as Windows-1252, is marked
      <code>GuessedEncoding</code>. <code>none</code> is for data that is not text: the record is
      kept as bytes, with no <code>_raw</code>.
    {/snippet}
    <input
      type="text"
      placeholder="auto"
      value={source.encoding ?? ''}
      oninput={(e) => (source.encoding = e.currentTarget.value.trim() || undefined)}
    />
  </Field>
{/if}

<style>
  input {
    font-family: var(--mono);
  }
</style>
