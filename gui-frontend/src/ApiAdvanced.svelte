<!--
  What every API source takes under Advanced: who it connects as, what its first poll asks for, and how often.
-->
<script module lang="ts">
  import { LIMITS, type ListStart } from './api/types';
  import { tlsSet } from './http';
  import type { ApiSource } from './sources';

  /** Whether any of these settings is off its default, for the Advanced header's marker. */
  export const pollModified = (s: ApiSource): boolean =>
    tlsSet(s) ||
    s.start !== undefined ||
    (s.pollIntervalSecs ?? LIMITS.pollIntervalSecs.default) !== LIMITS.pollIntervalSecs.default;
</script>

<script lang="ts">
  import Field from './Field.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import TlsFields from './TlsFields.svelte';

  let { source }: { source: ApiSource } = $props();
</script>

<TlsFields value={source} farEnd="source" />
<!-- Without a since parameter every poll reads everything, so there is no first poll to start from. -->
{#if source.type === 'oktaLogs' || source.sinceParam !== undefined}
  <Field field="start" label="start at">
    {#snippet help()}
      What its first poll asks for: <code>everything</code> the API lists, or only what happens from
      the first poll on, <code>new</code>. Later polls resume where the last one every destination
      took left off.
    {/snippet}
    <select
      value={source.start ?? 'everything'}
      onchange={(e) => {
        const v = e.currentTarget.value as ListStart;
        source.start = v === 'everything' ? undefined : v;
      }}
    >
      <option value="everything">everything</option>
      <option value="new">new</option>
    </select>
  </Field>
{/if}
<Field optional field="pollIntervalSecs" label="poll interval seconds">
  {#snippet help()}
    Seconds from the start of one poll to the start of the next.
  {/snippet}
  <LimitedInput
    value={source.pollIntervalSecs}
    limit={LIMITS.pollIntervalSecs}
    onchange={(n) => (source.pollIntervalSecs = n)}
  />
</Field>

<style>
  select {
    font-family: var(--mono);
  }
</style>
