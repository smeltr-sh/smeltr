<!--
  What a listing source (S3, GCS, Azure Blob or SFTP) takes besides
  where it lists and how it signs in: which keys it reads, what it reads
  first, what it does with an object once it is committed, how often it
  lists and when it reads what it lists. Every listing source draws the same block, so the four read alike.

  Mutates `value` in place, as `ConnectorAccess` does; the page's Save
  commits. `show` picks the half: what every form shows, or the poll interval
  and when it reads, which sit under the form's Advanced.
-->
<script module lang="ts">
  import {
    LIMITS,
    type AfterCommit,
    type ListingSettings,
    type ListStart,
    type ReadWhen,
  } from './api/types';

  /** `move` only beside a prefix: every key is under an empty one, so a moved key would be listed again. The load
   * drops a leading `/`, so `/` is empty too. */
  export function canMove(d: ListingSettings): boolean {
    return (d.prefix ?? '').replace(/^\/+/, '') !== '';
  }

  /** Absent is `everything`, so choosing it writes nothing. */
  export function setStart(d: ListingSettings, start: ListStart) {
    if (start === 'everything') delete d.start;
    else d.start = start;
  }

  /** Sets what happens after commit, and unsets what the load refuses beside it: a move prefix with anything but
   * `move`. */
  export function setAfterCommit(d: ListingSettings, after: AfterCommit) {
    if (after === 'keep') delete d.afterCommit;
    else d.afterCommit = after;
    if (after !== 'move') delete d.movePrefix;
  }

  /** Every `ReadWhen`, `byDefault` first, as the form offers them. */
  export function readWhenOrder(byDefault: ReadWhen): ReadWhen[] {
    const all: ReadWhen[] = ['immediately', 'unchanged', 'settled'];
    return [byDefault, ...all.filter((w) => w !== byDefault)];
  }

  /** Choosing `byDefault` writes nothing: absent is the kind's default. */
  export function setReadWhen(d: ListingSettings, when: ReadWhen, byDefault: ReadWhen) {
    if (when === byDefault) delete d.readWhen;
    else d.readWhen = when;
  }

  /** For the Advanced header's marker: whether the half under Advanced is set off its default, for a kind whose
   * default read time is `readWhen`. */
  export function listingModified(d: ListingSettings, readWhen: ReadWhen): boolean {
    return (
      (d.pollIntervalSecs ?? LIMITS.pollIntervalSecs.default) !== LIMITS.pollIntervalSecs.default ||
      (d.listConnections ?? LIMITS.listConnections.default) !== LIMITS.listConnections.default ||
      (d.readWhen ?? readWhen) !== readWhen
    );
  }
</script>

<script lang="ts">
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import LimitedInput from './LimitedInput.svelte';

  let {
    value,
    noun,
    within,
    readWhen,
    inRanges,
    show,
  }: {
    /** The source the listing settings sit in, flattened. */
    value: ListingSettings;
    /** What one listed entry is called: `object`, `blob` or `file`. */
    noun: string;
    /** What is listed: `bucket`, `container` or `directory`. */
    within: string;
    /** When the kind reads what it lists by default. */
    readWhen: ReadWhen;
    /** Whether the kind can list several ranges of the keys at once. */
    inRanges: boolean;
    show: 'main' | 'advanced';
  } = $props();

  const optional = (v: string) => (v === '' ? undefined : v);
  const article = $derived(noun === 'object' ? 'an' : 'a');
</script>

{#if show === 'main'}
  <Field optional field="prefix" label="prefix">
    {#snippet help()}
      Only {noun}s whose name in the {within} starts with it. Empty is the whole {within}.
    {/snippet}
    <input
      type="text"
      value={value.prefix ?? ''}
      oninput={(e) => (value.prefix = optional(e.currentTarget.value))}
      placeholder="app/"
    />
  </Field>
  <Field field="afterCommit" label="after commit">
    {#snippet help()}
      What it does with {noun === 'object' ? 'an' : 'a'}
      {noun} once every record is delivered. <code>keep</code> leaves it, and the leader records its
      name and version, so it is read again only if it changes. <code>keep</code> needs only read
      access and costs a full listing per poll. <code>delete</code> deletes it.
      <code>move</code> moves it under the move prefix in place of the prefix.
    {/snippet}
    <select
      value={value.afterCommit ?? 'keep'}
      onchange={(e) => setAfterCommit(value, e.currentTarget.value as AfterCommit)}
    >
      <option value="keep">keep</option>
      <option value="delete">delete</option>
      <option value="move" disabled={!canMove(value)}>move</option>
    </select>
  </Field>
  {#if value.afterCommit === 'move'}
    <Nested>
      <Field required field="movePrefix" label="move prefix">
        {#snippet help()}
          Where {noun === 'object' ? 'an' : 'a'}
          {noun} goes once it is read: its name with the prefix replaced by this. It does not start with
          the prefix, or the {noun} would be listed again. For example, with the prefix
          <code>incoming/</code>
          and the move prefix
          <code>done/</code>,
          <code>incoming/a.log</code> moves to <code>done/a.log</code>.
        {/snippet}
        <input
          type="text"
          value={value.movePrefix ?? ''}
          oninput={(e) => (value.movePrefix = optional(e.currentTarget.value))}
          placeholder="done/"
        />
      </Field>
    </Nested>
  {/if}
  <Field field="start" label="start at">
    {#snippet help()}
      <code>everything</code> starts with every {noun} its first listing finds. <code>new</code> starts
      with what arrives or changes after the source first starts. A restart reads what arrived while the
      source was stopped.
    {/snippet}
    <select
      value={value.start ?? 'everything'}
      onchange={(e) => setStart(value, e.currentTarget.value as ListStart)}
    >
      <option value="everything">everything</option>
      <option value="new">new</option>
    </select>
  </Field>
{:else}
  <Field optional field="pollIntervalSecs" label="poll interval (seconds)">
    {#snippet help()}
      Seconds from the start of one listing to the start of the next. At least {LIMITS
        .pollIntervalSecs.min}.
    {/snippet}
    <LimitedInput
      value={value.pollIntervalSecs}
      limit={LIMITS.pollIntervalSecs}
      onchange={(n) => (value.pollIntervalSecs = n)}
    />
  </Field>
  {#if inRanges}
    <Field optional field="listConnections" label="list connections">
      {#snippet help()}
        Raise this if listing takes longer than the poll interval, which can happen with hundreds of
        thousands of {noun}s under the prefix. The source then lists using this many connections at
        once, up to {LIMITS.listConnections.max}. Its first listing uses one. Listings that finish
        sooner can run more often, so you may pay for more list requests.
      {/snippet}
      <LimitedInput
        value={value.listConnections}
        limit={LIMITS.listConnections}
        onchange={(n) => (value.listConnections = n)}
      />
    </Field>
  {/if}
  <Field field="readWhen" label="read when">
    {#snippet help()}
      When the source reads {article}
      {noun} it lists. Pick by how {noun}s are written, so that none is read part-written.
      {#each readWhenOrder(readWhen) as when (when)}
        {' '}{#if when === 'immediately'}
          <code>immediately</code> fits a writer that uploads each {noun} whole or renames it into place
          when done.
        {:else if when === 'unchanged'}
          <code>unchanged</code> fits a writer that may still be writing: it reads {article}
          {noun} once two listings in a row find it the same.
        {:else}
          <code>settled</code> fits many new {noun}s at once: it keeps no list of those waiting, and
          reads {article}
          {noun} once a poll interval has passed since its last-modified time.
        {/if}
      {/each}
    {/snippet}
    <select
      value={value.readWhen ?? readWhen}
      onchange={(e) => setReadWhen(value, e.currentTarget.value as ReadWhen, readWhen)}
    >
      {#each readWhenOrder(readWhen) as when (when)}
        <option value={when}>{when}</option>
      {/each}
    </select>
  </Field>
{/if}

<style>
  input,
  select {
    font-family: var(--mono);
  }
</style>
