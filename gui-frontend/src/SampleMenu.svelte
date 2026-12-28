<!--
  The records a workspace runs over, chosen from one menu: a saved sample, the capture the leader
  holds unsaved, or a new sample, which Add sample makes. It has a search, since a fleet's samples
  run to the hundreds.
-->
<script lang="ts">
  import ChipPicker from './ChipPicker.svelte';
  import GlyphMark from './GlyphMark.svelte';
  import { ICONS } from './icons';
  import TestStanding from './TestStanding.svelte';
  import TestTally from './TestTally.svelte';
  import type { Standing } from './objectChanges';
  import { count, dateTime } from './time';
  import { capturedAt, type SampleSummary } from './api';
  import { HELD_NAME } from './sampleChoices.svelte';

  let {
    samples,
    selected,
    lastUsed = '',
    records,
    held,
    tests = [],
    standings,
    test = '',
    ontest,
    onpick,
    onadd,
  }: {
    samples: SampleSummary[];
    /** The sample the records on screen came from. */
    selected: string;
    /** The sample this pipeline last ran over, which the list puts first. */
    lastUsed?: string;
    /** How many records it holds, once run. */
    records: number | null;
    /** The capture the leader holds for the person signed in, listed first among the samples. Picking it passes
     * `choice` to `onpick`. */
    held?: { choice: string; records: number; source?: string };
    /** The tests that run here, each over its sample: a pipeline's in its editor, the end-to-end ones in Route a
     * sample. */
    tests?: { id: string; name: string; sample: string }[];
    /** Where each of `tests` stands, by id, as its run comes back. Absent where the tests are not run, so the menu
     * marks none of them. */
    standings?: Record<string, Standing>;
    /** The test on screen, if there is one: the grid shows its sample's records, with the fields and rows the test
     * checks. */
    test?: string;
    ontest?: (id: string) => void;
    onpick: (id: string) => void;
    /** Opens Add sample to make a new sample; absent where the person may make none. */
    onadd?: () => void;
  } = $props();

  let open = $state(false);
  let query = $state('');

  let selectedName = $derived(
    held?.choice === selected
      ? HELD_NAME
      : (samples.find((s) => s.id === selected)?.name ?? selected),
  );

  // -- samples -------------------------------------------------------------

  let saved = $derived(
    [...samples].sort(
      (a, b) =>
        Number(b.id === lastUsed) - Number(a.id === lastUsed) ||
        (b.written ?? 0) - (a.written ?? 0),
    ),
  );
  /** A row of the list, saying after its name what it holds and where it is from. */
  const row = (
    id: string,
    name: string,
    records: number,
    source: string | undefined,
    ...notes: (string | false)[]
  ) => ({
    id,
    name,
    source,
    said: [count(records, 'record'), source, ...notes].filter(Boolean).join(' · '),
  });
  /** The held capture, then the saved samples. */
  let listed = $derived([
    ...(held ? [row(held.choice, HELD_NAME, held.records, held.source, 'not saved')] : []),
    ...saved.map((s) => {
      const at = capturedAt(s);
      return row(
        s.id,
        s.name,
        s.records,
        s.source,
        at !== undefined && dateTime(at / 1000),
        s.id === lastUsed && 'last used',
      );
    }),
  ]);

  let q = $derived(query.trim().toLowerCase());
  let failing = $derived(tests.filter((t) => standings?.[t.id] === 'failing').length);
  let testName = $derived(tests.find((t) => t.id === test)?.name);
  const sampleName = (id: string) => samples.find((s) => s.id === id)?.name ?? id;
  let foundTests = $derived(
    tests.filter((t) => `${t.name} ${sampleName(t.sample)}`.toLowerCase().includes(q)),
  );
  let found = $derived(
    listed.filter((s) => `${s.name} ${s.source ?? ''}`.toLowerCase().includes(q)),
  );
  /** The chip's name, which a screen reader reads in place of its face: what it chooses, what is chosen, and what
   * fails. */
  let label = $derived(
    [
      'Choose a sample',
      testName ? `chosen: test ${testName}` : selectedName && `chosen: sample ${selectedName}`,
      failing > 0 && `${count(failing, 'test')} failing`,
    ]
      .filter(Boolean)
      .join(', '),
  );
</script>

<ChipPicker kind="columns" align="left" bind:open ariaLabel={label} onopen={() => (query = '')}>
  {#snippet face()}
    <!-- The glyph says which it is; `label` says it in words. -->
    {#if testName}
      <GlyphMark glyph={ICONS.test} size={16} />
      <strong class="ellipsis face-name">{testName}</strong>
    {:else}
      <GlyphMark glyph={ICONS.sample} size={16} />
      <strong class="ellipsis face-name">{selectedName}</strong>
    {/if}
    {#if records !== null}<span class="dim">{count(records, 'record')}</span>{/if}
    {#if failing > 0}
      <span class="glyphed"
        ><span class="dim">·</span>
        <GlyphMark glyph={ICONS.test} size={16} /><TestTally {failing} /></span
      >
    {/if} ▾
  {/snippet}
  {#snippet children()}
    <div class="menu">
      {#if onadd}
        <button
          type="button"
          class="add"
          onclick={() => {
            open = false;
            onadd();
          }}>Add sample</button
        >
      {/if}
      <!-- svelte-ignore a11y_autofocus -->
      <input
        type="search"
        bind:value={query}
        placeholder={tests.length ? 'Find a test or sample' : 'Find a sample'}
        aria-label={tests.length ? 'Find a test or sample' : 'Find a sample'}
        autofocus
      />
      {#if foundTests.length}
        <div class="list" role="listbox" aria-label="Tests">
          <span class="group"><GlyphMark glyph={ICONS.test} size={16} /> Tests</span>
          {#each foundTests as t (t.id)}
            <button
              type="button"
              class="item"
              role="option"
              aria-selected={t.id === test}
              onclick={() => {
                open = false;
                if (t.id !== test) ontest?.(t.id);
              }}
            >
              <span class="name ellipsis">{t.name}</span>
              {#if standings}<TestStanding standing={standings[t.id]} />{/if}
              <span class="dim">{sampleName(t.sample)}</span>
            </button>
          {/each}
        </div>
      {/if}
      <div class="list" role="listbox" aria-label="Samples">
        {#if foundTests.length}<span class="group"
            ><GlyphMark glyph={ICONS.sample} size={16} /> Samples</span
          >{/if}
        {#each found as s (s.id)}
          <button
            type="button"
            class="item"
            role="option"
            aria-selected={!testName && s.id === selected}
            onclick={() => {
              open = false;
              // Picking the sample already chosen changes nothing. While a test is chosen, picking any sample, the
              // test's own included, closes the test and shows that sample.
              if (s.id !== selected || testName) onpick(s.id);
            }}
          >
            <span class="name ellipsis">{s.name}</span>
            <span class="dim">{s.said}</span>
          </button>
        {/each}
      </div>
    </div>
  {/snippet}
</ChipPicker>

<style>
  .menu {
    display: flex;
    flex-direction: column;
    gap: 0.5rem;
    width: min(30rem, 80vw);
    padding: 0.5rem;
  }

  .dim {
    color: var(--dim);
    font-weight: 400;
  }

  .add {
    align-self: flex-end;
  }

  .list {
    display: flex;
    flex-direction: column;
    max-height: 22rem;
    overflow-y: auto;
  }

  .group {
    display: flex;
    align-items: center;
    gap: 0.3rem;
    padding: 0.3rem 0.4rem 0.1rem;
    color: var(--dim);
    font-size: var(--text-label);
    font-weight: 600;
  }

  .item {
    display: flex;
    align-items: baseline;
    gap: 0.5rem;
    border: none;
    border-radius: var(--radius);
    background: none;
    padding: 0.3rem 0.4rem;
    font: inherit;
    font-size: var(--text-label);
    color: var(--ink);
    text-align: left;
    cursor: pointer;
  }

  .item:hover,
  .item[aria-selected='true'] {
    background: color-mix(in srgb, var(--ink) 8%, transparent);
  }

  .item[aria-selected='true'] .name {
    font-weight: 600;
  }

  .name {
    flex: 1;
    min-width: 0;
  }

  /* A long name is cut short before the chip wraps, most of all on a phone. */
  .face-name {
    max-width: 18rem;
  }
</style>
