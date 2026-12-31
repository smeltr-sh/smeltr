<!--
  Adding a sample: the way it is made, then that way's form. A paste or an uploaded file ends one of
  two ways: Use these records keeps them unsaved at the leader for whoever wrote them (`holdPaste`)
  and hands them to the page that opened this (`onuse`); Save sample makes them a sample on the
  branch. A capture is `CaptureFlow`'s, at a source or a destination: a worker already reading a
  source taps what is flowing, one that is not opens it and never commits.
-->
<script lang="ts" module>
  export type SampleWay = 'paste' | 'upload' | 'capture' | 'output' | 'input';
</script>

<script lang="ts">
  import { Busy } from './busy.svelte';
  import { reported } from './errors.svelte';
  import { Latest } from './latest.svelte';
  import Button, { BUSY, INCOMPLETE } from './Button.svelte';
  import { untrack } from 'svelte';
  import Dialog from './Dialog.svelte';
  import TypeCatalog, { type CatalogType } from './TypeCatalog.svelte';
  import CaptureFlow from './CaptureFlow.svelte';
  import type { ComponentProps } from 'svelte';
  import Field from './Field.svelte';
  import PickOrNew from './PickOrNew.svelte';
  import NewSource from './NewSource.svelte';
  import InlineError from './InlineError.svelte';
  import { STEP_GLYPHS, type Glyph } from './stepGlyphs';
  import { SYSTEM_GLYPHS } from './systemGlyphs';
  import { mintSampleId } from './ids';
  import { neverLocked } from './Locked.svelte';
  import { count } from './time';
  import { errorText } from './api/client';
  import type { SourceDto } from './api/types';
  import type { ReadAt } from './api/branch';
  import { putSourcesAndRoutes, sourcesInScope } from './api/config';
  import { putSample } from './api/samples';
  import {
    holdPaste,
    recordsFromText,
    saveCapture,
    type CaptureStatus,
    type CaptureBatchDto,
  } from './api/capture';
  import { kafkaFacts, NO_KAFKA_FACTS } from './api/leader';
  import { heldCount, pastedTable } from './capture';
  import { NOT_IN_DEMO, canEdit, mayCapture } from './access';

  let {
    open,
    start,
    target,
    editing,
    onuse,
    output,
    input,
    oncancel,
    onsaved,
    base,
  }: {
    open: boolean;
    /** Opens straight at this way's form, without the catalog. */
    start?: SampleWay;
    /** What a capture starts on (`CaptureFlow`). */
    target?: ComponentProps<typeof CaptureFlow>['target'];
    /** A source not saved yet that the capture reads in place of `target`'s source (`CaptureFlow`). */
    editing?: ComponentProps<typeof CaptureFlow>['editing'];
    /** The commit the page read, from a page with a save of its own (`saveCapture`). */
    base?: ReadAt;
    /** What to do with a capture or a paste the leader keeps for the person after Use these records. Without it, a
     * paste is only saved. */
    onuse?: ComponentProps<typeof CaptureFlow>['onuse'];
    /** A pipeline's output rows, as a sample holds them: what the dialog saves when it opens at `output`, the
     * `SampleWay` for a pipeline's output. */
    output?: () => Promise<CaptureBatchDto>;
    /** The finished capture the leader holds for whoever is signed in: what the dialog saves when it opens at
     * `input`, the `SampleWay` for a pipeline's input that is not saved yet. */
    input?: CaptureStatus;
    oncancel: () => void;
    /** Called with the new sample's id once it is saved. Left out for someone who may not save: the dialog then saves
     * nothing. */
    onsaved?: (id: string) => void;
  } = $props();

  // Whoever may open it may use records, even on a page they may only read; only `onsaved` saves.
  neverLocked();

  // A page with a turned corner: records written by hand.
  const PAGE: Glyph = {
    d: 'M10 8 H42 L56 22 V56 H10 Z M16 14 V50 H50 V26 H38 V14 Z M44 15 V22 H51 Z',
    evenodd: true,
  };

  const WAYS = (
    [
      { type: 'paste', label: 'Paste', category: 'Sample', glyph: PAGE },
      { type: 'upload', label: 'Upload', category: 'Sample', glyph: STEP_GLYPHS.call },
      { type: 'capture', label: 'Capture', category: 'Sample', glyph: SYSTEM_GLYPHS.splunkHec },
    ] satisfies CatalogType<SampleWay>[]
  ).filter((way) => way.type !== 'capture' || mayCapture());
  const TITLES: Record<SampleWay, string> = {
    paste: 'paste a sample',
    upload: 'upload a sample',
    capture: 'capture a sample',
    output: 'save output as sample',
    input: 'save input as sample',
  };

  let way: SampleWay | null = $state(null);
  const busy = new Busy();
  /** Reads the `output` records. Reading saves nothing, so Cancel stays live. */
  const taking = new Latest();
  const readingSources = new Latest();

  // Paste and upload: an uploaded file is a paste that came from disk, one
  // record per non-empty line.
  let name = $state('');
  let source = $state('');
  /** The sources the sample may stand for. */
  let sources = $state<string[]>([]);
  /** This scope's own sources and the commit they were read at, which a source added here is saved with. Null until
   * read: a save replaces the whole list, so none is offered before it is known. */
  let own = $state.raw<SourceDto[] | null>(null);
  let readAt = $state.raw<ReadAt>({ readAtCommit: null });
  /** A source is being added for the sample to stand for (`NewSource`). */
  let addingSource = $state(false);
  let kafka = $state(NO_KAFKA_FACTS);
  let text = $state('');
  /** The records `output` returned, for the `output` `SampleWay`. */
  let taken = $state<CaptureBatchDto | null>(null);
  let records = $derived(recordsFromText(text));
  /** What `save` keeps of an output, a paste or an upload. */
  let table = $derived(way === 'output' ? taken : pastedTable(records));
  /** How many records `save` keeps. */
  let kept = $derived(way === 'input' ? (input ? heldCount(input) : 0) : (table?.rows.length ?? 0));
  /** Why the leader refused to save the capture: the input's own, since a capture says what went wrong in its flow. */
  let error = $state('');

  // Every opening starts clean, so a cancel leaves nothing for the next one.
  $effect(() => {
    const opened = open;
    untrack(() => {
      // Also asks as the dialog closes, which drops any answer still on its way.
      void readingSources.ask(async () => null);
      void taking.ask(
        async () => (opened && start === 'output' && output ? output() : null),
        (answer) => (taken = answer),
        reported,
      );
      if (!opened) return;
      name = '';
      source = '';
      text = '';
      sources = [];
      own = null;
      taken = null;
      error = '';
      pick(start ?? null);
    });
  });

  function pick(next: SampleWay | null) {
    // Records pasted are not an upload's, nor the reverse.
    if (next !== way) text = '';
    way = next;
    if (
      (next === 'paste' || next === 'upload' || (next === 'input' && !input?.source)) &&
      sources.length === 0
    ) {
      // If the list cannot be read, it offers no source, and the records are used or saved standing for none.
      void readingSources.ask(sourcesInScope, (read) => {
        ({ ids: sources, own } = read);
        // If the page under this dialog read the same commit, a save here moves its commit too.
        readAt = base?.readAtCommit === read.readAt ? base : { readAtCommit: read.readAt };
      });
    }
  }

  function startSource() {
    addingSource = true;
    void kafkaFacts().then((k) => (kafka = k));
  }

  /** Saves a source made for the sample at once, with this scope's own, and picks it. The leader's refusal shows in the
   * source dialog's error bar, and the dialog stays open. */
  async function addSource(made: SourceDto) {
    if (own === null) return;
    const all = [...own, made];
    const at = readAt;
    const res = await putSourcesAndRoutes({ sources: all }, at);
    // If the dialog was opened again during the save, keep the sources it read then.
    if (!res.ok || readAt !== at) return;
    own = all;
    sources = [...sources, made.id];
    source = made.id;
    addingSource = false;
  }

  async function pickFile(e: Event) {
    const file = (e.target as HTMLInputElement).files?.[0];
    if (!file) return;
    text = await file.text();
    if (!name) name = file.name.replace(/\.[^.]+$/, '');
  }

  /** A new sample's id is minted, never the name: a test names its sample by
   * id, so a rename must leave the id alone. */
  async function save() {
    if (!name.trim() || kept === 0) return;
    if (way === 'input') return saveInput();
    await busy.run(async () => {
      const id = mintSampleId();
      const sample = { id, name: name.trim(), source: source || undefined, ...table! };
      const res = await putSample(sample, base);
      // A refusal is the dialog's error bar's to say.
      if (res.ok) onsaved?.(id);
    });
  }

  /** The held records saved as a sample, standing for the source they name or, where they name none, the one chosen;
   * they are then no longer held. */
  async function saveInput() {
    if (!input) return;
    error = '';
    await busy.run(async () => {
      const id = mintSampleId();
      const res = await saveCapture(input.session, id, name.trim(), {
        source: source || undefined,
        base,
      });
      if (res.ok) onsaved?.(id);
      else error = errorText(res.errors) || 'could not save';
    });
  }

  /** Keeps what was pasted or uploaded, unsaved, and hands it to the page. */
  async function use() {
    if (!onuse || NOT_IN_DEMO || records.length === 0) return;
    error = '';
    await busy.run(async () => {
      const res = await holdPaste(records, source || undefined);
      if (res.ok && res.capture) error = onuse(res.capture) ?? '';
      else error = errorText(res.errors) || 'could not use these records';
    });
  }
  let usable = $derived(onuse && (way === 'paste' || way === 'upload'));

  let canSave = $derived(name.trim() !== '' && kept > 0);

  function submit() {
    if (!busy.on && usable) void use();
    else if (!busy.on && way && canSave) void save();
  }
</script>

{#snippet sourceField()}
  <Field
    optional
    label="Source it stands for"
    help="A route selects on a source, so a sample with none runs through a pipeline but not through a route."
  >
    <PickOrNew
      mono
      value={source}
      choices={sources}
      none=""
      newLabel="+ New source…"
      onnew={canEdit() && own !== null ? startSource : undefined}
      onpick={(s) => (source = s)}
      empty="no source to stand for"
    />
  </Field>
{/snippet}

<Dialog
  open={open && way !== 'capture'}
  title={way ? TITLES[way] : 'add sample'}
  wide
  oncancel={() => busy.on || oncancel()}
  onback={way && !start ? () => pick(null) : undefined}
  onsubmit={submit}
>
  {#if way === 'paste' || way === 'upload'}
    <div class="form-body">
      {#if way === 'upload'}
        <Field required label="File">
          {#snippet help()}One record per line, or per element of a JSON array, the text in <code
              >_raw</code
            >. A record that already has a <code>_raw</code> field is kept as it is.{/snippet}
          <input type="file" accept=".json,.ndjson,.jsonl,.txt,.log" onchange={pickFile} />
        </Field>
      {/if}
      {#if onsaved}
        <!-- Only Save sample needs a name: Use these records keeps the records unnamed. -->
        <Field required={!usable} label="Name">
          <input bind:value={name} placeholder="orders-west, ordinary hour" />
        </Field>
      {/if}
      {@render sourceField()}
      {#if way === 'paste'}
        <Field required label="Records">
          {#snippet help()}One record per line, or per element of a JSON array, the text in <code
              >_raw</code
            >. A record that already has a <code>_raw</code> field is kept as it is.{/snippet}
          <textarea bind:value={text} rows="8" spellcheck="false"></textarea>
        </Field>
      {/if}
      <span class="dim">{count(kept, 'record')}</span>
      <InlineError message={error} />
    </div>
  {:else if way === 'output'}
    <div class="form-body">
      <Field required label="Name">
        <input bind:value={name} placeholder="orders-west, enriched" />
      </Field>
      <span class="dim">{count(kept, 'record')}</span>
    </div>
  {:else if way === 'input'}
    <div class="form-body">
      <Field required label="Name">
        <input bind:value={name} placeholder="orders-west, ordinary hour" />
      </Field>
      {#if !input?.source}{@render sourceField()}{/if}
      <span class="dim">{count(kept, 'record')}</span>
      <InlineError message={error} />
    </div>
  {:else}
    <TypeCatalog types={WAYS} onpick={pick} />
  {/if}
  {#snippet actions()}
    <Button type="button" onclick={oncancel} disabled={busy.on ? BUSY : ''}>Cancel</Button>
    {#if usable}
      <Button
        type="submit"
        class="primary"
        disabled={busy.on ? BUSY : NOT_IN_DEMO || (records.length === 0 ? INCOMPLETE : '')}
        >Use these records</Button
      >
    {/if}
    {#if way && onsaved}
      <Button
        type={usable ? 'button' : 'submit'}
        class={usable ? '' : 'primary'}
        onclick={usable ? () => void save() : undefined}
        disabled={busy.on || taking.running ? BUSY : !canSave ? INCOMPLETE : ''}
      >
        {taking.running ? 'Loading…' : busy.on ? 'Saving…' : 'Save sample'}
      </Button>
    {/if}
  {/snippet}
</Dialog>

<NewSource
  open={addingSource}
  unavailable={sources}
  {kafka}
  {readAt}
  onadd={addSource}
  oncancel={() => (addingSource = false)}
/>

{#if open && way === 'capture'}
  <CaptureFlow
    {target}
    {editing}
    {onuse}
    {oncancel}
    onback={start ? undefined : () => pick(null)}
    {base}
    {onsaved}
  />
{/if}

<style>
  .form-body {
    display: flex;
    flex-direction: column;
    gap: 0.7rem;
  }
  input,
  .form-body :global(select),
  textarea {
    width: 100%;
    box-sizing: border-box;
  }
  textarea {
    font-family: var(--mono);
    resize: vertical;
  }
</style>
