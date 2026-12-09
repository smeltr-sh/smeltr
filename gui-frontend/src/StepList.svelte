<script lang="ts">
  import type { AskAt, DictionaryOut } from './api';
  import StepEditor, { saveExpanded } from './StepEditor.svelte';
  import {
    newStep,
    STEP_TYPES,
    STEP_LABELS,
    STEP_SUMMARIES,
    stepSummary,
    type Step,
    type StepType,
    type PreviewError,
  } from './pipeline';
  import type { GrokPatternDto, LookupTableDto, PreviewResult } from './api';
  import type { OpenProposal } from './proposal';
  import Dialog from './Dialog.svelte';
  import { editable } from './access';
  import TypeCatalog, { type CatalogType } from './TypeCatalog.svelte';
  import { STEP_GLYPHS } from './stepGlyphs';
  import { glideTo, lessMotion } from './glide';
  import { scale } from 'svelte/transition';
  import { stepMoves } from './stepMoves.svelte';
  import StepGlyph from './StepGlyph.svelte';

  let {
    steps,
    errorsByStep = new Map(),
    warningsByStep = new Map(),
    pipelineIds = [],
    pipelineNames = {},
    sharedPipelineIds = new Set(),
    lookupTables = [],
    sharedLookupTableIds = new Set(),
    grokPatterns = [],
    parsedFields,
    fixes,
    parseInput = '_raw',
    pausedAt = null,
    ran = null,
    counts = new Map(),
    onCount = () => {},
    onPause = () => {},
    onPropose = () => {},
    proposal = null,
    askAt,
    recordBefore,
  }: {
    steps: Step[];
    errorsByStep?: Map<Step, PreviewError[]>;
    /** What compiles but is likely a mistake, by step, as `errorsByStep` places errors. */
    warningsByStep?: Map<Step, PreviewError[]>;
    pipelineIds?: string[];
    pipelineNames?: Record<string, string>;
    /** The pipelines among `pipelineIds` that `shared/` declares, marked so where a Call picks one. */
    sharedPipelineIds?: Set<string>;
    lookupTables?: LookupTableDto[];
    /** The tables among `lookupTables` that `shared/` declares, whose files are read from `shared/`. */
    sharedLookupTableIds?: Set<string>;
    /** The bundle's grok patterns, `shared/`'s and the scope's own, which a grok step may name. */
    grokPatterns?: GrokPatternDto[];
    /** Each grok step's fields as the pipeline types them, by step id (`PreviewResult.parsed_fields`). */
    parsedFields?: PreviewResult['parsed_fields'];
    /** The warnings a declared field's type answers (`PreviewResult.fixes`). */
    fixes?: PreviewResult['fixes'];
    /** The field a new parse step reads. */
    parseInput?: string;
    /** The step the records are paused after, threaded down so a nested step can be paused at. */
    pausedAt?: Step | null;
    /** The steps the records have been through, while they are paused; the rest are dimmed. */
    ran?: Set<Step> | null;
    /** How many records each step dropped and failed, in the records shown. */
    counts?: Map<Step, { dropped: number; failed: number }>;
    /** Filter the records to those the step dropped or failed. */
    onCount?: (step: Step, kind: 'dropped' | 'failed') => void;
    onPause?: (step: Step | null) => void;
    /** Ask a parser step to propose its declared fields from the sample. */
    onPropose?: (step: Step) => void;
    /** The field proposal open on some parser step, shown in that step's card. */
    proposal?: OpenProposal | null;
    /** Asks the engine what may follow a dot in an expression at `at` (`afterDot`). */
    askAt?: AskAt;
    /** The record before a step, as the preview's data dictionary lists it (`fetchPreview` up to the step). */
    recordBefore?: (step: Step) => Promise<DictionaryOut | null>;
  } = $props();

  /** Each step type's group in the catalog: what it acts on. */
  const ACTS_ON: Record<StepType, string> = {
    parser: 'Fields',
    eval: 'Fields',
    rename: 'Fields',
    remove: 'Fields',
    lookup: 'Fields',
    code: 'Fields',
    drop: 'Records',
    unroll: 'Records',
    if: 'Flow',
    call: 'Flow',
    comment: 'Notes',
  };

  const TYPES: CatalogType<StepType>[] = STEP_TYPES.map((type) => ({
    type,
    label: STEP_LABELS[type],
    category: ACTS_ON[type],
    glyph: STEP_GLYPHS[type],
    help: STEP_SUMMARIES[type],
  }));

  const { moves, outermost } = stepMoves(() => steps);
  /** Whether a step dropped now lands at `index` of this list. */
  const dropsAt = (index: number) => moves.over?.list === steps && moves.over.index === index;

  /** Where the step the catalog adds goes, as an index into `steps`; null while it is shut. */
  let addingAt = $state<number | null>(null);

  function add(type: StepType) {
    const step = newStep(type, parseInput);
    saveExpanded(step.id, true);
    steps.splice(addingAt ?? steps.length, 0, step);
    addingAt = null;
  }
</script>

<div
  class="step-list"
  class:dragging={moves.dragging !== null}
  style:--carried-height={outermost && moves.dragging ? `${moves.height}px` : undefined}
  {@attach moves.shows(steps)}
>
  {#each steps as step, i (step)}
    <div class="slot" animate:glideTo={{ still: moves.landing }}>
      {#if editable()}
        <div class="insert" class:drop={dropsAt(i)}>
          <button type="button" onclick={() => (addingAt = i)} aria-label="Insert step"
            >+ step</button
          >
        </div>
      {/if}
      <StepEditor
        {steps}
        index={i}
        {errorsByStep}
        {warningsByStep}
        {pipelineIds}
        {pipelineNames}
        {sharedPipelineIds}
        {sharedLookupTableIds}
        {lookupTables}
        {grokPatterns}
        {parsedFields}
        {fixes}
        {parseInput}
        {pausedAt}
        {ran}
        {counts}
        {onCount}
        {onPause}
        {onPropose}
        {proposal}
        {askAt}
        {recordBefore}
      />
    </div>
  {/each}

  {#if editable()}
    <div class="add-row" class:drop={dropsAt(steps.length)}>
      <button type="button" onclick={() => (addingAt = steps.length)} aria-label="Add step"
        >+ step</button
      >
    </div>
  {/if}
</div>

{#if outermost}
  <div class="visually-hidden" aria-live="polite">{moves.said}</div>
{/if}
{#if outermost && moves.dragging}
  <div
    class="carried-chip"
    in:scale={{ start: 0.9, duration: lessMotion() ? 0 : 150 }}
    style:left="{moves.at.x + 12}px"
    style:top="{moves.at.y + 12}px"
  >
    <StepGlyph type={moves.dragging.type} />
    <span class="ellipsis">{stepSummary(moves.dragging, pipelineNames)}</span>
  </div>
{/if}

<Dialog open={addingAt !== null} title="add step" wide oncancel={() => (addingAt = null)}>
  <TypeCatalog types={TYPES} cards onpick={add} />
  {#snippet actions()}
    <button type="button" onclick={() => (addingAt = null)}>Cancel</button>
  {/snippet}
</Dialog>

<style>
  .step-list {
    display: flex;
    flex-direction: column;
    gap: 0.6rem;
  }

  /* A step with the gap above it, one box, so the pair glides together when the list reorders. */
  .slot {
    display: flex;
    flex-direction: column;
  }

  .add-row {
    display: flex;
    gap: 0.5rem;
    align-items: center;
  }

  /* The gap above a step, where a step can go in. It takes none of the list's height: its negative top margin
     gives back what it fills, so it lies over the gap the list leaves, and above the first step, over the list's edge.
     It shows on hover or focus. Where nothing hovers it would be an invisible target, so it is not there at all,
     and + step at the end still adds. */
  .insert {
    position: relative;
    height: 0.6rem;
    margin-top: -0.6rem;
    display: flex;
    align-items: center;
    justify-content: center;
    z-index: 1;
    opacity: 0;
  }
  .insert:hover,
  .insert:focus-within {
    opacity: 1;
  }
  .insert::before {
    content: '';
    position: absolute;
    left: 0;
    right: 0;
    border-top: 1px dashed var(--accent);
  }
  @media (hover: none) {
    .insert {
      display: none;
    }
  }

  /* While a step is dragged, the gap it would drop into opens to make room for it, outlined where it would land, and
     nothing offers to add. A touch screen hides the gaps otherwise; while a step is dragged they show there too. */
  .dragging .insert,
  .dragging .add-row {
    cursor: grabbing;
  }
  .dragging .insert {
    display: flex;
  }
  .dragging .insert,
  .dragging .add-row {
    transition:
      height 150ms ease-out,
      margin 150ms ease-out;
  }
  .dragging .insert button,
  .dragging .add-row button {
    visibility: hidden;
  }
  .insert.drop {
    opacity: 1;
    height: var(--carried-height);
    margin: 0 0 0.6rem;
  }
  .add-row {
    position: relative;
  }
  .add-row.drop {
    margin-top: calc(var(--carried-height) + 0.6rem);
  }
  .insert.drop::before,
  .add-row.drop::before {
    content: '';
    position: absolute;
    inset: 0;
    border: 2px dashed var(--accent);
    border-radius: var(--radius-card);
  }
  .add-row.drop::before {
    inset: auto 0 calc(100% + 0.6rem);
    height: var(--carried-height);
  }
  /* The dragged step's slot is empty while the step is lifted out; it cancels the space the list leaves between it
     and the next step. */
  .slot:has(> :global(.card.carried)) {
    margin-bottom: -0.6rem;
  }
  @media (prefers-reduced-motion: reduce) {
    .dragging .insert,
    .dragging .add-row {
      transition: none;
    }
  }

  /* The dragged step, beside the pointer. */
  .carried-chip {
    position: fixed;
    z-index: 100;
    pointer-events: none;
    display: flex;
    gap: 0.4rem;
    align-items: center;
    max-width: 20rem;
    padding: 0.3rem 0.6rem;
    background: var(--field);
    border: 1px solid var(--accent);
    border-radius: var(--radius);
    box-shadow: 0 6px 18px oklch(0% 0 0 / 0.18);
    font-size: var(--text-label);
  }

  .add-row button,
  .insert button {
    background: transparent;
    color: var(--ink);
    border: 1px dashed var(--dim);
    border-radius: var(--radius);
    padding: 0.3rem 0.7rem;
    font-size: var(--text-label);
    cursor: pointer;
    flex: none;
    white-space: nowrap;
  }

  /* Opaque, so the dashed rule stops at its edges. */
  .insert button {
    position: relative;
    background: var(--field);
    padding: 0 0.7rem;
  }
</style>
