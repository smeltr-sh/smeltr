<script module lang="ts">
  import { store, stored } from './stored';

  const STEP_EXPANDED_KEY_PREFIX = 'step-expanded:';

  /** Whether step `id` is open, as it last opened or shut. */
  export function loadExpanded(id: string): boolean {
    return stored(STEP_EXPANDED_KEY_PREFIX + id) === '1';
  }

  /** Remembers whether step `id` is open, so it opens that way when it mounts. */
  export function saveExpanded(id: string, value: boolean) {
    store(STEP_EXPANDED_KEY_PREFIX + id, value ? '1' : '0');
  }

  /** The step a jump asks to open. Its card opens itself and clears this. */
  export const opening = $state<{ id: string | null }>({ id: null });
</script>

<script lang="ts">
  import Button from './Button.svelte';
  import type { AskAt, DictionaryOut } from './api';
  import InlineError from './InlineError.svelte';
  import StepList from './StepList.svelte';
  import ValidatedField from './ValidatedField.svelte';
  import Help from './Help.svelte';
  import Advanced from './Advanced.svelte';
  import Collapsible from './Collapsible.svelte';
  import Toggle from './Toggle.svelte';
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import Locked from './Locked.svelte';
  import SeparatorInput from './SeparatorInput.svelte';
  import ChipPicker from './ChipPicker.svelte';
  import RangePicker from './RangePicker.svelte';
  import { chartRange } from './map';
  import MoreIcon from './MoreIcon.svelte';
  import DisableIcon from './DisableIcon.svelte';
  import CrossButton from './CrossButton.svelte';
  import { glideTo } from './glide';
  import { stepMoves } from './stepMoves.svelte';
  import FieldRow from './FieldRow.svelte';
  import RemoveFields from './RemoveFields.svelte';
  import TypePicker from './TypePicker.svelte';
  import DatetimeFormat from './DatetimeFormat.svelte';
  import {
    STEP_LABELS,
    shownInto,
    stepFilter,
    stepAction,
    MATCH_KINDS,
    MULTIPLICITIES,
    MULTIPLICITY_LABELS,
    type Step,
    type FieldSpec,
    type LookupOutput,
    type LookupOutputType,
    type PreviewError,
    STR_OUTPUT,
    SPLIT_DOTS_DEFAULT,
    PARSER_FORMAT_NAMES,
    splitsDots,
    setSplitDots,
    declaredTypeGroups,
    isDeclared,
    lookupTypeGroups,
    typeKey,
    withTypeKey,
    OBJECT_FIELD_TYPE_GROUPS,
    dtoToDataType,
    declaredPath,
    type DataTypeSpec,
    type TypeKey,
  } from './pipeline';
  import { fieldNotes, type OpenProposal, type Suggestion } from './proposal';
  import { fieldError } from './errorMarks';
  import { ago, count } from './time';
  import { SvelteMap } from 'svelte/reactivity';
  import StepGlyph from './StepGlyph.svelte';
  import StateMark from './StateMark.svelte';
  import Ticked from './Ticked.svelte';
  import {
    getLookupColumns,
    SHARED_SCOPE,
    type GrokPatternDto,
    type LookupTableDto,
    type PreviewResult,
  } from './api';
  import { sharedGrokSuggestions } from './grokPatterns';
  import { unfinishedRows } from './unfinished.svelte';
  import { editable } from './access';

  let {
    steps,
    index,
    errorsByStep = new Map(),
    warningsByStep = new Map(),
    pipelineIds = [],
    pipelineNames = {},
    sharedPipelineIds = new Set(),
    lookupTables = [],
    sharedLookupTableIds = new Set(),
    grokPatterns = [],
    parsedFields,
    fixes = [],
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
    index: number;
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
    fixes?: NonNullable<PreviewResult['fixes']>;
    /** The field a new parse step reads. */
    parseInput?: string;
    /** The step the records are paused after. */
    pausedAt?: Step | null;
    /** The steps the records have been through, while they are paused; the rest are dimmed. */
    ran?: Set<Step> | null;
    /** How many records each step dropped and failed, in the records shown. */
    counts?: Map<Step, { dropped: number; failed: number }>;
    /** Filter the records to those the step dropped or failed. */
    onCount?: (step: Step, kind: 'dropped' | 'failed') => void;
    onPause?: (step: Step | null) => void;
    /** Ask the parser step to propose its declared fields from the sample. */
    onPropose?: (step: Step) => void;
    /** The field proposal open on some parser step, shown in that step's card. */
    proposal?: OpenProposal | null;
    /** Asks the engine what may follow a dot in an expression at `at` (`afterDot`). */
    askAt?: AskAt;
    /** The record before a step, as the preview's data dictionary lists it (`fetchPreview` up to the step). */
    recordBefore?: (step: Step) => Promise<DictionaryOut | null>;
  } = $props();

  const readOnly = !editable();
  let step = $derived(steps[index]);
  const { moves } = stepMoves(() => steps);
  /** Holding the step's head picks it up, to drag it elsewhere. */
  const handle = moves.holds(() => (readOnly ? null : step));
  let stepErrors = $derived(errorsByStep.get(step) ?? []);
  /** The plain messages every field's `errors` prop takes -- the substring
   * heuristic's fallback, kept for every error `assignmentIndex` cannot
   * place any more precisely than "somewhere in this step". */
  let stepErrorMessages = $derived(stepErrors.map((e) => e.message));
  /** The step's first error the compiler places in its setting `field`, with where in the text it is. */
  const placedIn = (field: string) => stepErrors.find((e) => e.field === field && e.span);
  let stepWarningMessages = $derived([
    ...new Set((warningsByStep.get(step) ?? []).map((e) => e.message)),
  ]);
  /** Where an error naming an assignment by row number points after rows
   * above it were removed; null once its own row is gone. */
  const moved = new SvelteMap<PreviewError, number | null>();
  const rowOf = (e: PreviewError) => (moved.has(e) ? moved.get(e) : e.assignmentIndex);
  const unfinished = unfinishedRows();
  /** Focus left a box of `row`: blank, it is now a mistake the preview shows.
   * The remove button is neither box. */
  function leave(row: { target: string; expr: string }, from: EventTarget | null) {
    if (!(from instanceof HTMLInputElement || from instanceof HTMLTextAreaElement)) return;
    unfinished?.left(row, from.closest('.target-field') ? 'target' : 'expr');
  }
  /** Every compile error of this step, written once in its list. The boxes
   * only mark where. */
  let listedErrors = $derived([...new Set(stepErrorMessages)]);
  function removeAssignment(i: number) {
    for (const e of stepErrors) {
      const row = rowOf(e);
      if (row === i) moved.set(e, null);
      else if (row != null && row > i) moved.set(e, row - 1);
    }
    if (step.type === 'eval') step.assignments.splice(i, 1);
  }
  let isPausedAt = $derived(pausedAt === step);
  // A broken step stays bright: its error is what to read.
  let stepCounts = $derived(counts.get(step));
  let notRun = $derived(ran !== null && !ran.has(step) && stepErrors.length === 0);
  function togglePause() {
    onPause(isPausedAt ? null : step);
  }

  // Open/closed is a per-step preference, remembered across reloads by the
  // step's own id; a step never seen before opens closed, except one just
  // added (`StepList`), which opens to be filled in. A one-time read:
  // this component remounts when `step` changes (`StepList` keys its
  // `{#each}` by step object), so there is no later value to react to. An if
  // card is always open, so it reads no preference.
  // svelte-ignore state_referenced_locally
  let expanded = $state(step.type !== 'if' ? loadExpanded(step.id) : true);
  let patternDefinitionsOpen = $state(false);

  function setExpanded(value: boolean) {
    expanded = value;
    saveExpanded(step.id, value);
  }

  // A step with a compile error is shown expanded, so the error is visible.
  // This does not overwrite the remembered preference -- it is a temporary
  // override for as long as the error stands.
  $effect(() => {
    if (stepErrors.length > 0) expanded = true;
  });

  $effect(() => {
    if (opening.id !== step.id) return;
    setExpanded(true);
    opening.id = null;
  });

  // -- lookup: column pickers ----------------------------------------------
  //
  // A step picks a shared table by id. An inline table's headers are its
  // columns; a file's are read from the file once the step names it. Until
  // they are read, and for an unknown table, a column is typed.
  function tableOf(tableId: string): LookupTableDto | undefined {
    return lookupTables.find((t) => t.id === tableId);
  }

  /** The columns read from a table's file, and the table they were read for: null where they could not be. */
  let fileColumns: { table: LookupTableDto; columns: string[] | null } | null = $state(null);
  $effect(() => {
    if (step.type !== 'lookup') return;
    const t = tableOf(step.table);
    if (!t || t.type === 'inline' || !t.path || fileColumns?.table === t) return;
    getLookupColumns(t, sharedLookupTableIds.has(t.id) ? SHARED_SCOPE : undefined).then(
      (r) => (fileColumns = { table: t, columns: r.ok ? (r.columns ?? []) : null }),
      () => (fileColumns = { table: t, columns: null }),
    );
  });

  function knownColumns(tableId: string): string[] | null {
    const t = tableOf(tableId);
    if (t?.type === 'inline') return t.headers;
    return t && fileColumns?.table === t ? fileColumns.columns : null;
  }

  /** The table's columns with the key column first, where the grid tags it "key", then each output's column that
   * the file does not have, which the grid marks "(not in this file!)". */
  function gridColumns(
    columns: string[],
    keyColumn: string,
    outputs: { source: string }[],
  ): string[] {
    const missing = outputs.map((o) => o.source).filter((h) => h !== '' && !columns.includes(h));
    const ordered = columns.includes(keyColumn)
      ? [keyColumn, ...columns.filter((h) => h !== keyColumn)]
      : columns;
    return [...ordered, ...new Set(missing)];
  }

  /** A lookup output as `key` types it. */
  function outputTyped(ty: LookupOutputType, key: TypeKey): LookupOutputType {
    // The picker offers a lookup output only what `lookupTypeGroups` lists, each one value.
    return withTypeKey(ty, key) as LookupOutputType;
  }

  /** A known column's row in the grid: `skip` leaves it out of the outputs, any type puts it in. */
  function setColumnType(outputs: LookupOutput[], column: string, key: TypeKey) {
    const i = outputs.findIndex((o) => o.source === column);
    if (key === 'skip') {
      if (i !== -1) outputs.splice(i, 1);
    } else if (i === -1) {
      const ty = outputTyped({ ...STR_OUTPUT }, key);
      outputs.push({ source: column, field: column, default: '', ty });
    } else {
      outputs[i].ty = outputTyped(outputs[i].ty, key);
    }
  }

  // The More menu, which holds the controls a narrow head folds away.
  let actionsOpen = $state(false);

  /** A choice from the More menu: act on it, then close the menu. */
  function choose(action: () => void) {
    action();
    actionsOpen = false;
  }

  function remove() {
    steps.splice(index, 1);
  }
  const moveUp = () => moves.aside(step, -1);
  const moveDown = () => moves.aside(step, 1);

  /** Swaps a declared field with its neighbor. Only meaningful where position
   * is significant -- a CSV column's index -- so the caller only offers this
   * for CSV. */
  function moveDeclared(declared: FieldSpec[], i: number, dir: -1 | 1) {
    const j = i + dir;
    if (j < 0 || j >= declared.length) return;
    [declared[i], declared[j]] = [declared[j], declared[i]];
  }
  /** A field or column as `+` adds it. */
  function newField(): FieldSpec {
    return { name: '', ty: { kind: 'named', name: 'str' } };
  }

  /** Gives the field `name` declares the type `ty`. */
  function setType(ps: ParserStep, name: string, ty: DataTypeSpec) {
    ps.declared = ps.declared.map((d) => (d.name === name ? { name, ty } : d));
  }

  // A grok step declares each capture its pattern makes, in capture order, typing a new one as the pipeline does: by a
  // schema it produces, else by the pattern. A capture the pattern no longer makes goes. Only the last preview knows
  // the captures, as a definition can make one the pattern's text never names.
  $effect(() => {
    if (step.type !== 'parser' || step.kind.type !== 'grok') return;
    const typed = parsedFields?.[step.id];
    if (!typed) return;
    const ps = step;
    const declared = typed.map(
      (f) =>
        ps.declared.find((d) => d.name === f.name) ?? {
          name: f.name,
          ty: dtoToDataType(f.type, f.name),
        },
    );
    if (declared.length !== ps.declared.length || declared.some((d, i) => d !== ps.declared[i]))
      ps.declared = declared;
  });

  /** The warnings on this step that a declared field's type answers, from the last preview: each with its field, and
   * the button that answers it. */
  let stepFixes = $derived.by(() => {
    if (step.type !== 'parser') return [];
    const ps = step;
    return ps.declared.flatMap(({ name }) => {
      const path = declaredPath(ps, name);
      const fix = fixes.find((f) => f.path === path && stepWarningMessages.includes(f.message));
      if (!fix || !name) return [];
      const ty = dtoToDataType(fix.type, name);
      const label = `Write ${name} as ${typeKey(ty)}`;
      return [{ name, message: fix.message, label, onfix: () => setType(ps, name, ty) }];
    });
  });

  /** What one definition contributes, for its summary line: the captures its own text names. */
  function bringsOf(pattern: string): string {
    const named = [...pattern.matchAll(/%\{[A-Za-z0-9_]+:([^}]+)\}/g)].map((m) => m[1]);
    const unique = [...new Set(named)];
    return unique.length ? `brings ${unique.join(', ')}` : 'brings no field';
  }

  type ParserStep = Extract<Step, { type: 'parser' }>;

  /** What a parser's Advanced holds that is not at its default, as its header names it. */
  function advancedValues(ps: ParserStep): { label: string; value: string }[] {
    const kind = ps.kind;
    const values: { label: string; value: string }[] = [];
    if (ps.input !== parseInput) values.push({ label: 'input', value: ps.input });
    const into = shownInto(ps.into);
    if (into) values.push({ label: 'into', value: into });
    if (ps.filter.trim() !== '') values.push({ label: 'filter', value: ps.filter });
    if (kind.type === 'grok' && kind.customPatterns.length > 0)
      values.push({ label: 'pattern definitions', value: String(kind.customPatterns.length) });
    if (kind.type === 'keyValue') {
      if (kind.quote !== '"')
        values.push({ label: 'quote char', value: JSON.stringify(kind.quote) });
      if (kind.nextKey === false)
        values.push({ label: 'values run to the next key', value: 'off' });
    }
    if (splitsDots(kind) !== SPLIT_DOTS_DEFAULT[kind.type])
      values.push({ label: 'split keys at dots', value: splitsDots(kind) ? 'on' : 'off' });
    if ((kind.type === 'csv' || kind.type === 'keyValue') && kind.rebuild)
      values.push({ label: 'rebuild the line', value: 'on' });
    return values;
  }

  /** How many of a parser's Advanced boxes mark an error, as each box would. */
  function advancedErrors(ps: ParserStep): number {
    const input = fieldError(ps.input, stepErrorMessages, null);
    const into = fieldError(ps.into, stepErrorMessages, null);
    const filter = fieldError(ps.filter, stepErrorMessages, null);
    return (input ? 1 : 0) + (into ? 1 : 0) + (filter ? 1 : 0);
  }

  /** Whether the open field proposal is this step's. */
  let suggesting = $derived(proposal?.step === step);

  /** The name a suggestion declares: the author's edit of it, where it has a field to edit. */
  function suggestedName(s: Suggestion): string {
    return s.field?.name ?? s.row.name;
  }
  /** Whether a suggestion is declared already, as the rows named it or as the author renamed it. */
  function suggestionDeclared(ps: ParserStep, s: Suggestion): boolean {
    return isDeclared(ps.declared, s.row.name) || isDeclared(ps.declared, suggestedName(s));
  }
  /** The proposal's fields worth showing: those not declared yet, and a declared one that rows failed. */
  function shownSuggestions(ps: ParserStep, all: Suggestion[]): Suggestion[] {
    return all.filter(
      (s) => !suggestionDeclared(ps, s) || !!s.row.sample?.failed || !!s.row.production?.failed,
    );
  }
  /** Declares a suggestion as the author left it. A copy, so editing the suggestion does not edit the field. */
  function addSuggestion(ps: ParserStep, s: Suggestion) {
    if (s.field && !suggestionDeclared(ps, s)) ps.declared.push($state.snapshot(s.field));
  }
  /** What a suggestion's rows said of it: each source's notes, the source named where there are two. A source the
   * field is absent from is no warning: the other source has it. */
  function suggestionNotes(
    s: Suggestion,
    fromSample: boolean,
    fromProduction: boolean,
  ): { text: string; warn: boolean }[] {
    const both = fromSample && fromProduction;
    const of = (f: typeof s.row.sample, missing: string, source: string) =>
      f
        ? fieldNotes(f).map((n) => ({ text: both ? `${source}: ${n}` : n, warn: true }))
        : both
          ? [{ text: missing, warn: false }]
          : [];
    return [
      ...(fromSample ? of(s.row.sample, 'not in the sample', 'From the sample') : []),
      ...(fromProduction ? of(s.row.production, 'not in production', 'In production') : []),
    ];
  }
</script>

{#snippet stepErrorList()}
  {#if listedErrors.length > 0 || stepWarningMessages.length > 0}
    <div class="step-errors callout {listedErrors.length > 0 ? 'error' : 'warn'}">
      {#each listedErrors as message}
        {@render stepMessage(message, false)}
      {/each}
      {#each stepWarningMessages as message}
        {@render stepMessage(message, true)}
      {/each}
    </div>
  {/if}
{/snippet}

{#snippet stepMessage(message: string, warn: boolean)}
  {@const fix = warn && !readOnly ? stepFixes.find((f) => f.message === message) : undefined}
  <div class="step-error-msg" class:warn>
    <StateMark state={warn ? 'warning' : 'error'} size={15} />
    <span
      ><Ticked text={message} />{#if fix}
        <Button type="button" class="compact" onclick={fix.onfix}>{fix.label}</Button>{/if}</span
    >
  </div>
{/snippet}

{#snippet more()}
  <div class="more">
    <ChipPicker
      kind="step"
      compact
      ariaLabel="More actions"
      title="More actions"
      bind:open={actionsOpen}
    >
      {#snippet face()}
        <MoreIcon />
      {/snippet}
      {#if step.type !== 'if' && step.type !== 'comment'}
        <button
          type="button"
          class="pick"
          onclick={() => choose(() => (step.disabled = !step.disabled))}
        >
          {step.disabled ? 'Enable' : 'Disable'}
        </button>
      {/if}
      <button type="button" class="pick" onclick={() => choose(moveUp)}>Move up</button>
      <button type="button" class="pick" onclick={() => choose(moveDown)}>Move down</button>
      <button type="button" class="pick remove" onclick={() => choose(remove)}>Delete</button>
    </ChipPicker>
  </div>
{/snippet}

<!-- The fields the open proposal read, under the step's own: each as Add would declare it, its name and type the
     author's to change first. -->
{#snippet suggestions(ps: ParserStep, open: OpenProposal)}
  {@const p = open.proposal}
  {@const shown = shownSuggestions(ps, p.suggestions)}
  {@const addable = shown.filter((s) => s.field && !suggestionDeclared(ps, s))}
  {@const fromSample = p.result !== null}
  {@const production = p.production}
  <div class="suggestions" role="group" aria-label="Suggested fields">
    <div class="suggestions-head">
      <span class="suggestions-source">
        {#if p.loading}
          reading the sample…
        {:else if p.result || production}
          {@const sampleRowCount = p.result?.fields[0]?.rows}
          <strong>Suggested</strong> from {#if p.result}<code>{open.sampleName}</code
            >{sampleRowCount === undefined ? '' : `, ${count(sampleRowCount, 'row')}`}{production
              ? ', and '
              : ''}{/if}{#if production}{p.result ? 'from ' : ''}production, {count(
              production.rows,
              'row',
            )} over the last {chartRange(open.range).spoken}, last seen {ago(
              production.lastSeenMs / 1000,
            )}{/if}
        {/if}
      </span>
      <RangePicker range={open.range} onpick={open.onRange} />
      {#if addable.length > 0}
        <button
          type="button"
          class="compact"
          onclick={() => addable.forEach((s) => addSuggestion(ps, s))}>Add all</button
        >
      {/if}
      <CrossButton label="Done" onclick={open.onClose} />
    </div>
    <InlineError message={p.error} />
    {#each shown as s (s.row.name)}
      {@const declared = suggestionDeclared(ps, s)}
      <div class="suggestion" role="group" aria-label={s.row.name}>
        {#if s.field && !declared}
          {@const field = s.field}
          {#snippet add()}
            <button type="button" class="compact" onclick={() => addSuggestion(ps, s)}>Add</button>
          {/snippet}
          <FieldRow
            bind:ty={field.ty}
            groups={declaredTypeGroups(false)}
            label={field.name}
            end={add}
          >
            {#snippet name()}
              <input type="text" aria-label="suggested field name" bind:value={field.name} />
            {/snippet}
          </FieldRow>
        {:else}
          <div class="suggestion-fixed">
            <code>{suggestedName(s)}</code>
            <code>{s.row.suggested}</code>
            {#if declared}<span class="dim">already declared</span>{/if}
          </div>
        {/if}
        {#each suggestionNotes(s, fromSample, production !== null) as note (note.text)}
          <div class="suggestion-note" class:warn={note.warn}>{note.text}</div>
        {/each}
      </div>
    {/each}
  </div>
{/snippet}

{#snippet controls()}
  <div class="controls">
    {#if !readOnly && step.type !== 'if' && step.type !== 'comment'}
      <button
        type="button"
        class="icon fold"
        class:active={step.disabled}
        onclick={() => (step.disabled = !step.disabled)}
        aria-label={step.disabled ? 'Enable this step' : 'Disable this step'}
        title={step.disabled ? 'Enable this step' : 'Disable this step'}><DisableIcon /></button
      >
    {/if}
    <button
      type="button"
      class="icon"
      class:active={isPausedAt}
      onclick={togglePause}
      aria-label={isPausedAt ? 'Show the whole pipeline' : 'Pause the records after this step'}
      title={isPausedAt ? 'Show the whole pipeline' : 'Pause the records after this step'}
      >{isPausedAt ? '●︎' : '◎︎'}</button
    >
    {#if !readOnly}
      <button type="button" class="icon fold" onclick={moveUp} aria-label="Move up" title="Move up"
        >↑︎</button
      >
      <button
        type="button"
        class="icon fold"
        onclick={moveDown}
        aria-label="Move down"
        title="Move down">↓︎</button
      >
      <span class="fold"><CrossButton removes label="Delete" onclick={remove} /></span>
      {@render more()}
    {/if}
  </div>
{/snippet}

{#if step.type === 'if'}
  <div
    id={`step-${step.id}`}
    class="card if-card"
    class:carried={moves.dragging === step}
    class:has-error={stepErrors.length > 0}
    class:paused-at={isPausedAt}
    class:not-run={notRun}
  >
    <div class="card-head if-head" {@attach handle}>
      <span class="type-badge uppercase-label">
        <StepGlyph type="if" />
        If
      </span>
      <div class="condition">
        <Locked>
          <ValidatedField
            placeholder="condition, e.g. status >= 400"
            bind:value={step.condition}
            errors={stepErrorMessages}
            warnings={stepWarningMessages}
            forced={placedIn('condition')?.message ?? null}
            at={placedIn('condition')?.span ?? null}
            autocomplete="condition"
            ask={askAt?.({ step: step.id })}
            wrap
          />
        </Locked>
      </div>
      {@render controls()}
    </div>
    {@render stepErrorList()}
    <div class="branches">
      <div class="branch" {@attach moves.shows(step.then)}>
        <div class="branch-label uppercase-label">then</div>
        <StepList
          steps={step.then}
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
      <div class="branch" {@attach moves.shows(step.else)}>
        <div class="branch-label uppercase-label">else</div>
        <StepList
          steps={step.else}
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
    </div>
  </div>
{:else}
  <div
    id={`step-${step.id}`}
    class="card"
    class:open={expanded}
    class:carried={moves.dragging === step}
    class:has-error={stepErrors.length > 0}
    class:comment-card={step.type === 'comment'}
    class:paused-at={isPausedAt}
    class:not-run={notRun}
    class:step-disabled={step.type !== 'comment' && step.disabled}
  >
    <!-- The controls sit beside the button that opens the step: a button cannot hold
         another, and the More menu is one. -->
    <div class="card-head" {@attach handle}>
      <button
        class="expander"
        type="button"
        data-guide={step.type}
        data-parser={step.type === 'parser' ? step.kind.type : undefined}
        aria-expanded={expanded}
        onclick={() => setExpanded(!expanded)}
      >
        <span class="type-badge uppercase-label" class:comment-badge={step.type === 'comment'}>
          <StepGlyph type={step.type} />
          <span class="type-name">{STEP_LABELS[step.type]}</span>
        </span>
        <span class="summary ellipsis"
          >{#if stepFilter(step) !== null}<span class="step-filter" title={stepFilter(step)}
              ><span class="filter-text ellipsis">when {stepFilter(step)}</span>:</span
            >{' '}{/if}{stepAction(step, pipelineNames)}</span
        >
        {#if stepErrors.length > 0 || stepWarningMessages.length > 0}
          <StateMark state={stepErrors.length === 0 ? 'warning' : 'error'} size={15} />
        {/if}
      </button>
      {#if stepCounts && (stepCounts.dropped > 0 || stepCounts.failed > 0)}
        <span class="counts">
          {#if stepCounts.dropped > 0}
            <button type="button" class="count link-button" onclick={() => onCount(step, 'dropped')}
              >&minus;{stepCounts.dropped} dropped</button
            >
          {/if}
          {#if stepCounts.failed > 0}
            <button
              type="button"
              class="count failed link-button"
              onclick={() => onCount(step, 'failed')}>{stepCounts.failed} failed</button
            >
          {/if}
        </span>
      {/if}
      {@render controls()}
    </div>

    {#if expanded}
      <div class="body">
        {#if step.type === 'comment'}
          <Field optional label="Text">
            <textarea rows="2" bind:value={step.text}></textarea>
          </Field>
        {:else}
          <!-- A parser's filter is under its Advanced: nearly every parse reads every record. -->
          {#if step.type !== 'drop' && step.type !== 'parser'}
            <Field optional label="filter">
              <ValidatedField
                placeholder="true"
                bind:value={step.filter}
                errors={stepErrorMessages}
                warnings={stepWarningMessages}
                forced={placedIn('filter')?.message ?? null}
                at={placedIn('filter')?.span ?? null}
                autocomplete="condition"
                ask={askAt?.({ step: step.id })}
                wrap
              />
            </Field>
          {/if}

          {#if step.type === 'eval'}
            <div class="rows">
              <div class="rows-label"><span class="field-name">assignments</span></div>
              {#each step.assignments as _, i}
                {@const rowErrors = stepErrors.filter((e) => rowOf(e) === i)}
                {@const targetError = rowErrors.find((e) => e.field === 'target')}
                {@const assignmentError = rowErrors.find((e) => e.field !== 'target')}
                <!-- The demo's guide points at an assignment that does not compile. -->
                <div
                  class="row-pair"
                  data-guide={assignmentError ? 'assignment-error' : undefined}
                  onfocusout={(e) => leave(step.assignments[i], e.target)}
                >
                  <span class="target-field">
                    <Locked>
                      <ValidatedField
                        placeholder="target field"
                        schemaPaths
                        bind:value={step.assignments[i].target}
                        errors={stepErrorMessages}
                        warnings={stepWarningMessages}
                        forced={targetError?.message ?? null}
                      />
                    </Locked>
                  </span>
                  <span class="eq">=</span>
                  <Locked>
                    <ValidatedField
                      placeholder="expression"
                      bind:value={step.assignments[i].expr}
                      errors={stepErrorMessages}
                      warnings={stepWarningMessages}
                      forced={assignmentError?.message ?? null}
                      at={assignmentError?.span ?? null}
                      autocomplete="assignment"
                      ask={askAt?.({ step: step.id })}
                    />
                  </Locked>
                  {#if !readOnly}
                    <CrossButton
                      removes
                      label="Remove assignment"
                      onclick={() => removeAssignment(i)}
                    />
                  {/if}
                </div>
              {/each}
              {#if !readOnly}
                <button
                  type="button"
                  class="add-small"
                  onclick={() => step.assignments.push({ target: '', expr: '' })}
                  >+ assignment</button
                >
              {/if}
            </div>
          {:else if step.type === 'code'}
            <Field required label="body">
              <ValidatedField
                multiline
                rows={6}
                placeholder={'let n = status; n += 1; msg = `status=${n}`;'}
                bind:value={step.body}
                errors={stepErrorMessages}
                warnings={stepWarningMessages}
                forced={placedIn('body')?.message ?? null}
                at={placedIn('body')?.span ?? null}
                autocomplete="code"
                ask={askAt?.({ step: step.id })}
              />
            </Field>
          {:else if step.type === 'drop'}
            <Field optional label="drop when this is true" help="Leave it blank to drop nothing.">
              <ValidatedField
                placeholder="e.g. status == 500"
                bind:value={step.condition}
                errors={stepErrorMessages}
                warnings={stepWarningMessages}
                forced={placedIn('condition')?.message ?? null}
                at={placedIn('condition')?.span ?? null}
                autocomplete="condition"
                ask={askAt?.({ step: step.id })}
                wrap
              />
            </Field>
          {:else if step.type === 'remove'}
            <RemoveFields
              bind:fields={step.fields}
              record={recordBefore && (() => recordBefore(step))}
              {readOnly}
            />
          {:else if step.type === 'rename'}
            <div class="rows">
              <div class="rows-label"><span class="field-name">pairs</span></div>
              {#each step.pairs as _, i}
                <div class="row-pair">
                  <Locked>
                    <ValidatedField
                      placeholder="from"
                      bind:value={step.pairs[i].from}
                      errors={stepErrorMessages}
                      warnings={stepWarningMessages}
                    />
                  </Locked>
                  <span class="eq">→︎</span>
                  <Locked>
                    <ValidatedField
                      placeholder="to"
                      bind:value={step.pairs[i].to}
                      schemaPaths
                      errors={stepErrorMessages}
                      warnings={stepWarningMessages}
                    />
                  </Locked>
                  {#if !readOnly}
                    <CrossButton
                      removes
                      label="Remove pair"
                      onclick={() => step.pairs.splice(i, 1)}
                    />
                  {/if}
                </div>
              {/each}
              {#if !readOnly}
                <button
                  type="button"
                  class="add-small"
                  onclick={() => step.pairs.push({ from: '', to: '' })}>+ pair</button
                >
              {/if}
            </div>
          {:else if step.type === 'parser'}
            {@const ps = step}
            {@const parserKind = step.kind}
            {@const isCsv = parserKind.type === 'csv'}
            {@const isGrok = parserKind.type === 'grok'}
            <Field label="format">
              <select
                value={step.kind.type}
                onchange={(e) => {
                  const t = (e.target as HTMLSelectElement).value;
                  ps.kind =
                    t === 'json'
                      ? { type: 'json' }
                      : t === 'csv'
                        ? { type: 'csv', delimiter: ',' }
                        : t === 'keyValue'
                          ? { type: 'keyValue', pairSep: ' ', kvSep: '=', quote: '"' }
                          : { type: 'grok', patterns: [], customPatterns: [] };
                  // A `skip` describes a CSV column or a key-value key. Left behind on any other format it would be
                  // sent on the next save and refused by the loader, with the row it came from no longer on screen to
                  // correct.
                  if (t !== 'csv' && t !== 'keyValue')
                    ps.declared = ps.declared.filter((f) => f.ty.kind !== 'skip');
                }}
              >
                {#each Object.entries(PARSER_FORMAT_NAMES) as [type, name] (type)}
                  <option value={type}>{name}</option>
                {/each}
              </select>
            </Field>

            {#if step.kind.type === 'csv'}
              {@const csvKind = step.kind}
              <Nested>
                <Field required label="delimiter">
                  <SeparatorInput bind:value={csvKind.delimiter} />
                </Field>
              </Nested>
            {:else if step.kind.type === 'keyValue'}
              <Nested>
                <div class="kind-fields">
                  <Field required label="pair separator">
                    <SeparatorInput bind:value={step.kind.pairSep} />
                  </Field>
                  <Field required label="key/value separator">
                    <SeparatorInput bind:value={step.kind.kvSep} />
                  </Field>
                </div>
              </Nested>
            {:else if step.kind.type === 'grok'}
              {@const grokKind = step.kind}
              <Nested>
                <div class="rows">
                  <div class="rows-label"><span class="field-name">patterns</span></div>
                  {#each grokKind.patterns as _, i}
                    <div class="row-pair">
                      <Locked>
                        <ValidatedField
                          placeholder={'%{IP:client} %{WORD:action}'}
                          bind:value={grokKind.patterns[i]}
                          autocomplete="grok"
                          grokNamed={sharedGrokSuggestions(grokPatterns)}
                          wrap
                        />
                      </Locked>
                      {#if !readOnly}
                        <CrossButton
                          removes
                          label="Remove pattern"
                          onclick={() => grokKind.patterns.splice(i, 1)}
                        />
                      {/if}
                    </div>
                  {/each}
                  {#if !readOnly}
                    <button
                      type="button"
                      class="add-small"
                      onclick={() => grokKind.patterns.push('')}>+ pattern</button
                    >
                  {/if}
                </div>
              </Nested>
            {/if}

            <div class="rows">
              <div class="rows-label">
                <span class="field-name"
                  >{isCsv ? 'columns' : isGrok ? 'fields' : 'declared fields'}
                  {#if isCsv}
                    <Help label="columns">
                      One row per column, in the record's order. To leave a column out, set its type
                      to skip; removing it would shift every column after it.
                    </Help>
                  {:else if !isGrok}
                    <Help label="declared fields">
                      Declare a field to read it by name in a later step. Keys you do not declare
                      still pass through to the output.{#if parserKind.type === 'keyValue'}
                        A key declared with type skip makes no field.{/if}
                    </Help>
                  {/if}</span
                >
              </div>
              {#if isGrok}
                {#each ps.declared as field (field.name)}
                  <FieldRow
                    bind:ty={() => field.ty, (ty) => setType(ps, field.name, ty)}
                    groups={declaredTypeGroups(false)}
                    disabled={readOnly}
                    label={field.name}
                    fix={stepFixes.find((f) => f.name === field.name)}
                  >
                    {#snippet name()}
                      <span class="derived-name ellipsis" title="from the pattern"
                        >{field.name}</span
                      >
                    {/snippet}
                  </FieldRow>
                {/each}
              {/if}
              {#each isGrok ? [] : ps.declared as field, i (field)}
                <div class="glide-row" animate:glideTo>
                  {#snippet fieldActions()}
                    {#if isCsv}
                      <Button
                        type="button"
                        class="pick"
                        disabled={i === 0 ? 'This step is already first.' : ''}
                        onclick={() => moveDeclared(ps.declared, i, -1)}>Move up</Button
                      >
                      <Button
                        type="button"
                        class="pick"
                        disabled={i === ps.declared.length - 1 ? 'This step is already last.' : ''}
                        onclick={() => moveDeclared(ps.declared, i, 1)}>Move down</Button
                      >
                      <button
                        type="button"
                        class="pick"
                        onclick={() => ps.declared.splice(i, 0, newField())}
                        >Add column above</button
                      >
                    {/if}
                    <button
                      type="button"
                      class="pick remove"
                      onclick={() => ps.declared.splice(i, 1)}>Delete</button
                    >
                  {/snippet}
                  {#snippet objectFields()}
                    {@const objTy = field.ty}
                    {#if objTy.kind === 'object' || objTy.kind === 'arrayOfObjects'}
                      {#each objTy.fields as sub, j (sub)}
                        {#snippet subActions()}
                          <button
                            type="button"
                            class="pick remove"
                            onclick={() => objTy.fields.splice(j, 1)}>Delete</button
                          >
                        {/snippet}
                        <FieldRow
                          bind:ty={
                            () => ({ kind: 'named', name: sub.ty }),
                            (t) => {
                              if (t.kind === 'named') sub.ty = t.name;
                            }
                          }
                          groups={OBJECT_FIELD_TYPE_GROUPS}
                          disabled={readOnly}
                          label={sub.name || 'object field'}
                          actions={subActions}
                        >
                          {#snippet name()}
                            <input
                              disabled={readOnly}
                              type="text"
                              placeholder="name"
                              aria-label="object field name"
                              bind:value={sub.name}
                            />
                          {/snippet}
                        </FieldRow>
                      {/each}
                      {#if !readOnly}
                        <button
                          type="button"
                          class="add-small"
                          onclick={() => objTy.fields.push({ name: '', ty: 'str' })}>+ field</button
                        >
                      {/if}
                      {#if objTy.kind === 'object'}
                        <label class="inline rows-label">
                          <Toggle disabled={readOnly} bind:checked={objTy.open} ariaLabel="open" />
                          <span class="field-name">
                            open
                            <Help label="open">
                              Closed, the object holds only the fields above and the parse drops
                              every other key. Open, the other keys stay in the output.
                            </Help>
                          </span>
                        </label>
                      {/if}
                    {/if}
                  {/snippet}
                  <FieldRow
                    bind:ty={ps.declared[i].ty}
                    groups={declaredTypeGroups(isCsv || parserKind.type === 'keyValue')}
                    fix={stepFixes.find((f) => f.name === field.name)}
                    number={isCsv ? i + 1 : undefined}
                    disabled={readOnly}
                    label={field.name || (isCsv ? 'column' : 'field')}
                    actions={fieldActions}
                    nested={field.ty.kind === 'object' || field.ty.kind === 'arrayOfObjects'
                      ? objectFields
                      : undefined}
                  >
                    {#snippet name()}
                      <Locked>
                        <ValidatedField
                          placeholder="name"
                          bind:value={ps.declared[i].name}
                          errors={stepErrorMessages}
                          warnings={stepWarningMessages}
                        />
                      </Locked>
                    {/snippet}
                  </FieldRow>
                </div>
              {/each}
              {#if !readOnly && !isGrok}
                <div class="adds">
                  <button
                    type="button"
                    class="add-small"
                    onclick={() => ps.declared.push(newField())}
                    >+ {isCsv ? 'column' : 'field'}</button
                  >
                  <!-- Only a dynamic parser's fields come from what it reads (docs/gui-design.md, "The workspace"):
                       CSV's are its columns and grok's its captures, which the step already names. -->
                  {#if !isCsv}
                    <button
                      type="button"
                      class="add-small"
                      class:on={suggesting}
                      onclick={() => onPropose(ps)}>Suggest fields</button
                    >
                  {/if}
                </div>
              {/if}
            </div>

            {#if suggesting && proposal}
              {@render suggestions(ps, proposal)}
            {/if}

            <Advanced values={advancedValues(ps)} errors={advancedErrors(ps)}>
              <Field required label="input field">
                <ValidatedField
                  bind:value={ps.input}
                  errors={stepErrorMessages}
                  warnings={stepWarningMessages}
                />
              </Field>
              <Field
                required
                label="write into"
                help="The object the parsed fields go under, such as app. Leave it as $ to put them at the top level of the record."
              >
                <ValidatedField
                  bind:value={ps.into}
                  errors={stepErrorMessages}
                  warnings={stepWarningMessages}
                />
              </Field>
              <Field optional label="filter">
                <ValidatedField
                  placeholder="true"
                  bind:value={ps.filter}
                  errors={stepErrorMessages}
                  warnings={stepWarningMessages}
                  autocomplete="condition"
                  ask={askAt?.({ step: step.id })}
                  wrap
                />
              </Field>
              {#if parserKind.type === 'grok'}
                {@const grokKind = parserKind}
                <Collapsible bind:open={patternDefinitionsOpen}>
                  {#snippet summary()}
                    pattern definitions
                  {/snippet}
                  {#snippet actions()}
                    <Help label="pattern definitions">
                      Your own named patterns, for when no built-in grok pattern fits. A pattern
                      uses one as <code>%{'{'}NAME{'}'}</code>.
                    </Help>
                  {/snippet}
                  {#each grokKind.customPatterns as def, i}
                    <details class="definition" open={i === 0}>
                      <summary>
                        <span class="def-name">{def.name || 'unnamed'}</span>
                        <span class="def-brings">{bringsOf(def.pattern)}</span>
                      </summary>
                      <div class="definition-body">
                        <div class="row-pair">
                          <input
                            disabled={readOnly}
                            type="text"
                            placeholder="NAME"
                            aria-label="definition name"
                            bind:value={grokKind.customPatterns[i].name}
                          />
                          {#if !readOnly}
                            <CrossButton
                              removes
                              label="Remove pattern definition"
                              onclick={() => grokKind.customPatterns.splice(i, 1)}
                            />
                          {/if}
                        </div>
                        <Locked>
                          <ValidatedField
                            placeholder={'%{WORD:vendor},%{GREEDYDATA:rest}'}
                            ariaLabel={(def.name || 'unnamed') + ' pattern'}
                            bind:value={grokKind.customPatterns[i].pattern}
                            autocomplete="grok"
                            grokNamed={sharedGrokSuggestions(grokPatterns)}
                            wrap
                          />
                        </Locked>
                      </div>
                    </details>
                  {/each}
                  {#if !readOnly}
                    <button
                      type="button"
                      class="add-small"
                      onclick={() => grokKind.customPatterns.push({ name: '', pattern: '' })}
                      >+ pattern definition</button
                    >
                  {/if}
                </Collapsible>
              {/if}
              {#if parserKind.type === 'keyValue'}
                {@const kvKind = parserKind}
                <Field
                  optional
                  label="quote char"
                  help="Wraps a value that contains the pair separator: it runs from this character to the next one. Leave it empty if values are never quoted."
                >
                  <input type="text" maxlength="1" bind:value={kvKind.quote} />
                </Field>
                <label class="inline">
                  <Toggle
                    disabled={readOnly}
                    bind:checked={
                      () => kvKind.nextKey !== false,
                      (on) => {
                        if (on) delete kvKind.nextKey;
                        else kvKind.nextKey = false;
                      }
                    }
                    ariaLabel="values run to the next key"
                  />
                  <span class="field-name">
                    values run to the next key
                    <Help label="values run to the next key">
                      On by default, <code>level=info debug x=1</code> produces<br />
                      <code>{'{'}"level": "info debug", "x": "1"{'}'}</code>.<br />
                      Off, it produces<br />
                      <code>{'{'}"level": "info", "debug": "true", "x": "1"{'}'}</code>.
                    </Help>
                  </span>
                </label>
              {/if}
              <label class="inline">
                <Toggle
                  disabled={readOnly}
                  bind:checked={() => splitsDots(parserKind), (on) => setSplitDots(parserKind, on)}
                  ariaLabel="split keys at dots"
                />
                <span class="field-name">
                  split keys at dots
                  <Help label="split keys at dots">
                    {#if parserKind.type === 'json'}
                      Off by default for JSON: the key <code>geo.city</code> is one key,
                      <code>{'{'}"geo.city": …{'}'}</code>. On, it splits into a path,
                      <code>{'{'}"geo": {'{'}"city": …{'}'}{'}'}</code>.
                    {:else if parserKind.type === 'csv'}
                      On by default for CSV: the column <code>src.ip</code> becomes
                      <code>src: {'{'}ip: …{'}'}</code>. Off, <code>src.ip</code> is one key.
                    {:else if parserKind.type === 'keyValue'}
                      On by default for Key/value: <code>a.b=1</code> becomes
                      <code>a: {'{'}b: "1"{'}'}</code>, its only way to nest. Off,
                      <code>a.b</code> is one key.
                    {:else}
                      On by default for grok: <code>%{'{'}IP:src.ip{'}'}</code> becomes
                      <code>src: {'{'}ip: …{'}'}</code>. Off, <code>src.ip</code> is one key.
                    {/if}
                  </Help>
                </span>
              </label>
              {#if parserKind.type === 'csv' || parserKind.type === 'keyValue'}
                {@const rebuilding = parserKind}
                {@const skipped = ps.declared.filter((f) => f.ty.kind === 'skip').length}
                <label class="inline">
                  <Toggle
                    disabled={readOnly}
                    bind:checked={
                      () => rebuilding.rebuild === true,
                      (on) => {
                        if (on) rebuilding.rebuild = true;
                        else delete rebuilding.rebuild;
                      }
                    }
                    ariaLabel="rebuild the line"
                  />
                  <span class="field-name">
                    rebuild the line
                    <Help label="rebuild the line">
                      {#if isCsv}
                        Rebuilds the field it reads from the columns above, in their order, with
                        each skipped column left empty, so every column after it keeps its place.
                        With no column skipped, the line is unchanged.
                      {:else}
                        Rebuilds the field it reads from the fields above, in their order, with each
                        skipped field left out. With no field skipped, the line is unchanged.
                      {/if}
                    </Help>
                  </span>
                  {#if rebuilding.rebuild}
                    <span class="note"
                      >{skipped} of {ps.declared.length}
                      {isCsv ? 'columns left empty' : 'fields left out'}</span
                    >
                  {/if}
                </label>
              {/if}
            </Advanced>
          {:else if step.type === 'lookup'}
            {@const columns = knownColumns(step.table)}
            {@const isMmdb = tableOf(step.table)?.type === 'mmdb'}
            <Field required label="input field">
              <ValidatedField
                bind:value={step.input}
                errors={stepErrorMessages}
                warnings={stepWarningMessages}
              />
            </Field>

            <Field
              label="lookup table"
              note={lookupTables.length === 0
                ? 'No lookup tables yet — add one on the Lookup Tables page.'
                : undefined}
            >
              <select
                value={step.table}
                class:field-error={step.table !== '' && !tableOf(step.table)}
                onchange={(e) => {
                  step.table = (e.target as HTMLSelectElement).value;
                  if (tableOf(step.table)?.type === 'mmdb') {
                    step.matchKind = 'cidr';
                    step.keyColumn = '';
                  }
                }}
              >
                <option value="">(choose a table)</option>
                {#if step.table !== '' && !tableOf(step.table)}
                  <option value={step.table}>{step.table} (unknown table!)</option>
                {/if}
                {#each lookupTables as t}
                  <option value={t.id}>{t.id} ({t.type})</option>
                {/each}
              </select>
            </Field>

            <Field label="match kind">
              <select bind:value={step.matchKind} disabled={isMmdb}>
                {#each MATCH_KINDS as k}
                  <option value={k}>{k}</option>
                {/each}
              </select>
            </Field>
            {#if !isMmdb}
              <Field label="match effort">
                <select bind:value={step.multiplicity}>
                  {#each MULTIPLICITIES as m}
                    <option value={m}>{MULTIPLICITY_LABELS[m]}</option>
                  {/each}
                </select>
              </Field>

              {#if columns}
                <Field label="key / match column">
                  <select
                    bind:value={step.keyColumn}
                    class:field-error={step.keyColumn !== '' && !columns.includes(step.keyColumn)}
                  >
                    <option value="">(choose a column)</option>
                    {#if step.keyColumn !== '' && !columns.includes(step.keyColumn)}
                      <option value={step.keyColumn}>{step.keyColumn} (not in this file!)</option>
                    {/if}
                    {#each columns as h}
                      <option value={h}>{h}</option>
                    {/each}
                  </select>
                </Field>
              {:else}
                <Field required label="key / match column">
                  <input type="text" bind:value={step.keyColumn} />
                </Field>
              {/if}
            {/if}

            {#if columns && !isMmdb}
              <div class="rows">
                <div class="rows-label">
                  <span class="field-name"
                    >enrichment columns
                    <Help label="enrichment columns">
                      On a match, each column not typed <em>skip</em> is written onto the row as its output
                      field. On a miss, the field gets its default on miss; a blank default is null.
                    </Help></span
                  >
                </div>
                <div class="output-header">
                  <span>column</span>
                  <span>output field</span>
                  <span>type</span>
                  <span>default on miss</span>
                </div>
                {#each gridColumns(columns, step.keyColumn, step.outputs) as h, ci (ci)}
                  {@const existing = step.outputs.find((o) => o.source === h)}
                  {@const isKey = h === step.keyColumn}
                  {@const missing = !columns.includes(h)}
                  <div class="output-row" class:skipped={!existing}>
                    <span class="output-col-name" class:field-error={missing}
                      >{h}{#if missing}&nbsp;(not in this file!){/if}{#if isKey}<span
                          class="key-tag uppercase-label">key</span
                        >{/if}</span
                    >
                    {#if existing}
                      <Locked>
                        <ValidatedField
                          placeholder="output field name"
                          schemaPaths
                          bind:value={existing.field}
                          errors={stepErrorMessages}
                          warnings={stepWarningMessages}
                        />
                      </Locked>
                    {:else}
                      <input type="text" placeholder={h} disabled />
                    {/if}
                    <TypePicker
                      value={existing ? typeKey(existing.ty) : 'skip'}
                      groups={lookupTypeGroups(true)}
                      disabled={readOnly}
                      ariaLabel={`${h} type`}
                      onpick={(key) => setColumnType(step.outputs, h, key)}
                    />
                    {#if existing && !isKey}
                      <input
                        disabled={readOnly}
                        type="text"
                        placeholder="null"
                        bind:value={existing.default}
                      />
                    {:else}
                      <span></span>
                    {/if}
                    {#if existing && existing.ty.kind === 'datetime'}
                      {@const dt = existing.ty}
                      <div class="fmt-row">
                        <DatetimeFormat bind:format={dt.format} disabled={readOnly} />
                      </div>
                    {/if}
                  </div>
                {/each}
              </div>
            {:else}
              <div class="rows">
                <div class="rows-label">
                  <span class="field-name"
                    >outputs
                    <Help label="outputs">
                      {#if isMmdb}
                        On a match, each dotted path into the MMDB record, such as
                        <code>country.iso_code</code>, is written onto the row as its output field.
                      {:else}
                        On a match, each table column is written onto the row as its output field.
                      {/if}
                      On a miss, the field gets its default; a blank default is null.
                    </Help></span
                  >
                </div>
                {#each step.outputs as o, i}
                  <div class="row-pair">
                    {#if columns}
                      <select
                        disabled={readOnly}
                        aria-label="path"
                        class:field-error={o.source !== '' && !columns.includes(o.source)}
                        bind:value={step.outputs[i].source}
                      >
                        <option value="">(choose a path)</option>
                        {#if o.source !== '' && !columns.includes(o.source)}
                          <option value={o.source}>{o.source} (not in this file!)</option>
                        {/if}
                        {#each columns as p (p)}
                          <option value={p}>{p}</option>
                        {/each}
                      </select>
                    {:else}
                      <input
                        disabled={readOnly}
                        type="text"
                        placeholder={isMmdb ? 'country.iso_code' : 'column name'}
                        bind:value={step.outputs[i].source}
                      />
                    {/if}
                    <span class="eq">→︎</span>
                    <Locked>
                      <ValidatedField
                        placeholder="field name"
                        bind:value={step.outputs[i].field}
                        errors={stepErrorMessages}
                        warnings={stepWarningMessages}
                      />
                    </Locked>
                    <TypePicker
                      value={typeKey(o.ty)}
                      groups={lookupTypeGroups(false)}
                      disabled={readOnly}
                      ariaLabel={`${o.field || 'output'} type`}
                      onpick={(key) => (o.ty = outputTyped(o.ty, key))}
                    />
                    <input
                      disabled={readOnly}
                      type="text"
                      placeholder="default on miss (blank = null)"
                      bind:value={step.outputs[i].default}
                    />
                    {#if !readOnly}
                      <CrossButton
                        removes
                        label="Remove output"
                        onclick={() => step.outputs.splice(i, 1)}
                      />
                    {/if}
                  </div>
                  {#if o.ty.kind === 'datetime'}
                    {@const dt = o.ty}
                    <div class="fmt-row">
                      <DatetimeFormat bind:format={dt.format} disabled={readOnly} />
                    </div>
                  {/if}
                {/each}
                {#if !readOnly}
                  <button
                    type="button"
                    class="add-small"
                    onclick={() =>
                      step.outputs.push({ source: '', field: '', default: '', ty: STR_OUTPUT })}
                    >+ output</button
                  >
                {/if}
              </div>
            {/if}
          {:else if step.type === 'call'}
            <Field
              label="pipeline to inline here"
              note={pipelineIds.length === 0
                ? 'No other pipelines to call yet — create one on the Pipelines page first.'
                : undefined}
            >
              <select bind:value={step.pipeline}>
                <option value="">(choose a pipeline)</option>
                {#each pipelineIds as p}
                  <option value={p}
                    >{pipelineNames[p] || p}{sharedPipelineIds.has(p)
                      ? ' \u2014 shared'
                      : ''}</option
                  >
                {/each}
              </select>
            </Field>
          {:else if step.type === 'unroll'}
            <Field required label="array field to unroll">
              <input type="text" bind:value={step.field} />
            </Field>
            <label class="inline">
              <Toggle
                disabled={readOnly}
                bind:checked={step.keepParentFields}
                ariaLabel="keep the parent record's fields on every element"
              />
              <span class="field-name">
                keep the parent record's fields on every element
                <Help label="keep the parent record's fields">
                  On, every other field, <code>_raw</code> included, is copied onto each row the array
                  fans out into, so memory grows with the square of the array's length.
                </Help>
              </span>
            </label>
          {/if}
        {/if}
      </div>
    {/if}
    {@render stepErrorList()}
  </div>
{/if}

<style>
  /* A card lays itself out by its own width: the divider sets how wide the
     steps are, and every if step narrows its branches further. The control
     box is set once here, for every control in the card and the More menu's
     chip, which ChipPicker draws. */
  /* At rest a step is its surface alone: `--field` on the panel draws it.
     Open, it takes its border and the accent rail down its leading edge. */
  /* The step being dragged is lifted out of its list, and the gap where it would land opens to the height of its head. */
  .card.carried {
    display: none;
  }

  .card {
    border: 1px solid transparent;
    border-radius: var(--radius-card);
    /* The card's surface, which the head's floating controls fade in from. */
    --card-surface: var(--field);
    background: var(--card-surface);
    container: step / inline-size;
    --control-width: 1.5rem;
    --control-height: 1.5rem;
  }

  /* `:where` keeps this below an error's edge and a comment's border, which
     outrank being open. */
  .card:where(.open) {
    border-color: var(--border);
    box-shadow: inset 3px 0 0 var(--accent);
  }

  /* An if step holds steps, so it is their panel. */
  .if-card {
    border-color: var(--border);
    --card-surface: var(--panel);
  }

  /* An error turns the card's leading edge --error. This rule comes after
     .if-card so it wins that edge. */
  .has-error {
    border-left: 3px solid var(--error);
  }

  .comment-card {
    --card-surface: var(--comment-bg);
    border-style: dashed;
    border-color: var(--comment-border);
  }

  /* Skipped by the compiler entirely (`FunctionKind`, disabled), so its
     glyph, summary and body read the same way a disabled button does --
     present, but visibly not in play -- without needing the card open to
     see the toggle that says so. */
  .step-disabled {
    opacity: 0.55;
  }

  /* The step the records are paused after: the pause chip's accent. */
  .paused-at {
    --card-surface: color-mix(in oklab, var(--accent) 10%, var(--field));
  }
  .paused-at:not(.has-error) {
    border-color: color-mix(in srgb, var(--accent) 60%, var(--border));
  }
  .comment-card.paused-at {
    --card-surface: color-mix(in oklab, var(--accent) 10%, var(--comment-bg));
  }

  /* Steps the paused records have not been through yet. A disabled one is dimmed already. */
  .not-run:not(.step-disabled) {
    opacity: 0.55;
  }

  .card-head {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    padding: 0.5rem 0.7rem;
  }

  /* The whole head but its controls opens the step: the expander reaches out
     over the head's padding and the gap before the controls, and pads its
     content back in. */
  .expander {
    display: flex;
    align-items: center;
    align-self: stretch;
    gap: 0.5rem;
    flex: 1;
    min-width: 0;
    margin: -0.5rem -0.5rem -0.5rem -0.7rem;
    padding: 0.5rem 0.5rem 0.5rem 0.7rem;
    background: none;
    border: none;
    text-align: left;
    font: inherit;
    color: inherit;
    cursor: pointer;
  }

  .condition {
    display: flex;
    flex: 1;
    min-width: 0;
  }

  /* An if step's condition takes a row of its own under its badge and controls, as another step's fields do. */
  .if-head {
    flex-wrap: wrap;
  }

  .if-head .condition {
    order: 1;
    flex-basis: 100%;
  }

  .if-head .controls {
    margin-left: auto;
  }

  .more {
    display: none;
  }

  /* Five controls take 7.5rem and never shrink, and the summary needs room
     beside them. At 18.75rem and under, ◎ stays out and the rest fold into
     the More menu, the badge shows its glyph and keeps its name only for a
     screen reader. In
     rem, so the fold moves with the reader's text size, as the controls do. */
  @container step (max-width: 18.75rem) {
    .controls .fold {
      display: none;
    }

    .more {
      display: block;
    }

    .type-name {
      position: absolute;
      width: 1px;
      height: 1px;
      overflow: hidden;
      clip-path: inset(50%);
      white-space: nowrap;
    }
  }

  .type-badge {
    display: inline-flex;
    align-items: center;
    gap: 0.3em;
    flex-shrink: 0;
  }

  .type-badge :global(svg) {
    height: 1.15em;
    width: auto;
  }

  .comment-badge {
    color: var(--comment-ink);
  }

  .comment-card .summary {
    font-family: inherit;
    color: var(--comment-ink);
    font-style: italic;
  }

  /* What the step did to the records shown, each a filter to those records. */
  .counts {
    display: flex;
    flex: none;
  }

  .count {
    flex: none;
    padding: 0 0.3rem;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .count.failed {
    color: var(--error);
    font-weight: 600;
  }

  /* Dimmed as the Routes page dims a route's condition, so where the step runs reads apart from what it does. */
  .step-filter {
    color: var(--dim);
  }

  /* A long filter is cut short at 40% of the line, so the line still shows what the step does; the whole filter
     shows on hover. */
  .filter-text {
    display: inline-block;
    max-width: 40%;
    vertical-align: bottom;
  }

  .summary {
    flex: 1;
    font-family: var(--mono);
    font-size: var(--text-label);
    color: var(--ink);
  }

  /* Each control's box is the 24px target, so the boxes touch and the glyphs keep their spacing without a gap. */
  .controls {
    display: flex;
    gap: 0;
    flex-shrink: 0;
  }

  /* Controls arrive when wanted: on the head's hover or keyboard focus,
     while the step is open, and while their menu is open; dimming and the
     pause chip show a lit one. On the head, so a step in an if does not wake
     the if's.
     Where nothing hovers they stay, since the More menu only takes their
     place when the card is narrow. A closed step's summary runs the head's
     whole width, and its controls arrive over the summary's end, fading in
     from the card's surface, so they cost the summary nothing while they are
     away. An if's head keeps them in line, since its condition is a field. */
  @media (hover: hover) {
    .card:not(.open)
      > .card-head:not(:hover, :has(:focus-visible, [aria-expanded='true']))
      > .controls {
      opacity: 0;
      pointer-events: none;
    }

    .card:not(.open, .if-card) > .card-head {
      position: relative;
    }

    /* The counts step aside for the controls, rather than sit under them. */
    .card:not(.open, .if-card)
      > .card-head:is(:hover, :has(:focus-visible, [aria-expanded='true']))
      > .counts {
      margin-right: 8.7rem;
    }

    .card:not(.open, .if-card) > .card-head > .controls {
      position: absolute;
      right: 0.7rem;
      padding-left: 1.5rem;
      background: linear-gradient(to right, transparent, var(--card-surface) 1.2rem);
    }
  }

  /* A fixed box, centered on its glyph: "◎︎" and "●︎" are not the same
     width in the font, and a box sized to its glyph shifts the row when
     this one toggles. */
  .controls button {
    width: var(--control-width);
    height: var(--control-height);
    padding: 0;
    font-size: var(--text-note);
  }

  /* A drawn glyph centers on its box; a text glyph's ink sits lower in its line. */
  .controls :global(svg) {
    transform: translateY(0.1em);
  }

  /* Not the color alone: a backdrop marks it on. */
  .controls button.active {
    color: var(--ink);
    background: color-mix(in srgb, var(--ink) 10%, transparent);
    font-weight: 600;
  }

  .remove {
    color: var(--error);
    border-color: var(--error);
  }

  /* A tinted band, not a card-filling wash: it reads as "this step says
     something" without drowning the badge and summary above it in color. */
  /* Inset in the card's own padding, so it lines up with the fields above. */
  .step-errors {
    display: flex;
    flex-direction: column;
    gap: 0.4rem;
    margin: 0 0.7rem 0.7rem;
    padding: 0.55rem 0.7rem;
    border-radius: var(--radius);
  }

  .step-error-msg {
    display: flex;
    gap: 0.5rem;
    align-items: flex-start;
    font-size: var(--text-note);
    line-height: 1.45;
  }

  .step-error-msg :global(.state-mark) {
    margin-top: 0.1rem;
  }

  .body {
    padding: 0 0.7rem 0.7rem;
    display: flex;
    flex-direction: column;
    gap: 0.55rem;
  }

  label {
    display: flex;
    flex-direction: column;
    gap: 0.2rem;
    font-size: var(--text-label);
    color: var(--dim);
  }

  .inline {
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 0.4rem;
  }

  /* The label register: the field's name, and the `?` that belongs to it. */
  .field-name {
    display: flex;
    align-items: center;
    font-weight: 600;
  }

  /* The note register: one line stating what a field takes. Weight 400 --
     a sentence, not a second label -- and dim, since a note may stand
     outside a dim-colored label (a rows-label's own caption). */
  .note {
    font-size: var(--text-note);
    font-weight: 400;
    color: var(--dim);
    line-height: 1.4;
  }

  input[type='text'],
  select,
  textarea {
    font-family: var(--mono);
  }

  textarea {
    resize: vertical;
  }

  select.field-error {
    border-color: var(--error);
    color: var(--error);
  }

  .kind-fields {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
    gap: 0.6rem;
  }

  /* A `.glide-row` is a declared field and what sits under it, one box, so they glide together when a column
     moves; it spaces them as the rows are spaced. */
  .rows,
  .glide-row {
    display: flex;
    flex-direction: column;
    gap: 0.35rem;
  }

  .rows-label {
    font-size: var(--text-note);
    color: var(--dim);
  }

  .row-pair {
    display: flex;
    align-items: center;
    gap: 0.4rem;
  }

  /* Free to shrink, so a row fits the card an if step's branch gives it. */
  .row-pair input {
    flex: 1;
    min-width: 0;
  }

  /* A type picker takes the type column a declared field's row gives it (FieldRow), not the whole row. */
  .row-pair > :global(.type-picker) {
    flex: 0 1 8.2rem;
  }

  /* An assignment's target is almost always shorter than its expression, so
     it stops growing at 220px of a wide row and the expression (flex: 1 via
     ValidatedField's .field-wrap) takes the rest. A narrow row splits evenly:
     a 220px basis would leave the expression nothing. */
  .row-pair .target-field {
    display: flex;
    flex: 1 1 0;
    max-width: 220px;
    min-width: 0;
  }

  /* A grok field's name follows the pattern, so it is shown rather than typed. */
  .derived-name {
    flex: 1;
    font-family: var(--mono);
    font-size: 0.8rem;
    padding: 0.3rem 0.4rem;
    border: 1px dashed var(--border);
    border-radius: var(--radius);
  }

  .definition {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    background: var(--bg);
  }

  .definition summary {
    cursor: pointer;
    padding: 0.3rem 0.45rem;
    display: flex;
    gap: 0.45rem;
    align-items: baseline;
  }

  .def-name {
    font-family: var(--mono);
    font-size: 0.78rem;
  }

  .def-brings {
    color: var(--dim);
    font-size: 0.72rem;
  }

  .definition-body {
    display: flex;
    flex-direction: column;
    gap: 0.3rem;
    padding: 0 0.45rem 0.45rem;
  }

  .output-header,
  .output-row {
    display: grid;
    grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) minmax(0, max-content) minmax(0, 1fr);
    align-items: center;
    gap: 0.5rem;
  }

  /* A skipped column keeps its row, dimmed, so setting a type brings it back where it was. */
  .output-row.skipped .output-col-name,
  .output-row.skipped input {
    opacity: 0.55;
  }

  /* Body face, though it sits inside the mono column name: it labels the
     value, it is not part of it. */
  .key-tag {
    margin-left: 0.35rem;
    font-family: var(--font-body);
  }

  /* A datetime's format folds out under its row, so the grid keeps its columns. */
  .fmt-row {
    grid-column: 2 / -1;
  }

  .output-header {
    font-size: var(--text-micro);
    color: var(--dim);
  }

  .output-row input[type='text'] {
    width: 100%;
    box-sizing: border-box;
  }

  /* Its column can be narrower than the name, so a long one wraps in place. */
  .output-col-name {
    font-family: var(--mono);
    font-size: var(--text-label);
    overflow-wrap: anywhere;
  }

  .output-col-name.field-error {
    color: var(--error);
  }

  .eq {
    color: var(--dim);
    font-size: var(--text-label);
  }

  .adds {
    display: flex;
    gap: 0.5rem;
  }

  .add-small.on {
    background: var(--panel);
  }

  /* Dashed in the accent: what is here is offered, not yet declared. */
  .suggestions {
    border: 1px dashed var(--accent);
    border-radius: var(--radius-card);
    padding: 0.5rem;
    display: flex;
    flex-direction: column;
    gap: 0.35rem;
    background: color-mix(in oklab, var(--accent) 4%, var(--field));
  }

  .suggestions-head {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .suggestions-source {
    flex: 1;
    min-width: 0;
  }

  .suggestions-source strong {
    color: var(--ink);
    font-weight: 600;
  }

  .suggestions-head button {
    white-space: nowrap;
  }

  .suggestion {
    display: flex;
    flex-direction: column;
    gap: 0.35rem;
  }

  .suggestion-fixed {
    display: flex;
    gap: 0.6rem;
    align-items: baseline;
    font-size: var(--text-note);
  }

  .suggestion-note {
    margin: -0.15rem 0 0.1rem 0.2rem;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .suggestion-note.warn {
    color: var(--warn);
  }

  .add-small {
    align-self: flex-start;
    background: transparent;
    color: var(--ink);
    border: 1px dashed var(--dim);
    border-radius: var(--radius);
    padding: 0.2rem 0.55rem;
    font-size: var(--text-note);
    cursor: pointer;
  }

  /* THEN above ELSE, until the if step is wide enough to hold them side by
     side with about 16.5rem apiece: room for a step whose summary still
     reads. `minmax(0, …)` because a plain `1fr` will not shrink below its
     widest step, and it counted that step's summary at full length. */
  .branches {
    display: grid;
    grid-template-columns: minmax(0, 1fr);
    gap: 0.6rem;
    padding: 0 0.5rem 0.5rem;
  }

  @container step (min-width: 36rem) {
    .branches {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }

  .branch {
    min-width: 0;
    border-left: 2px solid var(--border);
    padding-left: 0.5rem;
  }

  .branch-label {
    margin-bottom: 0.35rem;
  }
</style>
