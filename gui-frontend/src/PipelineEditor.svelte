<!--
  One pipeline's builder: loaded from `GET /api/areas/{area}/pipelines/{id}` (blank for
  `id === 'new'`), run in-process against a saved sample through
  `/api/areas/{area}/preview/pipeline`, and saved with `PUT /api/areas/{area}/pipelines/{id}`, which the
  backend validates against the whole bundle.

  The records come from a saved sample, which has a name and is in the branch's history, or from the
  records the leader holds for the person, captured or pasted and not yet saved; the sample menu can
  save those as a sample. The editor opens on the sample named in the URL, else on the records the person
  holds, else on the sample this pipeline last ran over in this browser.
-->
<script lang="ts">
  import { chartRange, lastChartRange } from './map';
  import Button, { BUSY, INCOMPLETE, SAVE_FIRST } from './Button.svelte';
  import StateMark from './StateMark.svelte';
  import InlineError from './InlineError.svelte';
  import { onDestroy, tick, untrack } from 'svelte';
  import PipelineFindings from './PipelineFindings.svelte';
  import Ticked from './Ticked.svelte';
  import { loadExpanded, opening, saveExpanded } from './StepEditor.svelte';
  import { store, stored } from './stored';
  import StepList from './StepList.svelte';
  import Connections from './Connections.svelte';
  import PipelineProduces from './PipelineProduces.svelte';
  import SectionShell from './SectionShell.svelte';
  import JsonEditPage from './JsonEditPage.svelte';
  import Toggle from './Toggle.svelte';
  import SaveBar from './SaveBar.svelte';
  import {
    buildFileConfig,
    stepToDto,
    stepsFromDto,
    parsePipelineDtoJson,
    errorsByStep,
    orderedStepErrors,
    unknownLookupTables,
    truncateSteps,
    flatSteps,
    STEP_LABELS,
    stepsRun,
    parseInputFor,
    stepSummary,
    diffSteps,
    stepName,
    type NumberedStep,
    type Step,
    type StepDiffRow,
    PROPOSED_FORMAT_NAMES,
    newStep,
    takeSchemaTypes,
  } from './pipeline';
  import {
    productionOf,
    proposalRows,
    suggestionsOf,
    type FieldProposal,
    type OpenProposal,
  } from './proposal';
  import { fieldsSettled } from './owedAnswers';
  import { provideUnfinishedRows } from './unfinished.svelte';
  import { provideProducedSchemas } from './producedSchemas.svelte';
  import RemovableChip from './RemovableChip.svelte';
  import { declaredRecord, type Declared } from './recordDiff';
  import {
    sharedConfig,
    getPipeline,
    putPipeline,
    getConfig,
    getConnections,
    listBranches,
    pipelineAt,
    undoChanges,
    currentBranch,
    currentScope,
    MAIN_BRANCH,
    listTests,
    heldChoice,
    heldSession,
    type CaptureStatus,
    type ConnectionsResponse,
    proposeOnboard,
    SHARED_SCOPE,
    previewFailure,
    previewPipeline,
    completions,
    type AskAt,
    type DictionaryOut,
    type Dictionary,
    TAG_FIELD,
    errorText,
    type ApiError,
    errorMessage,
    type GrokPatternDto,
    type SchemaDto,
    type FileConfigDto,
    type SourceDto,
    type LookupTableDto,
    type PipelineDto,
    type Connected,
    type CaptureBatchDto,
    type SampleRecordDto,
    type TestSummary,
    type SaveConflict,
    type PreviewResult,
    type ParserProposal,
    parsersIn,
    putTest,
    type MutationResult,
    type ShownCut,
  } from './api';
  import ChipPicker from './ChipPicker.svelte';
  import Divider from './Divider.svelte';
  import JumpLinks from './JumpLinks.svelte';
  import { setFunctionUsage } from './usage.svelte';
  import { ask } from './Confirm.svelte';
  import { errors, reported, unreported } from './errors.svelte';
  import { Latest } from './latest.svelte';
  import { canonicalJson } from './objectChanges';
  import { Standings } from './standings.svelte';
  import SaveConflictPanel from './SaveConflict.svelte';
  import HeldEdit from './HeldEdit.svelte';
  import { hold, verdictFor, drop, heldFor } from './edits';
  import type { ChangeRow } from './diff';
  import AddSampleDialog from './AddSampleDialog.svelte';
  import LockTestDialog from './LockTestDialog.svelte';
  import { heldCount, heldTable } from './capture';
  import { describeColumn, describedBy } from './columnDescriptions';
  import RecordsPane, { type PauseRun } from './RecordsPane.svelte';
  import { RECOMPUTE_MS } from './FindBox.svelte';
  import SampleMenu from './SampleMenu.svelte';
  import { SampleChoices, recordsOf } from './sampleChoices.svelte';
  import PencilIcon from './PencilIcon.svelte';
  import { freeName } from './ids';
  import {
    announcePipelineNames,
    newPipelineHash,
    withPipeline,
    type Making,
    addressTest,
    type OpenTest,
  } from './nav';
  import { ago, listed } from './time';
  import { editable, mayCapture } from './access';

  let {
    id,
    showJson = false,
    sample = '',
    for: making,
    back,
    test,
    pipelineId,
  }: {
    id: string;
    /** The id this pipeline is saved under. A new one has it before its first save, while `id` is `new`. */
    pipelineId: string;
    showJson?: boolean;
    sample?: string;
    /** What a route being made takes: a new pipeline starts on a sample of it, with the steps proposed from it. */
    for?: Making;
    /** Where Save returns to, told the pipeline saved. */
    back?: string;
    /** A test of this pipeline to open on, along with its `sample`. */
    test?: OpenTest;
  } = $props();

  const readOnly = !editable();

  // Set once this editor is off the screen. A slow answer can still arrive then,
  // and must leave the address and the next editor alone.
  let gone = false;
  onDestroy(() => (gone = true));

  // `pipelineId` once the pipeline is read or saved, and empty before that.
  let loadedId = $state('');
  let pipelineName = $state('New pipeline');
  let steps: Step[] = $state([]);
  /** The schemas its rows are held to, by id (`PipelineDto.produces`). */
  let produces: string[] = $state([]);
  let loading = $state(true);
  let loadFailed = $state(false);

  // -- unsaved-edit protection ------------------------------------------
  //
  // `editSignature` is what's in the editor, name included; `savedSignature`
  // is what the backend last confirmed, set once on load and again on every
  // successful save. The gap between them (`isDirty`) drives the
  // leave-warning and the draft this pipeline is backed up under while that
  // gap is open. `signature` is the narrower half auto-run tracks: the steps
  // the preview is sent, so neither a rename nor typing in a row still being
  // written (`unfinished.svelte.ts`) re-runs it.
  function signatureOf(theSteps: Step[]): string {
    return JSON.stringify(theSteps.map(stepToDto));
  }
  // Produces is added only when it names a schema, so a draft held by a build before Produces still compares.
  function editSignatureOf(name: string, theSteps: Step[], theProduces: string[]): string {
    const produced = theProduces.length > 0 ? '::' + JSON.stringify(theProduces) : '';
    return name + '::' + signatureOf(theSteps) + produced;
  }
  const unfinished = provideUnfinishedRows();
  // What the pipeline produces is what its rows are checked against, so a change to it runs the preview again.
  let signature = $derived(signatureOf(unfinished.hold(steps).steps) + JSON.stringify(produces));
  let editSignature = $derived(editSignatureOf(pipelineName, steps, produces));
  let savedSignature = $state('');
  // What `savedSignature` names, kept whole (not just its signature) so
  // discarding an edit has something to revert to. Cloned in and out: `steps`
  // is mutated in place as the editor is used, and a shared reference would
  // let that mutate the very snapshot discarding is meant to fall back on.
  let savedPipelineName = $state('');
  let savedSteps: Step[] = $state([]);
  let savedProduces: string[] = $state([]);
  // Until the pipeline is read, the editor holds the "New pipeline" default and
  // `savedSignature` is empty, so the default would look like unsaved changes.
  let loaded = $derived(!loading && !loadFailed);
  let isDirty = $derived(loaded && editSignature !== savedSignature);
  // A brand new pipeline that nothing has touched yet is not dirty (its
  // edit and saved signatures already match), but it has never been
  // written either -- an empty pipeline is a real, useful pass-through
  // one, so Save has to reach it without an otherwise unnecessary edit.
  let neverSaved = $derived(!loading && id === 'new' && loadedId === '');

  /** The file this editor holds unsaved work for (`edits.ts`). Derived, because
   * a new pipeline's first save moves `id` from `new` to the id it was saved
   * under. */
  let FILE = $derived(`pipelines/${id}`);
  /** The commit that the saved pipeline was read or written at. Null for a
   * pipeline that does not exist yet. */
  let readAtCommit: string | null = $state(null);
  /** Set when an edit held from an earlier visit was made against a different
   * pipeline than the one just read. */
  let moved: { value: string; rows: ChangeRow[] } | null = $state(null);

  /** What is held, in the two forms a record needs: the steps to put back,
   * and the signature to compare by, in the form `savedSignature` takes. */
  function snapshotFor(name: string, theSteps: Step[], theProduces: string[]) {
    return {
      value: JSON.stringify({ pipelineName: name, steps: theSteps, produces: theProduces }),
      signature: editSignatureOf(name, theSteps, theProduces),
    };
  }

  /** A held draft. A draft held by a build before Produces has none. */
  type Draft = { pipelineName: string; steps: Step[]; produces?: string[] };

  /** Puts `draft` on screen. */
  function show(draft: Draft) {
    pipelineName = draft.pipelineName;
    steps = draft.steps;
    produces = draft.produces ?? [];
  }

  /** Marks `draft` as the saved pipeline, as read or written at `commit`. Edits are compared with it, and Discard goes
   * back to it. "Undo changes" works from `commit`, and does nothing without one. */
  function markSaved(draft: Draft, commit?: string) {
    const draftProduces = draft.produces ?? [];
    savedSignature = editSignatureOf(draft.pipelineName, draft.steps, draftProduces);
    savedPipelineName = draft.pipelineName;
    savedSteps = $state.snapshot(draft.steps);
    savedProduces = [...draftProduces];
    readAtCommit = commit ?? null;
  }

  /** What to do about an edit held from an earlier visit, now that this
   * editor's own read has landed. Restore says nothing: the pipeline is what
   * the edit was made against. Anything else leaves the pipeline on screen and
   * puts the panel up, so the reader chooses against what they can see. */
  function adoptHeld() {
    const verdict = verdictFor(FILE, savedSignature);
    moved = null;
    if (verdict.kind === 'none') return;
    const draft = JSON.parse(verdict.held.value) as Draft;
    if (verdict.kind === 'restore') {
      show(draft);
      return;
    }
    const rows = diffSteps(steps, draft.steps, pipelineNames);
    if (draft.pipelineName !== pipelineName) {
      rows.unshift({
        kind: 'changed',
        summary: `renamed from "${pipelineName}" to "${draft.pipelineName}"`,
      });
    }
    const heldProduces = draft.produces ?? [];
    if (JSON.stringify(heldProduces) !== JSON.stringify(produces)) {
      rows.unshift({
        kind: 'changed',
        summary: `produces ${heldProduces.length > 0 ? heldProduces.join(', ') : 'no schema'}`,
      });
    }
    moved = { value: verdict.held.value, rows };
  }

  // Every other saved pipeline in this scope, and its lookup tables: what a
  // preview sends.
  let ownPipelines: PipelineDto[] = $state([]);
  let ownLookupTables: LookupTableDto[] = $state([]);
  let ownGrokPatterns: GrokPatternDto[] = $state([]);
  let ownSchemas: SchemaDto[] = $state([]);
  // A group runs with `shared/` merged in, so a `call` step may target a
  // shared pipeline and a lookup step read a shared table. The leader merges
  // them into a group's preview itself, so they are offered, never sent.
  let sharedPipelines: PipelineDto[] = $state([]);
  let sharedLookupTables: LookupTableDto[] = $state([]);
  let sharedGrokPatterns: GrokPatternDto[] = $state([]);
  let sharedSchemas: SchemaDto[] = $state([]);
  // What a `call` step may target (a self-call is a cycle).
  let otherPipelines = $derived([...sharedPipelines, ...ownPipelines]);
  let pipelineIds = $derived(otherPipelines.map((p) => p.id));
  let sharedPipelineIds = $derived(new Set(sharedPipelines.map((p) => p.id)));
  let pipelineNames = $derived(Object.fromEntries(otherPipelines.map((p) => [p.id, p.name])));
  let lookupTables = $derived([...sharedLookupTables, ...ownLookupTables]);
  let sharedLookupTableIds = $derived(new Set(sharedLookupTables.map((t) => t.id)));
  let grokPatterns = $derived([...sharedGrokPatterns, ...ownGrokPatterns]);
  let configLoaded = $state(false);
  /** The bundle's read has answered, loaded or not: the preview waits for it. */
  let configRead = $state(false);

  // The trail names a pipeline by what was last saved, here and on a locked
  // test reached from here (`nav.ts`, `trail`).
  $effect(() => {
    if (loading) return;
    announcePipelineNames({ ...pipelineNames, [id]: savedPipelineName });
  });
  // Read on the same branch as the scope's own, so the two halves are one
  // branch's view.
  Promise.all([getConfig(), sharedConfig()])
    .then(([res, shared]) => {
      if (res.config) {
        ownPipelines = res.config.pipelines.filter((p) => p.id !== id);
        ownLookupTables = res.config.lookupTables;
        ownGrokPatterns = res.config.grokPatterns ?? [];
        ownSchemas = res.config.schemas ?? [];
        ownConfig = res.config;
      }
      if (shared) {
        sharedPipelines = shared.pipelines;
        sharedLookupTables = shared.lookupTables;
        sharedGrokPatterns = shared.grokPatterns ?? [];
        sharedSchemas = shared.schemas ?? [];
      }
      // A new pipeline was named before the other pipelines arrived.
      if (id === 'new' && pipelineName === newPipelineBase()) pipelineName = newPipelineName();
      configLoaded = true;
    })
    .finally(() => (configRead = true));

  // Enforced only once the tables have loaded: before that every
  // reference would read as unknown.
  let badLookupTables = $derived(
    configLoaded
      ? unknownLookupTables(
          steps,
          lookupTables.map((t) => t.id),
        )
      : [],
  );

  // Autocomplete ranks the functions this bundle calls a little higher.
  $effect(() => setFunctionUsage(otherPipelines));

  /** By value: each hash makes `making` afresh, and the switch to raw JSON and back must not start the pipeline over. */
  const madeFor = $derived(making?.source);
  /** What a new pipeline is called until its author names it: free of every other pipeline's name. Untracked, so
   * the pipelines arriving do not start the new pipeline over. */
  const newPipelineBase = () => (madeFor ? `${madeFor}-parse` : 'New pipeline');
  const newPipelineName = () =>
    freeName(
      newPipelineBase(),
      untrack(() => otherPipelines.map((p) => p.name)),
    );

  $effect(() => {
    if (id === 'new') {
      result = lastGoodResult = null;
      show({ pipelineName: newPipelineName(), steps: [] });
      loading = false;
      loadFailed = false;
      // Literals, not a read-back of `pipelineName`/`steps`: reading them
      // here, right after this same effect just wrote them, would make the
      // effect depend on its own output and re-run itself indefinitely.
      markSaved({ pipelineName: 'New pipeline', steps: [] });
      // Outside tracking too, for the same reason -- its own reads of
      // `steps`/`pipelineName`/`editSignature` would otherwise attach to
      // this effect as well.
      untrack(() => adoptHeld());
      return;
    }
    // The URL just caught up with a save. The state in hand is newer
    // than a refetch, and a Loading flash would remount JsonEditPage
    // before its "Saved." shows.
    if (id === loadedId) return;
    loading = true;
    loadFailed = false;
    result = lastGoodResult = null;
    getPipeline(id)
      .then((res) => {
        if (res.ok && res.pipeline) {
          const read = res.pipeline;
          const draft = {
            pipelineName: read.name,
            steps: stepsFromDto(read.steps),
            produces: read.produces,
          };
          loadedId = read.id;
          show(draft);
          markSaved(draft, res.commit);
          untrack(() => adoptHeld());
        } else {
          loadFailed = true;
        }
      })
      .catch((e) => {
        loadFailed = true;
        reported(e);
      })
      .finally(() => {
        loading = false;
      });
  });

  // The edit, held for the tab's life rather than this component's. This is the
  // only thing that writes the record while the id stays put, so there is no
  // list of paths that must remember to clear it: a clean editor holds nothing.
  // A new pipeline's first save is the one exception: the key moves from `new`
  // to the id that save wrote, so that save drops the record it saved under by
  // hand. The label is the name box, since the key holds an id.
  $effect(() => {
    // A pipeline that did not load holds only the defaults, nothing of the person's.
    if (!loaded || moved) return;
    hold(FILE, {
      ...snapshotFor(pipelineName, steps, produces),
      baseline: savedSignature,
      readAtCommit,
      label: pipelineName,
    });
  });

  // -- changed on this branch -------------------------------------------
  //
  // The pipeline as read against the pipeline where the branch left `main`.
  // Both sides are read through the same endpoint, so they compare equal
  // whenever the pipeline is.

  const editingBranch = currentBranch();
  /** The commit the branch left `main` at; null on `main` and until read. */
  let branchBase = $state<string | null>(null);
  if (editingBranch !== MAIN_BRANCH) {
    listBranches()
      .then((res) => {
        branchBase = res.branches.find((b) => b.name === editingBranch)?.base ?? null;
      })
      .catch(() => {
        // Without the base there is nothing to compare against, and no badge.
      });
  }
  let changedOnBranch = $state(false);
  /** Whether the pipeline was there when the branch left `main`; undoing a
   * pipeline that was not removes it. */
  let existedAtBase = $state(true);
  let undoBusy = $state(false);
  let undoError = $state('');
  const comparing = new Latest();

  $effect(() => {
    const base = branchBase;
    const at = readAtCommit;
    const pipelineId = loadedId;
    const ready = !loading;
    const scope = currentScope();
    void comparing.ask(
      async () =>
        base && at && pipelineId && ready
          ? Promise.all([
              pipelineAt(editingBranch, scope, pipelineId, base),
              pipelineAt(editingBranch, scope, pipelineId, at),
            ])
          : null,
      (versions) => {
        if (versions) existedAtBase = versions[0] !== null;
        changedOnBranch = !!versions && canonicalJson(versions[0]) !== canonicalJson(versions[1]);
      },
      () => (changedOnBranch = false),
    );
  });

  async function undoPipeline() {
    if (!readAtCommit) return;
    const ok = await ask({
      title: 'undo changes',
      body: `Undo the changes to ${savedPipelineName}, as a new save on ${editingBranch}.`,
      action: 'Undo changes',
      danger: true,
    });
    if (!ok) return;
    undoBusy = true;
    undoError = '';
    try {
      const res = await undoChanges(
        editingBranch,
        currentScope(),
        { section: 'pipelines', id: loadedId },
        readAtCommit,
      );
      if (!res.ok) {
        undoError =
          errorText(res.errors) ||
          (res.conflict ? 'The branch moved since this pipeline was read.' : 'Not undone.');
      } else if (!existedAtBase && !gone) {
        location.hash = '#/build/pipelines';
      } else {
        // Clearing what was loaded is what makes the loader read it again.
        loadedId = '';
      }
    } catch (e) {
      undoError = unreported(e);
    } finally {
      undoBusy = false;
    }
  }

  let saving = $state(false);
  /** Save was pressed with no name: refused here, before the leader is asked. */
  let unnamed = $state(false);
  let saveMessage = $state('');
  let conflict = $state<SaveConflict | null>(null);

  /** A refused save's errors, kept whole rather than flattened, so the ones
   * naming a step can be shown on it. */
  let saveErrors = $state<ApiError[]>([]);

  /** A save error belongs to a step only when it names this pipeline and a
   * step this pipeline actually has. An error from an inlined callee names
   * one it does not, and stays in the message above the editor rather than
   * landing on whichever step sits nearby. */
  function onAStep(e: ApiError): boolean {
    return (
      e.step !== null &&
      e.pipeline !== null &&
      e.pipeline === pipelineId &&
      errorsByStep(steps, [e]).size > 0
    );
  }

  let saveErrorsByStep = $derived(errorsByStep(steps, saveErrors.filter(onAStep)));

  /** A save that fails on steps scrolls to the first one rather than leaving
   * the author to find it: the same `scrollIntoView` idiom Sources and
   * Destinations already use for a URL-driven focus. An effect, not a direct
   * call from `save()` -- the target step may have just switched from
   * collapsed to expanded in this same update, and the DOM has to catch up
   * first for the scroll to land in the right place. */
  let jumpToStepId = $state<string | null>(null);
  $effect(() => {
    // A step's id is a string like any other and a hand-edited pipeline can
    // legally give one "" -- null, not falsy, is what "nothing to jump to" means.
    if (jumpToStepId === null) return;
    const id = jumpToStepId;
    jumpToStepId = null;
    // Opened first, so the scroll lands on the card as it will stand.
    opening.id = id;
    void tick().then(() =>
      document
        .getElementById(`step-${id}`)
        ?.scrollIntoView({ behavior: 'smooth', block: 'center' }),
    );
  });

  /** Reverts to what was last loaded or saved, dropping every edit since --
   * the save bar's own way out of "unsaved", short of a page refresh. */
  function discard() {
    pipelineName = savedPipelineName;
    steps = $state.snapshot(savedSteps);
    produces = [...savedProduces];
    moved = null;
  }

  /** Save under the pipeline's stable ID, preserving callers through a rename. */
  async function save(): Promise<boolean> {
    // A slow save can outlive this editor. `id` and `pipelineId` follow the
    // address even then, so the save keeps both as they were when it started.
    const savingId = id;
    const targetId = pipelineId;
    if (pipelineName.trim() === '') {
      unnamed = true;
      return false;
    }
    if (badLookupTables.length > 0) {
      return false;
    }
    // A code field's layout is the server's answer: serializing before it lands would send the text as it was.
    await fieldsSettled();
    saving = true;
    saveMessage = '';
    saveErrors = [];
    conflict = null;
    try {
      // Snapshotted here, not re-read after the request resolves: an edit
      // made while the request is in flight must stay unsaved (it was not
      // in the body just sent), and re-reading the live `pipelineName`/
      // `steps` on success would instead mark it saved and clear the draft
      // protecting it.
      const submitted = { pipelineName, steps: $state.snapshot(steps), produces: [...produces] };
      const res = await putPipeline(targetId, {
        id: targetId,
        name: submitted.pipelineName,
        steps: submitted.steps.map(stepToDto),
        ...(submitted.produces.length > 0 ? { produces: submitted.produces } : {}),
      });
      // What a save refused, or broke although it was saved, is placed on the steps it concerns.
      if (!res.conflict && res.errors.length > 0) {
        saveErrors = res.errors;
        const broken = orderedStepErrors(steps, saveErrorsByStep);
        if (broken.length > 0) jumpToStepId = broken[0].step.id;
        // The bar lists what no step takes, and links to each step that holds the rest.
        errors.claim(
          res.errors,
          () =>
            orderedStepErrors(steps, saveErrorsByStep).flatMap(({ step, messages }) =>
              messages.map((message) => ({
                where: stepSummary(step, pipelineNames),
                message,
                go: () => (jumpToStepId = step.id),
              })),
            ),
          res.errors.filter((e) => !onAStep(e)),
        );
      }
      if (res.ok) {
        // An editor was opened since at the same address. The edits held under
        // that address are now its own, so this save must not drop them.
        if (gone && id === savingId) return true;
        // Clear the draft under the URL this save was submitted from,
        // including `#/build/pipelines/new` on a new pipeline's first save.
        const held = heldFor(`pipelines/${savingId}`);
        drop(`pipelines/${savingId}`);
        markSaved(submitted, res.commit);
        // What was typed since stays unsaved, on top of what was saved. While
        // `moved` is still asking about an older edit, `held` is that edit. The
        // save has dropped it, so it must not be held again.
        if (held && !moved)
          hold(`pipelines/${targetId}`, { ...held, baseline: savedSignature, readAtCommit });
        if (gone) return true;
        loadedId = targetId;
        saveMessage = 'Saved.';
        void runOwnTests();
        if (back) location.hash = withPipeline(back, targetId);
        else if (id !== targetId) {
          location.hash = `#/build/pipelines/${encodeURIComponent(targetId)}${showJson ? '/json' : ''}`;
        }
        return true;
      }
      if (res.conflict) {
        // A conflict has its own panel, which offers a retry that the error bar
        // cannot. When this editor is no longer on screen, the error bar reports
        // the refusal.
        conflict = res.conflict;
        if (!gone) errors.shown(res.errors);
      }
      return false;
    } catch {
      // apiJson reported it to the error bar.
      return false;
    } finally {
      saving = false;
    }
  }

  async function saveFromJson(text: string): Promise<{ ok: boolean; errors: string }> {
    let parsed: { pipelineName: string; steps: Step[]; produces: string[] };
    try {
      parsed = parsePipelineDtoJson(text);
    } catch (e) {
      return { ok: false, errors: errorMessage(e) };
    }
    const savingId = id;
    const targetId = pipelineId;
    const res = await putPipeline(targetId, {
      id: targetId,
      name: parsed.pipelineName,
      steps: parsed.steps.map(stepToDto),
      ...(parsed.produces.length > 0 ? { produces: parsed.produces } : {}),
    });
    if (res.ok) {
      if (gone && id === savingId) return { ok: true, errors: '' };
      drop(`pipelines/${savingId}`);
      if (gone) return { ok: true, errors: '' };
      show(parsed);
      loadedId = targetId;
      markSaved(parsed, res.commit);
      void runOwnTests();
      if (back) location.hash = withPipeline(back, targetId);
      else if (id !== targetId) {
        location.hash = `#/build/pipelines/${encodeURIComponent(targetId)}/json`;
      }
      return { ok: true, errors: '' };
    }
    // The leader's refusal is the error bar's to say.
    return { ok: false, errors: '' };
  }

  function jsonDraft(): string {
    return JSON.stringify(
      {
        id: pipelineId,
        name: pipelineName,
        steps: steps.map(stepToDto),
        ...(produces.length > 0 ? { produces } : {}),
      },
      null,
      2,
    );
  }

  // The library to choose from, the choice, and that sample's records --
  // held so a row's "before" can show the record it started as without
  // asking the preview endpoint to echo its own input back.
  const choices = new SampleChoices(reported);
  let selectedSample = $state('');
  let sampleRows: SampleRecordDto[] = $state([]);
  let capturing = $state(false);
  /** The dialog is open on its catalog, for a sample pasted, uploaded or captured. */
  let adding = $state(false);

  let result = $state<PreviewResult | null>(null);
  // The grid's own state: the last run that actually produced rows, kept
  // on screen through a failed one so a syntax slip mid-edit does not take
  // the sample away from under whoever is fixing it. `result` still drives
  // the error itself -- this only decides what the grid below it shows.
  let lastGoodResult = $state<PreviewResult | null>(null);
  /** The steps `lastGoodResult` ran. */
  let lastGoodRun: Step[] = [];
  // The name boxes and the Fields menu offer the produced schemas' fields, each marked where the record holds it.
  const produced = provideProducedSchemas();
  $effect(() => {
    const declared = [...sharedSchemas, ...ownSchemas];
    produced.setSchemas(produces.flatMap((sid) => declared.filter((s) => s.id === sid).slice(-1)));
  });
  $effect(() => {
    const d = lastGoodResult?.dictionary;
    produced.held = new Set(
      [...(d?.compiled.fields ?? []), ...(d?.sampled?.fields ?? [])].map(([path]) => path),
    );
  });
  /** The paths each schema recommends and the run's rows lack, by the schema's title: no warning, told. */
  let recommendedBySchema = $derived(
    Map.groupBy(
      (result?.ok ? (result.missing ?? []) : []).filter((m) => m.requirement === 'recommended'),
      (m) => m.schema,
    ),
  );
  /** What the pipeline reaches, or null until the leader has said. */
  let connections = $state<ConnectionsResponse | null>(null);
  /** The fields to suggest bloom filters for: only an Iceberg destination writes them. */
  let bloomFilters = $derived(
    !readOnly && connections?.iceberg && result?.ok ? (result.bloom_filters ?? []) : [],
  );
  /** The fields to offer for a sort order, where a table the pipeline writes would have none. */
  let sortFields = $derived(
    !readOnly && connections?.unsortedTable && result?.ok
      ? (result.sort_fields ?? []).filter((f) => !connections?.partitionedBy[f])
      : [],
  );
  /**
   * At most one warning, which names every text field with a value too long to search in the data
   * streams the pipeline reaches.
   */
  let longText = $derived.by(() => {
    if (readOnly || !connections?.dataStreams || !result?.ok || !result.long_text?.length)
      return [];
    const fields = result.long_text.map((field) => `\`${field}\``);
    return [
      `Choose an Elasticsearch type for ${listed(fields, 'and')} in a schema that this pipeline produces. With Smeltr's default type, \`keyword\`, a search does not find values longer than 1,024 characters, and the sample has such values. Choose \`wildcard\` or \`text\` to find them, or \`keyword\` to keep the default and remove this warning. A component template on the destination can also set the type, but Smeltr cannot see it, so this warning stays.`,
    ];
  });
  const wholeRun = new Latest();
  let autoRun = $state(true);
  /** The sample the rows on screen came from. */
  let lastSample = $state('');

  // The sample in the URL that the opening choice was last made for. A link can
  // change it while this pipeline is open.
  let openedFor: string | undefined;
  $effect(() => {
    if (!choices.loaded || loading || sample === openedFor) return;
    openedFor = sample;
    // `sample` came in from the URL (a sample row's "Run in a pipeline"
    // link, or a pipeline opened from the list while it held one). With
    // no sample named, or one that is not on this branch, the editor opens
    // on the records the person holds, as Route a sample does, else on the last
    // sample this pipeline ran over, else on none: which records to run is
    // the author's to choose.
    untrack(() => {
      lastUsed = readLastUsed();
      const saved = (id: string) => (choices.samples.some((s) => s.id === id) ? id : '');
      const opening = saved(sample ?? '') || choices.menuHeld?.choice || saved(lastUsed);
      if (opening || selectedSample) void chooseSample(opening ?? '');
    });
  });

  // The tests, for the sample menu. A failure to load them only leaves them out of the menu.
  let tests: TestSummary[] = $state([]);
  const loadTests = () =>
    listTests()
      .then((res) => (tests = res.tests))
      .catch(() => {});
  void loadTests();

  // Where each of this pipeline's tests stands, for the sample menu: run when the pipeline opens and after each save,
  // so the marks are the saved pipeline's.
  const standings = new Standings();
  const runOwnTests = () =>
    standings.run(tests.filter((t) => t.pipeline === pipelineId).map((t) => t.id));
  $effect(() => {
    void tests;
    untrack(() => void runOwnTests());
  });

  async function captured(id: string) {
    capturing = false;
    adding = false;
    captureAt = null;
    await choices.load().catch(reported);
    await chooseCapture(id);
  }

  /** Runs the preview over a capture's records. A pipeline being made also gets the steps proposed from them. */
  async function chooseCapture(id: string) {
    await chooseSample(id);
    if (making && selectedSample === id) await proposeFrom(sampleRows);
  }

  /** Once the output is saved as a sample, the editor keeps running over the sample it had: the new one is for
   * another pipeline. */
  async function savedOutput() {
    savingOutput = null;
    await choices.load().catch(reported);
  }

  /** Once the input is saved as a sample, the leader holds the capture no longer: the editor runs over the sample,
   * which a test may lock. */
  async function savedInput(id: string) {
    savingInput = false;
    choices.held = null;
    await choices.load().catch(reported);
    await chooseSample(id);
  }

  /** Run over a finished capture where the leader holds it, unsaved. Answers why it cannot. */
  function useCapture(status: CaptureStatus): string | undefined {
    choices.held = status;
    capturing = false;
    adding = false;
    captureAt = null;
    void chooseCapture(heldChoice(status.session));
    return undefined;
  }

  // The sample a pipeline last ran over, remembered per pipeline in this browser: the editor
  // opens on it, and the sample menu lists it first.
  const sampleKey = (pipeline: string) => `smeltr-workspace-sample:${pipeline}`;
  let lastUsed = $state('');
  function readLastUsed(): string {
    return stored(sampleKey(pipelineId)) ?? '';
  }

  /** Shows test `id` on its sample. */
  function openTest(id: string) {
    const t = tests.find((t) => t.id === id);
    if (!t) return;
    opened = { test: t.id, sample: t.sample };
    addressTest(opened);
    if (selectedSample !== t.sample) void chooseSample(t.sample);
  }

  async function chooseSample(id: string) {
    const pipeline = untrack(() => pipelineId);
    selectedSample = id;
    const session = heldSession(id);
    if (id && !session) {
      lastUsed = id;
      store(sampleKey(pipeline), id);
    }
    sampleRows = [];
    // The rows on screen were the last sample's.
    lastGoodResult = null;
    lastSample = '';
    records?.clearFind();
    if (!id) return;
    try {
      const rows = await recordsOf(id);
      if (selectedSample === id) sampleRows = rows;
    } catch (e) {
      reported(e);
    }
  }

  // 'load' fails before compilation ever runs -- a blank assignment, say --
  // and can name a step just as a compile error can; 'sample' cannot (there
  // is no pipeline in it to have one), so it is left out.
  let compileErrorsByStep = $derived(
    result && !result.ok && (result.stage === 'compile' || result.stage === 'load')
      ? errorsByStep(steps, result.errors)
      : new Map(),
  );
  /**
   * The warnings for each step that names a sort column. The tables the pipeline reaches decide them.
   * The partition column warning does not ask to remove the column, because the pipeline may also
   * write to other tables. A column with a Delta warning gets that one alone.
   */
  let sortWarnings = $derived(
    ((result?.ok && result.sort_columns) || []).flatMap(([step, column, unbounded]) => {
      const names = connections?.partitionedBy[column]?.map((id) => `\`${id}\``);
      const message =
        connections?.delta && unbounded
          ? `Remove \`${column}\` from \`__destination.sortOrder\`. Sorting by it does not help a query engine skip files, because Smeltr records no lowest or highest value for a \`${unbounded}\` column in a Delta table.`
          : names &&
            `Sort by \`${column}\` only if this pipeline also writes to a table that is not partitioned by it. The tables that Smeltr creates for ${listed(names, 'and')} are partitioned by \`${column}\`. Every row in a partition has the same value for it, so sorting by it does not help a query engine skip files.`;
      return message ? [{ step, function: null, assignmentIndex: null, message }] : [];
    }),
  );
  let warnings = $derived(result?.ok ? [...(result.warnings ?? []), ...sortWarnings] : []);
  let warningsByStep = $derived(errorsByStep(steps, warnings));
  // A save's errors stay on the steps until the next save, over the preview's. When none of them is on a step here,
  // the preview's show.
  let stepListErrors = $derived(saveErrorsByStep.size > 0 ? saveErrorsByStep : compileErrorsByStep);
  /** The steps showing the preview's errors, which the box above the sample jumps to. */
  let brokenSteps = $derived(
    stepListErrors === compileErrorsByStep ? orderedStepErrors(steps, compileErrorsByStep) : [],
  );
  /** The preview's warnings no step shows: a field the schemas it produces require and no step writes. */
  let unplacedWarnings = $derived.by(() => {
    const placed = new Set([...warningsByStep.values()].flat());
    return warnings.filter((w) => !placed.has(w));
  });
  /** The preview's errors no step shows. */
  let unplacedErrors = $derived.by(() => {
    if (!result || result.ok) return [];
    const placed = new Set([...stepListErrors.values()].flat());
    return result.errors.filter((e) => !placed.has(e));
  });

  /** One `/api/areas/{area}/preview/pipeline` call over `stepsSubset`: the whole tree for a
   * Run, a truncated one for each side of a per-step diff. Goes through
   * `previewPipeline`, like every other config call, so it carries the
   * branch being edited. The rows still being written stay out of it. */
  async function fetchPreview(
    stepsSubset: Step[],
    sample: string,
    {
      filter,
      attribution,
      asSample,
      test,
    }: {
      /** An expression the rows must meet (`PreviewRequest.filter`). */
      filter?: string;
      /** Which steps touched, dropped and failed each row. */
      attribution?: boolean;
      /** Return these fields and rows as a sample holds them too (`PreviewRequest.asSample`). */
      asSample?: { rows: number[]; fields?: string[] };
      /** Compare the rows with this test (`PreviewRequest.test`). */
      test?: string;
    } = {},
  ): Promise<PreviewResult> {
    const held = unfinished.hold(stepsSubset);
    const config = JSON.stringify(
      buildFileConfig(
        pipelineId,
        pipelineName,
        held.steps,
        ownPipelines,
        ownLookupTables,
        ownGrokPatterns,
        produces,
      ),
    );
    const res = await previewPipeline({
      config,
      pipeline: pipelineId,
      sample: sample || undefined,
      // Always: whether an internal field is shown is the Columns choice.
      showInternal: true,
      filter,
      attribution,
      stopsEarly: flatSteps(stepsSubset).length < flatSteps(steps).length,
      asSample,
      test,
    });
    return {
      ...res,
      errors: res.errors.map(held.restore),
      warnings: res.warnings?.map(held.restore),
    };
  }

  /** Previews of the record before a step, by the steps ahead of it and the sample: a step's own edits, which leave
   * those alone, ask nothing. */
  const recordsBefore = new Map<string, Promise<DictionaryOut | null>>();

  /** The record before `step`, from a preview of the steps ahead of it over the sample, as the step diff runs it. */
  async function readRecordBefore(step: Step): Promise<DictionaryOut | null> {
    const before = truncateSteps(steps, step, false);
    if (!before) return null;
    const key = `${lastSample}\n${JSON.stringify(unfinished.hold(before).steps)}`;
    let asked = recordsBefore.get(key);
    if (!asked) {
      if (recordsBefore.size > 32) recordsBefore.clear();
      asked = fetchPreview(before, lastSample).then(
        (res) => {
          // A failed preview, or a refused request, is asked again.
          if (!res.ok || !res.dictionary) recordsBefore.delete(key);
          return res.ok ? (res.dictionary ?? null) : null;
        },
        () => (recordsBefore.delete(key), null),
      );
      recordsBefore.set(key, asked);
    }
    const d = await asked;
    if (!d) return null;
    // The dictionary holds the field a row's exceptions are tagged in, which the record only gets as it leaves. The
    // editor previews under no group's answers, so that field is `TAG_FIELD`.
    const own = (d: Dictionary): Dictionary => ({
      ...d,
      fields: d.fields.filter(([path]) => path !== TAG_FIELD && !path.startsWith(`${TAG_FIELD}.`)),
    });
    return { compiled: own(d.compiled), sampled: d.sampled && own(d.sampled) };
  }

  // Bumped as the steps and the sample settle, so a step showing the record before it asks again.
  let recordsSettled = $state(0);
  $effect(() => {
    void [JSON.stringify(steps), lastSample];
    const timer = setTimeout(() => recordsSettled++, RECOMPUTE_MS);
    return () => clearTimeout(timer);
  });
  let recordBefore = $derived.by(() => {
    void recordsSettled;
    return (step: Step) => readRecordBefore(step);
  });

  /** Asks the engine what may follow a dot in a step's expression, over the steps as they are being written and the
   * sample's columns. */
  const askAt: AskAt = (at) => (text, dot) =>
    completions({
      config: JSON.stringify(
        buildFileConfig(
          pipelineId,
          pipelineName,
          unfinished.hold(steps).steps,
          ownPipelines,
          ownLookupTables,
          ownGrokPatterns,
          produces,
        ),
      ),
      pipeline: pipelineId,
      sample: lastSample || undefined,
      at,
      text,
      dot,
    });

  function run() {
    const sample = selectedSample;
    const at = Date.now() * 1000;
    const ran = $state.snapshot(steps);
    const judging = opened?.test;
    return wholeRun.ask(
      () => fetchPreview(ran, sample, { attribution: true, test: judging }),
      (res) => {
        // A run of a sample put away while it ran answers for nothing on screen.
        if (sample !== selectedSample) return;
        result = res;
        judged = judging;
        if (res.ok) [lastGoodResult, lastGoodRun] = [res, ran];
        lastSample = sample;
        if (res.ok && proposedSteps && at >= proposedSteps.at) {
          if (proposedSteps.signature === signatureOf(ran)) takeSchemaTypes(steps, res.fixes ?? []);
          proposedSteps = null;
        }
      },
    );
  }

  /** The test on screen, chosen in the sample menu: the one `test` names until another test or a sample is chosen
   * there. Lock locks the test again while the editor is on the test's own sample; on any other sample it locks a new
   * test. */
  let opened = $state(untrack(() => test));
  let relocking = $derived(!!opened && selectedSample === opened.sample);
  /** The test `result` was judged by, whose marks it carries. */
  let judged = $state<string>();
  // A test opened over its sample's run runs the sample again, so that the test judges the run.
  $effect(() => {
    if (opened && untrack(() => opened!.sample === lastSample && opened!.test !== judged))
      untrack(run);
  });

  // Locking a test needs a saved pipeline to attach it to, a saved sample to
  // name, and a run that actually produced the output being locked. The lock
  // page runs the saved pipeline, so an unsaved edit would lock what is not on
  // screen.
  let lockBlocked = $derived(
    isDirty
      ? SAVE_FIRST
      : loadedId !== '' && selectedSample !== '' && !heldSession(selectedSample) && result?.ok
        ? ''
        : INCOMPLETE,
  );

  /** The output rows `rows` names, as a sample holds them. It re-runs the steps the grid ran, so the rows are the
   * ones on screen. */
  /** The output's `rows` as a sample holds them, cut to `fields`, else with every field. */
  async function outputOf(rows: number[], fields?: string[]): Promise<CaptureBatchDto> {
    const ran = pause && pauseRun ? pauseRan : lastGoodRun;
    const res = await fetchPreview(ran, lastSample, { asSample: { rows, fields } });
    if (!res.ok || !res.as_sample) throw new Error(previewFailure(res));
    return heldTable(res.as_sample);
  }
  let savingOutput = $state<ShownCut | null>(null);
  /** The dialog is open to save the held capture, the input run over, as a sample. */
  let savingInput = $state(false);

  /** The fields and rows on screen when Lock this as a test was pressed, while its dialog is open. */
  let locking = $state<ShownCut | null>(null);
  function goLockTest(choice: ShownCut) {
    locking = choice;
  }
  async function lockShown(name: string): Promise<MutationResult> {
    const cut = locking;
    if (!cut) return { ok: false, errors: [] };
    const id = relocking ? opened!.test : name;
    const res = await putTest(id, {
      name,
      pipeline: loadedId,
      sample: selectedSample,
      fields: cut.fields,
      rows: cut.rows,
    });
    if (!res.ok) return res;
    await loadTests();
    judged = undefined;
    openTest(id);
    // Closed last, so whoever waits on the dialog finds the test opened.
    locking = null;
    return res;
  }

  // The output is not an action. It follows the steps and the sample, one
  // run behind the typing rather than one button behind it. Runs compile from
  // `steps` in memory, so nothing is saved to see them. With no sample a run
  // still compiles, for the steps' errors and the data dictionary.
  $effect(() => {
    const key = signature;
    // The test opened is compared in the run.
    void [selectedSample, opened?.test];
    // A run before the scope's bundle loads finds the pipelines it calls missing.
    if (!autoRun || key === '' || !configRead) return;
    const timer = setTimeout(() => void run(), RECOMPUTE_MS);
    return () => clearTimeout(timer);
  });

  // -- the divider ----------------------------------------------------------
  //
  // The steps column takes half the width when the work is the steps and is
  // narrow when it is inside one of them. Drag it, or double-click to snap
  // between the two. `null` is the half. The width is the reader's, remembered in this browser.

  const STEPS_NARROW = 240;
  const COLUMN_MIN = 200;
  const STEPS_WIDTH_KEY = 'smeltr-workspace-steps-width';
  let stepsWidth = $state<number | null>(Number(stored(STEPS_WIDTH_KEY)) || null);
  $effect(() => store(STEPS_WIDTH_KEY, stepsWidth === null ? null : String(stepsWidth)));

  function snap(e: MouseEvent) {
    const half = ((e.currentTarget as HTMLElement).parentElement?.clientWidth ?? 0) / 2;
    stepsWidth = (stepsWidth ?? half) > (half + STEPS_NARROW) / 2 ? STEPS_NARROW : null;
  }

  // -- the pause ----------------------------------------------------------------
  //
  // The records stop at a step. ◎ on a step pauses them after it; a compile error pauses them
  // before the first broken step, where the pipeline still compiles. Paused, the grid shows the
  // pipeline truncated after that step and each record's fold shows what that one step did, each
  // side a real preview run (`truncateSteps`). Unpaused, it shows the whole pipeline against the
  // records as they arrived.

  /** The step ◎ paused at. */
  let pauseChoice: Step | null = $state(null);
  /** The first step the preview's compile errors name. */
  let brokenStep = $derived(orderedStepErrors(steps, compileErrorsByStep)[0]?.step ?? null);

  type Pause = {
    /** The step the records stand after; null for the records as they arrived. */
    step: Step | null;
    /** Its place in the step list, from 1; 0 for the records as they arrived. */
    number: number;
    /** The steps that have run by then, which the step list leaves undimmed. */
    run: Set<Step>;
    /** The pipeline right before and right after `step`. */
    before: Step[];
    after: Step[];
    /** ◎ chose it, so ✕ clears it. A compile error's lasts as long as the error. */
    chosen: boolean;
  };

  /** ◎'s pause, unless the steps it runs do not compile: then the compile error's. */
  let pause = $derived.by((): Pause | null => {
    const flat = flatSteps(steps);
    const run = pauseChoice && stepsRun(steps, pauseChoice, true);
    if (pauseChoice && run && !(brokenStep && run.has(brokenStep)))
      return {
        step: pauseChoice,
        number: flat.indexOf(pauseChoice) + 1,
        run,
        before: truncateSteps(steps, pauseChoice, false)!,
        after: truncateSteps(steps, pauseChoice, true)!,
        chosen: true,
      };
    if (!brokenStep) return null;
    const ran = stepsRun(steps, brokenStep, false)!;
    // The last step that ran: an `if` holding the broken step, rather than a branch skipped.
    let at: Step | null = null;
    for (const s of flat.slice(0, flat.indexOf(brokenStep))) if (ran.has(s)) at = s;
    return {
      step: at,
      number: at ? flat.indexOf(at) + 1 : 0,
      run: ran,
      before: at ? truncateSteps(steps, at, false)! : [],
      after: truncateSteps(steps, brokenStep, false)!,
      chosen: false,
    };
  });

  let pauseRun = $state<PauseRun | null>(null);
  /** The steps the pause ran, up to and including its step. */
  let pauseRan: Step[] = [];
  const pausedRun = new Latest();
  let errorsOpen = $state(false);
  /** A failed stage as the error chip names it. */
  const stageName = (stage: string | null) =>
    stage ? stage[0].toUpperCase() + stage.slice(1) : 'Preview';

  function onPause(step: Step | null) {
    pauseChoice = step;
  }

  function loadPause(pause: Pause | null, sample: string) {
    const after = $state.snapshot(pause?.after) ?? [];
    return pausedRun.ask(
      async () => {
        if (!pause || !sample) return null;
        const [beforeRes, afterRes] = await Promise.all([
          fetchPreview(pause.before, sample),
          fetchPreview(pause.after, sample, { attribution: true }),
        ]);
        const failed = !beforeRes.ok ? beforeRes : !afterRes.ok ? afterRes : null;
        if (failed) throw new Error(previewFailure(failed));
        return {
          before: beforeRes.rows,
          after: afterRes.rows,
          declared: { before: declaredOf(beforeRes), after: declaredOf(afterRes) },
        };
      },
      (answer) => {
        pauseRun = answer;
        pauseRan = after;
      },
      () => (pauseRun = null),
    );
  }

  // Run as the steps settle, as the whole pipeline's preview is.
  $effect(() => {
    const [p, sample] = [pause, lastSample];
    const timer = setTimeout(() => void loadPause(p, sample), RECOMPUTE_MS);
    return () => clearTimeout(timer);
  });

  // A step deleted while the records are paused after it takes the pause with it.
  $effect(() => {
    if (pauseChoice && !flatSteps(steps).includes(pauseChoice)) pauseChoice = null;
  });

  // -- a pipeline for a route being made ---------------------------------------
  //
  // It starts on a capture of what the route takes, and each capture made for it brings the steps `leader::onboard`
  // proposes from it.

  /** Where a capture for the route being made starts: its source, filtered to what it takes. */
  let captureTarget = $derived(
    making && {
      kind: 'source' as const,
      id: making.source,
      scope: currentScope(),
      group: making.group ?? (currentScope() === SHARED_SCOPE ? '' : currentScope()),
      ...(making.condition ? { filter: making.condition } : {}),
    },
  );
  /** The route's source as the Routes page holds it while it is not saved, so the capture reads the source on screen. */
  let editedSource = $derived(
    making &&
      (JSON.parse(heldFor('sources')?.value ?? '[]') as SourceDto[]).find(
        (s) => s.id === making.source,
      ),
  );
  /** The source a capture from the sample menu starts on: the first of the pipeline's sources the person may
   * capture. When set, the dialog uses it in place of the route's source. */
  let captureAt = $state<ReturnType<typeof sourceTarget> | null>(null);
  function sourceTarget(c: Connected) {
    return {
      kind: 'source' as const,
      id: c.id,
      scope: c.area,
      group: c.area === SHARED_SCOPE ? '' : c.area,
    };
  }

  /** Opens Add sample with its capture on the pipeline's own source. */
  async function addSample() {
    // Unreadable connections leave the form on its own first target.
    const upstream = loadedId
      ? await getConnections('pipeline', loadedId).then(
          (res) => (res.ok ? res.upstream : []),
          () => [],
        )
      : [];
    captureAt =
      upstream
        .filter((c) => c.kind === 'source')
        .map(sourceTarget)
        .find((t) => mayCapture(t)) ?? null;
    adding = true;
  }

  /** The scope's bundle as the leader reads it, which a schema import's pipeline runs in. */
  let ownConfig: FileConfigDto | null = $state.raw(null);

  /** What the proposal read, said over the steps it made. */
  let proposed = $state('');
  /** Why no proposal was made is said beside the samples, not in the error bar. */
  const proposing = new Latest();
  /** The steps a proposal made and when, until the first run after it. That run can retype a field the proposal typed
   * from the sample, where a schema the pipeline produces gives it another type. */
  let proposedSteps: { at: number; signature: string } | null = null;

  function proposeFrom(records: SampleRecordDto[]) {
    return proposing.ask(
      () => proposeOnboard(records),
      (p) => {
        // Each capture's proposal replaces the last one's, a proposal of no steps too.
        steps = stepsFromDto(p.steps ?? []);
        proposedSteps = { at: Date.now() * 1000, signature: signatureOf(steps) };
        proposed = '';
        if (p.structured) proposed = 'These records arrive as fields, so they need no parser.';
        else if (steps.length === 0 && p.of > 0)
          proposed =
            'No format read nearly all of these records, so they need a parser of your own.';
        else if (steps.length > 0 && p.format)
          proposed = `${p.read} of ${p.of} records read as ${PROPOSED_FORMAT_NAMES[p.format]}`;
      },
    );
  }

  // svelte-ignore state_referenced_locally
  if (making && !readOnly && mayCapture(captureTarget)) capturing = true;

  // -- parser field proposal -------------------------------------------------
  //
  // What a parser step would declare, read off a fresh preview truncated to
  // just that step (`truncateSteps(..., true)`) -- the same request
  // `loadPause` makes for the "after" side of a pause. One
  // proposal open at a time; asking for a different step replaces it.

  let proposalStep: Step | null = $state(null);
  let proposal = $state<FieldProposal | null>(null);
  let productionRange = $state(lastChartRange().range);
  let selectedSampleName = $derived(choices.name(selectedSample));

  /**
   * Writes `path` in the last open eval step, or in a new one at the end, and opens that step. With `expr`, the step
   * is always a new one: an open step can be disabled, or have a filter that some records do not match.
   */
  function assignField(path: string, expr = '') {
    const assignment = { target: path, expr };
    let step = expr ? undefined : steps.findLast((s) => s.type === 'eval' && loadExpanded(s.id));
    if (step?.type === 'eval') step.assignments.push(assignment);
    else {
      step = { ...newStep('eval'), assignments: [assignment] } as Step;
      saveExpanded(step.id, true);
      steps.push(step);
    }
    jumpToStepId = step.id;
  }

  let descriptions = $derived(describedBy(steps, lastGoodResult));
  /** Only a table takes descriptions, so they show once the pipeline reaches one or describes a field. */
  let describing = $derived(
    descriptions.size > 0 || connections?.iceberg || connections?.delta
      ? {
          descriptions,
          ondescribe: readOnly
            ? undefined
            : (path: string, text: string) => describeColumn(steps, path, text),
          onjump: (step: string) => (jumpToStepId = step),
        }
      : undefined,
  );

  /** Adds a step that sets `target`, a list of columns, to `fields`. */
  function assignColumns(target: string, fields: string[]) {
    assignField(target, `[${fields.map((f) => JSON.stringify(f)).join(', ')}]`);
  }

  async function proposeFields(step: Step) {
    proposalStep = step;
    const upTo = truncateSteps(steps, step, true);
    if (upTo === null) {
      // The step is no longer in the tree: a stale request.
      proposal = null;
      return;
    }
    proposal = { loading: true, error: '', result: null, production: null, suggestions: [] };
    // What production saw is offered beside the sample, never in its way: a leader that cannot say shows the sample.
    const production = parsersIn(currentScope(), chartRange(productionRange).minutes)
      .then((shapes) => productionOf(shapes, pipelineId, step.id))
      .catch(() => null);
    let error = '';
    let result: ParserProposal | null = null;
    if (selectedSample) {
      try {
        const res = await fetchPreview(upTo, selectedSample);
        if (res.ok) result = res.parsers.at(-1) ?? null;
        else error = previewFailure(res);
      } catch (e) {
        error = unreported(e);
      }
    }
    const seen = await production;
    if (proposalStep !== step) return; // superseded by a later request
    if (!selectedSample && !seen) error = 'choose a sample first';
    proposal = {
      loading: false,
      error,
      result,
      production: seen,
      suggestions: suggestionsOf(proposalRows(result?.fields ?? [], seen)),
    };
  }

  function closeProposal() {
    proposalStep = null;
    proposal = null;
  }

  let openProposal: OpenProposal | null = $derived(
    proposalStep && proposal
      ? {
          step: proposalStep,
          proposal,
          sampleName: selectedSampleName,
          range: productionRange,
          onRange: (range) => {
            productionRange = range;
            if (proposalStep) proposeFields(proposalStep);
          },
          onClose: closeProposal,
        }
      : null,
  );

  /** The record type a preview compiled, or null where it did not. */
  function declaredOf(res: PreviewResult | null): Declared | null {
    const d = res?.dictionary?.compiled;
    return d ? declaredRecord(d.fields) : null;
  }

  // The sample's own types, as its source reads it before any step: what the
  // whole pipeline's "before" side declares.
  let sampleDeclared = $state<Declared | null>(null);
  const declaring = new Latest();

  $effect(() => {
    const sample = lastSample;
    sampleDeclared = null;
    void declaring.ask(
      async () => (sample ? untrack(() => fetchPreview([], sample)) : null),
      (res) => (sampleDeclared = res?.ok ? declaredOf(res) : null),
    );
  });

  let runDeclared = $derived(declaredOf(lastGoodResult));

  /** The records pane, which the step list's counts add a find chip to. */
  let records = $state<RecordsPane | undefined>();

  /** The rows the grid shows: the pause's, once run, or else the whole pipeline's. */
  let gridRows = $derived(pause && pauseRun ? pauseRun.after : (lastGoodResult?.rows ?? null));

  // Which steps touched each field of a row, dropped it and raised its
  // exceptions: the grid's own run carries it, by row.
  let attribution = $derived(gridRows ? new Map(gridRows.map((r) => [r.row, r])) : null);

  /** Each step by id, with its number in the step list and its name. */
  let stepNumbers = $derived(
    new Map(
      flatSteps(steps).map((step, i): [string, NumberedStep] => [
        step.id,
        { step, number: i + 1, name: stepName(step, i + 1, pipelineNames) },
      ]),
    ),
  );

  /** How many of the records shown each step dropped and failed. */
  let stepCounts = $derived.by(() => {
    const counts = new Map<Step, { dropped: number; failed: number }>();
    const of = (id: string | undefined) => {
      const step = id ? stepNumbers.get(id)?.step : undefined;
      if (!step) return null;
      let c = counts.get(step);
      if (!c) counts.set(step, (c = { dropped: 0, failed: 0 }));
      return c;
    };
    for (const r of gridRows ?? []) {
      for (const id of new Set(r.exceptions.map((e) => e.step))) {
        const c = of(id);
        if (c) c.failed++;
      }
      const c = of(attribution?.get(r.row)?.droppedBy);
      if (c) c.dropped++;
    }
    return counts;
  });
</script>

{#snippet stageChips()}
  {#if (result && !result.ok) || (pause && selectedSample)}
    <!-- Above the grid, not instead of it: a pipeline that does not compile still shows the
         records as far as it does. A step's errors are written on the step; here they are listed
         to jump to. -->
    <div class="stage">
      {#if result && !result.ok}
        {@const failed = result}
        <ChipPicker kind="error" align="left" bind:open={errorsOpen}>
          {#snippet face()}<StateMark state="error" />
            {stageName(failed.stage)} failed · {failed.errors.length} ▾{/snippet}
          {#snippet children()}
            <div class="stage-errors">
              {#if unplacedErrors.length > 0}
                <ul>
                  {#each unplacedErrors as e}
                    <li><Ticked text={e.message} /></li>
                  {/each}
                </ul>
              {/if}
              {#if brokenSteps.length > 0}
                <JumpLinks
                  links={brokenSteps.flatMap(({ step, messages }) =>
                    messages.map((label) => ({
                      label,
                      onClick: () => {
                        errorsOpen = false;
                        jumpToStepId = step.id;
                      },
                    })),
                  )}
                />
              {/if}
            </div>
          {/snippet}
        </ChipPicker>
      {/if}
      {#if pause && selectedSample}
        <RemovableChip
          accent
          label="Paused"
          removeLabel="Show the whole pipeline"
          onremove={pause.chosen ? () => onPause(null) : undefined}
        >
          ◉ {pause.step
            ? `After step ${pause.number} · ${STEP_LABELS[pause.step.type].toUpperCase()}`
            : 'Input records'}
        </RemovableChip>
        {#if pausedRun.running}<span class="dim">loading…</span>{/if}
      {/if}
      {#if result && !result.ok && !pause && lastGoodResult && selectedSample}
        <span class="dim">Showing the sample from before this.</span>
      {/if}
    </div>
    <InlineError message={pausedRun.error} />
  {/if}
{/snippet}

{#if showJson && loaded}
  <JsonEditPage
    title={`Edit JSON — ${pipelineName}`}
    help={`The pipeline as the editor holds it, unsaved edits included, in the form of pipelines/${id}.json.`}
    initialText={jsonDraft()}
    backHash={making
      ? newPipelineHash(making, back)
      : `#/build/pipelines/${encodeURIComponent(id)}`}
    onSave={saveFromJson}
  />
{:else}
  <SectionShell>
    {#if loading}
      <p class="dim">Loading…</p>
    {:else if !loadFailed}
      <header class="head">
        <input
          id="pipeline-name"
          class="title"
          type="text"
          bind:value={pipelineName}
          aria-label="pipeline name"
          disabled={readOnly}
        />
        {#if !readOnly}
          <label class="edit-name" for="pipeline-name" title="Edit pipeline name"
            ><PencilIcon /></label
          >
        {/if}
        {#if changedOnBranch}<span class="changed-badge">changed on this branch</span>{/if}
        <span class="grow"></span>
        {#if changedOnBranch && !readOnly}
          {#if isDirty || neverSaved}<span class="dim">Save or discard your edits first.</span>{/if}
          <Button
            type="button"
            disabled={undoBusy
              ? BUSY
              : isDirty
                ? SAVE_FIRST
                : neverSaved
                  ? 'Save the pipeline first.'
                  : ''}
            onclick={undoPipeline}>{undoBusy ? 'Undoing…' : 'Undo changes'}</Button
          >
        {/if}
        <button
          type="button"
          onclick={() =>
            (location.hash = making
              ? newPipelineHash(making, back, true)
              : `#/build/pipelines/${encodeURIComponent(id)}/json`)}
        >
          Raw JSON
        </button>
      </header>
      <InlineError message={undoError} />

      {#if id !== 'new'}<Connections kind="pipeline" {id} bind:answer={connections} />{/if}
      <PipelineProduces
        bind:produces
        shared={sharedSchemas}
        own={ownSchemas}
        config={ownConfig}
        importers={otherPipelines.map((p) => ({ id: p.id, name: p.name }))}
        onmade={(schema) => ownSchemas.push(schema)}
        findings={result?.ok ? (result.schema_findings ?? 0) : undefined}
        {readOnly}
      />

      {#if moved}
        {@const held = moved.value}
        <HeldEdit
          what="this pipeline"
          rows={moved.rows}
          onrestore={() => {
            show(JSON.parse(held) as Draft);
            moved = null;
          }}
          ondiscard={() => {
            // Clean again, so the effect above forgets the record.
            moved = null;
          }}
        />
      {/if}

      {#if conflict}
        <SaveConflictPanel {conflict} onDiscard={() => location.reload()} onRetry={() => save()} />
      {/if}

      <div
        class="columns"
        style={`grid-template-columns: minmax(${COLUMN_MIN}px, ${stepsWidth === null ? '1fr' : `${stepsWidth}px`}) 11px minmax(${COLUMN_MIN}px, 1fr)`}
      >
        <section class="editor">
          {#if proposed}<p class="proposed">{proposed}</p>{/if}
          <div class="builder">
            <StepList
              {steps}
              errorsByStep={stepListErrors}
              {warningsByStep}
              {pipelineIds}
              {pipelineNames}
              {sharedPipelineIds}
              {sharedLookupTableIds}
              {lookupTables}
              {grokPatterns}
              parsedFields={lastGoodResult?.parsed_fields}
              fixes={lastGoodResult?.fixes}
              parseInput={parseInputFor(sampleRows[0])}
              pausedAt={pause?.step ?? null}
              ran={pause?.run ?? null}
              counts={stepCounts}
              onCount={(step, kind) =>
                records?.addChip(
                  kind === 'dropped'
                    ? { kind: 'droppedBy', step: step.id }
                    : { kind: 'failedAt', step: step.id },
                )}
              {onPause}
              onPropose={readOnly ? undefined : proposeFields}
              proposal={openProposal}
              {askAt}
              {recordBefore}
            />
          </div>

          <PipelineFindings
            warnings={[...unplacedWarnings.map((w) => w.message), ...longText]}
            recommended={[...recommendedBySchema].map(([schema, missing]) => ({
              schema,
              fields: missing.map((m) => m.path),
            }))}
            {bloomFilters}
            onbloomfilters={() => {
              assignColumns('__destination.bloomFilters', bloomFilters);
              result!.bloom_filters = [];
            }}
            {sortFields}
            onsortorder={(fields) => {
              assignColumns('__destination.sortOrder', fields);
              result!.sort_fields = [];
            }}
          />

          {#if !readOnly}
            <div class="run-row">
              <Button type="button" onclick={run} disabled={wholeRun.running ? BUSY : ''}>
                {wholeRun.running ? 'Running…' : 'Run now'}
              </Button>
              <label class="inline-checkbox">
                <Toggle bind:checked={autoRun} ariaLabel="recompute as I type" />
                <span class="field-name">recompute as I type</span>
              </label>
            </div>
          {/if}

          {#if badLookupTables.length > 0}
            <InlineError>
              can't save: unknown lookup table(s) {badLookupTables.join(', ')} -- pick from the dropdown
              above or add them on the <a href="#/build/lookups">Lookup Tables</a> page
            </InlineError>
          {/if}
          {#if saveMessage}<p class="save-message">{saveMessage}</p>{/if}
          <InlineError
            message={unnamed && pipelineName.trim() === '' ? 'the pipeline needs a name' : ''}
          />
          <InlineError message={wholeRun.error} />
        </section>

        <Divider
          grip
          label="Resize the columns"
          onmove={(e) => {
            const left = e.currentTarget.parentElement?.getBoundingClientRect().left ?? 0;
            stepsWidth = Math.max(COLUMN_MIN, e.clientX - left);
          }}
          ondblclick={snap}
        />

        <RecordsPane
          bind:this={records}
          {pipelineId}
          test={opened && {
            test: opened.test,
            ready: !!result?.ok && lastSample === opened.sample && !pause,
            differences: judged === opened.test ? result?.verdict?.differences : undefined,
          }}
          {steps}
          {signature}
          {sampleRows}
          {selectedSample}
          {lastSample}
          {result}
          {lastGoodResult}
          {gridRows}
          {attribution}
          {stepNumbers}
          {pause}
          {pauseRun}
          declared={{ before: sampleDeclared, after: runDeclared }}
          {lockBlocked}
          onlock={readOnly ? undefined : goLockTest}
          {relocking}
          onsaveoutput={readOnly ? undefined : (rows) => (savingOutput = rows)}
          {outputOf}
          saveinput={!readOnly &&
          choices.held &&
          heldSession(selectedSample) === choices.held.session
            ? { records: heldCount(choices.held), onsave: () => (savingInput = true) }
            : undefined}
          onjump={(step) => (jumpToStepId = step.id)}
          onassign={readOnly ? undefined : assignField}
          {describing}
          preview={(steps, sample, filter) => fetchPreview(steps, sample, { filter })}
        >
          {#snippet head()}<InlineError message={proposing.error} />{/snippet}
          {#snippet sampleMenu()}
            <SampleMenu
              samples={choices.samples}
              selected={selectedSample}
              {lastUsed}
              records={selectedSample && lastGoodResult && lastSample === selectedSample
                ? lastGoodResult.rows.length
                : null}
              tests={tests
                .filter((t) => t.pipeline === pipelineId)
                .map((t) => ({ id: t.id, name: t.name, sample: t.sample }))}
              standings={standings.of}
              test={relocking ? opened!.test : ''}
              ontest={openTest}
              held={choices.menuHeld}
              onpick={(id) => {
                if (opened) addressTest();
                opened = undefined;
                // The test's own sample has run already: closing the test leaves its records on screen.
                if (id === selectedSample) records?.clearFind();
                else void chooseSample(id);
              }}
              onadd={addSample}
            />
          {/snippet}
          {#snippet stage()}{@render stageChips()}{/snippet}
        </RecordsPane>
      </div>
      <LockTestDialog
        open={locking !== null}
        {relocking}
        name={relocking ? (tests.find((t) => t.id === opened?.test)?.name ?? '') : ''}
        fields={locking?.fields.length ?? 0}
        rows={locking?.rows.length ?? 0}
        onlock={lockShown}
        oncancel={() => (locking = null)}
      />
      <AddSampleDialog
        open={capturing || adding || savingOutput !== null || savingInput}
        start={capturing ? 'capture' : savingOutput ? 'output' : savingInput ? 'input' : undefined}
        target={captureAt ?? captureTarget}
        editing={captureAt || !editedSource ? undefined : { source: editedSource, maxMatches: 100 }}
        onuse={useCapture}
        output={savingOutput ? () => outputOf(savingOutput!.rows, savingOutput!.fields) : undefined}
        input={savingInput && choices.held ? choices.held : undefined}
        oncancel={() => {
          capturing = false;
          adding = false;
          savingOutput = null;
          savingInput = false;
          captureAt = null;
        }}
        onsaved={readOnly
          ? undefined
          : savingOutput
            ? savedOutput
            : savingInput
              ? savedInput
              : captured}
      />
    {/if}
  </SectionShell>
  {#if loaded}
    <SaveBar
      dirty={isDirty || neverSaved}
      {saving}
      onsave={save}
      ondiscard={isDirty ? discard : undefined}
    />
  {/if}
{/if}

<style>
  .head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    row-gap: 0.5rem;
    gap: 0.5rem;
    margin-bottom: 1rem;
  }

  .edit-name {
    display: inline-flex;
    color: var(--dim);
    cursor: text;
  }

  .changed-badge {
    font-size: var(--text-micro);
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    border: 1px solid var(--accent);
    border-radius: 999px;
    padding: 0 0.45rem;
    color: var(--accent);
  }

  /* The name is the page's title, so it is set like one and edited in place
     rather than in a field of its own below it. */
  .title {
    font-family: var(--font-display);
    font-size: var(--text-title);
    font-weight: 600;
    color: var(--ink);
    background: none;
    border: 1px solid transparent;
    border-radius: var(--radius);
    padding: 0.15rem 0.35rem;
    min-width: min(18rem, 100%);
  }

  .title:hover {
    border-color: var(--border);
  }

  .columns {
    display: grid;
    gap: 0.75rem;
    margin-top: 0.5rem;
    align-items: start;
  }

  /* Below this the two halves stack, and the divider has nothing to divide. */
  @media (max-width: 1000px) {
    .columns {
      grid-template-columns: 1fr !important;
    }

    .columns > :global(.divider) {
      display: none;
    }
  }

  .stage {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    margin: 0.6rem 0 0.4rem;
    font-size: var(--text-label);
  }

  .stage-errors {
    width: min(32rem, 80vw);
    padding: 0.5rem;
    color: var(--error);
    font-size: var(--text-label);
  }

  .stage-errors ul {
    margin: 0;
    padding-left: 1.2rem;
  }

  /* The steps sit on the panel, so a step at rest is drawn by its own
     `--field` surface (STYLE_GUIDE.md, "Cards"). */
  .builder {
    margin-bottom: 0.8rem;
    padding: 0.5rem;
    border-radius: var(--radius-card);
    background: var(--panel);
  }

  .save-message {
    color: var(--ink);
    font-size: var(--text-label);
  }

  /* What the proposal read, over the steps it made. */
  .proposed {
    margin: 0 0 0.5rem;
    color: var(--dim);
    font-size: var(--text-label);
  }

  label {
    display: block;
    font-size: var(--text-body);
    font-weight: 600;
    margin: 0 0 0.35rem;
  }

  /* The label register: the field's name, weight 600. */
  .field-name {
    display: flex;
    align-items: center;
    font-weight: 600;
  }

  .run-row {
    display: flex;
    gap: 0.6rem;
    align-items: center;
    margin-top: 1rem;
    flex-wrap: wrap;
  }

  .inline-checkbox {
    display: flex;
    align-items: center;
    gap: 0.35rem;
    font-size: var(--text-label);
    font-weight: 400;
    color: var(--dim);
    margin: 0;
  }

  /* A grid item is `min-width: auto` by default, so a step wider than the
     column would push into the output rather than scroll inside its own
     half. */
  .editor {
    min-width: 0;
    overflow-x: auto;
  }
</style>
