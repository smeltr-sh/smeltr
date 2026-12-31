<!--
  A saved sample on a page of its own: its name, the source it stands for, and its records
  (`sampleEdit.ts`). Ticking records and keeping or removing them, editing a record's cells and
  pasting more all change a draft (`HeldEditor`); Save writes it in one commit under the same id,
  so every test on the sample still finds it.

  An edit is a changed input to every test on the sample, so those are named before the save,
  which goes through whatever they would say: a config that breaks a test is always saved.
-->
<script lang="ts">
  import { HeldEditor } from './heldEditor.svelte';
  import HeldEdit from './HeldEdit.svelte';
  import SaveBar from './SaveBar.svelte';
  import SaveConflictPanel from './SaveConflict.svelte';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import type { ChangeRow } from './diff';
  import { announceNames } from './nav';
  import { listTests } from './api/tests';
  import { provideValidation } from './validation.svelte';
  import Button from './Button.svelte';
  import Field from './Field.svelte';
  import Locked from './Locked.svelte';
  import { editable } from './access';
  import CrossButton from './CrossButton.svelte';
  import Clamped from './Clamped.svelte';
  import ShowAll, { SHOWN } from './ShowAll.svelte';
  import { untrack } from 'svelte';
  import { SvelteSet } from 'svelte/reactivity';
  import FindBox, { type FindFilter, type FindRefusal } from './FindBox.svelte';
  import FindError from './FindError.svelte';
  import { getSample, putSample, type SampleDto } from './api/samples';
  import { previewPipeline } from './api/preview';
  import type { CaptureColumnDto, CapturedRowDto } from './api/capture';
  import { buildFileConfig } from './pipeline';
  import {
    cellMistyped,
    cellText,
    editTable,
    matches,
    pastedRows,
    withCell,
    type EditColumn,
  } from './sampleEdit';

  let { id }: { id: string } = $props();

  /** A draft record, keyed so a row keeps its tick and its place while others are removed. */
  type Row = { key: number; row: CapturedRowDto; changed: boolean };

  /** The sample's records and the columns they are read by. Replace them whole on each change: Svelte does not track
   * what is in them (`$state.raw`), so a change in place would not show. Tracking every value of a large sample would
   * make typing lag. */
  type Records = {
    rows: Row[];
    /** The table's columns, and those the editor shows of them. */
    table: CaptureColumnDto[];
    columns: EditColumn[];
  };
  /** What the page edits besides them. */
  type Form = { name: string; source: string; pasted: string };
  type Draft = Form & Records;

  let sample: SampleDto | null = $state(null);
  let form: Form = $state({ name: '', source: '', pasted: '' });
  let records: Records = $state.raw({ rows: [], table: [], columns: [] });
  let draft: Draft = $derived({ ...form, ...records });
  /** The names of the tests run over this sample. */
  let tests: string[] = $state([]);
  let selected: Set<number> = $state(new Set());
  let editing: number | null = $state(null);
  let query = $state('');
  let find = $state<FindFilter>({ kind: 'none' });
  let findError = $state<FindRefusal | null>(null);
  let showAll = $state(false);
  const validation = provideValidation('samples');

  const editor: HeldEditor<Draft> = new HeldEditor<Draft>(() => `samples/${id}`, {
    get: () => draft,
    set: ({ name, source, pasted, ...rest }) => {
      form = { name, source, pasted };
      records = rest;
      selected = new Set();
      editing = null;
    },
    text: ({ name, source, rows, table, pasted }) =>
      JSON.stringify([name, source, rows.map((r) => r.row), table, pasted]),
    held: () => ({ value: JSON.stringify(draft), signature: editor.text, label: draft.name }),
    changes: (_, held) => changesIn(JSON.parse(held) as Draft),
  });

  const recordsOf = ({ rows, table, pasted }: Draft) => JSON.stringify([rows, table, pasted]);
  /** What bringing `held` back would change about the sample on screen. */
  function changesIn(held: Draft): ChangeRow[] {
    const said = [
      held.name !== draft.name && `renamed from "${draft.name}" to "${held.name}"`,
      held.source !== draft.source && `stands for ${held.source || 'no source'}`,
      recordsOf(held) !== recordsOf(draft) && 'changes its records',
    ];
    return said.filter((s) => s !== false).map((summary) => ({ kind: 'changed', summary }));
  }

  /** Puts `read` on the page, as it was read at `commit`. */
  function adopt(read: SampleDto, commit: string | undefined) {
    sample = read;
    const { rows, columns: table, shown: columns } = editTable(read);
    const { name, source = '' } = read;
    editor.adoptAt(
      {
        name,
        source,
        rows: rows.map((row, key) => ({ key, row, changed: false })),
        table,
        columns,
        pasted: '',
      },
      commit,
    );
  }

  void editor.run(async () => {
    const got = await getSample(id);
    if (!got.ok || !got.sample) return false;
    adopt(got.sample, got.commit);
  });
  listTests().then((res) => {
    tests = res.tests.filter((t) => t.sample === id).map((t) => t.name);
  });
  $effect(() => announceNames({ [`samples/${id}`]: sample?.name ?? 'sample' }));

  // An expression runs over the sample as saved, through no steps: its rows are the saved records' places, which are
  // the draft's keys until the draft changes a record or drops one.
  const config = JSON.stringify(buildFileConfig('sample', 'sample', [], [], []));
  const evaluate = (expression: string) =>
    previewPipeline({ config, sample: id, showInternal: true, filter: expression });
  const keeps = (r: Row) =>
    find.kind === 'expression'
      ? find.rows.has(r.key)
      : find.kind !== 'keyword' || matches(r.row, find.text);
  let found = $derived(draft.rows.filter(keeps));
  let shown = $derived(showAll ? found : found.slice(0, SHOWN));
  let adding = $derived(pastedRows(draft.pasted, draft.table, draft.columns));
  let pasteError = $derived('error' in adding ? adding.error : '');
  let total = $derived(draft.rows.length + ('rows' in adding ? adding.rows.length : 0));
  let allShownTicked = $derived(shown.length > 0 && shown.every((r) => selected.has(r.key)));

  const setRows = (rows: Row[]) => (records = { ...records, rows });

  function tick(keys: number[], on: boolean) {
    const next = new Set(selected);
    for (const key of keys) {
      if (on) next.add(key);
      else next.delete(key);
    }
    selected = next;
  }

  /** Keeps the ticked records, or drops them: across the whole sample, not only the rows a search shows. */
  function keepTicked(keep: boolean) {
    setRows(draft.rows.filter((r) => selected.has(r.key) === keep));
    selected = new Set();
    editing = null;
  }

  // Which long cells the reader has opened, by record and column.
  const opened = new SvelteSet<string>();
  /** Past this many characters a cell is given room to be read in: with every internal field a column, the table
   * would otherwise squeeze it to a sliver. */
  const LONG = 60;

  function open(e: Event, key: number) {
    if (editable() && !(e.target as Element).closest('.tick, .right, .more')) editing = key;
  }

  function remove(key: number) {
    setRows(draft.rows.filter((r) => r.key !== key));
    tick([key], false);
    if (editing === key) editing = null;
  }

  function setCell(key: number, column: EditColumn, text: string) {
    setRows(
      draft.rows.map((r) =>
        r.key === key
          ? { ...r, row: withCell(r.row, draft.columns, column, text), changed: true }
          : r,
      ),
    );
  }

  async function save(): Promise<boolean> {
    if (!sample || 'error' in adding) return false;
    // What was pasted becomes records of the draft, so the box is empty once they are saved.
    const next = draft.rows.reduce((max, r) => Math.max(max, r.key + 1), 0);
    const added = adding.rows.map((row, i) => ({ key: next + i, row, changed: true }));
    setRows([...draft.rows, ...added]);
    form.pasted = '';
    const edited = {
      ...sample,
      name: draft.name.trim(),
      source: draft.source.trim() || undefined,
      columns: draft.table,
      rows: draft.rows.map((r) => r.row),
    };
    const res = await editor.send(draft, () => putSample(edited, editor));
    if (!res?.ok) return false;
    if (editor.gone) return true;
    // The leader stamps the records it was sent, so they are read again, unless that would lose an edit
    // or a save made since.
    const got = await getSample(id);
    const latest = editor.readAtCommit === (res.commit ?? null);
    if (got.sample && latest && !editor.gone && !editor.isDirty) adopt(got.sample, got.commit);
    return true;
  }

  let canSave = $derived(draft.name.trim() !== '' && total > 0 && pasteError === '');
  $effect(() => {
    if (!canSave) return untrack(() => validation.mark());
  });
</script>

<SectionShell>
  {#if editor.loading}
    <p class="dim">Loading…</p>
  {:else if !editor.loadFailed}
    <PageHeader title={draft.name}>
      <a class="btn" href={`#/build/pipelines/for/${encodeURIComponent(id)}`}>Run in a pipeline</a>
    </PageHeader>
    {#if editor.moved}
      <HeldEdit
        what="this sample"
        rows={editor.moved.rows}
        onrestore={() => editor.restoreHeld()}
        ondiscard={() => editor.dropHeld()}
      />
    {/if}
    {#if editor.conflict}
      <SaveConflictPanel conflict={editor.conflict} onRetry={() => save()} />
    {/if}
    <div class="form">
      <div class="pair">
        <Field required label="Name"><input bind:value={form.name} required /></Field>
        <Field optional label="Source it stands for"><input bind:value={form.source} /></Field>
      </div>

      <Field label="Records" group readable>
        <div class="actions">
          <div class="search">
            <FindBox
              bind:query
              bind:filter={find}
              bind:error={findError}
              {evaluate}
              paused={editor.isDirty}
              remember={`smeltr-sample-expressions:${id}`}
              id="find-records"
              label="Search records"
              placeholder="Search records"
            />
          </div>
          <span class="count">{selected.size} of {draft.rows.length} selected</span>
          <span class="spacer"></span>
          <Locked>
            <Button
              type="button"
              class="compact"
              disabled={selected.size === 0 ? 'Select rows first.' : ''}
              onclick={() => keepTicked(true)}>Keep only selected</Button
            >
            <Button
              type="button"
              class="compact"
              disabled={selected.size === 0
                ? 'Select rows first.'
                : selected.size === draft.rows.length
                  ? 'A sample keeps at least one row.'
                  : ''}
              onclick={() => keepTicked(false)}>Remove selected</Button
            >
          </Locked>
        </div>
        <FindError refusal={findError} />
        {#if find.kind === 'paused'}
          <p class="dim">
            Not applied: an expression filters the saved sample, and you have unsaved changes.
          </p>
        {/if}
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th class="tick pin">
                  <input
                    type="checkbox"
                    aria-label="Select every record shown"
                    checked={allShownTicked}
                    onchange={(e) =>
                      tick(
                        shown.map((r) => r.key),
                        e.currentTarget.checked,
                      )}
                  />
                </th>
                <th class="num pin">#</th>
                {#each draft.columns as c (c.name)}
                  <th class="mono"
                    >{c.name}{#if c.type}<small>{c.type}</small>{/if}</th
                  >
                {/each}
                <th class="pin end"></th>
              </tr>
            </thead>
            <tbody>
              {#each shown as r (r.key)}
                <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_noninteractive_element_interactions -->
                <!-- Tabbing into a record opens it as surely as a click. Its tick and its remove leave it as it
                   is: opening grows the row, and the next tick would land on the wrong place. -->
                <tr
                  class:open={editing === r.key}
                  class:changed={r.changed && editing !== r.key}
                  onclick={(e) => open(e, r.key)}
                  onfocusin={(e) => open(e, r.key)}
                >
                  <td class="tick pin">
                    <input
                      type="checkbox"
                      aria-label={`Select record ${r.key + 1}`}
                      checked={selected.has(r.key)}
                      onchange={(e) => tick([r.key], e.currentTarget.checked)}
                    />
                  </td>
                  <td class="mono dim num pin">{r.key + 1}</td>
                  {#each draft.columns as c (c.name)}
                    {#if editing === r.key}
                      <td>
                        <input
                          class="mono"
                          aria-label={`${c.name}, record ${r.key + 1}`}
                          aria-invalid={cellMistyped(r.row, c)}
                          value={cellText(r.row, c)}
                          onchange={(e) => setCell(r.key, c, e.currentTarget.value)}
                          onkeydown={(e) => {
                            // Enter settles the cell, as in a grid, rather than saving the whole sample.
                            if (e.key !== 'Enter') return;
                            e.preventDefault();
                            setCell(r.key, c, e.currentTarget.value);
                          }}
                        />
                      </td>
                    {:else}
                      {@const text = cellText(r.row, c)}
                      {@const at = `${r.key}/${c.name}`}
                      <td
                        class="mono"
                        class:long={text.length > LONG}
                        class:error={cellMistyped(r.row, c)}
                      >
                        <Clamped
                          {text}
                          open={opened.has(at)}
                          ontoggle={() => (opened.has(at) ? opened.delete(at) : opened.add(at))}
                          label={`${c.name}, record ${r.key + 1}`}
                        />
                      </td>
                    {/if}
                  {/each}
                  <td class="right pin end">
                    <Locked
                      ><CrossButton
                        removes
                        label={`Remove record ${r.key + 1}`}
                        onclick={(e) => {
                          e.stopPropagation();
                          remove(r.key);
                        }}
                      /></Locked
                    >
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
        {#if found.length > shown.length}
          <ShowAll
            shown={shown.length}
            of={String(found.length)}
            onshowall={() => (showAll = true)}
          />
        {/if}
      </Field>

      <Field label="Add records" error={pasteError || null}>
        <textarea rows="2" placeholder="One record per line" bind:value={form.pasted}></textarea>
      </Field>

      {#if tests.length > 0}
        <p class="critical">Re-lock after saving: {tests.join(', ')}</p>
      {/if}
    </div>
    <SaveBar
      dirty={editor.isDirty}
      saving={editor.saving}
      onsave={() => void save()}
      ondiscard={() => editor.discard()}
    />
  {/if}
</SectionShell>

<style>
  .form {
    display: grid;
    gap: 0.7rem;
  }
  .pair {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 0.8rem;
  }
  @media (max-width: 720px) {
    .pair {
      grid-template-columns: 1fr;
    }
  }
  .pair input,
  textarea {
    width: 100%;
    box-sizing: border-box;
  }
  .actions {
    display: flex;
    align-items: center;
    gap: 0.5rem;
  }
  .spacer {
    flex-grow: 1;
  }
  .search {
    display: flex;
    flex: 1;
    max-width: 24rem;
  }
  .count {
    color: var(--dim);
    font-size: var(--text-note);
  }
  td.long {
    min-width: 28rem;
  }
  .table-wrap {
    overflow-x: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: var(--text-body);
  }
  th,
  td {
    text-align: left;
    padding: 0.25rem 0.4rem;
    border-bottom: 1px solid var(--border);
    vertical-align: middle;
  }
  th {
    color: var(--dim);
    font-weight: 600;
    font-size: var(--text-label);
    white-space: nowrap;
  }
  th small {
    display: block;
    font-family: var(--mono);
    font-weight: 400;
    font-size: var(--text-note);
  }
  /* A cell is as wide closed as open, so the headers of other columns cannot squeeze its text into a strip. */
  td.mono:not(.num) {
    min-width: 6rem;
  }
  td input:not([type='checkbox']) {
    width: 100%;
    min-width: 6rem;
    box-sizing: border-box;
  }
  .tick {
    width: 2rem;
    box-sizing: border-box;
  }
  /* With every field a column the table runs past the screen and scrolls; a record's tick, number and remove stay in
     view at its edges. Opaque, so the fields scroll under them. */
  .pin {
    position: sticky;
    left: 0;
    z-index: 1;
    background: var(--bg);
  }
  .num.pin {
    left: 2rem;
  }
  .pin.end {
    left: auto;
    right: 0;
  }
  .right {
    text-align: right;
  }
  /* The record being edited: the open rail every open thing takes. */
  tr.open > .tick {
    box-shadow: inset 3px 0 0 var(--accent);
  }
  /* A record changed in this draft, marked as a diff marks one (STYLE_GUIDE.md, "Cards"). */
  tr.changed {
    background: color-mix(in oklch, var(--added) 7%, transparent);
  }
  tr.changed > .tick {
    box-shadow: inset 3px 0 0 var(--added);
  }
  tr.changed > .pin {
    background: color-mix(in oklch, var(--added) 7%, var(--bg));
  }
</style>
