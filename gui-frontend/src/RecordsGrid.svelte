<!--
  Records as a grid: each row a record, each shown field a column, each row opening on its
  record (`RecordFields`), with the find box, the Fields menu and the View menu over them. A row
  is a record on either side of what was done to it, so a cell and an opened record show what
  changed. The pipeline's preview (`RecordsPane`) and a route preview (`RoutePreview`) both draw
  their records here; what only one of them has comes in through its snippets.
-->
<script module lang="ts">
  import type { NumberedStep, Step } from './pipeline';
  import type { Difference } from './api';
  import type { Describing } from './columnDescriptions';

  /** One row: a record on either side of what was done to it. */
  export type GridRow = {
    /** Unique among the rows: what a row is opened, sorted and kept by. */
    key: number;
    /** What the row number column shows. Two rows from one record share it. */
    label: string;
    before: unknown;
    after: unknown;
    /** Nothing came out of the record. */
    dropped: boolean;
    /** Why the record failed. Each says what raised it, with a jump to it where there is one. */
    exceptions: { message: string; by?: { label: string; onjump: () => void } }[];
  };

  /** A chip in the find box: the rows it keeps. */
  export type FindChip =
    | { kind: 'failing' | 'dropped' | 'changed' | 'differs' }
    | { kind: 'has'; path: string }
    | {
        kind: 'rows';
        /** Tells two chips apart. */
        key: string;
        label: string;
        failing: boolean;
        keeps: (row: GridRow) => boolean;
      };

  /** What a lead column's cell says: its text, then a dimmed note. */
  export type LeadCell = { text: string; note?: string };

  /** A column ahead of the fields, named and filled by the caller. It sorts and sizes like a field. */
  export type LeadColumn = { name: string; cell: (row: GridRow) => LeadCell };

  function leadText(c: LeadCell): string {
    return c.note ? (c.text ? `${c.text} ${c.note}` : c.note) : c.text;
  }

  /** The test on screen. When it is `ready`, on its sample's run, the grid shows what the test checks, one
   * time; after that the fields and rows are the reader's. `rowOf` numbers a row as the test does; without it, a row
   * is numbered by its key. */
  export type TestOnScreen = {
    test: string;
    ready: boolean;
    rowOf?: (row: GridRow) => number;
    /** Each test row's documents in the order a test lists them: the key of the row that shows each, or none where it
     * is not on screen. Without it, each row is one document. */
    documents?: Map<number, (number | undefined)[]>;
    /** Where the leader's run of the test over the steps on screen differs from what it locks. */
    differences?: Difference[];
  };

  /** The steps that touched a field, in the order they ran, each with its number in the step list. */
  export type Touched = (path: string) => NumberedStep[];
</script>

<script lang="ts">
  import Ticked from './Ticked.svelte';
  import ChevronIcon from './ChevronIcon.svelte';
  import { untrack, type Snippet } from 'svelte';
  import StateMark from './StateMark.svelte';
  import { SvelteMap, SvelteSet } from 'svelte/reactivity';
  import { store, storedJson } from './stored';
  import RecordFields from './RecordFields.svelte';
  import FindBox, { type FindFilter, type FindRefusal } from './FindBox.svelte';
  import FindError from './FindError.svelte';
  import RemovableChip from './RemovableChip.svelte';
  import FieldsMenu from './FieldsMenu.svelte';
  import ChipPicker from './ChipPicker.svelte';
  import GlyphMark from './GlyphMark.svelte';
  import { ICONS } from './icons';
  import Toggle from './Toggle.svelte';
  import SortButton from './SortButton.svelte';
  import FoldAllButton from './FoldAllButton.svelte';
  import { TableSort } from './sort.svelte';
  import { formatDiffValue } from './diff';
  import { rowDifferences, type RowDifference } from './testDiff';
  import { NAMED_FIRST } from './schemas';
  import ShowAll from './ShowAll.svelte';
  import {
    countStates,
    fieldAt,
    fromRecord,
    leafMap,
    pathsOf,
    splitPath,
    typeAt,
    type Declared,
  } from './recordDiff';
  import {
    getTest,
    isInternal,
    isTagField,
    type DictionaryOut,
    type MissingField,
    type PreviewResult,
    type TestDto,
    testFields,
  } from './api';

  let {
    rows,
    nullsByDefault = false,
    chosen = true,
    declared = { before: null, after: null },
    remember,
    openOn,
    dictionary,
    lacking = [],
    evaluate = null,
    touched,
    onjump,
    onassign,
    describing,
    leads = [],
    test,
    bar,
    above,
    actions,
    empty,
  }: {
    /** The rows, or none before there is anything to show. */
    rows: GridRow[] | null;
    /** Whether null fields show while the reader has not chosen. */
    nullsByDefault?: boolean;
    /** Whether the reader has chosen a sample. Until then only the Fields menu of what the steps
     * declare is drawn. */
    chosen?: boolean;
    /** Each side's record type, null where that side did not compile. */
    declared?: { before: Declared | null; after: Declared | null };
    /** What the field choice and the recent expressions are remembered under. */
    remember: string;
    /** A new value opens the first failing row, or else the first: a new sample opens on a record
     * rather than a wall of lines, and a rerun of the same one leaves the reader's choice alone. */
    openOn: unknown;
    /** The pipeline's dictionary, which the Fields menu lists. */
    dictionary?: DictionaryOut;
    /** The fields the schemas the records are for require or recommend and the rows lack. */
    lacking?: MissingField[];
    /** Runs an expression over the records; without it the find box searches by keyword. */
    evaluate?: ((expression: string) => Promise<PreviewResult>) | null;
    /** The steps that touched each field of the row `key`. */
    touched?: (key: number) => Touched;
    onjump?: (step: Step) => void;
    /** Writes a field in an eval step; absent where there is none to write it in. */
    onassign?: (path: string) => void;
    /** What describes the pipeline's fields; absent where no descriptions show. */
    describing?: Describing;
    /** Columns ahead of the fields. */
    leads?: LeadColumn[];
    test?: TestOnScreen;
    /** Ahead of the Fields menu, on the bar over the grid. */
    bar?: Snippet;
    /** Between the find box and the grid. */
    above?: Snippet;
    /** Beside the count of the rows the find box keeps. It is given those rows, and the fields shown. */
    actions?: Snippet<[GridRow[], string[]]>;
    /** In place of the grid while there are no rows. */
    empty?: Snippet;
  } = $props();

  // How a record is drawn, the reader's own, kept in this browser for every grid. Only what
  // changed: a mapping step rewrites most of a record, so the filter is what makes a later step's
  // handful of changes findable without reading the whole thing.
  const VIEW_KEY = 'smeltr-records-view';
  type View = {
    changedOnly: boolean;
    fullPaths: boolean;
    showTypes: boolean;
    descriptions: boolean;
  };
  const VIEW: View = { changedOnly: false, fullPaths: false, showTypes: true, descriptions: true };
  const savedView = storedJson<Record<string, unknown>>(VIEW_KEY, {});
  let view = $state<View>({ ...VIEW });
  for (const k of Object.keys(VIEW) as (keyof View)[]) {
    const saved = savedView?.[k];
    if (typeof saved === 'boolean') view[k] = saved;
  }
  $effect(() => store(VIEW_KEY, JSON.stringify(view)));
  let viewOpen = $state(false);
  let nullsKey = $derived(`smeltr-workspace-nulls:${remember}`);
  let nulls = $derived(storedJson(nullsKey, nullsByDefault));
  function showNulls(show: boolean) {
    nulls = show;
    store(nullsKey, JSON.stringify(show));
  }

  /** Each column's type, from the side the grid's cells show: after, or before where the field was
   * removed. The head shows it as a declaration does, `status: i64`, so a field nothing declares
   * shows none. */
  let columnTypes = $derived.by(() => {
    return new Map(
      columns.map((path) => {
        const after = typeAt(declared.after, path);
        const type = after === 'undeclared' ? typeAt(declared.before, path) : after;
        return [path, type === 'undeclared' ? null : type];
      }),
    );
  });

  // Each row's leaves, both sides, by path: what a cell, the search and the
  // sort read, without diffing a row nobody is looking at.
  type RowMaps = { before: Map<string, unknown>; after: Map<string, unknown> };
  // A side is read once per value rather than once per run: a rerun keeps its sample's records.
  const leaves = new WeakMap<object, Map<string, unknown>>();
  function leavesOf(value: unknown): Map<string, unknown> {
    if (value === null || typeof value !== 'object') return leafMap(value);
    let m = leaves.get(value);
    if (!m) leaves.set(value, (m = leafMap(value)));
    return m;
  }
  let rowsMaps: RowMaps[] = $derived(
    (rows ?? []).map((row) => ({ before: leavesOf(row.before), after: leavesOf(row.after) })),
  );
  /** The fields the rows have, but for a null one that a schema requires: that one is a `missingColumns`. */
  let allColumns = $derived(
    pathsOf(rowsMaps.flatMap((m) => [m.before, m.after])).filter(
      (path) => fieldCounts.has(path) || !missing.has(path),
    ),
  );

  /** What a cell shows: what the field became, or what it was if it was taken away. */
  function cellValue(m: RowMaps, path: string): unknown {
    return m.after.has(path) ? m.after.get(path) : m.before.get(path);
  }

  // How many records have a value in each field after the step. A field with values only before is here with a count of 0,
  // and a field that is null on every row is not here.
  let fieldCounts = $derived.by(() => {
    const counts = new Map<string, number>();
    const count = (side: Map<string, unknown>, by: number) => {
      for (const [p, v] of side) if (v !== null) counts.set(p, (counts.get(p) ?? 0) + by);
    };
    for (const m of rowsMaps) {
      count(m.before, 0);
      count(m.after, 1);
    }
    return counts;
  });

  let declaredTypes = $derived(new Map(dictionary?.compiled.fields ?? []));
  /** The fields the schemas require and the rows lack, by path: each a column, as what the reader must fix. */
  let missing = $derived(
    new Map(lacking.filter((m) => m.requirement === 'required').map((m) => [m.path, m])),
  );
  /** The fields the rows lack by the schema asking for them, each schema's required and recommended apart. */
  let lackingBySchema = $derived.by(() => {
    const out = new Map<string, Record<MissingField['requirement'], MissingField[]>>();
    for (const m of lacking) {
      const of = out.get(m.schema) ?? { required: [], recommended: [] };
      of[m.requirement].push(m);
      out.set(m.schema, of);
    }
    return out;
  });
  /** The schemas whose recommended fields the reader asked to see all of. */
  const lackingAll = new SvelteSet<string>();

  /** Every field the records hold, and every field the steps declare that none of them
   * do, which the Fields menu lists as held by none. A declared struct a record fills is its
   * fields, not one of its own. */
  let menuFields = $derived.by(() => {
    const paths = new Set(allColumns);
    for (const [path] of dictionary?.compiled.fields ?? []) {
      if (path.includes('*')) continue;
      if (allColumns.some((c) => c.startsWith(path + '.') || c.startsWith(path + '['))) continue;
      paths.add(path);
    }
    for (const path of missing.keys()) paths.add(path);
    return [...paths].sort().map((path) => ({
      path,
      type: declaredTypes.get(path) ?? missing.get(path)?.written_as ?? null,
      count: fieldCounts.get(path) ?? 0,
      requiredBy: missing.get(path)?.schema,
    }));
  });

  // What the reader chose for each field they touched, and the default for the
  // rest: a step added along the way brings its fields with it, instead of
  // arriving invisible behind a choice made before they existed. The default is
  // the fields most records hold, up to a grid's worth, so it moves with the
  // records shown; a choice does not. A field under a `__`
  // key is internal, smeltr's own and never delivered, so it starts hidden,
  // and an unfolded row shows it only while its column is shown. So do the
  // fields that are null on every row, while null fields are off. The
  // exception tag's fields that are null on every row start hidden even when
  // null fields are on.
  const DEFAULT_FIELDS = 50;
  const startsHidden = (path: string) =>
    isInternal(path) ||
    (rowsMaps.length > 0 && !fieldCounts.has(path) && (!nulls || isTagField(path)));
  let shownByDefault = $derived(
    new Set(
      menuFields
        .filter((f) => !startsHidden(f.path))
        .sort((x, y) => y.count - x.count || (x.path < y.path ? -1 : 1))
        .slice(0, DEFAULT_FIELDS)
        .map((f) => f.path)
        // What a schema requires and the rows lack is what the reader needs to see.
        .concat([...missing.keys()]),
    ),
  );
  let chosenFields = $state(new SvelteMap<string, boolean>());
  const isShown = (path: string) => chosenFields.get(path) ?? shownByDefault.has(path);
  let columns = $derived(allColumns.filter(isShown));
  /** A column for each shown field the rows lack and a schema requires, after the rows' own. */
  let missingColumns = $derived(
    [...missing.values()].filter((m) => isShown(m.path) && !allColumns.includes(m.path)),
  );
  /** How many columns the grid draws: the fields, the fold, the row number and the lead. */
  let spanned = $derived(columns.length + missingColumns.length + 2 + leads.length);

  const unfoldedPath = (path: string) => !startsHidden(path) || isShown(path);

  function showFields(paths: string[], show: boolean) {
    for (const path of paths) chosenFields.set(path, show);
  }

  // The field choice is the reader's own, remembered per grid in this browser. Showing a test's fields is no choice
  // of the reader's, so a test's are kept apart from the reader's.
  const fieldsKey = (key: string) => `smeltr-workspace-fields:${key}${test ? ' test' : ''}`;
  $effect(() => {
    const key = fieldsKey(remember);
    untrack(() => {
      chosenFields.clear();
      const saved = storedJson<unknown>(key, {});
      if (saved && typeof saved === 'object' && !Array.isArray(saved))
        for (const [path, shown] of Object.entries(saved))
          if (typeof shown === 'boolean') chosenFields.set(path, shown);
    });
  });
  $effect(() => {
    const saved = JSON.stringify(Object.fromEntries(chosenFields));
    store(
      untrack(() => fieldsKey(remember)),
      saved === '{}' ? null : saved,
    );
  });

  // A record is a line until asked for, and any number can be open at once:
  // comparing two is reading down the page rather than remembering the last.
  let expanded = $state(new SvelteSet<number>());

  function toggleRow(key: number) {
    if (expanded.has(key)) expanded.delete(key);
    else expanded.add(key);
  }

  // Every current row, rather than a count: `expanded` keeps the rows a
  // reader opened across a rerun, so after fewer rows its size can
  // exceed the rows on screen and a count would leave `Fold all` unreachable.
  let allOpen = $derived(
    rows !== null && rows.length > 0 && rows.every((r) => expanded.has(r.key)),
  );

  function toggleAll() {
    if (allOpen) expanded.clear();
    else for (const row of rows ?? []) expanded.add(row.key);
  }

  let openedFor: unknown = undefined;
  $effect(() => {
    const [now, on] = [rows, openOn];
    if (!now || on === undefined || on === openedFor) return;
    openedFor = on;
    const first = now.find((r) => r.exceptions.length > 0) ?? now[0];
    if (first) untrack(() => expanded.add(first.key));
  });

  /** What was done to a row's shown fields, for the head of its record. */
  function rowMarks(m: RowMaps) {
    return countStates(
      pathsOf([m.before, m.after])
        .filter(unfoldedPath)
        .map((path) => fieldAt(m.before, m.after, path)!),
    );
  }

  // -- the window -------------------------------------------------------------
  //
  // A thousand rows of five hundred cells is more than a page draws and stays
  // responsive, so the grid draws the rows near the viewport and a spacer
  // stands for the rest. A folded row is one line, as tall as the first one
  // drawn; an opened row's record is measured once it is drawn.

  const OVERSCAN = 20;
  let tbody = $state<HTMLElement | undefined>();
  let rowHeight = $state(24);
  let openHeights: Record<number, number> = $state({});
  /** How wide the grid shows, which an opened record wraps to however wide its columns run. */
  let paneWidth = $state(0);
  /** The viewport, from the top of the grid's body. */
  let viewport = $state({ top: 0, bottom: 1080 });

  function measure() {
    if (!tbody) return;
    const top = tbody.getBoundingClientRect().top;
    // What shows of the grid: its own box where it scrolls itself, the window where the page does.
    const box = tbody.closest('.grid-wrap')!.getBoundingClientRect();
    viewport = {
      top: Math.max(0, box.top) - top,
      bottom: Math.min(window.innerHeight, box.bottom) - top,
    };
    const first = tbody.querySelector<HTMLElement>('tr.grid-row');
    if (first && first.offsetHeight > 0) rowHeight = first.offsetHeight;
  }

  $effect(() => {
    // Again whenever the rows change, since what sits above the grid may have too.
    void gridOrder;
    if (!tbody) return;
    measure();
    // Captured, so the grid hears whichever ancestor it is that scrolls.
    window.addEventListener('scroll', measure, { capture: true, passive: true });
    window.addEventListener('resize', measure);
    return () => {
      window.removeEventListener('scroll', measure, { capture: true });
      window.removeEventListener('resize', measure);
    };
  });

  let drawn = $derived.by(() => {
    const all = rows ?? [];
    const n = gridOrder.length;
    const tops = new Array<number>(n + 1);
    tops[0] = 0;
    for (let k = 0; k < n; k++) {
      const key = all[gridOrder[k]].key;
      tops[k + 1] = tops[k] + rowHeight + (expanded.has(key) ? (openHeights[key] ?? 0) : 0);
    }
    let first = 0;
    while (first < n && tops[first + 1] <= viewport.top) first++;
    let last = first;
    while (last < n && tops[last] < viewport.bottom) last++;
    const start = Math.max(0, first - OVERSCAN);
    const end = Math.min(n, last + OVERSCAN);
    return { start, end, above: tops[start], below: tops[n] - tops[end] };
  });

  // Widths fixed per column, from its head and the values it holds, so a column
  // does not jump as rows scroll past. Read off the first rows rather
  // than all of them: enough to size by, and the same whichever are drawn.
  const COLUMN_CH = 28;
  const COLUMN_MIN_CH = 6;
  const SIZED_ROWS = 200;
  let columnWidths = $derived.by(() => {
    const sized = rowsMaps.slice(0, SIZED_ROWS);
    return columns.map((path) => {
      const type = view.showTypes ? columnTypes.get(path) : null;
      // The name, `: ` and its type, and the sort arrow.
      let w = Math.max(COLUMN_MIN_CH, path.length + (type ? type.length + 2 : 0) + 2);
      for (const m of sized) {
        if (w >= COLUMN_CH) break;
        if (m.after.has(path) || m.before.has(path))
          w = Math.max(w, formatDiffValue(cellValue(m, path)).length);
      }
      return Math.min(w, COLUMN_CH);
    });
  });
  let leadWidths = $derived.by(() => {
    const sized = (rows ?? []).slice(0, SIZED_ROWS);
    return leads.map((lead) => {
      let w = Math.max(COLUMN_MIN_CH, lead.name.length + 2);
      for (const row of sized) {
        if (w >= COLUMN_CH) break;
        w = Math.max(w, leadText(lead.cell(row)).length);
      }
      return Math.min(w, COLUMN_CH);
    });
  });
  let missingWidths = $derived(
    missingColumns.map((m) =>
      Math.min(COLUMN_CH, m.path.length + (view.showTypes ? m.written_as.length + 2 : 0) + 4),
    ),
  );
  /** The row number, with room for a failing row's mark. */
  let indexWidth = $derived(Math.max(0, ...(rows ?? []).map((r) => r.label.length)) + 3);
  /** A column `ch` characters wide, with its padding. One pixel more keeps a glyph slightly wider
   * than `ch`, such as `→`, from ending in an ellipsis. */
  const colWidth = (ch: number) => `calc(${ch}ch + 1rem + 1px)`;
  let gridWidth = $derived(
    `max(100%, calc(${[...columnWidths, ...missingWidths].reduce((a, b) => a + b, 2 + indexWidth + leadWidths.reduce((a, b) => a + b, 0))}ch + ${spanned}rem + ${spanned}px))`,
  );

  // Keyed apart from the field paths: a record may carry a field named `row`, but
  // no field has an empty path.
  const ROW_KEY = '';
  /** A lead column's sort key. No field path starts with a NUL, so it cannot match a field's. */
  const leadKey = (lead: LeadColumn) => `\0${lead.name}`;
  const gridSort = new TableSort<string>();

  // -- the find box ----------------------------------------------------------
  //
  // A keyword keeps a row when one of its shown cells holds the text; an
  // expression runs over the records (`FindBox.svelte`). Chips beside the text
  // keep the rows that are failing, dropped, changed or hold a field, or that a
  // chip of the caller's keeps, each on top of the text and of each other.

  let chips = $state<FindChip[]>([]);
  const chipKey = (c: FindChip) =>
    c.kind === 'has' ? `has ${c.path}` : c.kind === 'rows' ? c.key : c.kind;
  function chipLabel(c: FindChip): string {
    if (c.kind === 'has') return `has ${c.path}`;
    if (c.kind === 'rows') return c.label;
    return CHIP_LABELS[c.kind];
  }
  const chipFailing = (c: FindChip) => c.kind === 'failing' || (c.kind === 'rows' && c.failing);

  /** Whether the find box has `c`, or one keyed as it is. */
  export function hasChip(c: FindChip): boolean {
    return chips.some((x) => chipKey(x) === chipKey(c));
  }

  /** Keeps the rows `c` keeps, on top of what the find box already keeps. */
  export function addChip(c: FindChip) {
    if (!hasChip(c)) chips = [...chips, c];
  }

  /** Empties the find box, for records it was not typed over. */
  export function clearFind() {
    outputQuery = '';
    chips = [];
  }

  let testRead = $state<TestDto | null>(null);
  let showedTest = false;
  /** The fields the test checks that the rows no longer hold. */
  let gone = $state<string[]>([]);
  /** How many of `gone` are named before "N more". */
  const GONE_LISTED = 3;
  let allGone = $state(false);
  // `test` is a new object whenever it gets ready, which is no new test to read.
  let read = '';
  $effect(() => {
    const id = test?.test;
    // Once the test is closed, `read` is cleared so the test is read afresh when opened again: closing put the rows
    // and fields back.
    if (!id) read = '';
    if (!id || id === read) return;
    read = id;
    // When another test is chosen, the grid shows it.
    testRead = null;
    showedTest = false;
    gone = [];
    void getTest(id).then((res) => {
      if (read === id) testRead = res.test ?? null;
    });
  });
  $effect(() => {
    if (showedTest || !testRead || !test?.ready || !rows) return;
    showedTest = true;
    const [dto, rowOf] = [testRead, test.rowOf ?? ((row: GridRow) => row.key)];
    untrack(() => showTest(dto, rowOf));
  });

  /** How each row on screen differs from what the test locks, by key, once the leader has run the test over it. */
  let diffs = $derived.by((): Map<number, RowDifference> | null => {
    if (!test?.ready || !test.differences || !rows) return null;
    return rowDifferences(
      test.differences,
      test.documents ?? new Map(rows.map((row) => [row.key, [row.key]])),
    );
  });

  /** Shows what `test` checks: its fields the rows still hold and nothing else, and a chip keeping its rows unless it
   * checks every row. A field it checks that the rows no longer hold is left out and named; if it was renamed, the
   * reader chooses it under its new name. */
  function showTest(test: TestDto, rowOf: (row: GridRow) => number) {
    clearFind();
    chosenFields.clear();
    const fields = testFields(test);
    const held = new Set(fields.filter((f) => allColumns.includes(f)));
    gone = fields.filter((f) => !held.has(f));
    for (const { path } of menuFields) chosenFields.set(path, held.has(path));
    const checked = new Set(test.shown.map((s) => s.row));
    if (rows?.every((row) => checked.has(rowOf(row)))) return;
    addChip({
      kind: 'rows',
      key: `test ${test.id}`,
      label: `Checked by ${test.name}`,
      failing: false,
      keeps: (row) => checked.has(rowOf(row)),
    });
  }

  /** The rows the find box keeps and the fields shown: what `actions` is given, for a caller acting from
   * outside the grid. */
  export function onScreen(): { rows: GridRow[]; fields: string[] } {
    return { rows: rows ? gridOrder.map((i) => rows![i]) : [], fields: columns };
  }

  /** Adds `c` to the find box, or takes it away. */
  export function toggleChip(c: FindChip) {
    if (hasChip(c)) chips = chips.filter((x) => chipKey(x) !== chipKey(c));
    else chips = [...chips, c];
  }

  // Whether a row changed, kept per run: it diffs every field of the
  // row, so it is asked only of rows a chip or a count needs.
  let changedRows = new Map<number, boolean>();
  let changedFor: typeof rowsMaps | undefined;
  function rowChanged(i: number): boolean {
    if (changedFor !== rowsMaps) {
      changedRows = new Map();
      changedFor = rowsMaps;
    }
    let known = changedRows.get(i);
    if (known === undefined) {
      const m = rowsMaps[i];
      known = pathsOf([m.before, m.after]).some(
        (p) => fieldAt(m.before, m.after, p)!.state !== 'unchanged',
      );
      changedRows.set(i, known);
    }
    return known;
  }

  function chipKeeps(c: FindChip, i: number): boolean {
    if (c.kind === 'has') return (rowsMaps[i].after.get(c.path) ?? null) !== null;
    const row = rows![i];
    if (c.kind === 'rows') return c.keeps(row);
    if (c.kind === 'failing') return row.exceptions.length > 0;
    if (c.kind === 'dropped') return row.dropped;
    if (c.kind === 'differs') return diffs?.has(row.key) ?? false;
    return rowChanged(i);
  }

  let failingCount = $derived((rows ?? []).filter((r) => r.exceptions.length > 0).length);

  const CHIP_LABELS = {
    failing: 'Failing',
    dropped: '⌫ Dropped',
    changed: '~ Changed by a step',
    differs: 'Differs from the test',
  } as const;

  // What the find box offers: the kinds of row a chip keeps, with how many there are, narrowed to what is typed.
  type FindItem = { kind: keyof typeof CHIP_LABELS; count: number; section?: undefined };
  let findItems = $derived.by((): FindItem[] => {
    const all = rows ?? [];
    const q = outputQuery.trim().toLowerCase();
    const counts = {
      failing: () => failingCount,
      dropped: () => all.filter((r) => r.dropped).length,
      changed: () => all.filter((_, i) => rowChanged(i)).length,
      differs: () => diffs?.size ?? 0,
    };
    return (Object.keys(CHIP_LABELS) as (keyof typeof CHIP_LABELS)[])
      .filter((kind) => !chips.some((c) => c.kind === kind))
      .filter((kind) => CHIP_LABELS[kind].toLowerCase().includes(q))
      .map((kind) => ({ kind, count: counts[kind]() }))
      .filter((k) => k.count > 0);
  });

  function pickFind(item: FindItem): boolean {
    addChip({ kind: item.kind });
    return true;
  }

  let outputQuery = $state('');
  let find = $state<FindFilter>({ kind: 'none' });
  let findError = $state<FindRefusal | null>(null);

  function matches(i: number): boolean {
    const row = rows?.[i];
    if (!row) return false;
    if (!chips.every((c) => chipKeeps(c, i))) return false;
    if (find.kind === 'expression') return find.rows.has(row.key);
    if (find.kind !== 'keyword') return true;
    const q = find.text.toLowerCase();
    const m = rowsMaps[i];
    return columns.some(
      (path) =>
        (m.after.has(path) || m.before.has(path)) &&
        formatDiffValue(cellValue(m, path)).toLowerCase().includes(q),
    );
  }

  // Indices, not rows: `rowsMaps` is position-parallel to the rows.
  let gridOrder = $derived.by(() => {
    const all = rows ?? [];
    const by: Record<string, (i: number) => number | string | undefined> = {
      [ROW_KEY]: (i) => all[i].key,
    };
    for (const lead of leads) by[leadKey(lead)] = (i) => leadText(lead.cell(all[i]));
    for (const path of columns)
      by[path] = (i) => {
        const v = cellValue(rowsMaps[i], path) ?? undefined;
        return v === undefined || typeof v === 'number' ? v : formatDiffValue(v);
      };
    return gridSort.apply(all.map((_, i) => i).filter(matches), by);
  });
</script>

{#snippet viewMenu()}
  <ChipPicker kind="columns" bind:open={viewOpen} title="View" ariaLabel="View">
    {#snippet face()}<GlyphMark glyph={ICONS.view} />{/snippet}
    {#snippet children()}
      <div class="view-menu">
        <label class="inline-checkbox"
          ><Toggle bind:checked={view.changedOnly} /> Only changed fields</label
        >
        <label class="inline-checkbox"><Toggle bind:checked={view.fullPaths} /> Full paths</label>
        <label class="inline-checkbox"><Toggle bind:checked={view.showTypes} /> Types</label>
        {#if declared.after}<label class="inline-checkbox"
            ><Toggle bind:checked={() => nulls, showNulls} /> Null fields</label
          >{/if}
        {#if describing}<label class="inline-checkbox"
            ><Toggle bind:checked={view.descriptions} /> Descriptions</label
          >{/if}
      </div>
    {/snippet}
  </ChipPicker>
{/snippet}

{#snippet fieldsMenu(records: number | null)}
  <FieldsMenu
    fields={menuFields}
    {records}
    shown={isShown}
    {dictionary}
    onshow={showFields}
    ondefault={() => chosenFields.clear()}
    {onassign}
    onhas={(path) => {
      showFields([path], true);
      addChip({ kind: 'has', path });
    }}
  />
{/snippet}

<div class="records">
  <div class="output-bar">
    {@render bar?.()}
    {#if rows && rows.length > 0}
      <span class="grow"></span>
      {@render fieldsMenu(rows.length)}
      {@render viewMenu()}
    {:else if !chosen && dictionary}
      <!-- No records to count, but the steps compiled: what they declare. -->
      <span class="grow"></span>
      {@render fieldsMenu(null)}
    {/if}
  </div>
  {#if rows && rows.length > 0}
    <div class="output-bar">
      <FindBox
        bind:query={outputQuery}
        bind:filter={find}
        bind:error={findError}
        {evaluate}
        remember={`smeltr-workspace-expressions:${remember}`}
        items={findItems}
        onpick={pickFind}
        id="find"
        label="Search the output"
        placeholder={evaluate
          ? 'Search the output, or filter with an expression such as status >= 500'
          : 'Search the output'}
      >
        {#snippet before()}{#each chips as c (chipKey(c))}<RemovableChip
              removeLabel={`remove ${chipKey(c)}`}
              onremove={() => toggleChip(c)}
              ><span class="find-chip"
                >{#if chipFailing(c)}<StateMark state="error" />
                {/if}{chipLabel(c)}</span
              ></RemovableChip
            >{/each}{/snippet}
        {#snippet option(item)}
          <span
            >{#if item.kind === 'failing'}<StateMark state="error" />
            {/if}{CHIP_LABELS[item.kind]}</span
          >
          <span></span>
          <span class="dim">{item.count}</span>
        {/snippet}
      </FindBox>
    </div>
  {/if}
  <FindError refusal={findError} />
  {@render above?.()}
  {#if chosen}
    <div class="output-actions">
      {#if rows && (outputQuery.trim() || chips.length > 0)}
        <span class="dim count">{gridOrder.length} of {rows.length} rows</span>
      {/if}
      {#if failingCount > 0}
        <button
          type="button"
          class="failing error-button"
          aria-pressed={chips.some((c) => c.kind === 'failing')}
          onclick={() => toggleChip({ kind: 'failing' })}
          ><StateMark state="error" /> {failingCount} failing</button
        >
      {/if}
      <span class="grow"></span>
      {#if test?.ready && gone.length > 0}
        {@const listed = allGone ? gone : gone.slice(0, GONE_LISTED)}
        <span class="critical"
          >Fields no longer in the rows: {listed.join(', ')}{#if listed.length < gone.length},
            <ShowAll
              more={gone.length - listed.length}
              onshowall={() => (allGone = true)}
            />{/if}</span
        >
      {/if}
      {@render actions?.(
        gridOrder.map((i) => rows![i]),
        columns,
      )}
    </div>
  {/if}

  {#if chosen}<div class="results">
      {#if !rows}
        {@render empty?.()}
      {:else if rows.length === 0}
        <p class="dim">No sample rows.</p>
      {:else}
        <!-- Fixed widths, so a column holds still as rows scroll past
       (`columnWidths`); a value wider than its column ends in an
       ellipsis, and opening the row shows it whole. -->
        <div class="grid-wrap" bind:clientWidth={paneWidth}>
          <table class="grid" style:width={gridWidth}>
            <colgroup>
              <col style:width="calc(2ch + 1rem)" />
              <col style:width={colWidth(indexWidth)} />
              {#each leadWidths as w, k (k)}
                <col style:width={colWidth(w)} />
              {/each}
              <!-- The last column takes what the pane has to spare. -->
              {#each [...columnWidths, ...missingWidths] as w, k (k)}
                <col style:width={k < spanned - 3 - leads.length ? colWidth(w) : undefined} />
              {/each}
            </colgroup>
            <thead>
              <tr>
                <th class="fold-cell"
                  ><FoldAllButton icon {allOpen} what="records" onclick={toggleAll} /></th
                >
                <th class="index-cell" aria-sort={gridSort.aria(ROW_KEY)}
                  ><SortButton sort={gridSort} key={ROW_KEY}>#</SortButton></th
                >
                {#each leads as lead (lead.name)}
                  <th class="cell ellipsis" aria-sort={gridSort.aria(leadKey(lead))}
                    ><SortButton sort={gridSort} key={leadKey(lead)}>{lead.name}</SortButton></th
                  >
                {/each}
                {#each columns as path (path)}
                  {@const name = splitPath(fromRecord(path))}
                  <th class="cell ellipsis" title={fromRecord(path)} aria-sort={gridSort.aria(path)}
                    ><SortButton sort={gridSort} key={path}
                      ><span class="head-name"
                        ><span class="path-prefix">{name.prefix}</span>{name.leaf}</span
                      >{#if view.showTypes && columnTypes.get(path)}<span class="head-type ellipsis"
                          >{': '}{columnTypes.get(path)}</span
                        >{/if}</SortButton
                    ></th
                  >
                {/each}
                {#each missingColumns as m (m.path)}
                  {@const name = splitPath(fromRecord(m.path))}
                  <th
                    class="cell missing-head ellipsis"
                    title="{m.schema} requires {fromRecord(m.path)}; the rows lack it"
                    ><span class="missing-name"
                      ><span class="head-name"
                        ><span aria-hidden="true">⚠&nbsp;</span><span class="path-prefix"
                          >{name.prefix}</span
                        >{name.leaf}</span
                      >{#if view.showTypes}<span class="head-type ellipsis"
                          >{': '}{m.written_as}</span
                        >{/if}</span
                    ></th
                  >
                {/each}
              </tr>
            </thead>
            <tbody bind:this={tbody}>
              {#if drawn.above > 0}
                <tr class="spacer" aria-hidden="true" style:height={`${drawn.above}px`}
                  ><td colspan={spanned}></td></tr
                >
              {/if}
              {#each gridOrder.slice(drawn.start, drawn.end) as i (rows[i].key)}
                {@const row = rows[i]}
                {@const m = rowsMaps[i]}
                {@const open = expanded.has(row.key)}
                {@const failing = row.exceptions.length > 0}
                <tr
                  class="grid-row"
                  class:dropped={row.dropped}
                  class:open
                  class:failing
                  class:differs={diffs?.has(row.key)}
                >
                  <td class="fold-cell">
                    <button
                      type="button"
                      class="icon"
                      aria-expanded={open}
                      aria-label={`row ${row.label}`}
                      onclick={() => toggleRow(row.key)}><ChevronIcon {open} /></button
                    >
                  </td>
                  <td class="index-cell"
                    >{#if failing}<StateMark state="error" />{/if}{row.label}</td
                  >
                  {#each leads as lead (lead.name)}
                    {@const c = lead.cell(row)}
                    <td class="cell ellipsis"
                      >{c.text}{#if c.note}{c.text ? ' ' : ''}<span class="dim">{c.note}</span
                        >{/if}</td
                    >
                  {/each}
                  {#each columns as path (path)}
                    {@const field = fieldAt(m.before, m.after, path)}
                    <td class="cell ellipsis">
                      {#if !field}
                        <span class="dim">&mdash;</span>
                      {:else if field.state === 'removed'}
                        <!-- What was taken away is what the grid is
                       being read for. The value stands, struck
                       through, rather than an em dash saying only
                       that something used to be here. -->
                        <span class="state-removed">{formatDiffValue(field.before)}</span>
                      {:else}
                        <span class="state-{field.state}" class:dim={field.after === null}
                          >{formatDiffValue(field.after)}</span
                        >
                      {/if}
                    </td>
                  {/each}
                  {#each missingColumns as m (m.path)}
                    <td class="cell ellipsis"><span class="missing">missing</span></td>
                  {/each}
                </tr>

                {#if open}
                  {@const marks = rowMarks(m)}
                  {@const differs = diffs?.get(row.key)}
                  <!-- Named apart from its row, which is named by its fold button. -->
                  <tr
                    class="expanded-row"
                    aria-label={`record ${row.label}`}
                    bind:offsetHeight={openHeights[row.key]}
                  >
                    <td
                      class="expanded-cell"
                      colspan={spanned}
                      style:--pane-width={`${paneWidth}px`}
                    >
                      <div class="row-head-wrap">
                        <div class="row-head">
                          <span class="row-index">row {row.label}</span>
                          <!-- Beside the row number: pushing it to the far
                         side needed the row-head to reliably span the
                         visible width, which a `colspan` cell wider
                         than the viewport does not give it. -->
                          {#if marks.added > 0}<span class="mark added">+{marks.added}</span>{/if}
                          {#if marks.removed > 0}<span class="mark removed"
                              >&minus;{marks.removed}</span
                            >{/if}
                          {#if marks.changed > 0}<span class="mark changed">~{marks.changed}</span
                            >{/if}
                          {#if row.dropped}
                            <span class="badge dropped-badge">dropped</span>
                          {/if}
                        </div>
                        {#each differs?.notes ?? [] as note}
                          <p class="differs-note">{note}</p>
                        {/each}
                        {#each row.exceptions as a}
                          <p class="exception">
                            {#if a.by}<button type="button" class="link" onclick={a.by.onjump}
                                >{a.by.label}</button
                              >{': '}{/if}<Ticked text={a.message} />
                          </p>
                        {/each}
                      </div>
                      <div class="record-body">
                        <RecordFields
                          before={row.before}
                          after={row.after}
                          keep={unfoldedPath}
                          {declared}
                          changedOnly={view.changedOnly}
                          fullPaths={view.fullPaths}
                          showTypes={view.showTypes}
                          nulls={nulls && !view.changedOnly}
                          touched={touched?.(row.key)}
                          locked={differs?.fields}
                          {onjump}
                          describing={view.descriptions ? describing : undefined}
                        />
                        {#each lackingBySchema as [schema, { required, recommended }] (schema)}
                          <div class="missing-fields">
                            {#if required.length > 0}
                              <p class="missing">Required by {schema}:</p>
                              {#each required as m (m.path)}
                                <span class="mono missing">{m.path}</span>
                                <span class="mono missing">{m.written_as}</span>
                                <span class="missing"><i>missing</i></span>
                              {/each}
                            {/if}
                            {#if recommended.length > 0}
                              <p class="lacking" class:after={required.length > 0}>
                                Recommended by {schema}:
                              </p>
                              {@const listed = lackingAll.has(schema)
                                ? recommended
                                : recommended.slice(0, NAMED_FIRST)}
                              {#each listed as m (m.path)}
                                <span class="mono lacking">{m.path}</span>
                                <span class="mono lacking">{m.written_as}</span>
                                <span class="lacking"><i>missing</i></span>
                              {/each}
                              {#if listed.length < recommended.length}
                                <ShowAll
                                  more={recommended.length - listed.length}
                                  onshowall={() => lackingAll.add(schema)}
                                />
                              {/if}
                            {/if}
                          </div>
                        {/each}
                      </div>
                    </td>
                  </tr>
                {/if}
              {/each}
              {#if drawn.below > 0}
                <tr class="spacer" aria-hidden="true" style:height={`${drawn.below}px`}
                  ><td colspan={spanned}></td></tr
                >
              {/if}
            </tbody>
          </table>
        </div>
      {/if}
    </div>{/if}
</div>

<style>
  /* The sample and what is shown of it on one row, and the search on the next: the search has a
     row of its own to be read in. */
  /* On a narrow screen the bar's controls wrap to a second line rather than run off it. */
  .output-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.5rem 0.7rem;
  }

  .output-bar + .output-bar {
    margin-top: 0.5rem;
  }
  .count {
    font-size: var(--text-note);
    white-space: nowrap;
  }

  .find-chip {
    color: var(--ink);
    font-size: var(--text-note);
  }

  /* The failing rows are what to read first, so their count stands out until read. */
  .failing {
    flex: none;
  }

  .output-actions {
    display: flex;
    align-items: center;
    gap: 0.7rem;
    margin-top: 0.5rem;
  }
  /* On a line of buttons, centered as they are. */
  .output-actions .critical {
    margin: 0;
  }

  .results {
    margin-top: 1rem;
    min-height: 200px;
  }

  /* A rule under it, not just a gap, so the row it names and the fields
     below it read as three things -- the folded row above, this head, the
     record -- rather than one tinted block. */
  .row-head-wrap {
    padding: 0.4rem 0;
    margin-bottom: 0.4rem;
    border-bottom: 1px solid var(--border);
  }

  .row-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.5rem;
  }

  .row-index {
    font-size: var(--text-micro);
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--ink);
  }

  .badge {
    font-size: var(--text-micro);
    font-weight: 600;
    padding: 0.15rem 0.5rem;
    border-radius: var(--radius);
    max-width: 100%;
    white-space: normal;
    background: color-mix(in srgb, var(--error) 15%, transparent);
    color: var(--error);
  }

  .badge.dropped-badge {
    background: color-mix(in srgb, var(--dim) 20%, transparent);
    color: var(--dim);
  }

  /* A record is one line until it is asked for. The whole grid scrolls
     sideways rather than dropping columns: a field stays where it was, and
     the alphabetical order means it stays findable once scrolled to. */
  /* The bar sits at the bottom of the padding box, so without this it is
     drawn over the last row rather than under it. */
  .grid-wrap {
    overflow-x: auto;
    padding-bottom: 0.85rem;
    scrollbar-gutter: stable;
  }

  /* At least the width of the panel, so a pipeline that has produced one
     field spends the whole panel on it rather than leaving it empty; wider
     than the panel when the columns need it, which is what scrolls. */
  .grid {
    border-collapse: collapse;
    table-layout: fixed;
    font-family: var(--mono);
    font-size: var(--text-note);
  }

  .grid th,
  .grid td {
    text-align: left;
    font-weight: inherit;
    padding: 0.15rem 0.5rem;
    border-bottom: 1px solid var(--border);
  }

  .grid thead th {
    color: var(--dim);
    font-size: var(--text-micro);
    position: sticky;
    top: 0;
    /* Above the rows scrolling under it, which come later in the page. */
    z-index: 1;
    background: var(--bg);
  }

  /* Tinted the same as the record beneath it, so the two read as one open
     group -- but still a hairline apart, or the row that was clicked and
     the record it opened would run together into one shape. */
  .grid-row.open > td {
    background: color-mix(in srgb, var(--ink) 8%, transparent);
  }

  .grid-row.dropped .cell {
    opacity: 0.55;
  }

  .index-cell {
    color: var(--dim);
    text-align: right;
  }

  /* The rail marks how far the open record reaches, and stays put while the
     grid scrolls sideways under it. A record the step changed takes the
     added color, as a diff does. */
  .expanded-cell {
    background: color-mix(in oklch, var(--ink) 6%, transparent);
    box-shadow: inset 3px 0 0 var(--border);
    padding: 0.5rem 0.5rem 0.5rem 0.75rem;
  }

  /* The record moves with its row as the grid scrolls sideways, and wraps to
     the pane's width rather than to the width of every column. */
  .row-head-wrap,
  .record-body {
    max-width: calc(var(--pane-width) - 1.5rem);
  }

  /* A row that failed is the one to read, so it is the one that stands out. */
  .grid-row.failing > td {
    background: color-mix(in srgb, var(--error) 10%, transparent);
  }

  .grid-row.failing .index-cell {
    color: var(--error);
  }

  /* A row that differs from what the open test locks: a rule, so the run's own colors stay readable. */
  .grid-row.differs .index-cell {
    box-shadow: inset 3px 0 0 var(--error);
  }

  .differs-note {
    color: var(--error);
  }

  .index-cell :global(.state-mark) {
    margin-right: 0.4ch;
  }

  /* Why the row failed, under its head, in the words the step gave. */
  .exception {
    width: max-content;
    max-width: 100%;
    margin: 0.3rem 0 0;
    padding-left: 0.5rem;
    border-left: 2px solid var(--error);
    color: var(--error);
    white-space: normal;
  }

  .spacer td {
    padding: 0;
    border: 0;
  }

  /* The header's name gives way to an ellipsis rather than widening its
     column; the whole path is its title. */
  .head-name {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* In a column too narrow for both, the type gives way before the name. Its
     colon sits against the name, as a declaration writes it, inside the sort
     button's gap. */
  .head-type {
    margin-left: -0.25rem;
    min-width: 0;
    flex-shrink: 10;
    font-family: var(--mono);
    opacity: 0.7;
  }

  /* The nesting recedes so the eye lands on the field's own name. */
  .path-prefix {
    opacity: 0.6;
  }

  .view-menu {
    display: flex;
    flex-direction: column;
    gap: 0.5rem;
    padding: 0.6rem 0.75rem;
    white-space: nowrap;
  }

  .inline-checkbox {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    margin: 0;
    font-size: var(--text-label);
    font-weight: 400;
  }

  .state-added {
    color: var(--added);
  }

  .state-changed {
    color: var(--changed);
  }

  .state-removed {
    color: var(--removed);
    text-decoration: line-through;
  }

  /* What this step did to the row, before reading a line of it. */
  .mark {
    font-family: var(--mono);
    font-size: var(--text-micro);
    font-weight: 600;
  }

  .mark.added {
    color: var(--added);
  }

  .mark.changed {
    color: var(--changed);
  }

  .mark.removed {
    color: var(--removed);
  }

  /* A field a schema requires and the rows lack: a column of its own, and a block in an opened row. */
  .missing,
  .missing-head {
    color: var(--warn);
  }

  /* Laid out as a sortable column's head is, which a missing column, holding nothing to sort, is not. */
  .missing-name {
    display: inline-flex;
    gap: 0.25rem;
    max-width: 100%;
  }

  .missing-head {
    border-bottom: 2px dashed var(--warn);
  }

  .cell > .missing {
    font-style: italic;
  }

  .missing-fields {
    display: grid;
    grid-template-columns: max-content max-content 1fr;
    gap: 0.1rem 1.5rem;
    margin: 0.5rem 0 0 1.6rem;
    font-size: var(--text-note);
  }

  .missing-fields p {
    grid-column: 1 / -1;
    margin: 0 0 0.2rem;
  }

  /* A field a schema recommends and the rows lack: told, and no warning. */
  .lacking {
    color: var(--dim);
  }

  .missing-fields p.after {
    margin-top: 0.5rem;
  }
</style>
