// Samples locked as tests, and what they say.
//
// A test locks a pipeline's expected output over a saved sample, at the
// instant it ran (`config_file::test`). Locking is a save like any other,
// through `configWrite`. Running writes nothing: a result is not a
// function of the commit alone, since `now()` and a reference-less
// `parseTime` read the clock, so it is computed on every ask.

import { heldTable } from '../capture';
import { branched, configWrite, inArea, type Base } from './branch';
import type { CaptureBatchDto } from './capture';
import { apiJson, json, listing, post, type ApiError, type MutationResult } from './client';

export type TestSummary = {
  id: string;
  name: string;
  /** Absent names an end-to-end test: the sample routed by its source, not one pipeline. */
  pipeline?: string;
  /** Which area this test is in. `id` is unique only within an area, so a review running more than one
   * area's tests at once needs this to tell two groups' same-named tests apart. */
  area: string;
  sample: string;
  rowsIn: number;
  /** The fields it checks. */
  fields: string[];
  /** How many rows it checks. */
  rows: number;
  /** Every pipeline this test exercises: what `pipeline` names, for a pipeline test; each route's pipeline,
   * read off the outcomes, for an end-to-end test. A record can match more than one route, so this can name
   * more than one pipeline even where `pipeline` names none. */
  pipelines: string[];
  /** Every route the outcomes carry a document through. Absent for a pipeline test, which has none. */
  routes?: string[];
};

/** Where an end-to-end test's document went, by names -- never the runtime ids those name. */
export type Sent = { pipeline: string; route: string; destinations: string[] };

/** One document a run made on a checked row, cut down to the test's fields; or none, for a row that
 * made none. Mirrors `config_file::Outcome`. */
export type Outcome = {
  /** The row as the records grid numbers it: a pipeline test's output row, or an end-to-end test's
   * record. */
  row: number;
  /** The test's fields the document holds, by name; a field it lacks is absent. Absent when the row made
   * no document. */
  values?: Record<string, unknown>;
  /** End-to-end only: where the document went. */
  sent?: Sent;
};

export type TestDto = {
  /** Stable across renames; the filename is its slug. */
  id: string;
  name: string;
  /** The pipeline whose output is checked. Absent routes the sample by its source instead -- the route
   * preview, which needs `SampleDto.source`. */
  pipeline?: string;
  sample: string;
  /** Records the sample held when this was locked. */
  rowsIn: number;
  /** The rows checked, under the fields checked, each field named as the records grid names its column and
   * typed as the run typed it. A field a row lacks is null, and so is every field of a row that made none. */
  table: CaptureBatchDto;
  /** Each row of `table`, in its order. */
  shown: Shown[];
};

/** Which row of a run a test's table row is, and how it was made. Mirrors `config_file::Shown`. */
export type Shown = {
  row: number;
  /** The row made no document: a pipeline dropped it, or no route kept it. */
  dropped?: boolean;
  /** End-to-end only: where the document went. */
  sent?: Sent;
};

/** The fields `test` checks. */
export function testFields(test: TestDto): string[] {
  return test.table.columns.map((c) => c.name);
}

/** What `test` checks of each row, as a run's documents are cut down to its fields: `TestDto::outcomes`. */
export function testOutcomes(test: TestDto): Outcome[] {
  const { columns, rows } = heldTable(test.table);
  return test.shown.map((shown, i) => ({
    row: shown.row,
    ...(shown.dropped
      ? {}
      : {
          values: Object.fromEntries(
            columns.flatMap((c, j) => {
              const value = rows[i]?.values[j];
              return value == null ? [] : [[c.name, value]];
            }),
          ),
        }),
    ...(shown.sent ? { sent: shown.sent } : {}),
  }));
}

/** What locking a test asks for: a `TestDto` without what the run made. The leader makes that itself from
 * the same run a test run compares, so a test passes the moment it is locked. Mirrors `config_file::Lock`. */
export type Lock = {
  name: string;
  /** Absent routes the sample by its source, as `TestDto.pipeline`. */
  pipeline?: string;
  sample: string;
  /** Absent checks every field the run made. */
  fields?: string[];
  /** Absent checks every row the run made. */
  rows?: number[];
};

/** What a lock holds of a run: a `TestDto`'s `rowsIn`, `table` and `shown`. Mirrors `config_file::Locked`. */
export type Locked = { rowsIn: number; table: CaptureBatchDto; shown: Shown[] };

export type LockedResult = Partial<Locked> & { ok: boolean; errors: ApiError[] };

/** The fields and rows on screen, `__` fields shown included: what Lock locks and Save output as sample saves. */
export type ShownCut = { fields: string[]; rows: number[] };

/** Where a run first stopped matching what a test locks, on one checked row: what the test expects there and
 * what the run made, one document at a time. Either side is absent past its own end. */
export type Difference = {
  row: number;
  /** Which of the row's documents, counted from 0 in the order they were made. */
  document: number;
  expected?: Outcome;
  actual?: Outcome;
  /** The values that differ, where both sides made a document. */
  fields?: FieldDifference[];
};

/** A field a run types otherwise than the test locked it: its values may read the same and still differ, as `10`
 * and `10.0` do. */
export type Retyped = { field: string; locked: string; now: string };

/** What a run made of a test: whether it passed, and where it did not. */
export type Verdict = {
  passed: boolean;
  /** Every document that differs, row by checked row, each row's documents in the order they were made. */
  differences?: Difference[];
  /** Each field the run types otherwise than the test locked it. */
  retyped?: Retyped[];
  /** Present when the sample no longer holds the records it held at lock: a
   * changed input, which fails the test whatever the output says. */
  rowsIn?: { locked: number; now: number };
};

export type TestResult = {
  id: string;
  name: string;
  /** Absent for an end-to-end test, which names no pipeline. */
  pipeline?: string;
  /** The sample it runs over; absent when the test itself could not be read. */
  sample?: string;
  /** Which area this ran in, same reason `TestSummary.area` carries one. */
  area: string;
  /** Absent when the run could not happen at all. */
  verdict?: Verdict;
  /** Why there is no verdict: a missing sample, a pipeline that will not
   * compile. Not a failing test, and never shown as one. */
  error?: string;
};

export interface ListTestsResult {
  ok: boolean;
  errors: ApiError[];
  tests: TestSummary[];
}

export interface GetTestResult {
  ok: boolean;
  errors: ApiError[];
  test: TestDto | null;
}

/** Why a change reaches a pipeline or route, mirroring `config_file::Reason`.
 * Internally tagged on `type`; a variant's own fields keep their Rust names
 * (`rename_all` on the enum renames variants, not a struct variant's
 * fields). */
export type Reason =
  | { type: 'edited' }
  | { type: 'readsTable'; table: string }
  | { type: 'namesGrokPattern'; pattern: string }
  | { type: 'calls'; pipeline: string }
  | { type: 'sourceChanged'; source: string }
  | { type: 'destinationChanged'; destination: string };

/** One pipeline or route a change reaches, and every reason -- reached two
 * ways at once keeps both. */
export type Reached = { id: string; reasons: Reason[] };

/** A scope and an id, combined into one opaque key. An id is unique only within a scope (`TestSummary.scope`'s
 * doc), so joining a run's results, a test list, or a touched `Reached` by id alone across scopes would
 * collide two groups' same-named tests or pipelines. */
export function scopedKey(scope: string, id: string): string {
  return `${scope} ${id}`;
}

/** Everything a change reaches. `pipelines` and `routes` are separate lists:
 * `RouteDto.id` and `PipelineDto.id` are different namespaces. `pipelineNames` holds every pipeline on
 * either side of the change, by id, to the name a reader sees in its place; a leader that predates it omits
 * it. */
export type Impact = {
  pipelines: Reached[];
  routes: Reached[];
  pipelineNames?: Record<string, string>;
};

/** One area's `Impact`, tagged with the area -- `Reached.id` is unique only within an area, the same
 * reason `TestSummary.area` carries one. */
export type ScopedImpact = { area: string } & Impact;

export interface RunTestsResult {
  ok: boolean;
  errors?: ApiError[];
  results: TestResult[];
  /** Present when asked with `touched: true`: one entry per scope the run reached anything in, each
   * naming every pipeline and route that scope's change reaches, against `main`, with why. Something
   * named here that no result covers -- by id for a pipeline test, by
   * `TestSummary.pipelines`/`.routes` for an end-to-end one -- is reached and untested. */
  touched?: ScopedImpact[];
}

/** Every test's summary: the branch's own scope (the chip) when `onBranch` is absent, or -- when it names
 * a branch under review -- every scope that branch's own change reaches, never the chip's (a review reads
 * another open change's tests without switching the nav's own scope, any more than it switches its
 * branch). */
export function listTests(onBranch?: string): Promise<ListTestsResult> {
  return listing(
    apiJson(
      onBranch ? `/api/branches/${encodeURIComponent(onBranch)}/tests` : branched(inArea('/tests')),
    ),
  );
}

export function getTest(id: string): Promise<GetTestResult> {
  return apiJson(branched(inArea(`/tests/${encodeURIComponent(id)}`)));
}

/** One test of `inScope` at commit `at` of `onBranch`, read as `configAt` reads a bundle. */
export function testAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<GetTestResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea(`/tests/${encodeURIComponent(id)}`, inScope)}?${q}`);
}

/** A value that differs from what a test locked, by its path; an array names each element that differs. `locked` is
 * absent where the test locked no value, and `made` says whether the run made one. */
export type FieldDifference = { path: string; locked?: unknown; made: boolean };

/** Lock test `id`, or replace the one under that id, holding the fields and rows of the preview on screen. Locking
 * needs the pipeline saved, so the branch runs what the preview ran. */
export function putTest(id: string, lock: Lock, base: Base): Promise<MutationResult> {
  return configWrite(inArea(`/tests/${encodeURIComponent(id)}`), json('PUT', lock), base);
}

export function deleteTest(id: string, base: Base): Promise<MutationResult> {
  return configWrite(inArea(`/tests/${encodeURIComponent(id)}`), { method: 'DELETE' }, base);
}

/** Run tests against a branch, other than the one being edited when `onBranch` names one -- a change under
 * review is not what the picker in the nav has open, and runs across that change's own scopes rather than
 * the chip's (`listTests`'s doc). Empty `ids` runs every test in scope. */
export function runTests(
  opts: { ids?: string[]; touched?: boolean } = {},
  onBranch?: string,
): Promise<RunTestsResult> {
  const url = onBranch
    ? `/api/branches/${encodeURIComponent(onBranch)}/test-runs`
    : branched(inArea('/test-runs'));
  return post(url, { ids: opts.ids ?? [], touched: opts.touched ?? false }, 'quiet');
}
