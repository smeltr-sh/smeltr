// Calls that try or check an edit of a pipeline, a route, an expression or an SQL source, and save nothing.

import type { Answer, AnswerName } from '../exceptions';
import { branched, inArea } from './branch';
import type { CaptureBatchDto } from './capture';
import { post, taken, type ApiError, type RefusedAnswer } from './client';
import type { SampleRecordDto } from './samples';
import type { Verdict } from './tests';
import type { SourceDto } from './types';

/** What fills one placeholder of an SQL statement: a column's value in the last row sent, or the value the source
 * starts from, or the value a poll noted before it waited for late commits. */
export type SqlBind = { last: string } | 'start' | 'noted';

export interface SqlStatement {
  sql: string;
  binds: SqlBind[];
}

export interface SqlStatementsResult {
  ok: boolean;
  errors: ApiError[];
  /** What a poll runs before any row is sent. */
  first?: SqlStatement;
  /** What a poll runs once a row is sent, for a mode that reads past the last row. */
  later?: SqlStatement;
  /** What Run runs: the result from the beginning, a few rows. */
  run?: SqlStatement;
  /** What Run reads but a save refuses. */
  warning?: string;
}

/** The statements an SQL source runs, built by the leader as a poll builds them. Nothing connects. */
export function sqlStatement(source: SourceDto): Promise<SqlStatementsResult> {
  return post('/api/preview/sql', { source }, 'quiet');
}

// -- pipeline preview ---------------------------------------------------
//
// Runs one pipeline over a saved sample in memory (`leader::preview::run_preview`).
// Nothing is saved. `now()` reads the instant the sample was taken, so a
// preview and a test over one sample read the same instant.

export interface PreviewRequest {
  /** A whole `FileConfigDto` bundle, serialized. */
  config: string;
  /** Defaults to the config's first pipeline. */
  pipeline?: string;
  /** A saved sample, by id, or a capture the caller holds, as `heldChoice` names it. Omitted runs no records. */
  sample?: string;
  /** Show `__`-prefixed control variables in the output. */
  showInternal?: boolean;
  /** A Bool over the pipeline's output: only the rows it is true for come back.
   * One that does not parse fails at the `filterParse` stage, and one that parses but does not compile at the
   * `filter` stage. */
  filter?: string;
  /** Say which steps changed each row's fields and dropped it. The leader
   * runs the pipeline once more per step for it. */
  attribution?: boolean;
  /** The pipeline has more steps than `config` includes, so a field that a destination's list of columns names may not
   * exist yet. */
  stopsEarly?: boolean;
  /** Also return these fields and rows of the output as a sample holds them (`PreviewResult.as_sample`), to save as
   * one. */
  asSample?: { rows: number[]; fields?: string[] };
  /** A test of this pipeline over this sample, by id: the rows are compared with it (`PreviewResult.verdict`). */
  test?: string;
}

/** Where an expression sits, which decides what its names read: at the start
 * of a step of the request's pipeline, a source's record as it arrives (a
 * route's condition, a capture filter there), a route's pipeline's output (its
 * `when`s), or what every route delivering to a destination gives it (a capture
 * filter there). Each by its id. */
export type DotAt =
  { step: string } | { source: string } | { when: string } | { destination: string };

/** What may follow a `.`: the type of what it follows, as the engine spells
 * it (absent where it does not resolve), an object's fields, and each
 * function a call there may name, with what its first parameter takes. */
export interface Completions {
  /** False where the dot follows no value. */
  value: boolean;
  ty?: string;
  fields: [string, string][];
  methods: { name: string; takes: string; fits: boolean }[];
}

/** Asks what may follow the `.` at `dot` in `text`, an expression at `at`: `completions` over the bundle being edited. */
export type AskAt = (at: DotAt) => (text: string, dot: number) => Promise<Completions | null>;

export interface PreviewException {
  /** The answer the exception's kind takes. */
  answer: 'ignore' | 'tag' | 'drop' | 'block';
  message: string;
  /** The step that raised it, by id; absent for one raised reading the record. */
  step?: string;
}

export interface PreviewRow {
  row: number;
  /** `null` when the row did not survive the pipeline. */
  json: unknown | null;
  exceptions: PreviewException[];
  /** With `attribution`: each field a step changed or added, by path, and
   * those steps by id in the order they ran. */
  steps?: Record<string, string[]>;
  /** With `attribution`: the step after which the row was gone. */
  droppedBy?: string;
}

/** One field a parser step read from the sample. `suggested` is a declared
 * field's type, or the declaration an undeclared field's values suggest: one
 * of the named types, `array(<named type>)`, or `struct` (not
 * representable as a declared field in the pipeline editor). */
export interface ParserFieldProposal {
  name: string;
  declared: boolean;
  suggested: string;
  rows: number;
  present: number;
  kinds: [string, number][];
  failed?: number;
  /** Rows whose value read as a time; every present row is a field to declare a `datetime`. */
  times?: number;
}

/** One parser step's proposal, in the order that step ran. */
export interface ParserProposal {
  fields: ParserFieldProposal[];
}

export interface PreviewResult {
  ok: boolean;
  stage: string | null;
  errors: ApiError[];
  rows: PreviewRow[];
  /** How many rows there were before the request's filter. Absent with no filter. */
  unfiltered?: number;
  /** One entry per parser step, in run order -- what the field-declaration
   * panel reads to propose fields from a sample. */
  parsers: ParserProposal[];
  /** Each grok step's fields as the pipeline types them, by step id. Absent when the pipeline did not compile. */
  parsed_fields?: Record<string, { name: string; type: unknown }[]>;
  /** The warnings a field's declared type answers: the warning, the field's path, and the type the produced schemas
   * agree on (`leader::preview::SchemaFix`). */
  fixes?: { message: string; path: string; type: unknown }[];
  /** The record the pipeline writes. Absent when it did not compile. */
  dictionary?: DictionaryOut;
  /** What these rows make of `PreviewRequest.test`. Absent over another sample than the test's. */
  verdict?: Verdict;
  /** What compiles but is likely a mistake, each placed at its step as an error is. */
  warnings?: ApiError[];
  /** Each column that a step names in `__destination.sortOrder`: the step's id, the column, and its type where a Delta
   * table's files have no lowest or highest value for it. */
  sort_columns?: [string, string, string | null][];
  /** Each description the pipeline gives a field in `__destination.columnDescriptions`: the id of the step that gives it,
   * the field's path and the text. */
  column_descriptions?: [string, string, string][];
  /** How many of `warnings` are where the rows break the schemas the pipeline produces. */
  schema_findings?: number;
  /** The fields the schemas the pipeline produces require or recommend and its rows lack. */
  missing?: MissingField[];
  /** The fields the rows show to be worth a bloom filter. Absent where the pipeline sets its own. */
  bloom_filters?: string[];
  /** The fields the rows show to be worth sorting a table by. Absent where the pipeline sets its own sort order. */
  sort_fields?: string[];
  /** The text fields with no Elasticsearch type in a schema that have a value in the rows too long to search there. */
  long_text?: string[];
  /** Answers `PreviewRequest.asSample`. */
  as_sample?: CaptureBatchDto;
}

/** A field a schema requires or recommends that a pipeline's rows lack (`schema::Missing`). */
export interface MissingField {
  path: string;
  /** What a pipeline writes to keep it, as a declaration spells a type. */
  written_as: string;
  /** The schema's title. */
  schema: string;
  requirement: 'required' | 'recommended';
}

/** What a preview that did not run says went wrong. */
export function previewFailure(res: Pick<PreviewResult, 'stage' | 'errors'>): string {
  return res.errors.map((e) => e.message).join('; ') || `${res.stage} failed`;
}

/** One record type: each field with its type spelled, and as an
 * Elasticsearch mapping. */
export interface Dictionary {
  fields: [string, string][];
  elasticsearch: unknown;
}

/** The record by its compiled types alone, and with the sample's output
 * filling what only a row knows; `sampled` is null with no sample. */
export interface DictionaryOut {
  compiled: Dictionary;
  sampled: Dictionary | null;
}

/** A capture the caller holds, named where a sample's id goes. No sample id starts with a NUL. */
const HELD = '\0capture:';
export function heldChoice(session: string): string {
  return `${HELD}${session}`;
}
/** The capture's session `choice` names, if it names one rather than a sample. */
export function heldSession(choice: string): string | undefined {
  return choice.startsWith(HELD) ? choice.slice(HELD.length) : undefined;
}

/** How a request names `choice`: a saved sample, or a capture the caller holds. */
function sampleOrCapture(choice?: string) {
  const capture = choice && heldSession(choice);
  return { sample: (!capture && choice) || null, capture: capture || null };
}

export function previewPipeline(req: PreviewRequest): Promise<PreviewResult> {
  return post(
    branched(inArea('/preview/pipeline')),
    {
      config: req.config,
      pipeline: req.pipeline ?? null,
      ...sampleOrCapture(req.sample),
      show_internal: req.showInternal ?? false,
      filter: req.filter ?? null,
      attribution: req.attribution ?? false,
      stops_early: req.stopsEarly ?? false,
      as_sample: req.asSample ?? null,
      dictionary: true,
      test: req.test ?? null,
    },
    'quiet',
  );
}

/** What may follow the `.` at `dot` in `text`, an expression at `at` in `config`. Null where the dot follows no
 * value, or the engine could not say. */
export async function completions({
  sample,
  ...asked
}: Pick<PreviewRequest, 'config' | 'pipeline' | 'sample'> & {
  text: string;
  dot: number;
  at: DotAt;
}): Promise<Completions | null> {
  const res = await post<{ ok: boolean } & Completions>(
    branched(inArea('/preview/completions')),
    { ...asked, ...sampleOrCapture(sample) },
    'quiet',
  );
  return res.ok && res.value ? res : null;
}

/** How many routes delivering to a destination a capture filter there runs on, and each it passes over with why: it
 * does not compile against that route's output. */
export interface CaptureFilterCheck {
  reads: number;
  skips: { route: string; error: string }[];
}

/** What a capture filter at `destination` makes of each route delivering there, over `config`. */
export async function checkCaptureFilter(
  config: string,
  text: string,
  destination: string,
): Promise<CaptureFilterCheck | null> {
  const res = await post<{ ok: boolean } & CaptureFilterCheck>(
    branched(inArea('/preview/capture-filter')),
    { config, text, destination },
    'quiet',
  );
  return res.ok ? res : null;
}

/** Whether a save would take a line breaker, asked as one is typed. Not `ok` when it would refuse it, with why, in
 * the save's words. */
export interface LineBreakerVerdict {
  ok: boolean;
  errors: ApiError[];
}

export function lineBreakerVerdict(pattern: string): Promise<LineBreakerVerdict> {
  return post('/api/preview/line-breaker', { pattern }, 'quiet');
}

/** Pipeline code laid out in the style, or `code: null` where it does not parse yet. */
export interface Formatted {
  ok: boolean;
  errors: ApiError[];
  code: string | null;
}

export function formatCode(code: string, kind: 'expr' | 'block'): Promise<Formatted> {
  return post('/api/preview/format', { code, kind }, 'quiet');
}

// -- onboarding -----------------------------------------------------------
//
// What a capture of a source reads as (`leader::onboard`): the steps that parse its records and the condition a
// route takes them under. Nothing is saved.

/** A capture's proposal. `steps` are `StepDto`s, none where the records arrive as fields (`structured`) or no
 * format read them; `read` of `of` records read as `format`. `condition` is there when every record came under one
 * sourcetype or index. */
export interface OnboardProposal {
  steps?: unknown[];
  format?:
    | 'json'
    | 'xml'
    | 'cef'
    | 'keyValue'
    | 'csv'
    | 'syslog'
    | 'syslog5424'
    | 'ciscoAsa'
    | 'commonLog'
    | 'combinedLog';
  read: number;
  of: number;
  structured: boolean;
  condition?: string;
}

/** The most records the leader reads a format from (`onboard::PROPOSED_FROM`): enough to tell one, and few enough
 * to stay inside what one request to it may carry however long each is. */
const PROPOSED_FROM = 200;

// Only the records the format is read from go whole; the route condition must hold for every captured record, so
// each one's `__source` goes too.
export function proposeOnboard(records: SampleRecordDto[]): Promise<OnboardProposal> {
  const filed = records.map((r) => r.__source ?? null);
  const body = { records: records.slice(0, PROPOSED_FROM), filed };
  return post<OnboardProposal | RefusedAnswer>('/api/preview/onboard', body, 'quiet').then((a) =>
    taken(a, 'quiet'),
  );
}

// -- route preview ----------------------------------------------------------
//
// Where a sample's records would go: which routes match, what each matched
// pipeline produces, and which destinations the delivery rules choose
// (`runtime::preview::preview_routes`). Distinct from `preview/pipeline`, which runs one
// pipeline over a sample and answers rows in, rows out.

/** One document a route produced, and where it would go. */
export interface RoutePreviewDocument {
  /** The document as it would leave, serialized. */
  document: string;
  /** Destination ids the delivery rules chose. Empty is a row every rule declined. */
  destinations: number[];
  dlq?: number;
  /** Every `__destination` value that steers the document, by its name under `__destination`. */
  destination?: Record<string, string>;
}

/** One route a record went through. */
export interface RoutePreviewThrough {
  route: number;
  /** More than one when the pipeline unrolls an array; none when it was
   * dropped or blocked. */
  documents: RoutePreviewDocument[];
  /** Each exception this route's pipeline raised on the record. */
  exceptions: { kind: string; message: string }[];
  /** The joined answer to them; `ignore` when there are none. */
  answer: AnswerName;
}

export interface RoutePreviewRow {
  row: number;
  /** Every route whose condition selected this record. */
  matched: number[];
  /** What each matched route made of it. */
  through: RoutePreviewThrough[];
  /** Why this record stopped short, where it did: it asked for more memory
   * than a preview may hold, it blocks its source, or another record of the
   * sample does -- a block holds every record polled with it. */
  refused?: string;
}

export interface RoutePreviewResult {
  ok: boolean;
  errors: ApiError[];
  /** What this run made of the request's test (`routePreview`'s `test`). */
  verdict?: Verdict;
  /** The pipeline each route dispatches to, by route index. */
  route_pipelines: string[];
  /** The id of the pipeline each route dispatches to, position-parallel to
   * `route_pipelines`: what a locked test records. */
  route_pipeline_ids: string[];
  /** `RouteDto.id` by route index, position-parallel to `route_pipelines` --
   * resolves an index in `matched`/`through` to the id the config gave that
   * route, which an edit keeps and a delete-and-insert does not. */
  route_ids: string[];
  /** Each route's name, by route index (`routeName`). */
  route_names: string[];
  destination_names: Record<number, string>;
  /** What happens to a row no route matched, with the destination by its author's id. */
  unmatched: Answer;
  rows: RoutePreviewRow[];
}

/** Routes `sample`, a saved sample's id or a held capture's choice (`heldChoice`), through `config`.
 *
 * `config` is the whole bundle as the editor has it, so unsaved route edits
 * are what gets previewed. `source` is the source the records stand for where
 * the sample names none. */
export function routePreview(
  config: string,
  sample: string,
  { source, test }: { source?: string; test?: string } = {},
): Promise<RoutePreviewResult> {
  const capture = heldSession(sample);
  return post(
    branched(inArea('/preview/routes')),
    {
      config,
      sample: capture ? null : sample,
      capture: capture ?? null,
      source: source ?? null,
      test: test ?? null,
    },
    'quiet',
  );
}
