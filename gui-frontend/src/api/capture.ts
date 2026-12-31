// Captures of what a source, a route or a destination carries, and records read from a source.
//
// Records taken from a source by the workers themselves. The leader hands
// every worker the same invitation on its next heartbeat and merges what
// comes back (`leader::capture`); a source's capture ends by being saved as a
// sample, which is where it and a paste become the same thing. A destination's
// is read and discarded.

import { tableRecords } from '../capture';
import type { StartPosition } from '../kafka';
import { configWrite, currentScope, inArea, type Base } from './branch';
import { apiJson, errorText, json, post, type ApiError } from './client';
import type { SampleRecordDto } from './samples';
import type { SourceDto } from './types';

/** Which bound ended one worker's capture. A bound reached is its own name; a failure
 * carries what went wrong, so "Failed" is never all a reader gets. */
export type CaptureEndDto = 'matches' | 'bytes' | 'deadline' | { failed: string };

/** What to show for a capture's end: the bound's name, or what failed. */
export function captureEndText(end: CaptureEndDto): string {
  return typeof end === 'string' ? end : `failed — ${end.failed}`;
}

/** One column of a captured batch, as sent. A column with `value` is constant: every row
 * has that value, and no row's `values` holds a place for it. */
export interface CaptureColumnDto {
  name: string;
  type: string;
  value?: unknown;
}

/** One captured row, as sent: the values of the batch's non-constant columns, in column
 * order. `failed` indexes into these `values`. */
export interface CapturedRowDto {
  values: unknown[];
  failed?: number[];
  /** The worker that sent it. */
  worker?: string;
}

/** Rows a capture took under one column list, the same at a source and at a destination
 * (`heartbeat::CaptureBatch`). */
export interface CaptureBatchDto {
  columns: CaptureColumnDto[];
  rows: CapturedRowDto[];
}

/** A record a capture holds, to show, and the worker that sent it. A value that failed its type is as its source
 * spelled it, its column named in `failed`; a record a block holds says why under `__exception.message`. */
export interface HeldRecord {
  worker?: string;
  record: SampleRecordDto;
  failed?: string[];
}

/** One worker in a capture, and where it stands. */
export interface CaptureWorkerDto {
  worker: string;
  /** `waiting` has sent no report the capture folded in. `filling` has, and has
   * not yet said why it stopped; the capture may hold none of its records.
   * `answered` has said why. */
  state: 'waiting' | 'filling' | 'answered';
}

export interface CaptureStatusDto {
  session: string;
  /** The source a capture of one reads: what a sample saved from it stands for. */
  source?: string;
  done: boolean;
  /** Ended by whoever was watching, before its deadline or its total. What it
   * holds is what it will ever hold. */
  stopped: boolean;
  /** How many records the capture asked for in all. */
  maxMatches: number;
  /** Every worker the capture knows of -- expected when it opened, or handed the
   * invitation since -- in name order. No worker leaves the list for the
   * capture's life. */
  workers: CaptureWorkerDto[];
  /** How many records it holds. They are read on their own (`captureRecords`). */
  records: number;
  /** Moves each time what it holds changes, which is when its records are
   * worth reading again. */
  revision: number;
  /** Why each worker stopped, so a short sample says which bound it hit. A failure
   * carries the reason the worker had: the source it could not open, the filter that
   * would not compile. */
  ended: [string, CaptureEndDto][];
  secondsLeft: number;
  /**
   * Workers that were expected to answer and have not yet. Empty on a
   * finished capture that heard from everyone. Once a capture is over, only a
   * worker named here that had stopped before it ended may still say why;
   * the rest never answer.
   */
  waitingOn: string[];
  /** Whether the byte ceiling dropped records a worker sent. */
  truncated: boolean;
  /** What Run found out about an SQL source's query. */
  sql?: SqlRun;
  /** The fields of the newest Avro writer's schema a worker read with, in its order. */
  avro?: AvroField[];
  /** The key the server of an SFTP source that names none offered. */
  hostKey?: HostKey;
}

/** The key an SFTP server offered (`heartbeat::HostKey`). */
export interface HostKey {
  /** As OpenSSH writes it: what an SFTP source's `hostKey` takes. */
  key: string;
  /** As `ssh-keygen -l` writes it, `SHA256:…`. */
  fingerprint: string;
}

/** One field an Avro writer's schema declares (`heartbeat::AvroField`). */
export interface AvroField {
  /** A nested record's field is named with dots. */
  name: string;
  /** As the schema spells it, such as `long` or `union[null, string]`. */
  avroType: string;
  /** The type it reads as unless declared otherwise. */
  suggested: string;
}

/** A capture's status with what it holds: its columns, each named and typed once, and its records. */
export interface CaptureStatus extends Omit<CaptureStatusDto, 'records'> {
  columns: { name: string; type: string }[];
  records: HeldRecord[];
  /** The order its records are in, as the leader last said: sent back to read only the records after these. */
  order?: number;
}

export interface StartCaptureResult {
  ok: boolean;
  errors: ApiError[];
  session?: string;
  /** What the bounds actually became, which matters when a request was clamped. */
  maxMatches?: number;
  maxBytes?: number;
  deadlineSecs?: number;
}

export interface CaptureStatusResult {
  ok: boolean;
  errors: ApiError[];
  capture?: CaptureStatus;
}

type Held = Pick<CaptureStatus, 'columns' | 'records' | 'order'>;

/** `res`'s capture with what it holds: `prior`'s records while its revision stands, and once it moves, `prior`'s
 * records with the ones after them. */
async function withRecords(
  res: Promise<Omit<CaptureStatusResult, 'capture'> & { capture?: CaptureStatusDto }>,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  const { capture, ...rest } = await res;
  if (!capture) return rest;
  const had = prior?.session === capture.session ? prior : undefined;
  const held: Held =
    had?.revision === capture.revision
      ? { columns: had.columns, records: had.records, order: had.order }
      : await heldRecords(capture.session, had);
  return { ...rest, capture: { ...capture, ...held } };
}

/** What `session` holds so far, running or over: as many of `had`'s records as the leader says still stand (its
 * `from`), with the ones after them. When their order moved, that is none, and these are all of them. */
async function heldRecords(session: string, had?: Held): Promise<Held> {
  const after = had?.order === undefined ? '' : `?after=${had.records.length}&order=${had.order}`;
  const res: {
    ok: boolean;
    errors: ApiError[];
    from?: number;
    order?: number;
  } & Partial<CaptureBatchDto> = await apiJson(
    `/api/captures/${encodeURIComponent(session)}/records${after}`,
    undefined,
    'quiet',
  );
  if (!res.ok) throw new Error(errorText(res.errors) || "the capture's records could not be read");
  const table = { columns: res.columns ?? [], rows: res.rows ?? [] };
  const records = tableRecords(table);
  const from = res.from ?? 0;
  return {
    columns: table.columns,
    records: had && from > 0 ? [...had.records.slice(0, from), ...records] : records,
    order: res.order,
  };
}

export interface SaveCaptureResult {
  ok: boolean;
  errors: ApiError[];
  commit?: string;
  records?: number;
}

/** What one sample holds (`config_file::MAX_SAMPLE_RECORDS`), and so the most a
 * capture may ask for: the leader clamps a larger total to it. */
export const MAX_SAMPLE_RECORDS = 1000;

/** The bounds a capture asks for; the leader clamps them and says what they became. */
interface CaptureBounds {
  /** How many records in all, at most MAX_SAMPLE_RECORDS. Each worker is handed
   * the same number as its own bound, so any one of them can fill the capture
   * alone. */
  maxMatches?: number;
  maxBytes?: number;
  deadlineSecs?: number;
}

/** A capture at a source or at a destination. `source` is the source as the
 * author has it: the invitation carries the configuration, since a worker
 * follows main and may never have seen it. `destination` names one the group's
 * workers already run: what it reads is what they send, and a worker that
 * does not send there answers so. Only a source's capture can be saved as a
 * sample. */
export function startCapture(
  body: CaptureBounds &
    (
      | {
          /** The worker group to ask. Only its workers are handed the source's
           * configuration. */
          group: string;
          source: SourceDto;
          filter?: string;
          /** Where a Kafka or Event Hubs source's capture starts. Absent, it reads from the latest. */
          start?: StartPosition;
          /** A receiver captured as sent: what arrives before it frames any of it. Takes no filter. */
          raw?: boolean;
        }
      | {
          group: string;
          /** The destination, by the id its configuration gives it. */
          destination: string;
          /** Reads the row as its pipeline finished it: the fields the pipeline writes. */
          filter?: string;
          /** Captures the records that blocked it, as their sources read them. Takes no filter. */
          original?: boolean;
        }
    ),
): Promise<StartCaptureResult> {
  return post('/api/captures', body, 'quiet');
}

/** The capture the leader holds for whoever is signed in, which a preview may run over. */
export function myCapture(): Promise<CaptureStatusResult> {
  return withRecords(apiJson('/api/captures/mine', undefined, 'quiet'));
}

/** Hold records the person wrote, standing for `source` where they name one, as the capture they hold in place of
 * any other: every preview runs over them, and they save as a capture does. */
export function holdPaste(
  records: SampleRecordDto[],
  source?: string,
): Promise<CaptureStatusResult> {
  return withRecords(
    post('/api/captures/paste', { group: currentScope(), source, records }, 'quiet'),
  );
}

/** A capture's records. */
export async function capturedRecords(session: string): Promise<SampleRecordDto[]> {
  return (await heldRecords(session)).records.map((held) => held.record);
}

/** Where `session` stands. Its records are read again only when they changed
 * since `prior`, the last answer for it. */
export function captureStatus(
  session: string,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  return withRecords(
    apiJson(`/api/captures/${encodeURIComponent(session)}`, undefined, 'quiet'),
    prior,
  );
}

/** End a capture where it stands. What it holds can then be saved or discarded;
 * what arrives after is dropped. */
export function stopCapture(
  session: string,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  return withRecords(
    apiJson(`/api/captures/${encodeURIComponent(session)}/stop`, { method: 'POST' }, 'quiet'),
    prior,
  );
}

/** Saving is a commit on a branch, so it goes through `configWrite` like every
 * other save. `id` is the new sample's, minted by `mintSampleId`. */
export function saveCapture(
  session: string,
  id: string,
  name: string,
  {
    source,
    base,
    into,
  }: {
    /** The source the records stand for where they name none, such as a capture at a destination or a paste with
     * none. Records that name one keep their own. */
    source?: string;
    /** The commit the page read, passed by a page with a save of its own, so that its next save can be made against
     * the sample's commit. */
    base: Base;
    /** The scope the sample is saved into, when it is not the chip's: the source's own. */
    into?: string;
  },
): Promise<SaveCaptureResult & { commit?: string }> {
  return configWrite(
    inArea('/samples', into),
    json('POST', { capture: session, id, name, source }),
    // A capture says what went wrong in its own flow, from start to save.
    base,
    'quiet',
  );
}

export function discardCapture(session: string): Promise<{ ok: boolean }> {
  return apiJson(`/api/captures/${encodeURIComponent(session)}`, { method: 'DELETE' }, 'quiet');
}

/** A pasted or uploaded file, as records. The whole text is tried as one
 * JSON value first: an array becomes one record per element, any other
 * value becomes one record. That covers a pretty-printed object and a JSON
 * array, which one-record-per-line does not. Anything that is not one JSON
 * value -- NDJSON, JSONL, a plain log file -- falls back to one record per
 * non-empty line. Each record is a byte record whose `_raw` is one line: a
 * parsed element is re-serialized with `JSON.stringify`. An object that has a
 * `_raw` field is a whole record already, internal fields and all, and is
 * taken as it is. */
export function recordsFromText(text: string): SampleRecordDto[] {
  const elements = pastedElements(text);
  if (elements) return elements.map((el) => wholeRecord(el) ?? { _raw: JSON.stringify(el) });
  return text
    .split('\n')
    .map((s) => s.trim())
    .filter((s) => s.length > 0)
    .map((line) => wholeRecord(parsedLine(line)) ?? { _raw: line });
}

/** `value` when it is a record: an object with a `_raw` field. */
function wholeRecord(value: unknown): SampleRecordDto | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) && '_raw' in value
    ? (value as SampleRecordDto)
    : null;
}

function parsedLine(line: string): unknown {
  try {
    return JSON.parse(line);
  } catch {
    return null;
  }
}

/** `text` as one JSON value's records: an array's elements, or the value itself. `null` when `text` is not one JSON
 * value, and is read a line a record. */
export function pastedElements(text: string): unknown[] | null {
  try {
    const parsed: unknown = JSON.parse(text);
    return Array.isArray(parsed) ? parsed : [parsed];
  } catch {
    return null;
  }
}

/** What Run found out about an SQL source's query (`heartbeat::SqlRun`). */
export interface SqlRun {
  columns: SqlColumn[];
  /** What the database plans for a poll, for a mode that reads past the last row. */
  verdict?: SqlVerdict;
}

/** One column of the query's result. */
export interface SqlColumn {
  name: string;
  /** As the database names it, such as `int8`. */
  databaseType: string;
  /** The smeltr type it reads as unless declared otherwise. */
  suggested: string;
  /** The table it is read from, schema-qualified, when it is a plain column of one. */
  table?: string;
  /** Whether the column is unique on that table by itself. */
  unique: boolean;
}

/** What the database plans for a poll: through `indexes`, or a scan of all of `relation`. `indexes` is empty when the
 * database reads small tables without an index. `rows` is what it expects to read. */
export type SqlVerdict =
  | { type: 'indexed'; indexes: string[]; rows: number }
  | { type: 'fullScan'; relation: string; rows: number };
