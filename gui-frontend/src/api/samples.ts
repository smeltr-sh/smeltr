// Saved samples.
//
// A capture's table under a name, saved beside the config it is authored against
// (`config_file::sample`). A paste and an uploaded file both land here, so a
// preview always runs over a saved sample rather than over whatever was in a
// text box.

import { configRead, configWrite, inArea, type Base } from './branch';
import type { CaptureBatchDto } from './capture';
import { apiJson, json, listing, type ApiError, type MutationResult } from './client';

/** One record, as the root object a pipeline reads, `$`: its fields, and
 * under `__source` every field its source set. A byte source's record is
 * `{ _raw: text }`. A pasted record was read from nowhere and has no
 * `__source`. One captured at a destination also has the `__destination`
 * fields it was sent with. */
export type SampleRecordDto = Record<string, unknown>;

/** Whether the root key of `path`, a field's path, is internal: smeltr's own, starting `__`, as
 * `plan::tree::is_internal` reads one. A root key the path has to quote
 * (`["__a.b"]`) counts as well. */
export function isInternal(path: string): boolean {
  return path.startsWith('__') || path.startsWith('["__');
}

/** The fields a sample record's source set, if it was read from one. */
export function sampleSource(record: SampleRecordDto): Record<string, unknown> | undefined {
  const source = record.__source;
  return source !== null && typeof source === 'object'
    ? (source as Record<string, unknown>)
    : undefined;
}

/** A record as one line, without the `__source` fields its source set: a byte
 * record's text as it is, any other record as compact JSON. */
export function recordLine(record: Record<string, unknown>): string {
  if ('__source' in record) {
    const { __source: _, ...fields } = record;
    record = fields;
  }
  const keys = Object.keys(record);
  if (keys.length === 1 && keys[0] === '_raw' && typeof record._raw === 'string')
    return record._raw;
  return JSON.stringify(record);
}

/** A sample is its capture's table under a name. */
export interface SampleDto extends CaptureBatchDto {
  /** Stable across renames; the filename is its slug. */
  id: string;
  name: string;
  /** The source these records stand for. Routing selects on a source, so a
   * sample naming none can be run through a pipeline but not through a route. */
  source?: string;
}

/** When `sample` was captured, in unix milliseconds, if it was. */
export function capturedAt(sample: { captured?: string }): number | undefined {
  const at = sample.captured ? Date.parse(sample.captured) : NaN;
  return Number.isNaN(at) ? undefined : at;
}

/** A library listing: everything but the records. */
export interface SampleSummary {
  id: string;
  name: string;
  source?: string;
  records: number;
  /** Unix seconds: when the leader last wrote the sample. */
  written?: number;
  /** When its records were captured, RFC 3339: the first record's
   * `__capture.timestamp`. A pasted or uploaded sample has none. */
  captured?: string;
}

export interface ListSamplesResult {
  ok: boolean;
  errors: ApiError[];
  samples: SampleSummary[];
  commit?: string;
}

export interface GetSampleResult {
  ok: boolean;
  errors: ApiError[];
  sample?: SampleDto;
  commit?: string;
}

export function listSamples(): Promise<ListSamplesResult> {
  return listing(configRead(inArea('/samples')));
}

export function getSample(id: string): Promise<GetSampleResult> {
  return configRead(inArea(`/samples/${encodeURIComponent(id)}`));
}

/** One sample of `inScope` at commit `at` of `onBranch`, read as `configAt` reads a bundle. */
export function sampleAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<GetSampleResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea(`/samples/${encodeURIComponent(id)}`, inScope)}?${q}`);
}

/** Create or replace, by the sample's own id. */
export function putSample(sample: SampleDto, base: Base): Promise<MutationResult> {
  return configWrite(
    inArea(`/samples/${encodeURIComponent(sample.id)}`),
    json('PUT', sample),
    base,
  );
}

export function deleteSample(id: string, base: Base): Promise<MutationResult> {
  return configWrite(inArea(`/samples/${encodeURIComponent(id)}`), { method: 'DELETE' }, base);
}
