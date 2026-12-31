// A scope's configuration: reading it, saving each part of it, and what one object in it reaches.

import type { ExceptionsDto } from '../exceptions';
import {
  branched,
  configRead,
  configWrite,
  currentBranch,
  currentScope,
  inArea,
  SAVED_EVENT,
  SHARED_SCOPE,
  type Base,
} from './branch';
import { apiJson, json, listing, post, type ApiError, type MutationResult } from './client';
import type { DescribedCertificate } from './secrets';
import type {
  DestinationDto,
  FileConfigDto,
  GetConfigResult,
  GetPipelineResult,
  GrokPatternDto,
  ListPipelinesResult,
  LookupTableDto,
  PipelineDto,
  RouteDto,
  SchemaDto,
  SourceDto,
} from './types';

export function getConfig(): Promise<GetConfigResult> {
  return configRead(inArea(''));
}

/** One branch's configuration in one scope, read without moving the branch
 * or the scope the rest of the app is pointed at. Naming a change means
 * comparing a branch against `main` in every scope it touched, and none of
 * those reads is where the editor happens to be. */
export function configAt(onBranch: string, inScope: string, at?: string): Promise<GetConfigResult> {
  const q = new URLSearchParams({ branch: onBranch });
  if (at) q.set('at', at);
  return apiJson(`${inArea('', inScope)}?${q}`);
}

/** Pipeline `id` in one scope of one branch, at commit `at`, read as `configAt` reads the whole bundle. Null where
 * that commit has no such pipeline. A standard's schemas run to megabytes, so a check of one pipeline reads it alone. */
export async function pipelineAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<PipelineDto | null> {
  const q = new URLSearchParams({ branch: onBranch, at });
  const res = await apiJson<GetPipelineResult>(
    `${inArea(`/pipelines/${encodeURIComponent(id)}`, inScope)}?${q}`,
    undefined,
    'quiet',
  );
  // A commit read with the pipeline missing answers with that commit; a read that failed answers with none.
  if (!res.ok && !res.commit) throw new Error(res.errors.map((e) => e.message).join('; '));
  return res.pipeline;
}

/** `shared/`'s bundle on the current branch, which a group's pages show beside the group's own, since a group
 * runs the two merged. Null in `shared/` itself, which draws on nothing, and when it cannot be read. */
export async function sharedConfig(): Promise<FileConfigDto | null> {
  if (currentScope() === SHARED_SCOPE) return null;
  return (await configAt(currentBranch(), SHARED_SCOPE)).config ?? null;
}

/** The sources a sample of this scope may stand for, by id: its own, then those of `shared/`. With them, this scope's
 * own and the commit they were read at, which a source added beside them is saved with. */
export async function sourcesInScope(): Promise<{
  ids: string[];
  own: SourceDto[];
  readAt: string | null;
}> {
  const [mine, shared] = await Promise.all([
    configAt(currentBranch(), currentScope()),
    sharedConfig(),
  ]);
  const own = mine.config?.sources ?? [];
  return {
    ids: [...own, ...(shared?.sources ?? [])].map((s) => s.id),
    own,
    readAt: mine.commit ?? null,
  };
}

/** A section of a bundle, by its key in `FileConfigDto`. */
export type ConfigSection =
  'sources' | 'destinations' | 'routes' | 'lookupTables' | 'grokPatterns' | 'schemas' | 'pipelines';

/** What Undo changes puts back: one object, or one file no section owns by
 * its path in the scope's bundle. */
export type UndoTarget = { section: ConfigSection; id: string } | { path: string };

/** Undo changes: put `what` back the way it was where `onBranch` left
 * `main`, as a new save on that branch. Names the branch and scope itself,
 * since a review can act on a branch the editor is not on. `base` is the
 * commit the caller read the branch at; the leader refuses the save if the
 * branch has moved past it. */
export async function undoChanges(
  onBranch: string,
  inScope: string,
  what: UndoTarget,
  base: string,
): Promise<MutationResult> {
  const q = new URLSearchParams({ branch: onBranch });
  // Refused beside the undo that asked.
  const result = await apiJson<MutationResult>(
    `${inArea('/undo', inScope)}?${q}`,
    {
      method: 'POST',
      headers: { 'x-smeltr-base-commit': base },
      body: JSON.stringify(what),
    },
    'quiet',
  );
  if (result.commit && typeof window !== 'undefined') {
    window.dispatchEvent(new CustomEvent(SAVED_EVENT));
  }
  return result;
}

export function putDestinations(
  destinations: DestinationDto[],
  base: Base,
): Promise<MutationResult> {
  return configWrite(inArea('/destinations'), json('PUT', destinations), base);
}

/** What the leader reads out of a PEM: every certificate in it, or why it is
 * not one. Asked of the leader because `leader::tls` already reads PEM, and a
 * second reading in the browser would drift from the one a save is judged by. */
export async function describeCertificates(
  pem: string,
): Promise<{ certificates: DescribedCertificate[] } | { error: string }> {
  const answer = await post<{
    ok: boolean;
    errors: ApiError[];
    certificates?: DescribedCertificate[];
  }>('/api/preview/certificate', { pem }, 'quiet');
  return answer.ok
    ? { certificates: answer.certificates ?? [] }
    : { error: answer.errors.map((e) => e.message).join('; ') };
}

/** Any of the sources, the routes and a group's `exceptions` setting, in one commit. A part left out stays as it is;
 * a `null` `exceptions` gives the built-in answers. `shared/` takes no `exceptions`. */
export function putSourcesAndRoutes(
  saved: {
    sources?: SourceDto[];
    routes?: RouteDto[];
    exceptions?: ExceptionsDto | null;
  },
  base: Base,
): Promise<MutationResult> {
  return configWrite(inArea('/sources-and-routes'), json('PUT', saved), base);
}

export function putGrokPatterns(
  grokPatterns: GrokPatternDto[],
  base: Base,
): Promise<MutationResult> {
  return configWrite(inArea('/grok-patterns'), json('PUT', grokPatterns), base);
}

export function putSchemas(schemas: SchemaDto[], base: Base): Promise<MutationResult> {
  return configWrite(inArea('/schemas'), json('PUT', schemas), base);
}

export function putLookupTables(
  lookupTables: LookupTableDto[],
  base: Base,
): Promise<MutationResult> {
  return configWrite(inArea('/lookups'), json('PUT', lookupTables), base);
}

/** A lookup file upload: one commit on the branch, like every other save. */
export interface UploadLookupResult {
  ok: boolean;
  errors: ApiError[];
  /** The path a lookup table should name, relative to its bundle. */
  path?: string;
  commit?: string;
}

/** `delimiter` is a CSV table's own, which the leader reads the file with. `base` is the
 * commit the caller read, as `putLookupTables` takes it. */
export function uploadLookupFile(
  file: File,
  delimiter: string | undefined,
  base: Base,
): Promise<UploadLookupResult> {
  const body = new FormData();
  body.append('file', file);
  const q = delimiter ? `?${new URLSearchParams({ delimiter })}` : '';
  return configWrite(inArea(`/lookups/upload${q}`), { method: 'POST', body }, base, 'quiet');
}

/** A CSV lookup file's whole text. */
type LookupFileResult = { ok: boolean; errors: ApiError[]; text?: string; commit?: string };

export function getLookupFile(path: string): Promise<LookupFileResult> {
  const q = new URLSearchParams({ path });
  return configRead(inArea(`/lookups/file?${q}`), 'quiet');
}

/** A CSV lookup file's whole text at commit `at` of `onBranch`, as `configAt` reads a bundle. */
export function lookupFileAt(
  onBranch: string,
  inScope: string,
  path: string,
  at: string,
): Promise<LookupFileResult> {
  const q = new URLSearchParams({ branch: onBranch, path, at });
  return apiJson(`${inArea('/lookups/file', inScope)}?${q}`, undefined, 'quiet');
}

/** An MMDB file's metadata, and with `ip` the record for that address: `null` on a miss. */
export interface LookupMmdbResult {
  ok: boolean;
  errors: ApiError[];
  databaseType: string;
  buildEpoch: number;
  ipVersion: number;
  languages: string[];
  networks: number;
  record?: unknown;
  commit?: string;
}

export interface LookupColumnsResult {
  ok: boolean;
  errors: ApiError[];
  columns?: string[];
  /** Each column with the type its values are guessed to have, as a table's `fields` types it. */
  guessed?: { name: string; type: string }[];
  commit?: string;
}

/** The columns a lookup step can read from a table's file: a CSV's header row, or every path an
 * MMDB file's records give a value at. `area` is the area that declares the table; when absent,
 * the open area. */
export function getLookupColumns(
  table: Extract<LookupTableDto, { type: 'csv' | 'mmdb' }>,
  area?: string,
): Promise<LookupColumnsResult> {
  const q = new URLSearchParams({ path: table.path, type: table.type });
  if (table.type === 'csv') q.set('delimiter', table.delimiter);
  return configRead(inArea(`/lookups/columns?${q}`, area), 'quiet');
}

export function getLookupMmdb(path: string, ip?: string): Promise<LookupMmdbResult> {
  const q = new URLSearchParams(ip ? { path, ip } : { path });
  return configRead(inArea(`/lookups/mmdb?${q}`), 'quiet');
}

export function listPipelines(): Promise<ListPipelinesResult> {
  return listing(configRead(inArea('/pipelines')));
}

export function getPipeline(id: string): Promise<GetPipelineResult> {
  return configRead(inArea(`/pipelines/${encodeURIComponent(id)}`));
}

export function putPipeline(
  id: string,
  pipeline: PipelineDto,
  base: Base,
): Promise<MutationResult> {
  return configWrite(inArea(`/pipelines/${encodeURIComponent(id)}`), json('PUT', pipeline), base);
}

export function deletePipeline(id: string, base: Base): Promise<MutationResult> {
  return configWrite(inArea(`/pipelines/${encodeURIComponent(id)}`), { method: 'DELETE' }, base);
}

// -- pipeline callers -----------------------------------------------------
//
// Direct callers only, read off `Call` steps alone (`config_file::Links`), so a pipeline
// mid-edit that does not currently compile still answers this. The map's `calls:` search reads it.

export type PipelineCallersResponse = {
  ok: boolean;
  errors: ApiError[];
  /** Pipeline id -> the pipelines that call it, directly. */
  callers: Record<string, string[]>;
};

export function getPipelineCallers(): Promise<PipelineCallersResponse> {
  return apiJson(branched(inArea('/pipeline-callers')), undefined, 'quiet');
}

// -- connections (blast radius, user story A5) ----------------------------
//
// What a change to one object reaches, on the branch being edited (`leader::connections`).

export type ConnectionKind =
  'source' | 'route' | 'pipeline' | 'destination' | 'lookupTable' | 'grokPattern';

export type Connected = {
  kind: ConnectionKind;
  id: string;
  /** The group that declares it, or `shared`. */
  area: string;
};

export type ConnectionsResponse = {
  ok: boolean;
  errors: ApiError[];
  /** What it holds a contract with on fields, though upstream: a pipeline's sources, a destination's
   * pipelines. Empty for every other kind. */
  upstream: Connected[];
  downstream: Connected[];
  /** The groups that run it, of those the caller may see. */
  groups: string[];
  /** Of `groups`, those whose map draws it. */
  drawnIn: string[];
  /** Whether any destination in `downstream` is an Iceberg one. */
  iceberg: boolean;
  /** Whether any destination in `downstream` is a Delta one. */
  delta: boolean;
  /** Whether any Iceberg or Delta destination in `downstream` has no default sort order. */
  unsortedTable: boolean;
  /** The destinations in `downstream` that partition the tables they create by a column's own value, by column. */
  partitionedBy: Record<string, string[]>;
  /** Whether any destination in `downstream` creates Elasticsearch data streams. */
  dataStreams: boolean;
};

/** The section of an area's path that holds each kind of object. */
const SECTION_OF: Record<ConnectionKind, string> = {
  source: 'sources',
  route: 'routes',
  pipeline: 'pipelines',
  destination: 'destinations',
  lookupTable: 'lookups',
  grokPattern: 'grok-patterns',
};

export function getConnections(kind: ConnectionKind, id: string): Promise<ConnectionsResponse> {
  const object = `/${SECTION_OF[kind]}/${encodeURIComponent(id)}/connections`;
  return apiJson(branched(inArea(object)), undefined, 'quiet');
}
