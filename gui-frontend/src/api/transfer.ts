// Files that do not load, the export and import of pipelines, and moves of objects between areas.

import { branched, configRead, configWrite, currentScope, inArea, type Base } from './branch';
import { apiJson, json, type ApiError, type MutationResult } from './client';

// -- files that do not load --------------------------------------------------
//
// A file that does not parse never reaches the section editor that owns it, so it is reached
// here instead: by its path in its area's bundle, as raw text. Saving and deleting one are
// writes like any other, on the branch and against its base.

/** One file of a bundle that does not load. */
export interface UnreadableFileDto {
  /** Its full path in the repository: `shared/system.json`, `groups/west/pipelines/x.json`. */
  path: string;
  why: string;
  /** False for a group's `system.json`, which the group cannot exist without. */
  deletable: boolean;
}

export interface UnreadableFilesResult {
  ok: boolean;
  errors: ApiError[];
  files: UnreadableFileDto[];
  commit?: string;
}

/** The files of `inScope`'s bundle that do not load. */
export function unreadableFiles(inScope: string = currentScope()): Promise<UnreadableFilesResult> {
  return configRead(inArea('/unreadable', inScope));
}

/** `unreadableFiles` at commit `at` of `onBranch`, as `configAt` reads a bundle. */
export function unreadableAt(
  onBranch: string,
  inScope: string,
  at: string,
): Promise<UnreadableFilesResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea('/unreadable', inScope)}?${q}`);
}

export interface ConfigFileResult {
  ok: boolean;
  errors: ApiError[];
  path: string;
  text: string;
  commit?: string;
}

/** The route of a file by its full path in the repository, as `unreadableFiles` lists it: the area the path
 * names, and the rest of it within that area's bundle (`policy::area_of_path`). */
function fileRoute(path: string): string {
  const [top, ...rest] = path.split('/');
  const [area, within] = top === 'groups' ? [rest[0] ?? '', rest.slice(1)] : [top, rest];
  return inArea(`/files/${within.map(encodeURIComponent).join('/')}`, area);
}

/** One file's raw text, by its full path. The path names its area, so the chip's is not used. */
export function getConfigFile(path: string): Promise<ConfigFileResult> {
  return configRead(fileRoute(path));
}

export function putConfigFile(path: string, text: string, base: Base): Promise<MutationResult> {
  return configWrite(fileRoute(path), json('PUT', { text }), base);
}

export function deleteConfigFile(path: string, base: Base): Promise<MutationResult> {
  return configWrite(fileRoute(path), { method: 'DELETE' }, base);
}

// -- export -----------------------------------------------------------------
//
// One pipeline and what it reads, as a bundle in a zip (`config_file::export`). With `routes`, the export also
// includes the routes that run it, with their sources and destinations.

/** A lookup table an export holds, with the file it reads and that file's size. An inline table reads none. */
export interface ExportTable {
  id: string;
  file?: string;
  bytes?: number;
}

/** A pipeline or route: its id, and its name, which a reader sees in place of an id nobody chose. */
export interface Named {
  id: string;
  name: string;
}

/** What an export holds, by kind and id. */
export interface ExportContents {
  pipelines: Named[];
  lookupTables: ExportTable[];
  grokPatterns: string[];
  schemas: string[];
  /** Each test with the sample it runs over: a sample is exported while a test that reads it is. */
  tests: { id: string; sample: string }[];
  routes: Named[];
  sources: string[];
  destinations: string[];
  /** Each secret and certificate an exported source or destination names, and which of them name it. */
  credentials: ImportCredential[];
}

export type ExportContentsResult = {
  ok: boolean;
  errors: ApiError[];
  commit?: string;
} & Partial<ExportContents>;

function exportRoute(id: string, routes: boolean, rest = '', leftOut: PartId[] = []): string {
  const query = new URLSearchParams();
  if (routes) query.set('routes', 'true');
  if (leftOut.length > 0) query.set('leftOut', JSON.stringify(leftOut));
  const q = query.size > 0 ? `?${query}` : '';
  return inArea(`/pipelines/${encodeURIComponent(id)}/export${rest}${q}`);
}

/** Everything the export of `id` can hold, so a person can choose what to leave out. */
export function exportContents(id: string, routes: boolean): Promise<ExportContentsResult> {
  return configRead<ExportContentsResult>(exportRoute(id, routes, '/contents'));
}

/** The export itself, without `leftOut`. A plain link rather than a fetch: the browser names the file and puts it
 * where downloads go. */
export function exportUrl(id: string, routes: boolean, leftOut: PartId[]): string {
  return branched(exportRoute(id, routes, '', leftOut));
}

// -- import -----------------------------------------------------------------
//
// An export read into this area (`config_file::Objects`). Sent once without answers, it writes nothing and lists what
// the file holds; sent again with an answer for each taken id and credential, it saves.

/** The kinds of object an export holds. */
export type ImportPart =
  | 'pipeline'
  | 'lookupTable'
  | 'grokPattern'
  | 'schema'
  | 'sample'
  | 'test'
  | 'route'
  | 'source'
  | 'destination';

/** One object the file holds, and how it stands beside this area. A taken one carries both versions as JSON. */
export interface ImportListed {
  part: ImportPart;
  id: string;
  /** What a reader calls a pipeline or route in place of its id, which nobody chose. */
  name?: string;
  standing: 'new' | 'same' | 'taken';
  imported?: string;
  here?: string;
  /** The one here is in shared and the import is into a group, so it can be kept or renamed beside, not replaced. */
  inShared?: boolean;
}

/** A secret or certificate the file's sources and destinations name, and which of them name it. */
export interface ImportCredential {
  name: string;
  certificate: boolean;
  namedBy: string[];
}

/** The answer for a taken id: keep the imported object, keep the one here, or keep both, the imported one renamed. */
export type ImportKeep = { keep: 'imported' } | { keep: 'here' } | { keep: 'renamed'; as: string };

/** One object an import or an export leaves out. */
export interface PartId {
  part: ImportPart;
  id: string;
}

export interface ImportAnswers {
  taken: ({ part: ImportPart; id: string } & ImportKeep)[];
  /** The secret here each one the file names is matched to, by name. */
  secrets: Record<string, string>;
  certificates: Record<string, string>;
  /** The objects not to import. The save is refused if what is left names one that isn't already held where it is imported. */
  leftOut: PartId[];
}

export type ImportResult = {
  ok: boolean;
  errors: ApiError[];
  listed?: ImportListed[];
  credentials?: ImportCredential[];
  /** The commit the area was read at, which the answers are sent against. */
  at?: string;
  /** The commit the import was saved in. */
  commit?: string;
};

/** `file` read into the area `into`, shared or a group: listed when `answers` is absent, saved against `at` when it
 * is present. */
export function importExport(
  file: File,
  into: string,
  answers?: ImportAnswers,
  at?: string,
): Promise<ImportResult> {
  const body = new FormData();
  body.append('file', file);
  if (answers) body.append('answers', JSON.stringify(answers));
  const path = answers ? '/imports' : '/preview/imports';
  return configWrite(inArea(path, into), { method: 'POST', body }, at);
}

/** What a person calls each kind of object, capitalized, as a list of them shows it. */
export const PART_NAMES: Record<ImportPart, string> = {
  pipeline: 'Pipeline',
  lookupTable: 'Lookup table',
  grokPattern: 'Grok pattern',
  schema: 'Schema',
  sample: 'Sample',
  test: 'Test',
  route: 'Route',
  source: 'Source',
  destination: 'Destination',
};

/** One object a move lists: how it stands where it goes, whether it goes, and whether the move needs it. */
export interface MoveRow extends ImportListed {
  ticked: boolean;
  needed: boolean;
}

/** What a move answers: each object it lists, why the ticks cannot move as they are, the commit both areas were read
 * at, and once written, the commit the move made. */
export type MoveResult = MutationResult & {
  rows?: MoveRow[];
  exceptions?: string[];
  at?: string;
};

/** What a mover asks: the object, where it goes, and what goes with it (absent, the least the move takes). What goes
 * replaces whatever the other area holds under its id. */
export interface MoveAsk {
  part: ImportPart;
  id: string;
  to: string;
  also?: { part: ImportPart; id: string }[];
  ticked?: { part: ImportPart; id: string }[];
}

/** What moving `ask` from the chip's area would do. Writes nothing. */
export function previewMove(ask: MoveAsk, base: Base): Promise<MoveResult> {
  return configWrite(inArea('/preview/moves'), json('POST', ask), base);
}

/** `ask` from the chip's area, written in one commit against `base`. */
export function moveObjects(ask: MoveAsk, base: Base): Promise<MoveResult> {
  return configWrite(inArea('/moves'), json('POST', ask), base);
}
