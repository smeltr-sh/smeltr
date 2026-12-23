import operations from './operator-api.json' with { type: 'json' };
import { listed } from './openapi.ts';

/** Every operation of this commit's API, as the API reference shows it. `scripts/record-api.js` keeps them for each
 * release. */
export const current = operations.map((op) => ({ ...op, ...listed(op.method, op.path) }));

export type Operation = (typeof current)[number];

/** The releases whose operations are in `files`, newest first. */
export function newestFirst(files: string[]): string[] {
  return files
    .map((file) => file.replace(/^.*\/|\.json$/g, ''))
    .sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
}
