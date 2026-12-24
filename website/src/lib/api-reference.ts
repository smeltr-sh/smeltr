import operations from './operator-api.json' with { type: 'json' };
import { listed } from './openapi.ts';

/** Every operation of this commit's API, as the API reference shows it. `scripts/record-api.js` keeps them for each
 * release. */
export const current = operations.map((op) => ({ ...op, ...listed(op.method, op.path) }));

export type Operation = (typeof current)[number];

/** Stands for this commit's operations wherever a release is named. */
export const unreleased = 'Unreleased';

/** An operation's id on the page. */
export function slug(op: Operation): string {
  const path = op.path.startsWith('/api/') ? op.path.slice(4) : '/leader' + op.path;
  return op.method.toLowerCase() + path.replace(/[:*]/g, '').replaceAll('/', '-');
}

/** What the page opens for a reader who names no release: the `newest`, unless it does not have the operation
 * `linked` names and this commit does. Then it opens this commit's operations. `operations` are the newest's. */
export function opening(linked: string, newest: string, operations: Operation[]): string {
  const has = (all: Operation[]) => all.some((op) => slug(op) === linked);
  return has(operations) || !has(current) ? newest : unreleased;
}
