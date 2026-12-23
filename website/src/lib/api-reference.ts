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
  return op.method.toLowerCase() + op.path.slice(4).replace(/[:*]/g, '').replaceAll('/', '-');
}

/** What the page opens: the `asked` release, or else the newest of `releases`. When the newest does not have the
 * operation `linked` names and this commit does, it opens this commit's operations. `load` reads a release's
 * operations. */
export async function opening(
  asked: string,
  linked: string,
  releases: string[],
  load: (release: string) => Promise<Operation[]>,
): Promise<{ release: string; operations: Operation[] }> {
  const chosen = asked === unreleased || releases.includes(asked);
  const release = chosen ? asked : (releases[0] ?? unreleased);
  const operations = release === unreleased ? current : await load(release);
  const has = (all: Operation[]) => all.some((op) => slug(op) === linked);
  if (chosen || has(operations) || !has(current)) return { release, operations };
  return { release: unreleased, operations: current };
}
