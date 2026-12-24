import operations from './operator-api.json' with { type: 'json' };
import examples from './api-examples.json' with { type: 'json' };
import { listed, types } from './openapi.ts';

// What a leader answered to each operation. One that a test leader cannot answer has a `result` by hand.
const answered: Record<string, object> = examples;

/** Every operation of this commit's API, as the API reference shows it. */
export const current = operations.map((op) => ({
  ...op,
  result: answered[op.method + ' ' + op.path] ?? op.result,
  nextPart: op.nextPart && {
    ...op.nextPart,
    result: answered[`${op.method} ${op.path}?${op.nextPart.query}`],
  },
  ...listed(op.method, op.path),
}));

export type Operation = (typeof current)[number];

/** This commit's API reference. `scripts/record-api.js` keeps it for each release. */
export const reference = { operations: current, types };
export type Reference = typeof reference;

/** Stands for this commit's operations wherever a release is named. */
export const unreleased = 'Unreleased';

/** An operation's id on the page. */
export function slug(op: Operation): string {
  return op.method.toLowerCase() + op.path.slice(4).replace(/[{}]/g, '').replaceAll('/', '-');
}

/** Each type with its `kinds`: the objects a type of several kinds holds, whose first field tells them apart. */
export function typesWithKinds(types: Reference['types']) {
  return Object.entries(types).map(([name, text]) => {
    const kinds = text.split('\nor\n').map((text) => {
      const kind = /^{\s+"\w+": "(\w+)"/.exec(text)?.[1];
      return { kind, id: `${name}-${kind}`, text };
    });
    return { name, text, kinds: kinds.length > 1 && kinds.every(({ kind }) => kind) ? kinds : [] };
  });
}

/** What the page opens for a reader who names no release: the `newest`, unless its reference, `kept`, does not have
 * the operation, type or kind that `linked` names and this commit's does. Then it opens this commit's. */
export function opening(linked: string, newest: string, kept: Reference): string {
  const has = ({ operations, types }: Reference) =>
    operations.some((op) => slug(op) === linked) ||
    typesWithKinds(types).some(
      ({ name, kinds }) => name === linked || kinds.some(({ id }) => id === linked),
    );
  return has(kept) || !has(reference) ? newest : unreleased;
}
