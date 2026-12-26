// Checks that the API reference covers every operation on the leader's route list, which openapi.json is written from,
// and that the sizing guide gives the right worker sizes.
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import catalog from '../src/lib/operator-api.json' with { type: 'json' };
import examples from '../src/lib/api-examples.json' with { type: 'json' };
import openapi from '../src/lib/openapi.json' with { type: 'json' };
import { listed } from '../src/lib/openapi.ts';
import { current, opening, reference, slug, unreleased } from '../src/lib/api-reference.ts';
import { newestFirst } from '../src/lib/release.ts';
import { sizeFor } from '../src/lib/worker-size.ts';

const routed = new Set();
for (const [path, operations] of Object.entries(openapi.paths))
  for (const method of Object.keys(operations)) routed.add(method.toUpperCase() + ' ' + path);
for (const op of catalog) {
  const name = op.method + ' ' + op.path;
  if (!routed.delete(name)) throw Error('Duplicate or stale API entry: ' + name);
  if (op.result && examples[name]) throw Error('Two example responses: ' + name);
  const { summary, access } = listed(op.method, op.path);
  if (!summary || !access) throw Error('Missing description or permission: ' + name);
}
if (routed.size) throw Error('Undocumented API operations: ' + [...routed].join(', '));
const nullable = ({ type, anyOf = [] }) =>
  [type].flat().includes('null') || anyOf.some((one) => one.type === 'null');
for (const [path, operations] of Object.entries(openapi.paths))
  for (const [method, operation] of Object.entries(operations)) {
    const body = operation.requestBody?.content['application/json']?.schema;
    for (const [field, schema] of Object.entries(body?.properties ?? {})) {
      if (body.required?.includes(field) || nullable(schema)) continue;
      // An optional field that cannot be null has a default, which the reader must see.
      if (!new RegExp(`"${field}"\\?: [^,]+ = `).test(listed(method, path).schema))
        throw Error('No default shown for ' + field + ' of ' + method.toUpperCase() + ' ' + path);
    }
  }
// What the API reference opens when its address names no release, by the operation, type or kind linked to.
const added = slug(current[0]);
const { Route, ...olderTypes } = reference.types;
const kinds = reference.types.Source.split('\nor\n');
const older = {
  operations: current.slice(1),
  types: { ...olderTypes, Source: kinds.slice(1).join('\nor\n') },
};
for (const [linked, opens] of [
  ['', '1.10.0'],
  ['access', '1.10.0'],
  [slug(current[1]), '1.10.0'],
  [added, unreleased],
  ['Step', '1.10.0'],
  ['Route', unreleased],
  ['Source-metrics', '1.10.0'],
  ['Source-kafka', unreleased],
])
  if (opening(linked, '1.10.0', older) !== opens)
    throw Error(`Linked to "${linked}", it opens ${opening(linked, '1.10.0', older)}`);
if (['1.9.0', '1.10.0', '1.10.1'].sort(newestFirst).join() !== '1.10.1,1.10.0,1.9.0')
  throw Error('Releases are not newest first');
// The worker size the sizing guide gives, by GB a day, bytes a record and whether the workers maintain tables.
for (const [gigabytes, recordBytes, maintains, expected] of [
  [1, 1600, false, '1 x 2'],
  [1000, 400, false, '1 x 2'],
  [1000, 400, true, '1 x 4'],
  [10000, 200, false, '1 x 16'],
  [10000, 800, false, '1 x 4'],
  // Four cores are enough for the records, and leave none for table maintenance.
  [10000, 800, true, '1 x 8'],
  [200000, 800, false, '3 x 32'],
]) {
  const { workers, cores } = sizeFor(gigabytes, recordBytes, maintains);
  if (`${workers} x ${cores}` !== expected)
    throw Error(`${gigabytes} GB a day in ${recordBytes}-byte records gets ${workers} x ${cores}`);
}
// Each release since 1.5.1, the first with an API reference, keeps the operations it shipped with.
const at = (path) => new URL('../' + path, import.meta.url);
const kept = at('src/lib/api-releases/');
const recorded = existsSync(kept)
  ? readdirSync(kept)
      .map((file) => file.replace('.json', ''))
      .sort(newestFirst)
  : [];
const shipped = readFileSync(at('../tests/fixtures/releases/releases.txt'), 'utf8')
  .trim()
  .split(/\s+/)
  .sort(newestFirst);
const expected = shipped.slice(0, shipped.indexOf('1.5.0'));
if (recorded.join() !== expected.join())
  throw Error(`API references are kept for [${recorded}], and [${expected}] were released`);
for (const release of recorded)
  for (const op of JSON.parse(readFileSync(new URL(release + '.json', kept), 'utf8')).operations)
    if (!op.method || !op.path || !op.group || !op.summary || !op.access)
      throw Error(`${release} keeps an incomplete operation: ${op.method} ${op.path}`);
console.log(`Checked ${catalog.length} API operations against the leader's route list.`);
