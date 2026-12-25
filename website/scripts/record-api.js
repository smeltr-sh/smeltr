// Records this commit's API operations as those of one release, which the API reference then offers:
// `node scripts/record-api.js 1.6.0`. `just cut-release` runs it.
import { mkdirSync, writeFileSync } from 'node:fs';
import { reference } from '../src/lib/api-reference.ts';

const releases = new URL('../src/lib/api-releases/', import.meta.url);
mkdirSync(releases, { recursive: true });
writeFileSync(
  new URL(process.argv[2] + '.json', releases),
  JSON.stringify(reference, null, 2) + '\n',
);
