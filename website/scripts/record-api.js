// Records this commit's API operations as those of one release, which the API reference then offers, with its OpenAPI
// file: `node scripts/record-api.js 1.6.0`. `just cut-release` runs it.
import { mkdirSync, writeFileSync } from 'node:fs';
import openapi from '../src/lib/openapi.json' with { type: 'json' };
import { reference } from '../src/lib/api-reference.ts';

const release = process.argv[2];
openapi.info.version = release;
for (const [folder, file, content] of [
  ['../src/lib/api-releases/', release + '.json', reference],
  [`../static/docs/api/${release}/`, 'openapi.json', openapi],
]) {
  const kept = new URL(folder, import.meta.url);
  mkdirSync(kept, { recursive: true });
  writeFileSync(new URL(file, kept), JSON.stringify(content, null, 2) + '\n');
}
