import { beforeEach, describe, expect, it } from 'vitest';
import {
  docs,
  docsFor,
  docsOfType,
  groupOf,
  partsOf,
  sectionText,
  settingId,
  snippetText,
} from './docs.svelte';
import { DESTINATION_TYPES } from './destinations';
import { parseRoute } from './nav';
import { SOURCE_TYPES } from './sources';
import { STEP_TYPES } from './pipeline';
import connectors from '../../website/src/lib/connector-reference.json';
import steps from '../../website/src/lib/step-reference.json';

describe('docsOfType', () => {
  it('finds a page of its own for every source and destination type', () => {
    for (const { type } of SOURCE_TYPES)
      expect(docsOfType('source', type), type).toMatch(/^\/docs\/sources\/./);
    for (const { type } of DESTINATION_TYPES)
      expect(docsOfType('destination', type), type).toMatch(/^\/docs\/destinations\/./);
  });

  it("falls back to the noun's page", () => {
    expect(docsOfType('schema', 'csv')).toBe('/docs/schemas');
  });
});

it('docsFor opens the docs of the tab a page is on', () => {
  expect(docsFor(parseRoute('#/build/schemas'))).toBe('/docs/schemas');
  expect(docsFor(parseRoute('#/admin/accounts/oidc'))).toBe('/docs/accounts#oidc');
  expect(docsFor(parseRoute('#/admin/system/logging'))).toBe('/docs/operations#logs');
  expect(docsFor(parseRoute('#/admin/system/agents'))).toBe('/docs/agent#turn-on');
  expect(docsFor(parseRoute('#/me/agent-permissions'))).toBe('/docs/agent#instructions');
  expect(docsFor(parseRoute('#/me/agent'))).toBe('/docs/agent#ask');
  expect(docsFor(parseRoute('#/map'))).toBe('/docs/map');
});

it('every step type has its page in the contents', () => {
  for (const type of STEP_TYPES)
    expect(groupOf(`/docs/steps/${type}`)?.title, type).toBe('Pipeline steps');
});

describe('docs', () => {
  beforeEach(() => docs.close());

  it('goes back through what was read, each as far down as it was left', () => {
    docs.open('/docs/secrets');
    docs.at!.scroll = 40;
    docs.open('/docs/accounts#oidc');
    expect(docs.at).toEqual({ path: '/docs/accounts', section: 'oidc' });
    docs.back();
    expect(docs.at).toEqual({ path: '/docs/secrets', section: '', scroll: 40 });
    expect(docs.trail).toEqual([]);
  });

  it('puts the search and the contents away when a page opens', () => {
    docs.query = 'kafka';
    docs.contents = true;
    docs.open('/docs/secrets');
    expect([docs.query, docs.contents]).toEqual(['', false]);
  });

  it('toggles closed only on the page it is asked for', () => {
    docs.toggle('/docs/accounts');
    docs.toggle('/docs/accounts#oidc');
    expect(docs.at?.section).toBe('oidc');
    docs.toggle('/docs/accounts#oidc');
    expect(docs.at).toBeNull();
  });
});

describe('sectionText', () => {
  it("drops the opening's title and what stands before it", () => {
    const opening = { id: '', level: 1, heading: 'Kafka', text: 'Sources\n\n# Kafka\n\nReads.' };
    expect(sectionText('/docs/sources/kafka', opening).trim()).toBe('Reads.');
  });

  it('drops images with their captions and points docs links at the website', () => {
    const text =
      '## Read\n\n![The form](/form.png)\n\n The caption.\n\nSee [TLS](/docs/https) and [below](#settings).';
    const shown = sectionText('/docs/sources/kafka', { id: 'read', level: 2, heading: '', text });
    expect(shown).not.toMatch(/form|caption/);
    expect(shown).toContain('[TLS](https://smeltr.sh/docs/https)');
    expect(shown).toContain('[below](https://smeltr.sh/docs/sources/kafka#settings)');
  });
});

it('snippetText leaves the words of a piece of Markdown', () => {
  expect(
    snippetText(
      '…tls.\n\n## Set it\n\n1\\. Use `host` in **[the form](/docs/x)**.\n\n| a | --- |…',
    ),
  ).toBe('…tls. 1. Use host in the form. a …');
});

it('partsOf gives each setting a part of its own', () => {
  const text =
    '## Settings\n\nSee below.\n\n`brokers`  string required\n\nThe brokers.\n\n`start`  position\n\n`earliest`\n\nThe oldest.';
  const page = {
    path: '/docs/sources/kafka',
    title: 'Kafka',
    sections: [{ id: 'settings', level: 2, heading: 'Settings', text }],
  };
  expect(partsOf(page).map((p) => p.id)).toEqual(['settings', 'setting:brokers', 'setting:start']);
  expect(partsOf(page)[2].text).toContain('The oldest.');
});

it("partsOf gives a startup setting its name as its part's id, as on the site", () => {
  const text =
    '### Worker\n\n`worker.enabled` env `SMELTR_WORKER_ENABLED`  default `false`\n\nRuns one.\n\n`worker.leader.url` env `SMELTR_LEADER_URL`  default unset\n\nThe address.';
  const page = {
    path: '/docs/reference',
    title: 'Startup configuration reference',
    sections: [{ id: 'worker', level: 3, heading: 'Worker', text }],
  };
  expect(partsOf(page).map((p) => p.id)).toEqual(['worker', 'worker.enabled', 'worker.leader.url']);
  expect(partsOf(page)[2].text).toContain('The address.');
});

it('every setting a form names has its entry in the docs', () => {
  const documented = new Set(
    [...JSON.stringify([connectors, steps]).matchAll(/"name":"([^"]+)"/g)].map((m) =>
      settingId(m[1]),
    ),
  );
  const forms = import.meta.glob<string>(
    [
      './{Source,SqlSource,Destination,Delta,SchemaRegistry,Tls}Fields.svelte',
      './{KafkaSecurity,ConnectorAccess,RequestDelivery,RequestCompression,StepEditor}.svelte',
    ],
    { query: '?raw', import: 'default', eager: true },
  );
  const named = Object.values(forms).flatMap((form) => [...form.matchAll(/\bfield="([^"]+)"/g)]);
  expect(named.length).toBeGreaterThan(100);
  for (const [, field] of named) expect(documented, field).toContain(settingId(field));
});
