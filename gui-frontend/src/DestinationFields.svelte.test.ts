// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import DestinationFields from './DestinationFields.svelte';
import type { DestinationDto } from './api/types';
import { NO_KAFKA_FACTS } from './api/leader';

let shown: ReturnType<typeof mount> | undefined;
// Its fields read the leader's catalogs (certificates and the like), which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

it('locks acks at all while a Kafka destination is idempotent, and frees it after', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 'kafka',
    brokers: 'k:9092',
    defaultTopic: 't',
    acks: 'one',
  });
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const acks = () =>
    [...target.querySelectorAll('select')].find((s) =>
      [...s.options].some((o) => o.value === 'one'),
    )!;
  const idempotent = target.querySelector<HTMLInputElement>('input[aria-label="idempotent"]')!;
  expect(acks().disabled).toBe(false);
  expect(acks().value).toBe('one');

  idempotent.click();
  flushSync();
  expect(destination).toMatchObject({ idempotent: true });
  expect(destination).not.toHaveProperty('acks');
  expect(acks().disabled).toBe(true);
  expect(acks().value).toBe('all');

  idempotent.click();
  flushSync();
  expect(destination).not.toHaveProperty('idempotent');
  expect(acks().disabled).toBe(false);
  expect(acks().value).toBe('all');
});

/** Mounts the form on `destination` and picks `format` in its format select. */
function pickFormat(destination: DestinationDto, format: string) {
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const select = [...target.querySelectorAll('select')].find((s) =>
    [...s.options].some((o) => o.value === format),
  )!;
  select.value = format;
  select.dispatchEvent(new Event('change', { bubbles: true }));
  flushSync();
}

it('keeps a Kafka destination’s lz4 and its level when it writes Avro', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 'kafka',
    brokers: 'k:9092',
    defaultTopic: 't',
    compression: 'lz4',
    compressionLevel: 9,
  });
  pickFormat(destination, 'avro');
  expect(destination).toMatchObject({ format: 'avro', compression: 'lz4', compressionLevel: 9 });
});

it('drops an object destination’s lz4 and its level when it writes Avro, which has no lz4', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 's3',
    bucket: 'b',
    compression: 'lz4',
    compressionLevel: 9,
  });
  pickFormat(destination, 'avro');
  expect(destination).toMatchObject({ format: 'avro' });
  expect(destination).not.toHaveProperty('compression');
  expect(destination).not.toHaveProperty('compressionLevel');
});

it('marks an SFTP destination’s stall under the least a sign-in takes', () => {
  const destination = $state<DestinationDto>({
    id: 'f',
    type: 'sftp',
    host: 'sftp.example.com',
    username: 'smeltr',
    password: 'SFTP_PASSWORD',
    hostKey: 'ssh-ed25519 AAAA',
    // Set, so Advanced starts open.
    stallAfterSecs: 60,
  });
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const stall = target.querySelector<HTMLInputElement>('input[type="number"][min="15"]')!;
  stall.value = '2';
  stall.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
  expect(target.querySelector('.refused')?.textContent).toBe('From 15 to 3600.');
  stall.value = '90';
  stall.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
  expect(destination).toMatchObject({ stallAfterSecs: 90 });
});

it.each<[string, DestinationDto]>([
  [
    'an Iceberg destination',
    { id: 'out', type: 'iceberg', catalog: 'https://c', namespace: 'web', table: 't' },
  ],
  [
    'a Delta destination through Unity Catalog',
    {
      id: 'out',
      type: 'delta',
      unityCatalog: {
        workspace: 'https://w',
        table: 'main.web.t',
        clientId: 'c',
        clientSecret: 's',
      },
    },
  ],
])('names the table of %s its default table, which __destination.table overrides', (_, d) => {
  const destination = $state<DestinationDto>(d);
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const name = [...target.querySelectorAll('.name')].find(
    (n) => n.querySelector('span')?.textContent === 'default table',
  );
  expect(name?.querySelector('.pop')?.textContent).toContain('__destination.table');
});

it('edits a PostgreSQL destination’s connection and table, and leaves the port out at its default', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 'postgres',
    host: '',
    database: '',
    user: '',
    table: '',
  });
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const typeInto = (placeholder: string, text: string) => {
    const input = target.querySelector<HTMLInputElement>(`input[placeholder="${placeholder}"]`)!;
    input.value = text;
    input.dispatchEvent(new Event('input'));
  };
  typeInto('db.internal', 'db.example');
  typeInto('public.access_log', 'web.access');
  flushSync();
  expect(destination).toMatchObject({ host: 'db.example', table: 'web.access' });
  expect('port' in destination).toBe(false);
  // Turning TLS off takes the TLS settings off with it.
  const tls = [...target.querySelectorAll('select')].find((s) =>
    [...s.options].some((o) => o.value === 'disable'),
  )!;
  tls.value = 'disable';
  tls.dispatchEvent(new Event('change', { bubbles: true }));
  flushSync();
  expect(destination).toMatchObject({ tls: 'disable' });
});

it('offers a PostgreSQL destination its other keys in one column or dropped, never a column each', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 'postgres',
    host: 'db.internal',
    database: 'logs',
    user: 'w',
    table: 't',
    // Set, so Advanced starts open.
    otherKeys: 'drop',
  });
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const otherKeys = [...target.querySelectorAll('select')].find((s) =>
    [...s.options].some((o) => o.value === 'drop'),
  )!;
  expect([...otherKeys.options].map((o) => o.value)).toEqual(['column', 'drop']);
  expect(target.textContent).not.toContain('a column each');
});

it.each([
  [
    'sourcetype',
    undefined,
    "Every record gets this sourcetype by default. A record's own sourcetype overwrites it. Leave it blank to send none.",
  ],
  [
    'sourcetype',
    'raw',
    'Every record gets this sourcetype. Leave it blank to omit it from the request.',
  ],
  [
    'index',
    'raw',
    'A pipeline that sets __destination.index on a row overrides this setting for that row.',
  ],
] as const)(
  'explains a Splunk HEC destination’s %s on the %s endpoint',
  (key, endpoint, explained) => {
    const destination = $state<DestinationDto>({
      id: 'out',
      type: 'splunkHec',
      url: 'https://s:8088',
      token: 't',
      endpoint,
    });
    const target = document.body.appendChild(document.createElement('div'));
    shown = mount(DestinationFields, {
      target,
      props: { destination, kafka: NO_KAFKA_FACTS },
    });
    flushSync();
    const help = (label: string) =>
      [...target.querySelectorAll('.name')]
        .find((n) => n.querySelector('span')?.textContent === label)
        ?.querySelector('.pop')
        ?.textContent?.replace(/\s+/g, ' ')
        .replace(/ ?Read more$/, '')
        .trim();
    expect(help(key)).toBe(`Optional. ${explained}`);
    // A `?` on every one of the four, whatever the endpoint.
    for (const other of ['index', 'sourcetype', 'source', 'host'])
      expect(help(other)).toBeDefined();
  },
);

it.each<[DestinationDto, string]>([
  [
    { id: 'out', type: 's3', bucket: 'b', region: 'us-east-1', format: 'parquet' },
    'zstd is strongly recommended',
  ],
  [{ id: 'out', type: 'delta', location: 's3://b/t' }, 'zstd is strongly recommended'],
  [
    { id: 'out', type: 'eventHubs', namespace: 'n', defaultEventHub: 'h', connectionString: 'c' },
    'gzip is recommended on the Premium and Dedicated tiers',
  ],
])('recommends a codec in the compression help of %o', (initial, recommended) => {
  const destination = $state(initial);
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, { target, props: { destination, kafka: NO_KAFKA_FACTS } });
  flushSync();
  target.querySelectorAll<HTMLElement>('button[aria-expanded="false"]').forEach((b) => b.click());
  flushSync();
  const about = target.querySelector('[aria-label="About compression"]')!;
  const help = document.getElementById(about.getAttribute('aria-controls')!)!;
  expect(help.textContent).toMatch(recommended);
});
