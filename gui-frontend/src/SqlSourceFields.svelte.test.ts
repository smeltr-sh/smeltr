// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount, type ComponentProps } from 'svelte';
import type { CaptureStatus } from './api/capture';

const api = vi.hoisted(() => ({
  captureStatus: vi.fn(),
  startCapture: vi.fn(),
  stopCapture: vi.fn(),
  discardCapture: vi.fn(),
}));
const sqlStatement = vi.hoisted(() => vi.fn());
vi.mock('./api/capture', async (actual) => ({
  ...(await actual<typeof import('./api/capture')>()),
  ...api,
}));
vi.mock('./api/preview', async (actual) => ({
  ...(await actual<typeof import('./api/preview')>()),
  sqlStatement,
}));
vi.mock('./api/branch', async (actual) => ({
  ...(await actual<typeof import('./api/branch')>()),
  currentScope: () => 'default',
}));

const { default: SqlSourceFields } = await import('./SqlSourceFields.svelte');

/** What the leader says of a Run whose worker has described the query and waits for its first row. */
const described: CaptureStatus = {
  session: 's1',
  revision: 0,
  done: false,
  stopped: false,
  maxMatches: 20,
  workers: [{ worker: 'w-a', state: 'filling' }],
  columns: [{ name: 'user', type: 'str' }],
  records: [],
  ended: [],
  secondsLeft: 290,
  waitingOn: ['w-a'],
  truncated: false,
  sql: { columns: [{ name: 'user', databaseType: 'text', suggested: 'str', unique: false }] },
};

let shown: ReturnType<typeof mount> | undefined;
beforeEach(() => {
  vi.useFakeTimers();
  api.startCapture.mockReset().mockResolvedValue({ ok: true, session: 's1' });
  api.captureStatus.mockReset().mockResolvedValue({ ok: true, capture: described });
  api.stopCapture.mockReset().mockImplementation(() => {
    const capture = { ...described, done: true, stopped: true };
    api.captureStatus.mockResolvedValue({ ok: true, capture });
    return Promise.resolve({ ok: true, capture });
  });
  api.discardCapture.mockReset().mockResolvedValue({ ok: true });
  sqlStatement.mockReset().mockResolvedValue({ ok: true });
});
afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
  vi.useRealTimers();
});

const button = (name: string) =>
  [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === name);

it('stops a Run that waits for its first row, keeping the columns the worker found', async () => {
  const source = $state({
    id: 'orders',
    type: 'postgres',
    host: 'db',
    database: 'shop',
    user: 'reader',
    query: 'SELECT user FROM orders',
    mode: { type: 'everyPoll' },
    fields: [] as { name: string }[],
  });
  const props = { source } as unknown as ComponentProps<typeof SqlSourceFields>;
  shown = mount(SqlSourceFields, { target: document.body, props });
  flushSync();
  expect(button('Stop')).toBeUndefined();

  button('Run')!.click();
  await vi.advanceTimersByTimeAsync(40_000);
  flushSync();
  expect(button('Running…')!.disabled).toBe(true);
  expect(document.body.textContent).toContain('Running on worker w-a in group default · 40 s');

  button('Stop')!.click();
  await vi.advanceTimersByTimeAsync(0);
  flushSync();
  expect(button('Stop')).toBeUndefined();
  expect(button('Run')!.disabled).toBe(false);
  expect(document.querySelector('[role="alert"]')).toBeNull();
  expect(document.body.textContent).toMatch(
    /Ran on worker w-a in group default · 0 rows · .* · stopped/,
  );
  expect(source.fields.map((f) => f.name)).toEqual(['user']);
});

it.each([
  { indexes: [], says: 'Each poll reads the table in full' },
  { indexes: ['orders_pkey'], says: 'Each poll reads through the index orders_pkey' },
])('says what a poll reads through when the plan uses $indexes', async ({ indexes, says }) => {
  const verdict = { type: 'indexed' as const, indexes, rows: 600 };
  const capture = { ...described, done: true, sql: { ...described.sql!, verdict } };
  api.captureStatus.mockResolvedValue({ ok: true, capture });
  const source = $state({
    id: 'orders',
    type: 'postgres',
    host: 'db',
    database: 'shop',
    user: 'reader',
    query: 'SELECT user FROM orders',
    mode: { type: 'incrementing', position: ['user'] },
    fields: [{ name: 'user', type: 'str' }],
  });
  const props = { source } as unknown as ComponentProps<typeof SqlSourceFields>;
  shown = mount(SqlSourceFields, { target: document.body, props });
  flushSync();

  button('Run again')!.click();
  await vi.advanceTimersByTimeAsync(2_000);
  flushSync();
  const banner = document.querySelector('p.banner')!.textContent.replace(/\s+/g, ' ');
  expect(banner).toContain(says);
});

it('offers the wait for late commits to a position that is an id', () => {
  const source = $state({
    id: 'orders',
    type: 'postgres',
    host: 'db',
    database: 'shop',
    user: 'reader',
    query: 'SELECT id FROM orders',
    mode: { type: 'incrementing', position: ['id'] },
    fields: [{ name: 'id', type: 'i64' }],
  });
  const props = { source } as unknown as ComponentProps<typeof SqlSourceFields>;
  shown = mount(SqlSourceFields, { target: document.body, props });
  flushSync();
  expect(document.body.textContent).toContain('wait for late commits (seconds)');
});
