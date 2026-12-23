// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount, type ComponentProps } from 'svelte';
import type { CaptureStatus } from './api';

const api = vi.hoisted(() => ({
  captureStatus: vi.fn(),
  startCapture: vi.fn(),
  discardCapture: vi.fn(),
}));
vi.mock('./api', async (actual) => ({
  ...(await actual<typeof import('./api')>()),
  ...api,
  currentScope: () => 'default',
}));

const { default: TableSourceFields } = await import('./TableSourceFields.svelte');

/** What the leader says of a read whose time is up while its worker still reads: the worker never says it stopped. */
const cutShort = (over: Partial<CaptureStatus>): CaptureStatus => ({
  session: 's1',
  revision: 0,
  done: true,
  stopped: false,
  maxMatches: 20,
  workers: [{ worker: 'w-a', state: 'filling' }],
  columns: [{ name: 'user', type: 'str' }],
  records: [],
  ended: [],
  secondsLeft: 0,
  waitingOn: ['w-a'],
  truncated: false,
  sql: { columns: [{ name: 'user', databaseType: 'string', suggested: 'str', unique: false }] },
  ...over,
});

let shown: ReturnType<typeof mount> | undefined;
beforeEach(() => {
  vi.useFakeTimers();
  api.startCapture.mockReset().mockResolvedValue({ ok: true, session: 's1' });
  api.captureStatus.mockReset();
  api.discardCapture.mockReset().mockResolvedValue({ ok: true });
});
afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
  vi.useRealTimers();
});

/** Presses Read columns, which the leader answers with `status`, and gives the button. */
async function read(status: CaptureStatus) {
  api.captureStatus.mockResolvedValue({ ok: true, capture: status });
  const source = $state({ id: 'events', type: 'delta', path: '/data/events', fields: [] });
  const props = { source } as unknown as ComponentProps<typeof TableSourceFields>;
  shown = mount(TableSourceFields, { target: document.body, props });
  flushSync();
  const button = [...document.querySelectorAll('button')].find(
    (b) => b.textContent.trim() === 'Read columns',
  )!;
  button.click();
  await vi.advanceTimersByTimeAsync(0);
  flushSync();
  return button;
}

const alert = () => document.querySelector('[role="alert"]')?.textContent;

it('ends a read whose time is up before a row came, keeping the columns the worker found', async () => {
  const button = await read(cutShort({}));
  expect(button.disabled).toBe(false);
  expect(alert()).toContain('No row came within 30 s (worker w-a)');
  expect(document.body.textContent).toContain('user');
});

it('says nothing failed when rows came before the time was up', async () => {
  const button = await read(cutShort({ records: [{ worker: 'w-a', record: { user: 'ann' } }] }));
  expect(button.disabled).toBe(false);
  expect(alert()).toBeUndefined();
});

it('says nothing failed when the worker read all there is and there was no row', async () => {
  const workers: CaptureStatus['workers'] = [{ worker: 'w-a', state: 'answered' }];
  await read(cutShort({ workers, ended: [['w-a', 'matches']] }));
  expect(alert()).toBeUndefined();
});

it('says no worker answered when the time is up and none did', async () => {
  const button = await read(
    cutShort({ workers: [{ worker: 'w-a', state: 'waiting' }], sql: undefined }),
  );
  expect(button.disabled).toBe(false);
  expect(alert()).toContain('No worker in the group answered.');
});

it('says no row came, not that no worker answered, when the worker is still connecting', async () => {
  const button = await read(cutShort({ sql: undefined }));
  expect(button.disabled).toBe(false);
  expect(alert()).toContain('No row came within 30 s (worker w-a)');
});
