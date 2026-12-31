// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount, type ComponentProps } from 'svelte';
import type { CaptureStatus } from './api/capture';

const api = vi.hoisted(() => ({
  captureStatus: vi.fn(),
  startCapture: vi.fn(),
  discardCapture: vi.fn(),
  stopCapture: vi.fn(),
}));
vi.mock('./api/capture', async (actual) => ({
  ...(await actual<typeof import('./api/capture')>()),
  ...api,
}));
vi.mock('./api/branch', async (actual) => ({
  ...(await actual<typeof import('./api/branch')>()),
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
  expect(alert()).toContain('No row came within 300 s (worker w-a)');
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

const reading = (over: Partial<CaptureStatus> = {}) => cutShort({ done: false, ...over });
const silent = (over: Partial<CaptureStatus> = {}) =>
  reading({ workers: [{ worker: 'w-a', state: 'waiting' }], sql: undefined, ...over });
/** The leader answers a stop with `capture`, and each poll after it. */
const stopsWith = (capture: CaptureStatus) =>
  api.stopCapture.mockReset().mockImplementation(() => {
    api.captureStatus.mockResolvedValue({ ok: true, capture });
    return Promise.resolve({ ok: true, capture });
  });
const wait = async (ms: number) => {
  await vi.advanceTimersByTimeAsync(ms);
  flushSync();
};
const stop = () =>
  [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === 'Stop');

it('waits up to 5 minutes for a worker that is reading', async () => {
  const button = await read(reading());
  expect(api.startCapture.mock.calls[0][0].deadlineSecs).toBe(300);
  await wait(290_000);
  expect(button.disabled).toBe(true);
});

it('stops when asked, keeping the columns, and calls it no failure', async () => {
  stopsWith(cutShort({ stopped: true }));
  const button = await read(reading());
  stop()!.click();
  await wait(0);
  expect(button.disabled).toBe(false);
  expect(stop()).toBeUndefined();
  expect(alert()).toBeUndefined();
  expect(document.body.textContent).toContain('user');
  expect(document.body.textContent).toContain(', stopped');
});

it('says nothing failed when stopped before a worker answers', async () => {
  stopsWith(silent({ done: true, stopped: true }));
  await read(silent());
  stop()!.click();
  await wait(0);
  expect(alert()).toBeUndefined();
});

it('gives up after 30 s when no worker answers', async () => {
  stopsWith(silent({ done: true, stopped: true }));
  const button = await read(silent());
  await wait(29_000);
  expect(button.disabled).toBe(true);
  expect(document.body.textContent).toContain('Asking a worker in default…');
  await wait(2_000);
  expect(button.disabled).toBe(false);
  expect(alert()).toContain('No worker in the group answered.');
});

it('says no row came, not that no worker answered, when the worker is still connecting', async () => {
  const button = await read(cutShort({ sql: undefined }));
  expect(button.disabled).toBe(false);
  expect(alert()).toContain('No row came within 300 s (worker w-a)');
});
