// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { SftpAccess } from './api/types';
import type { CaptureStatus } from './api/capture';

const api = vi.hoisted(() => ({
  captureStatus: vi.fn(),
  startCapture: vi.fn(),
  discardCapture: vi.fn(),
}));
vi.mock('./api/capture', async (actual) => ({
  ...(await actual<typeof import('./api/capture')>()),
  ...api,
}));
vi.mock('./api/branch', async (actual) => ({
  ...(await actual<typeof import('./api/branch')>()),
  currentScope: () => 'default',
}));

const { default: HostKeyField } = await import('./HostKeyField.svelte');

const OFFERED = { key: 'ssh-ed25519 AAAAoffered', fingerprint: 'SHA256:offered' };

/** What the leader says of a read that has ended. */
const ended = (over: Partial<CaptureStatus>): CaptureStatus => ({
  session: 's1',
  revision: 0,
  done: true,
  stopped: false,
  maxMatches: 1,
  workers: [{ worker: 'w-a', state: 'answered' }],
  columns: [],
  records: [],
  ended: [['w-a', 'matches']],
  secondsLeft: 0,
  waitingOn: [],
  truncated: false,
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

function show(value: SftpAccess) {
  shown = mount(HostKeyField, { target: document.body, props: { value } });
  flushSync();
  return [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === 'Get key')!;
}

async function answered() {
  await vi.advanceTimersByTimeAsync(0);
  flushSync();
}

it('fills in the key the server offers and shows its fingerprint, sending no user or credential', async () => {
  const value = $state<SftpAccess>({
    host: 'sftp.example.com',
    port: 2222,
    username: 'smeltr',
    password: { secret: 'pw', version: 1 },
    hostKey: '',
  });
  api.captureStatus.mockResolvedValue({ ok: true, capture: ended({ hostKey: OFFERED }) });
  show(value).click();
  await answered();
  expect(api.startCapture.mock.calls[0][0].deadlineSecs).toBe(30);
  expect(api.startCapture.mock.calls[0][0].source).toEqual({
    id: 'host-key',
    type: 'sftp',
    host: 'sftp.example.com',
    port: 2222,
    username: '',
    hostKey: '',
  });
  expect(value.hostKey).toBe(OFFERED.key);
  expect(document.body.textContent).toContain(OFFERED.fingerprint);

  // The fingerprint is of the key read, so it goes once the field holds another.
  value.hostKey = 'ssh-ed25519 AAAAtyped';
  flushSync();
  expect(document.body.textContent).not.toContain(OFFERED.fingerprint);
});

it('leaves the key alone when the form names another server by the time the answer arrives', async () => {
  const value = $state<SftpAccess>({ host: 'old', username: 'u', hostKey: 'ssh-ed25519 AAAAold' });
  api.captureStatus.mockResolvedValue({ ok: true, capture: ended({ hostKey: OFFERED }) });
  show(value).click();
  value.host = 'new';
  await answered();
  expect(value.hostKey).toBe('ssh-ed25519 AAAAold');
  expect(document.body.textContent).not.toContain(OFFERED.fingerprint);
});

it('says why a worker could not read the key, and keeps the one the form has', async () => {
  const value = $state<SftpAccess>({ host: 'h', username: 'u', hostKey: 'ssh-ed25519 AAAAold' });
  const why = 'h:22: Connection refused';
  api.captureStatus.mockResolvedValue({
    ok: true,
    capture: ended({ ended: [['w-a', { failed: why }]] }),
  });
  show(value).click();
  await answered();
  expect(document.querySelector('[role="alert"]')!.textContent).toContain(why);
  expect(value.hostKey).toBe('ssh-ed25519 AAAAold');
});

it('asks nothing until the form names a host', () => {
  expect(show({ host: ' ', username: '', hostKey: '' }).disabled).toBe(true);
});
