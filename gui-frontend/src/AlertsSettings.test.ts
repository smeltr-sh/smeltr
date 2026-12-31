// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { AlertSettingsDto } from './api/fleet';

import AlertsSettings from './AlertsSettings.svelte';

let page: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
/** What the leader holds: each save stores what it was sent and answers with it. */
let stored: AlertSettingsDto;

function json(body: unknown) {
  return new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } });
}

function serve() {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const answer = () => json({ ok: true, errors: [], settings: stored });
      if (url === '/api/settings/alerts/mail' && init?.method === 'PUT') {
        const { password: _, ...mail } = JSON.parse(init.body as string);
        stored = { ...stored, mail: { ...mail, passwordSet: false } };
        return answer();
      }
      if (url === '/api/settings/alerts/channels' && init?.method === 'PUT') {
        const { channels } = JSON.parse(init.body as string);
        stored = { ...stored, channels: channels.map((c: object) => ({ ...c, secretSet: false })) };
        return answer();
      }
      if (url === '/api/settings/alerts') return answer();
      if (url.startsWith('/api/worker-groups'))
        return json({ ok: true, errors: [], groups: [], commit: null });
      throw new Error(`unexpected ${init?.method ?? 'GET'} ${url}`);
    }),
  );
}

function input(selector: string): HTMLInputElement {
  return target.querySelector(selector) as HTMLInputElement;
}

function type(field: HTMLInputElement, value: string) {
  field.value = value;
  field.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
}

function tick(box: HTMLInputElement) {
  box.click();
  flushSync();
}

/** The Save button of the panel titled `title`, while it shows one. */
function save(title: string) {
  return button(title, 'Save');
}

function button(title: string, name: string): HTMLButtonElement | undefined {
  const panel = [...target.querySelectorAll('form, section')].find((p) =>
    p.textContent?.includes(title),
  )!;
  return [...panel.querySelectorAll('button')].find((b) => b.textContent?.trim() === name);
}

const hostField = () => input('input[placeholder="smtp.example.com"]');
const tickBox = () => input('input[aria-label="Ops: Worker silent"]');

beforeEach(async () => {
  stored = {
    mail: {
      enabled: true,
      host: 'smtp.example.com',
      port: 587,
      encryption: 'startTls',
      from: 'smeltr@example.com',
      passwordSet: false,
    },
    channels: [
      {
        id: 'ops',
        name: 'Ops',
        kind: { type: 'webhook', url: 'https://hooks.example.com', format: 'genericJson' },
        includeMessage: true,
        conditions: [],
        secretSet: false,
      },
    ],
    sections: [{ section: 'workers', conditions: ['workerSilent'] }],
  };
  target = document.createElement('div');
  document.body.append(target);
  serve();
  page = mount(AlertsSettings, { target });
  await vi.waitFor(() => expect(tickBox()).toBeTruthy());
});

afterEach(() => {
  if (page) unmount(page);
  page = undefined;
  target.remove();
  vi.unstubAllGlobals();
});

describe('saving one of the alerts forms', () => {
  it('keeps what is ticked and not yet saved when the mail server is saved', async () => {
    tick(tickBox());
    type(hostField(), 'mail.example.com');
    save('Mail server')?.click();
    await vi.waitFor(() => expect(stored.mail?.host).toBe('mail.example.com'));
    await vi.waitFor(() => expect(save('Mail server')).toBeUndefined());
    expect(tickBox().checked).toBe(true);
    expect(save('What each channel gets')?.disabled).toBe(false);
  });

  it('keeps the mail server as typed and not yet saved when the ticks are saved', async () => {
    type(hostField(), 'mail.example.com');
    tick(tickBox());
    save('What each channel gets')?.click();
    await vi.waitFor(() => expect(stored.channels[0]?.conditions).toEqual(['workerSilent']));
    await vi.waitFor(() => expect(save('What each channel gets')).toBeUndefined());
    expect(hostField().value).toBe('mail.example.com');
    expect(save('Mail server')?.disabled).toBe(false);
  });

  it('puts back what is saved when a change is discarded', async () => {
    expect(save('Mail server')).toBeUndefined();
    type(hostField(), 'mail.example.com');
    tick(tickBox());
    button('Mail server', 'Discard')?.click();
    flushSync();
    expect(hostField().value).toBe('smtp.example.com');
    expect(save('Mail server')).toBeUndefined();
    expect(tickBox().checked).toBe(true);
    button('What each channel gets', 'Discard')?.click();
    flushSync();
    expect(tickBox().checked).toBe(false);
    expect(save('What each channel gets')).toBeUndefined();
  });

  it('offers no Discard while a save is running, since the save would store the change anyway', async () => {
    type(hostField(), 'mail.example.com');
    save('Mail server')?.click();
    flushSync();
    expect(button('Mail server', 'Discard')?.disabled).toBe(true);
    await vi.waitFor(() => expect(button('Mail server', 'Discard')).toBeUndefined());
    expect(hostField().value).toBe('mail.example.com');
  });
});
