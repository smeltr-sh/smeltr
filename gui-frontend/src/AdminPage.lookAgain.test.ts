// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { Question } from './Confirm.svelte';

const ask = vi.hoisted(() => vi.fn<(q: Question) => Promise<boolean | null>>());
vi.mock('./Confirm.svelte', () => ({ ask }));

import AdminPage from './AdminPage.svelte';

// happy-dom has no popovers; these empty stand-ins let the row menu open.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let page: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
/** How many roster reads the worker still reports the restart as asked and not taken. */
let askedFor: number;
let rosterReads: number;

function json(body: unknown) {
  return new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } });
}

function serve() {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      if (init?.method === 'POST' && url === '/api/workers/w1/restart') {
        askedFor = 3;
        return json({ ok: true, errors: [] });
      }
      if (url.startsWith('/api/workers')) {
        rosterReads += 1;
        const asked = askedFor > 0 ? { asked: 'restart' } : {};
        if (askedFor > 0) askedFor -= 1;
        const thread = {
          workerId: 'w1',
          threadId: 't0',
          groupId: 'g',
          kind: 'reader',
          partitionsOwned: [],
          lastSeenMillisAgo: 100,
          stopAfterUnreachableSecs: null,
          commit: null,
          metrics: [],
        };
        return json({
          silentAfterMs: 60_000,
          workers: [
            {
              workerId: 'w1',
              revoked: false,
              status: 'online',
              threads: [thread],
              accepts: ['restart'],
              ...asked,
            },
          ],
        });
      }
      if (url.startsWith('/api/worker-groups'))
        return json({ ok: true, errors: [], groups: [], commit: null });
      if (url.startsWith('/api/enrollment-codes')) return json({ ok: true, errors: [], codes: [] });
      if (url.startsWith('/api/settings/workers'))
        return json({
          ok: true,
          errors: [],
          settings: {
            ephemeralForgetAfterSeconds: 600,
            defaultSeconds: 600,
            minSeconds: 60,
            maxSeconds: 86_400,
          },
        });
      throw new Error(`unexpected ${url}`);
    }),
  );
}

function button(text: string): HTMLButtonElement | undefined {
  return [...target.querySelectorAll('button')].find((b) => b.textContent?.trim() === text);
}

function forgetInput(): HTMLInputElement {
  return target.querySelector('input[type="number"]') as HTMLInputElement;
}

/** Shows the page, asks w1 to restart, and waits until its row says so. */
async function restartW1() {
  page = mount(AdminPage, { target });
  await vi.waitFor(() => expect(target.textContent).toContain('w1'));
  (target.querySelector('[aria-label="More actions for w1"]') as HTMLButtonElement).click();
  flushSync();
  ask.mockResolvedValueOnce(true);
  button('Restart')!.click();
  await vi.waitFor(() => expect(target.textContent).toContain('Restarting…'));
}

beforeEach(() => {
  vi.useFakeTimers();
  askedFor = 0;
  rosterReads = 0;
  ask.mockReset();
  target = document.createElement('div');
  document.body.append(target);
  serve();
});

afterEach(() => {
  if (page) unmount(page);
  page = undefined;
  target.remove();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe('after asking a worker to restart', () => {
  it('reads the roster until it is taken, keeping the table and the form as they are', async () => {
    await restartW1();
    [...target.querySelectorAll('button')]
      .find((b) => b.textContent?.includes('Ephemeral workers'))!
      .click();
    flushSync();
    const input = forgetInput();
    input.value = '30';
    input.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();

    const before = rosterReads;
    for (let i = 0; i < 3; i++) {
      await vi.advanceTimersByTimeAsync(2000);
      flushSync();
      expect(target.textContent).not.toContain('Loading…');
      expect(forgetInput().value, 'a reload must not undo what is being typed').toBe('30');
    }
    expect(rosterReads).toBeGreaterThan(before);
    expect(target.textContent).not.toContain('Restarting…');

    const settled = rosterReads;
    await vi.advanceTimersByTimeAsync(20_000);
    expect(rosterReads, 'nothing is asked any more, so nothing is read').toBe(settled);
  });

  it('reads nothing more once the page is left', async () => {
    await restartW1();
    unmount(page!);
    page = undefined;
    const left = rosterReads;
    await vi.advanceTimersByTimeAsync(20_000);
    expect(rosterReads).toBe(left);
  });
});
