// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';

// happy-dom has no popovers; these empty stand-ins let the suggestion list open.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

const str = (value: string) => ({ kind: 'str', value });
const row = {
  id: 1,
  atMillis: 0,
  workerId: 'w1',
  level: 'warn',
  class: 'sources',
  type: 'librdkafka',
  message: 'a broker is down',
  fields: [
    ['source', str('orders')],
    ['source', str('payments')],
  ],
};
vi.mock('./api/stats', async (original) => ({
  ...(await original<typeof import('./api/stats')>()),
  getLogs: async () => ({
    rows: [row],
    limit: 200,
    messageLimit: 4096,
    nextBefore: null,
    nextAfter: null,
    classes: [],
    services: [],
  }),
}));
vi.mock('./api/fleet', async (original) => ({
  ...(await original<typeof import('./api/fleet')>()),
  listWorkers: async () => ({ workers: [], silentAfterMs: 0 }),
  liveGroups: async () => [],
}));

const { default: LogsPage } = await import('./LogsPage.svelte');

let page: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;

beforeEach(() => {
  location.hash = '#/status/logs';
  target = document.createElement('div');
  document.body.append(target);
});

afterEach(() => {
  if (page) unmount(page);
  target.remove();
  vi.useRealTimers();
});

async function settle() {
  for (let i = 0; i < 5; i++) await tick();
  flushSync();
}

describe('the Logs page', () => {
  it('drops a search typed and cleared before it applied', async () => {
    vi.useFakeTimers();
    page = mount(LogsPage, { target, props: { filters: { levels: [] } } });
    await settle();
    const box = target.querySelector<HTMLInputElement>('input[aria-label="Search the logs"]')!;
    for (const value of ['refused', '']) {
      box.value = value;
      box.dispatchEvent(new Event('input', { bubbles: true }));
      flushSync();
    }
    vi.advanceTimersByTime(1_000);
    expect(location.hash).toBe('#/status/logs');
  });

  it('searches for the text as typed on Enter, and picks a suggestion only by arrow key', async () => {
    page = mount(LogsPage, { target, props: { filters: { levels: [] } } });
    await settle();
    const box = target.querySelector<HTMLInputElement>('input[aria-label="Search the logs"]')!;
    const press = (key: string) => {
      const pressed = new KeyboardEvent('keydown', { key, bubbles: true, cancelable: true });
      // A browser submits a text box's form on an Enter that nothing else handled.
      if (box.dispatchEvent(pressed) && key === 'Enter') box.form!.requestSubmit();
      flushSync();
    };
    box.focus();
    box.value = 'ord';
    box.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    // What a browser sends a row that lands under a still pointer.
    target.querySelector('[role="option"]')!.dispatchEvent(new MouseEvent('mouseenter'));
    press('Enter');
    expect(location.hash).toBe('#/status/logs?q=ord');
    press('ArrowDown');
    press('Enter');
    expect(location.hash).toBe('#/status/logs?source=orders');
  });

  it('lists every source a shared client names', async () => {
    page = mount(LogsPage, { target, props: { filters: { levels: [] } } });
    await settle();
    const open = [...target.querySelectorAll('button')].find(
      (b) => b.textContent?.trim() === '2 fields',
    )!;
    open.click();
    flushSync();
    const values = [...target.querySelectorAll('dl.detail dd')].map((d) => d.textContent);
    expect(values).toEqual(['orders', 'payments']);
  });
});
