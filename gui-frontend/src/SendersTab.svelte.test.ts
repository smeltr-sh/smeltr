// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createRawSnippet, flushSync, mount, unmount } from 'svelte';
import type { FieldNowDto, Sender, SenderNowDto, SourcePastResponse } from './api/stats';

const api = vi.hoisted(() => ({
  getSourceSenders: vi.fn(),
  getSourcePast: vi.fn(),
  getSourceChart: vi.fn(() => new Promise(() => {})),
}));
vi.mock('./api/stats', async (actual) => ({
  ...(await actual<typeof import('./api/stats')>()),
  ...api,
}));

const { default: SendersTab } = await import('./SendersTab.svelte');

const sender = (value: string): SenderNowDto => ({
  value,
  points: [],
  expected: [],
  now: null,
  low: null,
  high: null,
  below: true,
  sinceMillis: null,
  markedBy: null,
  saidNormal: false,
  warned: 0,
});
const HOSTS: FieldNowDto = {
  field: 'host',
  checked: true,
  added: false,
  new: false,
  pick: { state: 'watched', values: ['web-1', 'web-2'] },
  senders: [sender('web-1'), sender('web-2')],
};

/** Each sender's past, answered when the test says. */
let pasts: Record<string, PromiseWithResolvers<Partial<SourcePastResponse>>>;
let shown: ReturnType<typeof mount>;

beforeEach(async () => {
  pasts = { 'web-1': Promise.withResolvers(), 'web-2': Promise.withResolvers() };
  api.getSourceSenders.mockResolvedValue({
    ok: true,
    errors: [],
    fields: [HOSTS],
    watchesNew: true,
    preset: 'balanced',
  });
  api.getSourcePast.mockImplementation(
    (_group: string, _source: string, asked: Sender) => pasts[asked.value].promise,
  );
  shown = mount(SendersTab, {
    target: document.body,
    props: {
      group: 'default',
      source: 'logs',
      range: { minutes: 60, label: '1h', spoken: 'hour' },
      picker: createRawSnippet(() => ({ render: () => '<span></span>' })),
    },
  });
  await vi.waitFor(() => expect(button('web-1')).toBeDefined());
});
afterEach(async () => {
  await unmount(shown);
  document.body.innerHTML = '';
});

const button = (label: string) =>
  [...document.querySelectorAll('button')].find((b) => b.textContent?.includes(label));
const problem = () => document.querySelector('.problem')?.textContent;
const press = (label: string) => {
  button(label)!.click();
  flushSync();
};
const refused = (message: string) => ({ ok: false, errors: [{ message }] }) as SourcePastResponse;
/** Lets an answer reach the page. */
const landed = async () => {
  await new Promise((resolve) => setTimeout(resolve));
  flushSync();
};

it('drops what a sender answers once it is closed', async () => {
  press('web-1');
  press('Senders');
  pasts['web-1'].resolve(refused('web-1 cannot be read'));
  await landed();
  expect(problem()).toBeUndefined();
});

it('shows the sender open now, whichever answers last', async () => {
  press('web-1');
  press('Senders');
  press('web-2');
  pasts['web-2'].resolve(refused('web-2 cannot be read'));
  await landed();
  pasts['web-1'].resolve(refused('web-1 cannot be read'));
  await landed();
  expect(problem()).toBe('web-2 cannot be read');
});
