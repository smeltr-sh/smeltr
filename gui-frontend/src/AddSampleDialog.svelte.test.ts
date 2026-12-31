// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { CaptureBatchDto } from './api/capture';
import { errors } from './errors.svelte';
import type { SampleWay } from './AddSampleDialog.svelte';

const api = vi.hoisted(() => ({ sourcesInScope: vi.fn(), putSourcesAndRoutes: vi.fn() }));
vi.mock('./api/config', async (actual) => ({
  ...(await actual<typeof import('./api/config')>()),
  ...api,
}));
vi.mock('./api/leader', async (actual) => ({
  ...(await actual<typeof import('./api/leader')>()),
  kafkaFacts: async () => ({}),
}));
vi.mock('./access', async (actual) => ({ ...(await actual<object>()), canEdit: () => true }));

const { default: AddSampleDialog } = await import('./AddSampleDialog.svelte');

// happy-dom has no popovers or modal dialogs.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};
HTMLDialogElement.prototype.showModal ??= function () {};

/** What each opening's `output` answers, in the order they were asked. */
let outputs: PromiseWithResolvers<CaptureBatchDto>[];
let shown: ReturnType<typeof mount>;
const props = $state({
  open: false,
  start: 'output' as SampleWay | undefined,
  output: () => {
    outputs.push(Promise.withResolvers());
    return outputs.at(-1)!.promise;
  },
  oncancel: () => {},
  onsaved: () => {},
});

beforeEach(() => {
  outputs = [];
  props.open = false;
  props.start = 'output';
  shown = mount(AddSampleDialog, { target: document.body, props });
  flushSync();
});
afterEach(async () => {
  await unmount(shown);
  document.body.innerHTML = '';
  errors.entries.length = 0;
});

const open = (now: boolean) => {
  props.open = now;
  flushSync();
};
const rows = (n: number) =>
  ({ columns: [], rows: Array.from({ length: n }, () => ({ values: [] })) }) as CaptureBatchDto;
/** Lets an answer reach the dialog. */
const landed = async () => {
  await new Promise((resolve) => setTimeout(resolve));
  flushSync();
};
const text = () => document.body.textContent;

it('shows the output of this opening, not one that answers late for the last', async () => {
  open(true);
  open(false);
  open(true);
  outputs[0].resolve(rows(7));
  await landed();
  expect(text()).toContain('Loading…');
  outputs[1].resolve(rows(3));
  await landed();
  expect(text()).toContain('3 records');
  expect(text()).not.toContain('Loading…');
});

it('says nothing of an output that fails once the dialog is closed', async () => {
  open(true);
  open(false);
  outputs[0].reject(new Error('no output'));
  await landed();
  expect(errors.entries).toEqual([]);
});

it('offers the sources read for this opening, not ones that answer late for the last', async () => {
  const reads = [Promise.withResolvers(), Promise.withResolvers()];
  for (const read of reads) api.sourcesInScope.mockReturnValueOnce(read.promise);
  const sources = (id: string) => ({ ids: [id], own: [], readAt: 'c1' });
  props.start = 'paste';
  open(true);
  open(false);
  open(true);
  reads[1].resolve(sources('read-second'));
  await landed();
  reads[0].resolve(sources('read-first'));
  await landed();
  document.querySelector<HTMLElement>('[aria-haspopup="listbox"], [role="combobox"]')?.click();
  await landed();
  expect(document.body.innerHTML).toContain('read-second');
  expect(document.body.innerHTML).not.toContain('read-first');
});

it('reads the sources again for Paste, not taking ones asked before the dialog closed', async () => {
  const reads = [Promise.withResolvers(), Promise.withResolvers()];
  for (const read of reads) api.sourcesInScope.mockReturnValueOnce(read.promise);
  props.start = 'paste';
  open(true);
  open(false);
  props.start = undefined;
  open(true);
  api.sourcesInScope.mockClear();
  reads[0].resolve({ ids: ['read-first'], own: [], readAt: 'c1' });
  await landed();
  [...document.querySelectorAll('button')].find((b) => b.textContent.includes('Paste'))!.click();
  flushSync();
  expect(api.sourcesInScope).toHaveBeenCalledOnce();
});

/** Presses the last button or option so named: the one in the dialog on top. */
const press = async (name: RegExp) => {
  [...document.querySelectorAll<HTMLElement>('button, [role="option"]')]
    .filter((b) => name.test(b.textContent.trim()))
    .at(-1)!
    .click();
  await landed();
};

/** Makes a source from the open paste form, as far as its Add. */
async function addSource() {
  document.querySelector('[role="combobox"]')!.dispatchEvent(new FocusEvent('focus'));
  await landed();
  await press(/New source…/);
  await press(/^Local, each worker/);
  await press(/^smeltr metrics/);
  await press(/^Add$/);
}

it('keeps the sources read for this opening when one added in the last answers late', async () => {
  const own = (...ids: string[]) => ids.map((id) => ({ id, type: 'metrics' }));
  const read = (commit: string, ...ids: string[]) => ({ ids, own: own(...ids), readAt: commit });
  const saves = [Promise.withResolvers(), Promise.withResolvers()];
  for (const save of saves) api.putSourcesAndRoutes.mockReturnValueOnce(save.promise);
  props.start = 'paste';
  api.sourcesInScope.mockResolvedValueOnce(read('c1', 'mine'));
  open(true);
  await landed();
  await addSource();
  expect(api.putSourcesAndRoutes).toHaveBeenCalledOnce();
  await press(/^Cancel$/);
  open(false);
  api.sourcesInScope.mockResolvedValueOnce(read('c3', 'mine', 'metrics-1', 'theirs'));
  open(true);
  await landed();
  saves[0].resolve({ ok: true, errors: [], commit: 'c2' });
  await landed();
  await addSource();
  const [{ sources }] = api.putSourcesAndRoutes.mock.lastCall!;
  expect(sources.map((s: { id: string }) => s.id)).toEqual([
    'mine',
    'metrics-1',
    'theirs',
    'metrics-2',
  ]);
});
