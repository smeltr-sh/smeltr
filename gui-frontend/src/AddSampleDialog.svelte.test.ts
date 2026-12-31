// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { CaptureBatchDto } from './api/capture';
import { errors } from './errors.svelte';
import type { SampleWay } from './AddSampleDialog.svelte';

const api = vi.hoisted(() => ({ sourcesInScope: vi.fn() }));
vi.mock('./api/config', async (actual) => ({
  ...(await actual<typeof import('./api/config')>()),
  ...api,
}));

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
