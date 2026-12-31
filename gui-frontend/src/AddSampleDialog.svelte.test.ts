// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import AddSampleDialog from './AddSampleDialog.svelte';
import type { CaptureBatchDto } from './api';
import { errors } from './errors.svelte';

HTMLDialogElement.prototype.showModal ??= function () {};

/** What each opening's `output` answers, in the order they were asked. */
let outputs: PromiseWithResolvers<CaptureBatchDto>[];
let shown: ReturnType<typeof mount>;
const props = $state({
  open: false,
  start: 'output' as const,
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
