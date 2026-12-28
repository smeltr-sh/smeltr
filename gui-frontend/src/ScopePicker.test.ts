// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';
import ScopePicker from './ScopePicker.svelte';
import { load, signedOut } from './session';

HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let picker: ReturnType<typeof mount>;
beforeEach(async () => {
  const group = (id: string, name: string) => ({ id, name, deployed: true });
  vi.stubGlobal(
    'fetch',
    vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            ok: true,
            errors: [],
            authenticated: true,
            userId: 'u_1',
            displayName: 'Lee Park',
            administrator: true,
            groups: [group('edge-lon', 'London edge'), group('edge-nyc', 'New York edge')],
          }),
          { headers: { 'content-type': 'application/json' } },
        ),
    ),
  );
  await load();
  picker = mount(ScopePicker, { target: document.body });
});
afterEach(() => {
  unmount(picker);
  signedOut();
  document.body.innerHTML = '';
  vi.unstubAllGlobals();
});

const chip = () => document.querySelector<HTMLButtonElement>('button.chip')!;
const search = () => document.querySelector<HTMLInputElement>('[role="searchbox"]')!;
const groups = () => [...document.querySelectorAll('.pick .mono')].map((g) => g.textContent);

it('narrows the worker groups by id or name from a search that has focus, and opens unnarrowed', async () => {
  chip().click();
  await vi.waitFor(() => expect(groups()).toEqual(['edge-lon', 'edge-nyc']));
  expect(document.activeElement).toBe(search());
  search().value = 'york edge';
  search().dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
  expect(groups()).toEqual(['edge-nyc']);
  chip().click();
  flushSync();
  chip().click();
  await tick();
  expect([search().value, groups()]).toEqual(['', ['edge-lon', 'edge-nyc']]);
});

it('gives focus back to its chip as Escape closes it', async () => {
  chip().click();
  await tick();
  expect(document.activeElement).toBe(search());
  search().dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  flushSync();
  expect([search(), document.activeElement]).toEqual([null, chip()]);
});
