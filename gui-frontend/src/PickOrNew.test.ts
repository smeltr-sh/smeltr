// @vitest-environment happy-dom
import { afterEach, expect, it } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import PickOrNew from './PickOrNew.svelte';

// happy-dom has no popovers; these empty stand-ins let the suggestion list open.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let picker: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (picker) unmount(picker);
  picker = undefined;
  document.body.innerHTML = '';
});

function open(props: Record<string, unknown>) {
  picker = mount(PickOrNew, { target: document.body, props: props as never });
  flushSync();
  const box = document.querySelector<HTMLInputElement>('[role="combobox"]')!;
  box.dispatchEvent(new FocusEvent('focus'));
  flushSync();
  return box;
}
const choices = () =>
  [...document.querySelectorAll('[role="option"]')].map((o) => o.textContent!.trim());
function type(box: HTMLInputElement, text: string) {
  box.value = text;
  box.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
}

it('shows its choice, lists every choice with + New last, and narrows the list to what is typed', () => {
  const box = open({
    value: 'fw-lon-001',
    choices: ['fw-nyc-002', 'fw-lon-001', 'fw-lon-003'],
    newLabel: '+ New source…',
    onnew: () => {},
    onpick: () => {},
  });
  expect(box.value).toBe('fw-lon-001');
  expect(choices()).toEqual(['fw-nyc-002', 'fw-lon-001', 'fw-lon-003', '+ New source…']);
  type(box, 'LON');
  expect(choices()).toEqual(['fw-lon-001', 'fw-lon-003', '+ New source…']);
  expect(document.querySelector('li.pinned')?.textContent?.trim()).toBe('+ New source…');
});

it('gives a pick to onpick and + New to onnew, then shows the choice it was given again', () => {
  const picked: string[] = [];
  let made = 0;
  const box = open({
    value: 'a',
    choices: ['a', 'b'],
    newLabel: '+ New…',
    onnew: () => made++,
    onpick: (v: string) => picked.push(v),
  });
  type(box, 'b');
  document.querySelector<HTMLElement>('[role="option"]')!.click();
  flushSync();
  expect([picked, box.value]).toEqual([['b'], 'a']);
  box.dispatchEvent(new FocusEvent('focus'));
  flushSync();
  [...document.querySelectorAll<HTMLElement>('[role="option"]')].at(-1)!.click();
  flushSync();
  expect(made).toBe(1);
});

it('opens again on a click after a pick closed it, focus still in the box', () => {
  const box = open({ value: 'a', choices: ['a', 'b'], onpick: () => {} });
  box.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
  flushSync();
  expect(box.getAttribute('aria-expanded')).toBe('false');
  box.click();
  flushSync();
  expect(box.getAttribute('aria-expanded')).toBe('true');
});

it('stays closed after a pick inside a label, which would pass the click on to the box', () => {
  const label = document.body.appendChild(document.createElement('label'));
  picker = mount(PickOrNew, {
    target: label,
    props: { value: 'a', choices: ['a', 'b'], onpick: () => {} },
  });
  const box = label.querySelector<HTMLInputElement>('[role="combobox"]')!;
  box.click();
  flushSync();
  label.querySelector<HTMLElement>('[role="option"]')!.click();
  flushSync();
  expect(box.getAttribute('aria-expanded')).toBe('false');
});

it('keeps Escape to itself while its list is open, even with nothing matching', () => {
  const box = open({ value: 'a', choices: ['a', 'b'], onpick: () => {} });
  type(box, 'zz');
  const escape = new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true });
  box.dispatchEvent(escape);
  flushSync();
  expect([escape.defaultPrevented, box.getAttribute('aria-expanded')]).toEqual([true, 'false']);
});

it('keeps its choice on Enter, as the list opens with it highlighted', () => {
  const picked: string[] = [];
  const box = open({
    value: 'b',
    none: 'none',
    choices: ['a', 'b'],
    onpick: (v: string) => picked.push(v),
  });
  box.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
  flushSync();
  expect(picked).toEqual(['b']);
});

it('puts back its choice when left with text typed', () => {
  const box = open({ value: 'a', choices: ['a', 'b'], onpick: () => {} });
  type(box, 'zz');
  expect(choices()).toEqual([]);
  box.dispatchEvent(new FocusEvent('blur'));
  flushSync();
  expect(box.value).toBe('a');
});

it('is disabled, saying why, with nothing to choose and nothing to make', () => {
  const box = open({ value: '', choices: [], onpick: () => {}, empty: 'no source yet' });
  expect([box.disabled, box.placeholder]).toEqual([true, 'no source yet']);
  expect(box.closest('[data-why]')?.getAttribute('data-why')).toBe('no source yet');
});
