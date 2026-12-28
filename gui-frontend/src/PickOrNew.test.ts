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

it('leaves its choice alone on Enter, as the list opens with it highlighted', () => {
  const picked: string[] = [];
  const box = open({
    value: 'b',
    none: 'none',
    choices: ['a', 'b'],
    onpick: (v: string) => picked.push(v),
  });
  box.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
  flushSync();
  expect(picked).toEqual([]);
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

it('finds the words typed in any order, in the text of a choice or its value', () => {
  const box = open({
    value: '',
    choices: ['vpn-lon-prod', 'vpn-nyc-prod', 'dns-lon-prod'],
    choiceLabel: (v: string) => (v === 'dns-lon-prod' ? 'Resolvers' : v),
    onpick: () => {},
  });
  type(box, 'lon  VPN ');
  expect(choices()).toEqual(['vpn-lon-prod']);
  type(box, 'dns resolvers');
  expect(choices()).toEqual(['Resolvers']);
});

it('heads each section once, and only while the list shows one of its choices', () => {
  const box = open({
    value: '',
    choices: ['source:web', 'source:db', 'destination:lake'],
    choiceLabel: (v: string) => v.split(':')[1],
    choiceSection: (v: string) => (v.startsWith('source:') ? 'Sources' : 'Destinations'),
    onpick: () => {},
  });
  const sections = () => [...document.querySelectorAll('li.section')].map((s) => s.textContent);
  expect(sections()).toEqual(['Sources', 'Destinations']);
  type(box, 'lake');
  expect(sections()).toEqual(['Destinations']);
});

it('fires a change on a pick, as a select does, once the caller has its new value', () => {
  const seen: string[] = [];
  const box = open({ value: 'a', choices: ['a', 'b'], onpick: (v: string) => seen.push(v) });
  const changed = () => seen.push('change');
  document.body.addEventListener('change', changed);
  type(box, 'b');
  document.querySelector<HTMLElement>('[role="option"]')!.click();
  document.body.removeEventListener('change', changed);
  expect(seen).toEqual(['b', 'change']);
});

it('can still pick nothing when the choice it holds is the last one gone', () => {
  const box = open({ value: 'gone', none: 'none', choices: [], onpick: () => {} });
  expect(box.disabled).toBe(false);
  expect(choices()).toEqual(['none']);
});

it('lists what a choice is under its name, and finds the choice by it', () => {
  const box = open({
    value: '',
    choices: ['rows_total', 'bytes_total'],
    choiceDetail: (v: string) =>
      v === 'rows_total' ? 'Records read.' : 'The size of those records.',
    onpick: () => {},
  });
  type(box, 'size');
  expect(choices()).toEqual(['bytes_totalThe size of those records.']);
});
