// @vitest-environment happy-dom
import { afterEach, expect, it } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import WholeNumberInput from './WholeNumberInput.svelte';

let shown: ReturnType<typeof mount> | undefined;
let kept: number | undefined;

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

/** A field held to `limit`, with `text` typed into it and finished. */
function typed(text: string, limit = { min: 1, max: 3600, default: 30 }): HTMLInputElement {
  const target = document.body.appendChild(document.createElement('div'));
  kept = -1;
  shown = mount(WholeNumberInput, {
    target,
    props: { value: undefined, limit, onchange: (n: number | undefined) => (kept = n) },
  });
  flushSync();
  const input = target.querySelector('input')!;
  input.value = text;
  input.dispatchEvent(new Event('change', { bubbles: true }));
  flushSync();
  return input;
}

it('keeps a whole number within its limit as typed', () => {
  expect(typed('90').value).toBe('90');
  expect(kept).toBe(90);
});

it('holds a number outside its limit to the nearest bound, and shows it', () => {
  expect(typed('5000').value).toBe('3600');
  expect(kept).toBe(3600);
  expect(typed('2', { min: 5, max: 3600, default: 300 }).value).toBe('5');
  expect(kept).toBe(5);
});

it('rounds a fraction, which the save cannot read, to a whole number', () => {
  expect(typed('2.5').value).toBe('3');
  expect(kept).toBe(3);
});

it('is unset, the default, when emptied', () => {
  typed('');
  expect(kept).toBeUndefined();
});
