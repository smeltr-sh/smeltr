// @vitest-environment happy-dom
import { flushSync, mount, unmount } from 'svelte';
import { expect, it, vi } from 'vitest';
import HueWheel from './HueWheel.svelte';

it('reads a click a fraction of a degree before the top as 0, since the leader takes no 360', () => {
  const page = mount(HueWheel, { target: document.body, props: { value: 90, label: 'east' } });
  flushSync();
  const wheel = document.querySelector<HTMLElement>('[role=slider]')!;
  wheel.setPointerCapture = vi.fn();
  // Every box is 0 by 0 here, so the wheel's center is the page's top left corner.
  wheel.dispatchEvent(
    new MouseEvent('pointerdown', { clientX: -0.3, clientY: -100, bubbles: true }),
  );
  flushSync();
  expect(wheel.getAttribute('aria-valuenow')).toBe('0');
  void unmount(page);
});

it('says the limit under a number that is off the wheel, until a color on it is picked', () => {
  const page = mount(HueWheel, { target: document.body, props: { value: 90, label: 'east' } });
  flushSync();
  const degrees = document.querySelector<HTMLInputElement>('input')!;
  degrees.value = '400';
  degrees.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
  expect(document.body.textContent).toContain('From 0 to 359.');

  const wheel = document.querySelector<HTMLElement>('[role=slider]')!;
  wheel.setPointerCapture = vi.fn();
  wheel.dispatchEvent(new MouseEvent('pointerdown', { clientX: 100, clientY: 0, bubbles: true }));
  flushSync();
  expect(degrees.value).toBe('90');
  expect(document.body.textContent).not.toContain('From 0 to 359.');
  void unmount(page);
});
