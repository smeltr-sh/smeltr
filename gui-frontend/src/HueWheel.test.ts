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
