// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync } from 'svelte';
import { poll } from './poll';

/** A read whose answers the test settles by hand, in any order. */
function reads() {
  const pending: { resolve: (n: number) => void; reject: (e: unknown) => void }[] = [];
  const read = vi.fn(
    () => new Promise<number>((resolve, reject) => pending.push({ resolve, reject })),
  );
  return { read, pending };
}

function setHidden(hidden: boolean) {
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden });
  document.dispatchEvent(new Event('visibilitychange'));
}

describe('poll', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    setHidden(false);
  });

  it('reads at once, then again only after the answer lands', async () => {
    const { read, pending } = reads();
    const p = poll(read, () => {}, { every: () => 1000 });
    expect(read).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(5000);
    expect(read, 'no read piles on one still out').toHaveBeenCalledTimes(1);
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(999);
    expect(read).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(read).toHaveBeenCalledTimes(2);
    p.stop();
  });

  it('reads again after a failure, which goes to failed and not apply', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const failed = vi.fn();
    const p = poll(read, apply, { every: () => 1000, failed });
    pending[0].reject(new Error('down'));
    await vi.advanceTimersByTimeAsync(1000);
    expect(failed).toHaveBeenCalledOnce();
    expect(apply).not.toHaveBeenCalled();
    expect(read).toHaveBeenCalledTimes(2);
    p.stop();
  });

  it('applies nothing and reads no more once stopped', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const p = poll(read, apply, { every: () => 1000 });
    p.stop();
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(apply).not.toHaveBeenCalled();
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('now drops the answer to the read in flight, so an older answer never lands over a newer one', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const p = poll(read, apply, { every: () => 1000 });
    p.now();
    pending[1].resolve(2);
    await vi.advanceTimersByTimeAsync(0);
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(apply.mock.calls).toEqual([[2]]);
    p.stop();
  });

  it('stops after an answer when every says null', async () => {
    const { read, pending } = reads();
    let left = 1;
    const p = poll(read, () => {}, { every: () => (left-- > 0 ? 1000 : null) });
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(1000);
    pending[1].resolve(2);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(read).toHaveBeenCalledTimes(2);
    p.stop();
  });

  it('waits while the tab is hidden and reads once it is shown', async () => {
    const { read, pending } = reads();
    const p = poll(read, () => {}, { every: () => 1000 });
    setHidden(true);
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(read).toHaveBeenCalledTimes(1);
    setHidden(false);
    expect(read).toHaveBeenCalledTimes(2);
    p.stop();
  });

  it('with wait, reads first after every', async () => {
    const { read } = reads();
    const p = poll(read, () => {}, { every: () => 1000, wait: true });
    expect(read).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1000);
    expect(read).toHaveBeenCalledOnce();
    p.stop();
  });

  it('is not started again by state its read touches', async () => {
    let counted = $state(0);
    const read = vi.fn(async () => counted++);
    const apply = vi.fn();
    const cleanup = $effect.root(() => {
      $effect(() => poll(read, apply, { every: () => 1000 }).stop);
    });
    flushSync();
    await vi.advanceTimersByTimeAsync(0);
    flushSync();
    expect(read).toHaveBeenCalledOnce();
    expect(apply).toHaveBeenCalledWith(0);
    cleanup();
  });

  it('now while the tab is hidden drops the read in flight, and reads once when shown', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const p = poll(read, apply, { every: () => 1000 });
    setHidden(true);
    p.now();
    pending[0].resolve(1);
    await vi.advanceTimersByTimeAsync(5000);
    expect(apply).not.toHaveBeenCalled();
    setHidden(false);
    expect(read).toHaveBeenCalledTimes(2);
    pending[1].resolve(2);
    await vi.advanceTimersByTimeAsync(0);
    expect(apply.mock.calls).toEqual([[2]]);
    p.stop();
  });
});
