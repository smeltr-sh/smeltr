// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync } from 'svelte';
import { Polled, nextRead, type PollState, type Polling } from './poll.svelte';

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
  flushSync();
}

/** A poll made as a component would make it; `stop` is the component going. */
function polled(read: () => Promise<number>, polling: Polling<number>) {
  let p!: Polled<number>;
  const stop = $effect.root(() => {
    p = new Polled(read, polling);
  });
  flushSync();
  return { p, stop };
}

/** Lets settled reads finish and the effects they set run. */
async function settle(ms = 0) {
  await vi.advanceTimersByTimeAsync(ms);
  flushSync();
}

describe('Polled', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    vi.useRealTimers();
    setHidden(false);
  });

  it('reads at once, then again only after the answer lands', async () => {
    const { read, pending } = reads();
    const { p, stop } = polled(read, { every: 1000 });
    expect(read).toHaveBeenCalledTimes(1);
    await settle(5000);
    expect(read, 'no read piles on one still out').toHaveBeenCalledTimes(1);
    pending[0].resolve(1);
    await settle(999);
    expect(p.value).toBe(1);
    expect(read).toHaveBeenCalledTimes(1);
    await settle(1);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('keeps the last answer through a failure, and reads again after it', async () => {
    const { read, pending } = reads();
    const { p, stop } = polled(read, { every: 1000 });
    pending[0].resolve(1);
    await settle(1000);
    pending[1].reject(new Error('down'));
    await settle(0);
    expect(p.value).toBe(1);
    expect((p.error as Error).message).toBe('down');
    await settle(1000);
    pending[2].resolve(3);
    await settle(0);
    expect(p.value).toBe(3);
    expect(p.error, 'an answer clears the failure').toBeUndefined();
    stop();
  });

  it('takes nothing and reads no more once its component is gone', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const { p, stop } = polled(read, { every: 1000, apply });
    stop();
    pending[0].resolve(1);
    await settle(10_000);
    expect(apply).not.toHaveBeenCalled();
    expect(p.value).toBeUndefined();
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('now drops the answer to the read in flight, so an older answer never lands over a newer one', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const { p, stop } = polled(read, { every: 1000, apply });
    p.now();
    pending[1].resolve(2);
    await settle(0);
    pending[0].resolve(1);
    await settle(0);
    expect(apply.mock.calls).toEqual([[2]]);
    expect(p.value).toBe(2);
    stop();
  });

  it('asks repeat after each answer, and reads once while it is false', async () => {
    const { read, pending } = reads();
    let more = true;
    const { stop } = polled(read, { every: 1000, repeat: () => more });
    pending[0].resolve(1);
    await settle(1000);
    more = false;
    pending[1].resolve(2);
    await settle(10_000);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('starts again when what repeat reads changes, reading at once', async () => {
    const { read, pending } = reads();
    let on = $state(false);
    const { stop } = polled(read, { every: 1000, repeat: () => on });
    pending[0].resolve(1);
    await settle(10_000);
    expect(read).toHaveBeenCalledTimes(1);
    on = true;
    await settle(0);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('starts again when what follow reads changes', async () => {
    let asked = $state('a');
    const read = vi.fn((q: string) => Promise.resolve(q.length));
    const { p, stop } = polled(() => read(asked), { every: 60_000, follow: () => asked });
    await settle(0);
    asked = 'abc';
    await settle(0);
    expect(read.mock.calls).toEqual([['a'], ['abc']]);
    expect(p.value).toBe(3);
    stop();
  });

  it('reads again only when what follow returns changes, not on every change to what it reads', async () => {
    let asked = $state('a');
    let noise = $state(0);
    const read = vi.fn(() => Promise.resolve(1));
    const { stop } = polled(read, {
      every: 60_000,
      follow: () => (noise >= 0 ? asked : asked),
    });
    await settle(0);
    noise = 1;
    await settle(0);
    expect(read, 'the same ask reads nothing').toHaveBeenCalledTimes(1);
    asked = 'b';
    await settle(0);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('does not start again when what its read reads changes, without follow', async () => {
    let asked = $state('a');
    const read = vi.fn((q: string) => Promise.resolve(q.length));
    const { stop } = polled(() => read(asked), { every: 60_000 });
    await settle(0);
    asked = 'abc';
    await settle(0);
    expect(read.mock.calls).toEqual([['a']]);
    stop();
  });

  it('paused, still reads at once when what follow reads changes', async () => {
    let asked = $state('a');
    let on = $state(true);
    const read = vi.fn((q: string) => Promise.resolve(q.length));
    const { p, stop } = polled(() => read(asked), {
      every: 1000,
      repeat: () => on,
      follow: () => asked,
    });
    await settle(0);
    on = false;
    await settle(0);
    asked = 'abc';
    await settle(10_000);
    expect(read.mock.calls).toEqual([['a'], ['abc']]);
    expect(p.value).toBe(3);
    stop();
  });

  it('once shown, reads when its answer is every old, and at once if it already is', async () => {
    const { read, pending } = reads();
    const { stop } = polled(read, { every: 1000, wait: true });
    await settle(1000);
    setHidden(true);
    pending[0].resolve(1);
    await settle(400);
    setHidden(false);
    await settle(599);
    expect(read, 'an answer 400 ms old waits out the rest').toHaveBeenCalledTimes(1);
    await settle(1);
    expect(read).toHaveBeenCalledTimes(2);
    setHidden(true);
    pending[1].resolve(2);
    await settle(5000);
    setHidden(false);
    expect(read, 'a stale answer reads at once').toHaveBeenCalledTimes(3);
    stop();
  });

  it('reads nothing when it is paused, and at once when it is unpaused', async () => {
    const { read, pending } = reads();
    let on = $state(true);
    const { stop } = polled(read, { every: 1000, repeat: () => on });
    pending[0].resolve(1);
    await settle(0);
    on = false;
    await settle(10_000);
    expect(read, 'pausing reads nothing').toHaveBeenCalledTimes(1);
    on = true;
    await settle(0);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('with wait, reads first after every, and not while repeat is false', async () => {
    const { read } = reads();
    let on = $state(false);
    const { stop } = polled(read, { every: 1000, repeat: () => on, wait: true });
    await settle(5000);
    expect(read).not.toHaveBeenCalled();
    on = true;
    await settle(999);
    expect(read).not.toHaveBeenCalled();
    await settle(1);
    expect(read).toHaveBeenCalledOnce();
    stop();
  });

  it('reads nothing while the tab is hidden, takes the read in flight, and reads once shown', async () => {
    const { read, pending } = reads();
    const apply = vi.fn();
    const { stop } = polled(read, { every: 1000, apply });
    setHidden(true);
    pending[0].resolve(1);
    await settle(10_000);
    expect(apply.mock.calls).toEqual([[1]]);
    expect(read).toHaveBeenCalledTimes(1);
    setHidden(false);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('now, while the tab is hidden, reads once it is shown', async () => {
    const { read, pending } = reads();
    const { p, stop } = polled(read, { every: 60_000 });
    pending[0].resolve(1);
    await settle(0);
    setHidden(true);
    p.now();
    await settle(10_000);
    expect(read).toHaveBeenCalledTimes(1);
    setHidden(false);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });

  it('made in a hidden tab, follows what follow reads once the tab is shown', async () => {
    setHidden(true);
    let asked = $state('a');
    const read = vi.fn((q: string) => Promise.resolve(q.length));
    const { p, stop } = polled(() => read(asked), { every: 60_000, follow: () => asked });
    expect(read).not.toHaveBeenCalled();
    setHidden(false);
    await settle(0);
    asked = 'abc';
    await settle(0);
    expect(read.mock.calls).toEqual([['a'], ['abc']]);
    expect(p.value).toBe(3);
    stop();
  });

  it('a stopped poll reads nothing when the tab is shown again', async () => {
    const { read, pending } = reads();
    const { stop } = polled(read, { every: 1000, repeat: () => false });
    pending[0].resolve(1);
    await settle(0);
    setHidden(true);
    setHidden(false);
    await settle(0);
    expect(read).toHaveBeenCalledTimes(1);
    stop();
  });

  it('an answer that restarts a waiting poll still waits every', async () => {
    const { read, pending } = reads();
    let rows = $state(0);
    const { stop } = polled(read, {
      every: 1000,
      wait: true,
      repeat: () => rows < 10,
      apply: (n) => (rows = n),
    });
    await settle(1000);
    expect(read).toHaveBeenCalledTimes(1);
    pending[0].resolve(1);
    await settle(0);
    expect(read).toHaveBeenCalledTimes(1);
    await settle(1000);
    expect(read).toHaveBeenCalledTimes(2);
    stop();
  });
});

describe('nextRead', () => {
  const at = (s: Partial<PollState>): number | null =>
    nextRead({ shown: true, out: false, live: true, at: 1000, every: 500, now: 1200, ...s });

  it('reads once its answer is every old', () => {
    expect(at({})).toBe(300);
    expect(at({ now: 5000 })).toBe(0);
  });

  it('reads nothing while hidden or while a read is out', () => {
    expect(at({ shown: false })).toBeNull();
    expect(at({ out: true })).toBeNull();
    expect(at({ shown: false, at: null })).toBeNull();
  });

  it('with nothing current, reads at once, live or not', () => {
    expect(at({ at: null })).toBe(0);
    expect(at({ at: null, live: false })).toBe(0);
  });

  it('once it has an answer, reads no more while repeat is false', () => {
    expect(at({ live: false, now: 5000 })).toBeNull();
  });
});
