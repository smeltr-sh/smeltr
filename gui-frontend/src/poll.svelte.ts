// What a page shows of something the leader keeps changing: read again and again while the page is open.

import { untrack } from 'svelte';

/** Whether this tab is shown, for every poll at once. */
const tab = $state({ shown: typeof document === 'undefined' || !document.hidden });
if (typeof document !== 'undefined')
  document.addEventListener('visibilitychange', () => (tab.shown = !document.hidden));

/** How often a `Polled` reads, and what else takes its answers. */
export type Polling<T> = {
  /** Milliseconds from an answer or a failure to the next read; a function is called when that read is scheduled. */
  every: number | (() => number);
  /** Whether to read again once an answer is `every` old; false reads once for each ask. */
  repeat?: () => boolean;
  /** The page holds a fresh answer when the poll starts and whenever `repeat` turns true, so the next read then
   * waits `every`. */
  wait?: boolean;
  /** What the read asks for. When its result changes, the read in flight is dropped and the poll reads at once, once
   * the tab is shown. The result is compared with `Object.is`, so it is a primitive or a stable object. */
  follow?: () => unknown;
  /** Takes each answer as well as `value`, for a page that keeps it in state of its own. */
  apply?: (answer: T) => void;
};

/** Where a poll stands, which is all that decides its next read. */
export type PollState = {
  /** Whether the tab is shown. */
  shown: boolean;
  /** Whether a read has begun and not yet answered or failed. */
  out: boolean;
  /** What `repeat` says now. */
  live: boolean;
  /** When the poll last held a current answer: a read's answer or failure, or with `wait` the moment the page held
   * one. `null` when it has nothing current: it has not read yet, what it asks for changed, or `now()` was called. */
  at: number | null;
  /** Milliseconds an answer stays current. */
  every: number;
  /** The time, from `Date.now()`. */
  now: number;
};

/** Milliseconds until the next read, `0` for now, or `null` for none until the state changes. Never while a read
 * is out or the tab is hidden. A poll with nothing current reads at once, whether `repeat` holds or not; otherwise,
 * while `repeat` holds, it reads once its answer is `every` old. */
export function nextRead(s: PollState): number | null {
  if (!s.shown || s.out) return null;
  if (s.at === null) return 0;
  return s.live ? Math.max(0, s.at + s.every - s.now) : null;
}

/** Reads as `nextRead` says, asked again whenever what decides it changes. Made while a component starts, it stops
 * with the component. An answer is dropped once a newer read has begun. */
export class Polled<T> {
  /** The latest answer: `undefined` until the first, and kept through a failure. */
  value: T | undefined = $state.raw();
  /** The last read's failure, until an answer clears it. */
  error: unknown = $state.raw();
  #at: number | null = null;
  #out = false;
  /** Changes when a read begins or is dropped, so an answer can tell whether a newer read has begun or this one was
   * dropped. */
  #round = 0;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #schedule = () => {};

  constructor(
    read: () => Promise<T>,
    { every, repeat = () => true, follow, wait = false, apply }: Polling<T>,
  ) {
    const ms = typeof every === 'number' ? () => every : every;
    if (wait) this.#at = Date.now();
    const tick = () => {
      const mine = ++this.#round;
      this.#out = true;
      // Settled before `apply`, so a change `apply` makes finds this read done.
      const settled = () => {
        if (mine !== this.#round) return false;
        this.#at = Date.now();
        this.#out = false;
        return true;
      };
      untrack(read).then(
        (answer) => {
          if (!settled()) return;
          this.value = answer;
          this.error = undefined;
          apply?.(answer);
          this.#schedule();
        },
        (e: unknown) => {
          if (!settled()) return;
          this.error = e;
          this.#schedule();
        },
      );
    };
    this.#schedule = () => {
      clearTimeout(this.#timer);
      const next = untrack(() =>
        nextRead({
          shown: tab.shown,
          out: this.#out,
          live: repeat(),
          at: this.#at,
          every: ms(),
          now: Date.now(),
        }),
      );
      if (next === 0) tick();
      else if (next !== null) this.#timer = setTimeout(tick, next);
    };

    let started = false;
    let asked: unknown;
    let live = false;
    $effect(() => {
      const ask = follow?.();
      const nowLive = repeat();
      void tab.shown;
      untrack(() => {
        if (started && !Object.is(ask, asked)) this.#forget();
        else if (wait && nowLive && !live) this.#at = Date.now();
        started = true;
        asked = ask;
        live = nowLive;
        this.#schedule();
      });
    });
    // Its own effect, which tracks nothing, so that only the component going runs its teardown.
    $effect(() => () => {
      this.#round++;
      clearTimeout(this.#timer);
      this.#schedule = () => {};
    });
  }

  /** Drops the read in flight, and leaves the poll with nothing current. */
  #forget() {
    this.#round++;
    this.#out = false;
    this.#at = null;
  }

  /** Reads at once, or once the tab is shown, dropping the answer to a read in flight. */
  now(): void {
    this.#forget();
    this.#schedule();
  }
}
