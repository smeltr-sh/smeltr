// How a page keeps what it shows current: one read at a time, each answer applied unless a newer read
// has begun, the next read after the answer, and no reads while the tab is hidden or after the page
// is gone.

import { untrack } from 'svelte';

/** A running poll. `stop` ends it, and an answer still in flight is dropped. `now` reads at once,
 * and the answer to a read already in flight is dropped. */
export type Poll = { stop(): void; now(): void };

/** When a poll reads, and what it does with a failure. */
export type PollTiming = {
  /** How long after an answer or a failure the next read starts; `null` ends the poll. */
  every: () => number | null;
  /** Takes each failure; never called after `stop`. */
  failed?: (error: unknown) => void;
  /** The first read waits `every()` too, for a page that already holds a fresh answer. */
  wait?: boolean;
};

/** Reads at once, or after `every()` with `wait`, then again `every()` milliseconds after each
 * answer or failure, until `every()` says `null` or the poll is stopped. `apply` takes each answer;
 * it is never called after `stop`. A read due while the tab is hidden waits until it is shown.
 * Return `stop` from the `$effect` that starts the poll, so a page that is left stops polling. */
export function poll<T>(
  read: () => Promise<T>,
  apply: (answer: T) => void,
  { every, failed = () => {}, wait = false }: PollTiming,
): Poll {
  let round = 0;
  let stopped = false;
  let hiddenWait = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  function tick() {
    timer = undefined;
    if (document.hidden) {
      round++;
      hiddenWait = true;
      return;
    }
    const mine = ++round;
    const current = () => !stopped && mine === round;
    // Untracked: what a read touches, such as the requests under way, must not start its poll again.
    untrack(read)
      .then(
        (answer) => current() && apply(answer),
        (error: unknown) => current() && failed(error),
      )
      .finally(() => {
        if (current()) later();
      });
  }

  function later() {
    const ms = every();
    if (ms !== null) timer = setTimeout(tick, ms);
  }

  function shown() {
    if (document.hidden || !hiddenWait) return;
    hiddenWait = false;
    clearTimeout(timer);
    tick();
  }

  document.addEventListener('visibilitychange', shown);
  if (wait) later();
  else tick();
  return {
    stop() {
      stopped = true;
      clearTimeout(timer);
      document.removeEventListener('visibilitychange', shown);
    },
    now() {
      if (stopped) return;
      clearTimeout(timer);
      hiddenWait = false;
      tick();
    },
  };
}
