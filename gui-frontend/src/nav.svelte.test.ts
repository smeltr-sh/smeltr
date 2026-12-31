// @vitest-environment happy-dom
import { afterEach, expect, it } from 'vitest';
import { flushSync } from 'svelte';
import { announceNames, TRAIL_NAMES_EVENT, type TrailNames } from './nav';

let cleanup: (() => void)[] = [];
afterEach(() => {
  for (const c of cleanup) c();
  cleanup = [];
});

it('announcing names from an effect does not loop through a listener that merges them', () => {
  // The shell's listener, as `App.svelte` keeps it: it reads its own names to merge in the new.
  const shell = $state<{ names: TrailNames }>({ names: {} });
  const listener = (e: Event) => {
    shell.names = { ...shell.names, ...(e as CustomEvent<TrailNames>).detail };
  };
  window.addEventListener(TRAIL_NAMES_EVENT, listener);
  cleanup.push(() => window.removeEventListener(TRAIL_NAMES_EVENT, listener));

  cleanup.push(
    $effect.root(() => {
      $effect(() => announceNames({ p1: 'panos-traffic' }));
    }),
  );
  flushSync();

  expect(shell.names).toEqual({ p1: 'panos-traffic' });
});
