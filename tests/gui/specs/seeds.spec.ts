// The seeds a GUI fuzzer runs (`fuzz.ts`), as the environment chooses them.
import { test, expect } from '@playwright/test';
import { expectsCoverage, seeds } from '../fuzz';

const CHOICES = ['SMELTR_FUZZ_SEED', 'SMELTR_FUZZ_SEEDS', 'SMELTR_FUZZ_ROUND'];
const before = CHOICES.map((name) => process.env[name]);

test.beforeEach(() => CHOICES.forEach((name) => delete process.env[name]));
test.afterEach(() =>
  CHOICES.forEach((name, i) => {
    if (before[i] === undefined) delete process.env[name];
    else process.env[name] = before[i];
  }),
);

test('rounds follow each other and share no seed', () => {
  expect(seeds(3)).toEqual([0, 1, 2]);
  process.env.SMELTR_FUZZ_ROUND = '1';
  expect(seeds(3)).toEqual([3, 4, 5]);
  process.env.SMELTR_FUZZ_SEEDS = '2';
  expect(seeds(3)).toEqual([2, 3]);
});

test('only the first round is expected to reach every option', () => {
  expect(expectsCoverage()).toBe(true);
  process.env.SMELTR_FUZZ_ROUND = '0';
  expect(expectsCoverage()).toBe(true);
  process.env.SMELTR_FUZZ_ROUND = '1';
  expect(expectsCoverage()).toBe(false);
});

test('a replayed seed runs alone, whatever the round', () => {
  process.env.SMELTR_FUZZ_ROUND = '4';
  process.env.SMELTR_FUZZ_SEED = '7';
  expect(seeds(3)).toEqual([7]);
  expect(expectsCoverage()).toBe(false);
});
