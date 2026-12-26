import { expect, it } from 'vitest';
import { Latest } from './latest.svelte';

/** Two asks made one after the other, with what each took. */
function twoAsks() {
  const latest = new Latest();
  const took: string[] = [];
  const [older, newer] = [Promise.withResolvers<string>(), Promise.withResolvers<string>()];
  const ask = (call: PromiseWithResolvers<string>) =>
    latest.ask(
      () => call.promise,
      (answer) => took.push(answer),
      (e) => took.push(`failed: ${(e as Error).message}`),
    );
  const asks = [ask(older), ask(newer)];
  return { latest, took, older, newer, asks };
}

it('drops an older answer that comes after the newest', async () => {
  const { latest, took, older, newer, asks } = twoAsks();
  newer.resolve('newer');
  await asks[1];
  older.resolve('older');
  await asks[0];
  expect(took).toEqual(['newer']);
  expect(latest.running).toBe(false);
});

it('keeps running after an older answer, until the newest', async () => {
  const { latest, took, older, newer, asks } = twoAsks();
  older.reject(new Error('older'));
  await asks[0];
  expect([latest.running, latest.error, took]).toEqual([true, '', []]);
  newer.reject(new Error('newer'));
  await asks[1];
  expect([latest.running, latest.error, took]).toEqual([false, 'newer', ['failed: newer']]);
});

it('keeps an error until the next answer', async () => {
  const latest = new Latest();
  await latest.ask(
    () => Promise.reject(new Error('no')),
    () => {},
  );
  const next = latest.ask(
    () => Promise.resolve(),
    () => {},
  );
  expect(latest.error).toBe('no');
  await next;
  expect(latest.error).toBe('');
});
