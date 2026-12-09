// @vitest-environment happy-dom
import { expect, it } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import OtherKeysField from './OtherKeysField.svelte';

it('says a table with evolve schema off refuses a row whose key has no column', () => {
  const target = document.createElement('div');
  const field = mount(OtherKeysField, { target, props: { value: {} } });
  flushSync();
  const help = target.querySelector('.pop')!.textContent!.replace(/\s+/g, ' ');
  expect(help).toContain(
    'a column each: a column for each key. The destination adds it when the key first arrives, unless it writes a table with evolve schema off: then it refuses the row.',
  );
  unmount(field);
});
