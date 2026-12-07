// @vitest-environment happy-dom
import { afterEach, expect, it } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import InlineError from './InlineError.svelte';

let page: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (page) unmount(page);
  document.body.innerHTML = '';
});

it('draws a name the message backticks as code', () => {
  page = mount(InlineError, { target: document.body, props: { message: 'set `batch` lower' } });
  flushSync();
  expect(document.querySelector('[role="alert"] code')?.textContent).toBe('batch');
  expect(document.querySelector('[role="alert"]')?.textContent?.trim()).toBe('set batch lower');
});
