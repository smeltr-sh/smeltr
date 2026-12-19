// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import IdField from './IdField.svelte';

let field: ReturnType<typeof mount> | undefined;

afterEach(() => {
  if (field) unmount(field);
  field = undefined;
  document.body.innerHTML = '';
});

/** Types `text` into the field, and finishes the edit. */
function edit(text: string) {
  const input = document.querySelector('input')!;
  input.value = text;
  input.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
  input.dispatchEvent(new Event('change', { bubbles: true }));
  flushSync();
}

describe('IdField', () => {
  it('renames once the edit is done', () => {
    const onrename = vi.fn();
    field = mount(IdField, { target: document.body, props: { id: 'a', taken: ['b'], onrename } });
    edit('c');
    expect(onrename).toHaveBeenCalledExactlyOnceWith('c');
  });

  it('never renames to a taken or blank id, and says why', () => {
    const onrename = vi.fn();
    field = mount(IdField, { target: document.body, props: { id: 'a', taken: ['b'], onrename } });
    edit('b');
    expect(document.body.textContent).toContain('b is taken');
    edit(' ');
    expect(document.body.textContent).toContain('an id is required');
    expect(onrename).not.toHaveBeenCalled();
  });
});
