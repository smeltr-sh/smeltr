// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { createRawSnippet, flushSync, mount, unmount } from 'svelte';
import PropsEditor from './PropsEditor.svelte';
import type { SecretRef } from './api/types';

let shown: ReturnType<typeof mount> | undefined;
// The secret picker reads the leader's catalog, which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

const help = createRawSnippet(() => ({ render: () => '<span>help</span>' }));

/** Mounts the editor on `value`'s headers, refusing nothing of its own. */
function edit(value: {
  headers?: Record<string, string>;
  credentials?: Record<string, SecretRef>;
}) {
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(PropsEditor<'headers'>, {
    target,
    props: {
      value,
      literalKey: 'headers',
      accepts: ['text'],
      labels: {
        literal: 'headers',
        credentials: 'credentials',
        noun: 'header',
        literalName: 'Accept',
        literalValue: 'application/json',
        credentialName: 'Authorization',
      },
      literalHelp: help,
      credentialsHelp: help,
      refusal: () => undefined,
    },
  });
  flushSync();
  return target;
}

function type(input: HTMLInputElement, text: string) {
  input.value = text;
  input.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
}

it('keeps the first of two rows that give one name, and says so under the second', () => {
  const value = $state<{ headers?: Record<string, string> }>({ headers: { 'X-Team': 'a' } });
  const target = edit(value);
  target.querySelector<HTMLButtonElement>('button.add-small')!.click();
  flushSync();
  const names = target.querySelectorAll<HTMLInputElement>('input[aria-label="header name"]');
  const values = target.querySelectorAll<HTMLInputElement>('input[aria-label="header value"]');
  type(names[1], 'X-Team');
  type(values[1], 'b');
  expect(value.headers).toEqual({ 'X-Team': 'a' });
  const refused = [...target.querySelectorAll('.refused')].map((e) => e.textContent);
  expect(refused).toEqual(['Another header above has this name, so this one is not saved.']);

  // Renamed, the second row is a header of its own.
  type(names[1], 'X-Other');
  expect(value.headers).toEqual({ 'X-Team': 'a', 'X-Other': 'b' });
  expect(target.querySelectorAll('.refused')).toHaveLength(0);
});
