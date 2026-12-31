// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import TlsFields from './TlsFields.svelte';
import type { TlsDto } from './api/types';

let shown: ReturnType<typeof mount> | undefined;
// The picker lists the leader's certificates and the field reads its PEM back, which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

/** The labels of the fields drawn for `value`, as its form first shows them. */
function labels(value: TlsDto, farEnd: 'source' | 'sender'): string[] {
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(TlsFields, { target, props: { value, farEnd } });
  flushSync();
  return [...target.querySelectorAll('label')].map((l) => l.textContent!.trim());
}

it("folds a client's certificate and authorities away until one is set", () => {
  expect(labels({}, 'source').join()).not.toMatch(/certificate|authorities/);
  unmount(shown!);
  const set = labels({ trustedAuthorities: '-----BEGIN CERTIFICATE-----' }, 'source').join();
  expect(set).toMatch(/client certificate/);
  expect(set).toMatch(/trusted authorities/);
});

it("shows a receiver's certificate and authorities on the form itself", () => {
  const drawn = labels({}, 'sender').join();
  expect(drawn).toMatch(/server certificate/);
  expect(drawn).toMatch(/trusted authorities/);
});
