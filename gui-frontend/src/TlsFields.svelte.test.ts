// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import TlsFields from './TlsFields.svelte';
import type { TlsDto } from './api';

let shown: ReturnType<typeof mount> | undefined;
// The picker lists the leader's certificates and the field reads its PEM back, which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

/** The labels of the fields drawn for `value`, as its form first shows them. */
function labels(value: TlsDto, farEnd: 'source' | 'sender', kafka = false): string[] {
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(TlsFields, { target, props: { value, farEnd, kafka } });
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

it('offers fingerprints for a server and a sender, and not to a Kafka connector', () => {
  const set: TlsDto = { certificate: 'c' };
  for (const farEnd of ['source', 'sender'] as const) {
    expect(labels(set, farEnd).join()).toMatch(/trusted fingerprints/);
    unmount(shown!);
  }
  const kafka = labels(set, 'source', true).join();
  expect(kafka).toMatch(/trusted authorities/);
  expect(kafka).not.toMatch(/fingerprints/);
});
