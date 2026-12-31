// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';
import SecretRefInput from './SecretRefInput.svelte';
import type { SecretRef } from './api/types';
import type { SecretFormat } from './api/secrets';

// happy-dom has no popovers; these empty stand-ins let the suggestion list open.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let administrator = false;
// Signed in as an administrator only where a test says so.
vi.mock('./access', async (actual) => ({
  ...(await actual<object>()),
  isAdministrator: () => administrator,
}));

const stored = (name: string, format?: SecretFormat) => ({
  name,
  custody: 'leader-stored',
  description: '',
  versions: [{ version: 2, setAt: 0, usable: true, ...(format ? { format } : {}) }],
  deployed: [],
});

const CATALOG = [
  stored('token', 'text'),
  stored('sftp-key', 'private-key'),
  stored('gcs', 'service-account-key'),
  stored('older'),
  { name: 'HOST_VAR', custody: 'worker-local', description: '', versions: [], deployed: [] },
];

let picker: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (picker) unmount(picker);
  picker = undefined;
  administrator = false;
  document.body.innerHTML = '';
  vi.unstubAllGlobals();
});

/** Opens the picker's list, as a person focusing it does, and gives its choices' text. */
function shownChoices(): string[] {
  document
    .querySelector<HTMLInputElement>('[role="combobox"]')!
    .dispatchEvent(new FocusEvent('focus'));
  flushSync();
  return [...document.querySelectorAll('[role="option"]')].map((o) => o.textContent!.trim());
}

async function options(
  accepts: SecretFormat[],
  value?: SecretRef,
  onchange: (v: SecretRef | undefined) => void = () => {},
): Promise<string[]> {
  vi.stubGlobal(
    'fetch',
    vi.fn(
      async () =>
        new Response(JSON.stringify({ ok: true, errors: [], secrets: CATALOG }), {
          headers: { 'content-type': 'application/json' },
        }),
    ),
  );
  picker = mount(SecretRefInput, {
    target: document.body,
    props: { value, accepts, onchange },
  });
  await vi.waitFor(() => expect(shownChoices().length).toBeGreaterThan(2));
  await tick();
  return shownChoices();
}

// A field that takes text is not offered a key, and a key field is not offered a password. A value whose shape the
// leader never read, and a variable on the worker's host, could be either, so every field offers them.
it('offers the secrets whose value fits the field', async () => {
  expect(await options(['text'])).toEqual(['none', 'token', 'older', 'HOST_VAR']);
  unmount(picker!);
  expect(await options(['private-key'])).toEqual(['none', 'sftp-key', 'older', 'HOST_VAR']);
  unmount(picker!);
  expect(await options(['service-account-key'])).toEqual(['none', 'gcs', 'older', 'HOST_VAR']);
  unmount(picker!);
  // A Kafka property may be a password or a PEM key.
  expect(await options(['text', 'private-key'])).toEqual([
    'none',
    'token',
    'sftp-key',
    'older',
    'HOST_VAR',
  ]);
});

// Picked before, a secret the field would not offer stays picked, so editing another field cannot drop it.
it('keeps the secret a field names', async () => {
  expect(await options(['text'], 'sftp-key')).toEqual([
    'none',
    'token',
    'older',
    'HOST_VAR',
    'sftp-key',
  ]);
});

// Another branch may have stored a new value since the field was pointed at this one.
it('moves a secret to its newest version when it is picked again', async () => {
  const picked: unknown[] = [];
  await options(['text'], { secret: 'token', version: 1 }, (v) => picked.push(v));
  document.querySelector<HTMLElement>('[role="option"][aria-selected="true"]')!.click();
  expect(picked).toEqual([{ secret: 'token', version: 2 }]);
});

it('offers a new secret to an administrator alone', async () => {
  administrator = true;
  expect(await options(['text'])).toContain('+ New secret…');
});

// A value added from a key field that holds text is stored, but the field is not pointed at it, and says why.
it('picks a new secret only where the field takes its value', async () => {
  administrator = true;
  const listed = [...CATALOG];
  vi.stubGlobal(
    'fetch',
    vi.fn(async (_url: string, init?: RequestInit) => {
      if (init?.method === 'POST') listed.push(stored('pasted', 'text'));
      return new Response(JSON.stringify({ ok: true, errors: [], secrets: listed }), {
        headers: { 'content-type': 'application/json' },
      });
    }),
  );
  const picked: unknown[] = [];
  picker = mount(SecretRefInput, {
    target: document.body,
    props: { value: undefined, accepts: ['private-key'], onchange: (v) => picked.push(v) },
  });
  await vi.waitFor(() => expect(shownChoices().length).toBeGreaterThan(2));
  [...document.querySelectorAll<HTMLElement>('[role="option"]')]
    .find((o) => o.textContent!.includes('New secret'))!
    .click();
  flushSync();
  const type = (input: HTMLInputElement, text: string) => {
    input.value = text;
    input.dispatchEvent(new Event('input', { bubbles: true }));
  };
  type(document.querySelector<HTMLInputElement>('input[placeholder="kafka-west-sasl"]')!, 'pasted');
  type(document.querySelector<HTMLInputElement>('input[aria-label="value"]')!, 'hunter2');
  flushSync();
  document.querySelector<HTMLFormElement>('dialog form, form')!.requestSubmit();
  await vi.waitFor(() =>
    expect(document.querySelector('[role="alert"]')?.textContent).toContain(
      'pasted is saved, but this field takes a private key and it holds text. Choose or make a secret that holds a private key.',
    ),
  );
  expect(picked).toEqual([]);
});
