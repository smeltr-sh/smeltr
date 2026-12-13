// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';
import SecretRefInput from './SecretRefInput.svelte';
import type { SecretFormat } from './api';

let administrator = false;
// Signed in as someone who may list secrets, and an administrator where a test says so.
vi.mock('./access', async (actual) => ({
  ...(await actual<object>()),
  holdsSomewhere: () => true,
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

async function options(accepts: SecretFormat[], value?: string): Promise<string[]> {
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
    props: { value, accepts, onchange: () => {} },
  });
  await vi.waitFor(() => expect(document.querySelectorAll('option').length).toBeGreaterThan(2));
  await tick();
  flushSync();
  return [...document.querySelectorAll('option')].map((o) => o.textContent!.trim());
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
  picker = undefined;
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

it('offers a new secret to an administrator alone', async () => {
  administrator = true;
  expect(await options(['text'])).toContain('+ New secret…');
});
