// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';
import CertificatePicker, { type Use } from './CertificatePicker.svelte';

// Signed in as someone who may list certificates.
vi.mock('./access', async (actual) => ({
  ...(await actual<object>()),
  holdsSomewhere: () => true,
}));

const listed = (name: string, forServers: boolean, forClients: boolean, forSigning = true) => ({
  name,
  description: '',
  versions: [{ version: 1, setAt: 0, usable: true }],
  chain: [],
  served: false,
  forServers,
  forClients,
  forSigning,
});

let picker: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (picker) unmount(picker);
  picker = undefined;
  document.body.innerHTML = '';
  vi.unstubAllGlobals();
});

async function options(usableAs: Use, value?: string): Promise<string[]> {
  vi.stubGlobal(
    'fetch',
    vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            ok: true,
            errors: [],
            certificates: [
              listed('web', true, false),
              listed('mtls', false, true),
              listed('both', true, true),
              listed('encrypts', true, true, false),
            ],
          }),
          { headers: { 'content-type': 'application/json' } },
        ),
    ),
  );
  picker = mount(CertificatePicker, {
    target: document.body,
    props: { value, usableAs, optional: true },
  });
  await vi.waitFor(() => expect(document.querySelectorAll('option').length).toBeGreaterThan(1));
  await tick();
  flushSync();
  return [...document.querySelectorAll('option')].map((o) => o.textContent!.trim());
}

const error = () => document.querySelector('.error')?.textContent?.trim();

// Every certificate is listed, one the use refuses included, so nobody is left wondering why theirs is missing.
it('offers every certificate, whatever it is used for', async () => {
  expect(await options('client')).toEqual(['none', 'web', 'mtls', 'both', 'encrypts']);
  expect(error()).toBeUndefined();
});

it('says why a chosen certificate cannot be used for what it is picked for', async () => {
  await options('server', 'mtls');
  expect(error()).toBe(
    'This certificate cannot be used for a server: its Extended Key Usage or Key Usage does not permit server authentication.',
  );
});

it('takes a certificate for signing whatever its Extended Key Usage, but not one whose key may not sign', async () => {
  await options('signing', 'web');
  expect(error()).toBeUndefined();
  unmount(picker!);
  picker = undefined;
  document.body.innerHTML = '';
  await options('signing', 'encrypts');
  expect(error()).toContain('IAM Roles Anywhere requires');
});
