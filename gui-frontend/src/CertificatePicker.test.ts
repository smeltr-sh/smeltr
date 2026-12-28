// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';
import CertificatePicker, { type Use } from './CertificatePicker.svelte';

// happy-dom has no popovers; these empty stand-ins let the suggestion list open.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

const listed = (
  name: string,
  forServers: boolean,
  forClients: boolean,
  forSigning = true,
  forKafka = forClients,
) => ({
  name,
  description: '',
  versions: [{ version: 1, setAt: 0, usable: true }],
  chain: [],
  served: false,
  forServers,
  forClients,
  forKafka,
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
              listed('mldsa', true, true, true, false),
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
  const box = document.querySelector<HTMLInputElement>('[role="combobox"]')!;
  await vi.waitFor(() => expect(box.disabled).toBe(false));
  await tick();
  box.click();
  flushSync();
  return [...document.querySelectorAll('[role="option"]')].map((o) => o.textContent!.trim());
}

const error = () => document.querySelector('.error')?.textContent?.trim();

// Every certificate is listed, one the use refuses included, so nobody is left wondering why theirs is missing.
it('offers every certificate, whatever it is used for', async () => {
  expect(await options('client')).toEqual(['none', 'web', 'mtls', 'both', 'encrypts', 'mldsa']);
  expect(error()).toBeUndefined();
});

it('keeps a certificate that is no longer listed, and says so', async () => {
  expect(await options('server', 'gone')).not.toContain('gone');
  await vi.waitFor(() =>
    expect(document.querySelector<HTMLInputElement>('[role="combobox"]')!.value).toBe(
      'gone (not listed)',
    ),
  );
});

it('says why a chosen certificate cannot be used for what it is picked for', async () => {
  await options('server', 'mtls');
  expect(error()).toBe(
    'This certificate cannot be used for a server: its Extended Key Usage or Key Usage does not permit server authentication.',
  );
});

it('refuses a certificate for a Kafka connector that its TLS cannot sign with', async () => {
  await options('kafka', 'mldsa');
  expect(error()).toContain('its key is ML-DSA');
});

it('takes a client certificate for a Kafka connector', async () => {
  await options('kafka', 'mtls');
  expect(error()).toBeUndefined();
});

it('takes a certificate for signing whatever its Extended Key Usage', async () => {
  await options('signing', 'web');
  expect(error()).toBeUndefined();
});

it('refuses a certificate for signing whose key may not sign', async () => {
  await options('signing', 'encrypts');
  expect(error()).toContain('IAM Roles Anywhere requires');
});

// A page of several pickers, as the TLS fields are, reads the list once for all of them.
it('reads the certificates once for every picker on screen', async () => {
  await options('server');
  unmount(picker!);
  picker = undefined;
  const fetched = vi.mocked(fetch);
  fetched.mockClear();
  const read = () =>
    fetched.mock.calls.filter(([url]) => String(url).includes('/api/certificates'));
  const pickers = (['server', 'client'] as const).map((usableAs) =>
    mount(CertificatePicker, { target: document.body, props: { value: undefined, usableAs } }),
  );
  flushSync();
  await vi.waitFor(() => expect(read()).not.toHaveLength(0));
  await tick();
  expect(read()).toHaveLength(1);
  pickers.forEach((p) => unmount(p));
});
