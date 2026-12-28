// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { mount, unmount, type Component } from 'svelte';
import AccountsPage from './AccountsPage.svelte';
import CertificatesPage from './CertificatesPage.svelte';
import SecretsPage from './SecretsPage.svelte';
import { errors } from './errors.svelte';

let page: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
let refuse: boolean;

const answer = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });

beforeEach(() => {
  target = document.createElement('div');
  document.body.append(target);
  vi.stubGlobal(
    'fetch',
    vi.fn(async () =>
      refuse
        ? answer(500, { ok: false, errors: [{ message: 'the store is locked' }] })
        : answer(200, {
            ok: true,
            errors: [],
            secrets: [],
            certificates: [],
            accounts: [],
            roles: [],
            groups: [],
          }),
    ),
  );
});

afterEach(async () => {
  if (page) await unmount(page);
  page = undefined;
  target.remove();
  vi.unstubAllGlobals();
});

describe.each([
  [
    'Secrets',
    SecretsPage,
    { section: 'secrets' },
    'No secrets declared yet.',
    'Loading…',
    'GET /api/secrets',
  ],
  [
    'Certificates',
    CertificatesPage,
    {},
    'No certificates yet.',
    'Loading…',
    'GET /api/certificates',
  ],
  [
    'Accounts',
    AccountsPage,
    { section: 'accounts' },
    'Sign-in',
    'Reading the roster…',
    'GET /api/accounts',
  ],
])('%s', (_, Page, props, empty, loading, call) => {
  const open = async () => {
    page = mount(Page as Component<Record<string, unknown>>, { target, props });
    expect(target.textContent).toContain(loading);
    await vi.waitFor(() => expect(target.textContent).not.toContain(loading));
  };

  it('shows an empty list when the leader has none', async () => {
    refuse = false;
    await open();
    expect(target.textContent).toContain(empty);
  });

  it('leaves a failed load to the error bar', async () => {
    refuse = true;
    await open();
    expect(target.textContent).not.toContain(empty);
    expect(errors.entries.map((e) => e.key)).toContainEqual(expect.stringContaining(call));
  });
});
