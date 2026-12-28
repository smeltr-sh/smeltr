// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import App from './App.svelte';
import { pages } from './pages.svelte';
import { signedOut } from './session';

// The menus in the band open in popovers, which happy-dom lacks.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let app: ReturnType<typeof mount> | undefined;

beforeEach(() => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string) =>
      Response.json(
        input === '/api/auth/session'
          ? { authenticated: true, administrator: true, mustChangePassword: false }
          : {
              ok: true,
              errors: [],
              samples: [],
              tests: [],
              warnings: [],
              groups: [],
              branches: [],
            },
      ),
    ),
  );
});

afterEach(async () => {
  if (app) await unmount(app);
  app = undefined;
  document.body.innerHTML = '';
  signedOut();
  vi.unstubAllGlobals();
});

it('shows its shell over an empty page until the page’s code arrives, then the page', async () => {
  location.hash = '#/status/issues';
  app = mount(App, { target: document.body });
  const heading = (name: string) =>
    [...document.querySelectorAll('h1')].some((h) => h.textContent?.trim() === name);
  await vi.waitFor(() => expect(heading('Issues')).toBe(true), 15_000);

  await vi.waitFor(() => expect(pages.samples).toBeDefined(), 15_000);
  const late = pages.samples;
  delete pages.samples;
  location.hash = '#/build/samples';
  await vi.waitFor(() => expect(heading('Issues')).toBe(false));
  expect(document.querySelector('.top-nav')).not.toBeNull();
  expect(document.querySelector('h1')).toBeNull();

  pages.samples = late;
  flushSync();
  await vi.waitFor(() => expect(document.querySelector('h1')).not.toBeNull());
});
