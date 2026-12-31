// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import App from './App.svelte';
import { pages } from './pages.svelte';
import { signedOut } from './session';

// The menus in the band open in popovers, which happy-dom lacks.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

/** Long enough for an answer to reach the page it was asked by. */
const LANDS_MS = 50;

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

it('opens each raw file on its own text when the one before it answers late', async () => {
  const answers: Record<string, (text: string) => void> = {};
  const others = fetch;
  vi.stubGlobal('fetch', (input: string) => {
    const path = /\/files\/([^?]+)/.exec(input)?.[1];
    if (!path) return others(input);
    return new Promise<Response>((resolve) => {
      answers[path] = (text) =>
        resolve(Response.json({ ok: true, errors: [], text, commit: 'c1' }));
    });
  });
  const open = (path: string) => (location.hash = `#/build/file?path=${path}`);
  const asked = (path: string) =>
    vi.waitFor(() => expect(Object.keys(answers)).toContain(path), 15_000);

  open('shared/a.json');
  app = mount(App, { target: document.body });
  await asked('a.json');
  open('shared/b.json');
  await asked('b.json');
  answers['a.json']('text of a');
  await new Promise((resolve) => setTimeout(resolve, LANDS_MS));
  answers['b.json']('text of b');
  await vi.waitFor(() => expect(document.querySelector('textarea')?.value).toBe('text of b'));
});
