// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { mount, unmount } from 'svelte';
import RoutePreview from './RoutePreview.svelte';
import type { FileConfigDto } from './api/types';

// happy-dom has no popovers, which the sample menu opens in.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

let page: ReturnType<typeof mount> | undefined;
afterEach(async () => {
  if (page) await unmount(page);
  document.body.replaceChildren();
  vi.unstubAllGlobals();
});

const samples = ['s1', 's2'].map((id) => ({ id, name: id, records: 1, source: 'in' }));
const tests = ['1', '2'].map((n) => ({ id: `t${n}`, name: `test ${n}`, sample: `s${n}` }));
const ran = {
  ok: true,
  errors: [],
  route_pipelines: [],
  route_pipeline_ids: [],
  route_ids: [],
  route_names: [],
  destination_names: {},
  unmatched: 'drop',
  rows: [],
};

it("does not put an earlier test's run under the test opened since", async () => {
  const { promise: held, resolve: answer } = Promise.withResolvers<void>();
  /** The sample each preview ran over. */
  const over: string[] = [];
  vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
    const path = new URL(input, 'http://localhost').pathname;
    let body: object = { ok: true, errors: [], samples, tests, results: [] };
    if (path.endsWith('/preview/routes')) {
      const { sample } = JSON.parse(init!.body as string);
      over.push(sample);
      if (sample === 's1') await held;
      body = ran;
    }
    return new Response(JSON.stringify(body));
  });
  page = mount(RoutePreview, {
    target: document.body,
    props: {
      config: {} as FileConfigDto,
      dirty: false,
      sources: ['in'],
      readAt: { readAtCommit: 'c1' },
      test: { test: 't1', sample: 's1' },
    },
  });
  await vi.waitFor(() => expect(over).toEqual(['s1']));

  const menu = document.querySelector<HTMLButtonElement>('[aria-label^="Choose a sample"]')!;
  menu.click();
  const second = await vi.waitFor(() => {
    const found = [...document.querySelectorAll<HTMLElement>('[role="option"]')].find((o) =>
      o.textContent!.includes('test 2'),
    );
    expect(found).toBeDefined();
    return found!;
  });
  second.click();
  // The menu counts the records only while the run on screen is of the sample it names.
  await vi.waitFor(() => expect(menu.textContent).toContain('0 records'));

  answer();
  await new Promise((settled) => setTimeout(settled));
  expect(over).toEqual(['s1', 's2']);
  expect(menu.textContent).toContain('0 records');
});
