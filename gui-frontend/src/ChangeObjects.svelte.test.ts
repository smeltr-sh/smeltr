// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { mount, unmount } from 'svelte';
import ChangeObjects from './ChangeObjects.svelte';
import type { BranchDto } from './api/changes';

let page: ReturnType<typeof mount> | undefined;
afterEach(async () => {
  if (page) await unmount(page);
  document.body.replaceChildren();
  vi.unstubAllGlobals();
});

it("does not put an earlier head's objects under the head saved since", async () => {
  const { promise: held, resolve: answer } = Promise.withResolvers<void>();
  /** The pipelines that each commit has. */
  const pipelines: Record<string, string[]> = { base: [], earlier: ['early'], newer: ['late'] };
  /** The commits whose pipelines were answered. */
  const answered: string[] = [];
  vi.stubGlobal('fetch', async (input: string) => {
    const url = new URL(input, 'http://localhost');
    const at = url.searchParams.get('at')!;
    let body: object = { ok: true, errors: [], files: [] };
    if (url.pathname === '/api/areas/shared') {
      if (at === 'earlier') await held;
      answered.push(at);
      const config = {
        pipelines: pipelines[at].map((id) => ({ id, name: id, steps: [] })),
        lookupTables: [],
        sources: [],
        destinations: [],
        routes: [],
      };
      body = { ok: true, errors: [], config };
    }
    return new Response(JSON.stringify(body));
  });
  const branchAt = (head: string) =>
    ({ name: 'b', base: 'base', head, touches: ['shared/pipelines/a.json'] }) as BranchDto;
  const props = $state({
    branch: branchAt('earlier'),
    saves: [],
    testResults: [],
    testSummaryByKey: new Map(),
    testsLoading: false,
    threads: [],
    schemaFindings: [],
    onundone: () => {},
    ontimeline: () => {},
    onobjects: () => {},
  });
  page = mount(ChangeObjects, { target: document.body, props });
  await vi.waitFor(() => expect(answered).toEqual(['base']));
  expect(document.body.textContent).toContain('Loading');

  props.branch = branchAt('newer');
  await vi.waitFor(() => expect(document.body.textContent).toContain('late'));

  answer();
  await vi.waitFor(() => expect(answered).toContain('earlier'));
  await new Promise((settled) => setTimeout(settled));
  expect(document.body.textContent).toContain('late');
  expect(document.body.textContent).not.toContain('early');
});
