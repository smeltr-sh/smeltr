import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  recordsFromText,
  recordLine,
  needsBranch,
  listTests,
  runTests,
  mintEnrollmentCode,
  uploadLookupFile,
  getConfig,
  putSourcesAndRoutes,
  overwriteBranch,
  bringCurrent,
  MAIN_BRANCH,
  setBranch,
  setScope,
  SHARED_SCOPE,
  captureStatus,
} from './api';
import { errors } from './errors.svelte';

// A fresh browser opens on main, where a write first asks for a branch; the writes here are an analyst's on one.
beforeEach(() => setBranch('work'));

describe('recordsFromText', () => {
  it('takes a minified JSON object as one record', () => {
    expect(recordsFromText('{"a":1,"b":2}')).toEqual([{ _raw: '{"a":1,"b":2}' }]);
  });

  it('takes a pretty-printed JSON object as one record, not one per line', () => {
    const text = '{\n  "a": 1,\n  "b": 2\n}';
    expect(recordsFromText(text)).toEqual([{ _raw: '{"a":1,"b":2}' }]);
  });

  it('takes an object with a `_raw` field as a whole record', () => {
    const text = '{"_raw":"a","__capture":{"group":"g"}}\nplain';
    expect(recordsFromText(text)).toEqual([
      { _raw: 'a', __capture: { group: 'g' } },
      { _raw: 'plain' },
    ]);
    expect(recordsFromText('[{"_raw":"a"},{"b":2}]')).toEqual([{ _raw: 'a' }, { _raw: '{"b":2}' }]);
  });

  it('takes a JSON array as one record per element', () => {
    const text = '[{"a":1},{"b":2},{"c":3}]';
    expect(recordsFromText(text)).toEqual([
      { _raw: '{"a":1}' },
      { _raw: '{"b":2}' },
      { _raw: '{"c":3}' },
    ]);
  });

  it('takes NDJSON/JSONL as one record per line', () => {
    const text = '{"a":1}\n{"b":2}\n{"c":3}';
    expect(recordsFromText(text)).toEqual([
      { _raw: '{"a":1}' },
      { _raw: '{"b":2}' },
      { _raw: '{"c":3}' },
    ]);
  });

  it('takes a non-JSON log file as one record per non-empty line', () => {
    const text = '2024-01-01 first line\n\n2024-01-02 second line\n';
    expect(recordsFromText(text)).toEqual([
      { _raw: '2024-01-01 first line' },
      { _raw: '2024-01-02 second line' },
    ]);
  });
});

describe('recordLine', () => {
  it('shows a byte record as its text', () => {
    expect(recordLine({ _raw: 'a line' })).toBe('a line');
  });

  it('shows any other record as compact JSON', () => {
    expect(recordLine({ id: 1, name: 'x' })).toBe('{"id":1,"name":"x"}');
    expect(recordLine({ _raw: 'a', id: 1 })).toBe('{"_raw":"a","id":1}');
    expect(recordLine({ _raw: 7 })).toBe('{"_raw":7}');
  });
});

describe('needsBranch', () => {
  it('stops a write aimed at main', () => {
    expect(needsBranch(MAIN_BRANCH, 'PUT')).toBe(true);
    expect(needsBranch(MAIN_BRANCH, 'DELETE')).toBe(true);
    expect(needsBranch(MAIN_BRANCH, 'POST')).toBe(true);
  });

  /** Reading main is how the fleet's own configuration is looked at. */
  it('lets a read on main through', () => {
    expect(needsBranch(MAIN_BRANCH, 'GET')).toBe(false);
    expect(needsBranch(MAIN_BRANCH, undefined)).toBe(false);
  });

  it('has nothing to ask about a write already on a branch', () => {
    expect(needsBranch('feature-x', 'PUT')).toBe(false);
    expect(needsBranch('work', 'DELETE')).toBe(false);
  });
});

// A review's test calls name the branch under review in the path, so the leader reads that change's own areas
// rather than the chip's.
describe('a review names the branch under review', () => {
  const calls: string[] = [];

  afterEach(() => {
    calls.length = 0;
    vi.unstubAllGlobals();
  });

  function captureFetch() {
    vi.stubGlobal('fetch', (url: string) => {
      calls.push(url);
      return Promise.resolve(new Response('{"ok":true,"errors":[],"tests":[]}'));
    });
  }

  it('when listing', async () => {
    captureFetch();
    await listTests('al/vendor-returns');
    expect(calls).toEqual(['/api/branches/al%2Fvendor-returns/tests']);
  });

  it('when running', async () => {
    captureFetch();
    await runTests({ touched: true }, 'al/vendor-returns');
    expect(calls).toEqual(['/api/branches/al%2Fvendor-returns/test-runs']);
  });
});

describe('polling a capture', () => {
  const calls: string[] = [];
  let revision = 1;
  // What the leader holds, and the order it says they are in.
  let held: string[] = ['a'];
  let order = 0;

  beforeEach(() => {
    calls.length = 0;
    revision = 1;
    held = ['a'];
    order = 0;
    vi.stubGlobal('fetch', (url: string) => {
      calls.push(url);
      const query = new URL(url, 'http://leader').searchParams;
      const from = Number(query.get('order')) === order ? Number(query.get('after') ?? 0) : 0;
      const rows = held.slice(from).map((raw) => ({ worker: 'w1', values: [raw] }));
      const body = url.includes('/records')
        ? { ok: true, errors: [], columns: [{ name: '_raw', type: 'str' }], rows, from, order }
        : { ok: true, errors: [], capture: { session: 'c1', records: held.length, revision } };
      return Promise.resolve(new Response(JSON.stringify(body)));
    });
  });
  afterEach(() => vi.unstubAllGlobals());

  const raws = (capture: { records: { record: { _raw?: unknown } }[] }) =>
    capture.records.map((r) => r.record._raw);

  it('reads the records again only when the revision moves', async () => {
    const first = (await captureStatus('c1')).capture!;
    expect(first.records).toEqual([{ worker: 'w1', record: { _raw: 'a' } }]);
    const same = (await captureStatus('c1', first)).capture!;
    expect(same.records).toBe(first.records);
    revision = 2;
    await captureStatus('c1', same);
    expect(calls).toEqual([
      '/api/captures/c1',
      '/api/captures/c1/records',
      '/api/captures/c1',
      '/api/captures/c1',
      '/api/captures/c1/records?after=1&order=0',
    ]);
  });

  it('reads only the records after those it has, and all of them once their order moves', async () => {
    const first = (await captureStatus('c1')).capture!;
    held = ['a', 'b', 'c'];
    revision = 2;
    const grown = (await captureStatus('c1', first)).capture!;
    expect(raws(grown)).toEqual(['a', 'b', 'c']);
    expect(calls.at(-1)).toBe('/api/captures/c1/records?after=1&order=0');

    held = ['held', 'a', 'b'];
    order = 1;
    revision = 3;
    const moved = (await captureStatus('c1', grown)).capture!;
    expect(raws(moved)).toEqual(['held', 'a', 'b']);
    expect(moved.order).toBe(1);
  });
});

describe('what a body is sent as', () => {
  let sent: RequestInit | undefined;

  afterEach(() => {
    sent = undefined;
    vi.unstubAllGlobals();
  });

  function captureFetch() {
    vi.stubGlobal('fetch', (_url: string, init: RequestInit) => {
      sent = init;
      return Promise.resolve(new Response('{"ok":true}'));
    });
  }

  it('names JSON on a body that is JSON, so the leader does not refuse it', async () => {
    captureFetch();
    await mintEnrollmentCode({
      groupId: 'ingest',
      kind: 'permanent',
      maxUses: 1,
      lifetimeHours: 24,
    });
    expect(new Headers(sent?.headers).get('content-type')).toBe('application/json');
  });

  // FormData carries a boundary the browser generates and puts in the header
  // itself. Naming a type here strips the boundary, and the leader's multipart
  // extractor rejects every upload -- silently, since nothing else changes.
  it('leaves FormData to name itself, boundary and all', async () => {
    captureFetch();
    await uploadLookupFile(new File(['a,b\n1,2\n'], 'rates.csv', { type: 'text/csv' }));
    expect(new Headers(sent?.headers).has('content-type')).toBe(false);
    expect(sent?.body).toBeInstanceOf(FormData);
  });
});

// A body past 1 KiB goes gzipped, and inflates to what was meant; a smaller one goes as it is.
describe('a large request body', () => {
  afterEach(() => vi.unstubAllGlobals());

  async function sent(tip: string) {
    let init: RequestInit | undefined;
    vi.stubGlobal('fetch', (_url: string, i: RequestInit) => {
      init = i;
      return Promise.resolve(new Response('{"ok":true,"error":null}'));
    });
    await overwriteBranch('work', tip, null);
    const encoding = new Headers(init?.headers).get('content-encoding');
    const text =
      encoding === 'gzip'
        ? await new Response(
            new Response(init?.body).body!.pipeThrough(new DecompressionStream('gzip')),
          ).text()
        : String(init?.body);
    return { encoding, body: JSON.parse(text) };
  }

  it('is gzipped', async () => {
    const tip = 'a'.repeat(2000);
    expect(await sent(tip)).toEqual({ encoding: 'gzip', body: { tip, hostTip: null } });
  });

  it('is not when small', async () => {
    expect(await sent('def5678')).toEqual({
      encoding: null,
      body: { tip: 'def5678', hostTip: null },
    });
  });
});

// The leader pushes over the host's branch only while the host is still where the person was shown,
// so the tip travels with the call -- and `null`, not an absent key, when the host had no such branch.
describe('overwriting the host', () => {
  const calls: { url: string; body: unknown }[] = [];

  afterEach(() => {
    calls.length = 0;
    vi.unstubAllGlobals();
  });

  function captureFetch() {
    vi.stubGlobal('fetch', (url: string, init: RequestInit) => {
      calls.push({ url, body: JSON.parse(String(init.body)) });
      return Promise.resolve(new Response('{"ok":true,"error":null}'));
    });
  }

  it('names the branch and the host tip it was shown', async () => {
    captureFetch();
    await overwriteBranch('al/vendor-returns', 'def5678', 'abc1234');
    expect(calls).toEqual([
      {
        url: '/api/branches/al%2Fvendor-returns/overwrite',
        body: { tip: 'def5678', hostTip: 'abc1234' },
      },
    ]);
  });

  it('sends null when the host has no such branch', async () => {
    captureFetch();
    await overwriteBranch('work', 'def5678', null);
    expect(calls).toEqual([
      { url: '/api/branches/work/overwrite', body: { tip: 'def5678', hostTip: null } },
    ]);
  });
});

// The base commit is what lets the leader refuse a save onto a branch that moved
// (user-stories.md, W9). It is the commit of the last adopting read, which is the
// write's own read only for as long as the editor that made the edit is still on
// screen. An edit that outlives its read has to carry its own, or the read that
// would notice the move is the read that adopts the new head and there is nothing
// left to refuse.
describe('the commit a write is judged against', () => {
  let sent: RequestInit | undefined;

  afterEach(() => {
    sent = undefined;
    vi.unstubAllGlobals();
  });

  /** Answers every call with `commit`, so a read moves the shared base to it. */
  function serve(commit: string) {
    vi.stubGlobal('fetch', (_url: string, init: RequestInit) => {
      sent = init;
      return Promise.resolve(new Response(JSON.stringify({ ok: true, errors: [], commit })));
    });
  }

  function baseSent(): string | null {
    return new Headers(sent?.headers).get('x-smeltr-base-commit');
  }

  it('is the last read, for a write whose own read it was', async () => {
    serve('c1');
    await getConfig();
    await putSourcesAndRoutes({ sources: [] });
    expect(baseSent()).toBe('c1');
  });

  it('is the one an edit was made against, when that edit outlived its read', async () => {
    serve('c1');
    await getConfig();
    serve('c2');
    await getConfig();
    await putSourcesAndRoutes({ sources: [] }, 'c1');
    expect(baseSent()).toBe('c1');
  });

  it('is absent when the caller says the edit is against no commit', async () => {
    serve('c1');
    await getConfig();
    await putSourcesAndRoutes({ sources: [] }, null);
    expect(baseSent()).toBe(null);
  });

  /** `undefined` is "I did not say", not "against nothing". A page that never
   * held its edit passes nothing and still gets the shared base. */
  it('falls back to the last read when the caller passes nothing', async () => {
    serve('c1');
    await getConfig();
    await putSourcesAndRoutes({ sources: [] }, undefined);
    expect(baseSent()).toBe('c1');
  });
});

// A choice is only good against the two tips the conflicts were found at, so
// the answer carries them back with a side for each conflict, in its order.
describe('bringCurrent', () => {
  afterEach(() => vi.unstubAllGlobals());

  function sentBody(): Promise<unknown> {
    return new Promise((resolve) => {
      vi.stubGlobal('fetch', (_url: string, init: RequestInit) => {
        resolve(JSON.parse(String(init.body)));
        return Promise.resolve(new Response(JSON.stringify({ ok: true, errors: [] })));
      });
    });
  }

  it('asks with no choices the first time', async () => {
    const body = sentBody();
    await bringCurrent('work');
    expect(await body).toEqual({});
  });

  it('answers each conflict with its side, against the tips it was shown', async () => {
    const body = sentBody();
    const conflicts = {
      main: 'm1',
      work: 'w1',
      conflicts: [
        { path: 'groups/west/sources.json', id: 'a', base: null, main: '{}', work: '{}' },
        { path: 'notes.txt', base: 'b', main: 'm', work: 'w' },
      ],
    };
    await bringCurrent('work', { conflicts, sides: ['work', 'main'] });
    expect(await body).toEqual({
      choices: {
        main: 'm1',
        work: 'w1',
        picks: [
          { path: 'groups/west/sources.json', id: 'a', side: 'work' },
          { path: 'notes.txt', side: 'main' },
        ],
      },
    });
  });
});

// A save lands whatever it breaks: what it broke reaches the error bar as a refusal would. A read's warnings do not.
describe('what a call that succeeded answers beside it', () => {
  afterEach(() => vi.unstubAllGlobals());

  const answering = (errorsSent: string[]) =>
    vi.stubGlobal('fetch', () =>
      Promise.resolve(
        new Response(
          JSON.stringify({
            ok: true,
            errors: errorsSent.map((message) => ({ message })),
            commit: 'c1',
          }),
        ),
      ),
    );

  it('is shown after a save', async () => {
    answering(['unknown source "gone"']);
    await putSourcesAndRoutes({ sources: [] });
    expect(
      errors.entries.some((e) => e.errors.some((x) => x.message === 'unknown source "gone"')),
    ).toBe(true);
  });

  it('is not shown after a read', async () => {
    answering(['a warning about the bundle']);
    await listTests();
    expect(
      errors.entries.some((e) => e.errors.some((x) => x.message === 'a warning about the bundle')),
    ).toBe(false);
  });

  describe('once its area is left', () => {
    beforeEach(() => {
      errors.entries = [];
      vi.stubGlobal('location', { hash: '#/build/sources' });
      setScope('gone');
    });
    const refusing = () =>
      vi.stubGlobal('fetch', () =>
        Promise.resolve(
          new Response(JSON.stringify({ ok: false, errors: [{ message: 'no such group' }] })),
        ),
      );
    const said = () => errors.entries.map((e) => e.errors[0].message);

    it('leaves the error bar', async () => {
      refusing();
      await listTests();
      expect(said()).toEqual(['no such group']);
      setScope(SHARED_SCOPE);
      expect(said()).toEqual([]);
    });

    it('is shown for a save answered after, and not for a read', async () => {
      refusing();
      const read = listTests();
      setScope(SHARED_SCOPE);
      await read;
      expect(said()).toEqual([]);
      setScope('gone');
      const save = putSourcesAndRoutes({ sources: [] });
      setScope(SHARED_SCOPE);
      await save;
      expect(said()).toEqual(['no such group']);
    });
  });
});
