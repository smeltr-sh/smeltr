// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import SourceFields from './SourceFields.svelte';
import type { SourceDto } from './api/types';
import { NO_KAFKA_FACTS } from './api/leader';

let shown: ReturnType<typeof mount> | undefined;
// Its fields read the leader's catalogs (secrets and the like), which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

/** Mounts the form on `source`. What it returns types `text` in the box that shows `placeholder`. */
function form(source: SourceDto) {
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(SourceFields, { target, props: { source, kafka: NO_KAFKA_FACTS } });
  flushSync();
  return (placeholder: string, text: string) => {
    const box = target.querySelector<HTMLInputElement>(`input[placeholder="${placeholder}"]`)!;
    box.value = text;
    box.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
  };
}

it('keeps what is typed in an HTTP API source, and drops what a cleared since parameter asked for', () => {
  const source = $state<SourceDto>({
    id: 'api',
    type: 'httpApi',
    url: 'https://api.example.com',
    clientId: '',
    clientSecret: 'API_SECRET',
    tokenUrl: 'https://auth.example.com/token',
  });
  const type = form(source);
  type('0oa1b2c3d4', ' client ');
  type('since', 'after');
  expect(source).toMatchObject({ clientId: 'client', sinceParam: 'after' });

  Object.assign(source, { sinceOverlapSecs: 60, start: 'new' });
  type('since', '');
  expect(source).toMatchObject({
    sinceParam: undefined,
    sinceOverlapSecs: undefined,
    start: undefined,
  });
});

it('keeps what is typed in an Okta source', () => {
  const source = $state<SourceDto>({
    id: 'okta',
    type: 'oktaLogs',
    org: 'https://acme.okta.com',
    clientId: '',
    privateKey: 'OKTA_KEY',
  });
  form(source)('0oa1b2c3d4e5f6g7h8i9', ' app ');
  expect(source).toMatchObject({ clientId: 'app' });
});

it('marks Advanced where an API source sets anything under it, and only there', () => {
  const api = { id: 'a', type: 'httpApi', url: 'https://api.example.com' };
  const okta = { id: 'o', type: 'oktaLogs', org: 'https://acme.okta.com', token: 'OKTA' };
  const poll = [{ start: 'new' }, { pollIntervalSecs: 7 }, { trustPublic: true }];
  const own = [{ sinceOverlapSecs: 60 }, { scope: 'read' }, { encoding: 'utf-8' }];
  const marked = (source: object) => {
    const held = $state(source as SourceDto);
    form(held);
    const found = document.querySelector('.modified') !== null;
    unmount(shown!);
    shown = undefined;
    return found;
  };
  for (const source of [api, okta]) {
    expect(marked(source)).toBe(false);
    for (const set of [...poll, { keyId: 'k1' }]) expect(marked({ ...source, ...set })).toBe(true);
  }
  for (const set of own) expect(marked({ ...api, ...set })).toBe(true);
});
