// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import SampleEditor from './SampleEditor.svelte';
import { setBranch, setScope, SHARED_SCOPE } from './api/branch';
import type { SampleDto } from './api/samples';
import { dropAll, hold, listHeld } from './edits';
import { editorAnswer } from './editorAnswers';
import { errors } from './errors.svelte';
import { load, signedOut } from './session';

let shown: ReturnType<typeof mount> | undefined;
let access: Parameters<typeof editorAnswer>[1];
/** The sample as the leader has it, and what each save sent. */
let held: SampleDto;
let sent: SampleDto[];
/** What a save waits for before it is answered. */
let answered: Promise<void>;
/** A read waits for this, and then answers with the sample as it was when the read was asked. */
let arrived: Promise<void>;

const json = (answer: unknown, status = 200) => new Response(JSON.stringify(answer), { status });

beforeEach(async () => {
  setBranch('sample-editor-test');
  dropAll();
  access = { administrator: true, areas: {} };
  held = {
    id: 's1',
    name: 'orders',
    columns: [{ name: '_raw', type: 'str' }],
    rows: [{ values: ['one'] }, { values: ['two'] }],
  };
  sent = [];
  answered = Promise.resolve();
  arrived = Promise.resolve();
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string, init?: RequestInit) => {
      const { pathname } = new URL(input, 'http://localhost');
      if (pathname === '/api/areas/shared/tests') return json({ ok: true, tests: [], errors: [] });
      if (pathname !== '/api/areas/shared/samples/s1') return json(editorAnswer(pathname, access));
      if (init?.method === 'PUT') {
        const saved = JSON.parse(init.body as string) as SampleDto;
        sent.push(saved);
        await answered;
        held = saved;
        return json({ ok: true, errors: [], commit: `c${sent.length}` });
      }
      const read = json({ ok: true, errors: [], sample: held, commit: `c${sent.length}` });
      await arrived;
      return read;
    }),
  );
});

afterEach(async () => {
  if (shown) await unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
  dropAll();
  errors.entries.length = 0;
  signedOut();
  setScope(SHARED_SCOPE);
  location.hash = '';
  vi.unstubAllGlobals();
});

const input = (label: string) =>
  [...document.querySelectorAll<HTMLInputElement>('label')]
    .find((l) => l.textContent?.startsWith(label))
    ?.querySelector<HTMLInputElement>('input, textarea') as HTMLInputElement;
const button = (name: string) =>
  [...document.querySelectorAll('button')].find((b) => b.textContent?.trim() === name);
const ticks = () => document.querySelectorAll<HTMLInputElement>('td.tick input');

async function open() {
  await load();
  location.hash = '#/build/samples/s1';
  shown = mount(SampleEditor, { target: document.body, props: { id: 's1' } });
  await vi.waitFor(() => expect(ticks()).toHaveLength(2));
}
function type(label: string, text: string) {
  const at = input(label);
  at.value = text;
  at.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
}

describe('the sample editor', () => {
  it('saves what was pasted as records, and shows the sample as saved', async () => {
    await open();
    type('Add records', 'three');
    button('Save')!.click();
    await vi.waitFor(() => expect(button('Save')).toBeUndefined());
    expect(sent[0].rows.map((r) => r.values[0])).toEqual(['one', 'two', 'three']);
    expect(input('Add records').value).toBe('');
    expect(ticks()).toHaveLength(3);
  });

  it('keeps what was typed while a save was under way, unsaved', async () => {
    const save = Promise.withResolvers<void>();
    answered = save.promise;
    await open();
    type('Name', 'sent');
    button('Save')!.click();
    await vi.waitFor(() => expect(sent).toHaveLength(1));
    type('Name', 'typed since');
    save.resolve();
    await vi.waitFor(() => expect(button('Save')).toBeDefined());
    expect(input('Name').value).toBe('typed since');
    button('Discard')!.click();
    flushSync();
    expect(input('Name').value).toBe('sent');
  });

  it('keeps nothing of an edit whose save lands after the page is left', async () => {
    const save = Promise.withResolvers<void>();
    answered = save.promise;
    await open();
    type('Add records', 'three');
    button('Save')!.click();
    await vi.waitFor(() => expect(sent).toHaveLength(1));
    flushSync();
    await unmount(shown!);
    shown = undefined;
    expect(listHeld()).toHaveLength(1);
    save.resolve();
    await vi.waitFor(() => expect(listHeld()).toHaveLength(0));
  });

  it('leaves the same edit in another worker group alone', async () => {
    const save = Promise.withResolvers<void>();
    answered = save.promise;
    await open();
    type('Name', 'mine');
    button('Save')!.click();
    await vi.waitFor(() => expect(sent).toHaveLength(1));
    const [edit] = listHeld();
    await unmount(shown!);
    shown = undefined;
    setScope('payments');
    hold(edit.file, edit);
    save.resolve();
    await vi.waitFor(() => expect(held.name).toBe('mine'));
    await new Promise((settled) => setTimeout(settled));
    expect(listHeld().map((h) => h.scope)).toContain('payments');
    expect(vi.mocked(fetch).mock.lastCall![1]?.method).toBe('PUT');
  });

  it('keeps a later save on screen when the read after an earlier one arrives last', async () => {
    await open();
    const early = Promise.withResolvers<void>();
    arrived = early.promise;
    type('Name', 'first');
    button('Save')!.click();
    await vi.waitFor(() => expect(button('Save')).toBeUndefined());
    await vi.waitFor(() => expect(vi.mocked(fetch).mock.lastCall![1]?.method).not.toBe('PUT'));
    arrived = Promise.resolve();
    type('Name', 'second');
    button('Save')!.click();
    await vi.waitFor(() => expect(sent).toHaveLength(2));
    await vi.waitFor(() => expect(button('Save')).toBeUndefined());
    early.resolve();
    await new Promise((settled) => setTimeout(settled));
    flushSync();
    expect(input('Name').value).toBe('second');
  });

  it('asks before an edit goes over a column that was renamed since', async () => {
    await open();
    type('Name', 'mine');
    await unmount(shown!);
    held = { ...held, columns: [{ name: 'message', type: 'str' }] };
    await open();
    expect(document.body.textContent).toContain(
      'this sample changed while your edits were waiting',
    );
    expect(document.body.textContent).toContain('changes its records');
    expect(input('Name').value).toBe('orders');
  });

  it('holds Save back while the sample has no name or a paste does not read', async () => {
    held.columns = [{ name: 'total', type: 'i64' }];
    held.rows = [{ values: [1] }, { values: [2] }];
    await open();
    type('Name', ' ');
    expect(button('Save')!.disabled).toBe(true);
    type('Name', 'orders, again');
    expect(button('Save')!.disabled).toBe(false);
    type('Add records', 'not JSON');
    expect(button('Save')!.disabled).toBe(true);
  });

  it('lets a viewer search the records and change none', async () => {
    access = { administrator: false, areas: { shared: 'viewer' } };
    await open();
    const locked = (el: Element) => el.matches(':disabled') || !!el.closest('fieldset[disabled]');
    for (const el of [
      input('Name'),
      input('Add records'),
      document.querySelector('td.end button')!,
    ])
      expect(locked(el)).toBe(true);
    expect(locked(document.querySelector('[aria-label="Search records"]')!)).toBe(false);
    document.querySelector<HTMLElement>('td.mono:not(.num)')!.click();
    flushSync();
    expect(document.querySelector('tr.open')).toBeNull();
  });
});
