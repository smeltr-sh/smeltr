import { describe, expect, it, vi } from 'vitest';

const errors = vi.hoisted(() => ({ reported: vi.fn() }));
vi.mock('./errors.svelte', () => errors);

const { Baseline } = await import('./baseline.svelte');

type Saved = { name: string; port: number };

/** A form of two fields, saved with its name trimmed. */
function form() {
  const shown = $state({ name: '', port: 0 });
  const baseline = new Baseline<Saved>(
    (next) => Object.assign(shown, next),
    () => JSON.stringify({ name: shown.name.trim(), port: shown.port }),
  );
  return { shown, baseline };
}

describe('Baseline', () => {
  it('is unchanged until it differs from what was put on it, and Discard puts that back', () => {
    const { shown, baseline } = form();
    expect(baseline.isDirty).toBe(false);
    baseline.adopt({ name: 'a', port: 1 });
    expect(baseline.isDirty).toBe(false);
    shown.name = 'a ';
    expect(baseline.isDirty).toBe(false);
    shown.port = 2;
    expect(baseline.isDirty).toBe(true);
    baseline.discard();
    expect(shown).toEqual({ name: 'a', port: 1 });
    expect(baseline.isDirty).toBe(false);
  });

  it('takes what a save answers as the new saved value', () => {
    const { shown, baseline } = form();
    baseline.adopt({ name: 'a', port: 1 });
    shown.port = 2;
    baseline.adopt({ name: 'a', port: 2 });
    expect(baseline.isDirty).toBe(false);
    expect(baseline.value).toEqual({ name: 'a', port: 2 });
  });

  it('takes a save as saved without touching what is on the form', () => {
    const { shown, baseline } = form();
    baseline.adopt({ name: 'a', port: 1 });
    shown.port = 2;
    const sent = baseline.text;
    shown.port = 3;
    baseline.settled({ name: 'a', port: 2 }, sent);
    expect(shown.port).toBe(3);
    expect(baseline.value).toEqual({ name: 'a', port: 2 });
    expect(baseline.isDirty).toBe(true);
    shown.port = 2;
    expect(baseline.isDirty).toBe(false);
  });

  it('fails a load that answers nothing or throws, and is never changed then', async () => {
    const { shown, baseline } = form();
    await baseline.load(async () => null);
    expect([baseline.loadFailed, baseline.loading]).toEqual([true, false]);
    shown.port = 2;
    expect(baseline.isDirty).toBe(false);
    const thrown = new Error('down');
    await baseline.load(async () => {
      throw thrown;
    });
    expect(baseline.loadFailed).toBe(true);
    expect(errors.reported).toHaveBeenCalledWith(thrown);
    await baseline.load(async () => ({ name: 'b', port: 3 }));
    expect([baseline.loadFailed, baseline.isDirty, shown.name]).toEqual([false, false, 'b']);
  });
});
