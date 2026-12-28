import { beforeEach, describe, expect, it, vi } from 'vitest';

const errors = vi.hoisted(() => ({ reported: vi.fn() }));
vi.mock('./errors.svelte', () => errors);

const { Load } = await import('./load.svelte');

/** What a page reads of its load. */
const state = ({ loading, loadFailed, loaded }: InstanceType<typeof Load>) => ({
  loading,
  loadFailed,
  loaded,
});
const LOADING = { loading: true, loadFailed: false, loaded: false };
const LOADED = { loading: false, loadFailed: false, loaded: true };
const FAILED = { loading: false, loadFailed: true, loaded: false };

describe('Load', () => {
  beforeEach(() => errors.reported.mockClear());

  it('is loading before its first load and while one is under way, then loaded', async () => {
    const load = new Load();
    expect(state(load)).toEqual(LOADING);
    await load.run(async () => {});
    expect(state(load)).toEqual(LOADED);

    let finish = () => {};
    const again = load.run(() => new Promise<void>((resolve) => (finish = resolve)));
    expect(state(load)).toEqual(LOADING);
    finish();
    await again;
    expect(state(load)).toEqual(LOADED);
  });

  it('fails when the step throws, and reports what it threw', async () => {
    const load = new Load();
    const refused = new Error('refused');
    await load.run(async () => {
      throw refused;
    });
    expect(state(load)).toEqual(FAILED);
    expect(errors.reported).toHaveBeenCalledExactlyOnceWith(refused);
  });

  it('fails when the step answers false, and a later load that succeeds clears it', async () => {
    const load = new Load();
    await load.run(async () => false);
    expect(state(load)).toEqual(FAILED);
    expect(errors.reported).not.toHaveBeenCalled();
    await load.run(async () => true);
    expect(state(load)).toEqual(LOADED);
  });
});
