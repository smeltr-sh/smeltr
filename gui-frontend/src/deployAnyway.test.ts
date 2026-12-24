import { describe, expect, it, vi } from 'vitest';

import type { Question } from './Confirm.svelte';

const ask = vi.hoisted(() => vi.fn<(q: Question) => Promise<boolean | null>>());
vi.mock('./Confirm.svelte', () => ({ ask }));

import { deployAsking } from './deployAnyway';
import type { BranchMutationResult } from './api';

const refused = {
  ok: false,
  errors: [],
  doesNotLoad: [{ group: 'west', why: 'no pipeline gone' }],
} as unknown as BranchMutationResult;
const done = { ok: true, errors: [] } as unknown as BranchMutationResult;

describe('deployAsking', () => {
  it('deploys without asking where every group loads', async () => {
    ask.mockReset();
    const deploy = vi.fn(async () => done);
    expect(await deployAsking('abc', deploy)).toBe(done);
    expect(deploy).toHaveBeenCalledExactlyOnceWith(false);
    expect(ask).not.toHaveBeenCalled();
  });

  it('asks twice where a group does not load, then deploys with confirm', async () => {
    ask.mockReset().mockResolvedValue(true);
    const deploy = vi.fn(async (confirm: boolean) => (confirm ? done : refused));
    expect(await deployAsking('abc', deploy)).toBe(done);
    expect(ask).toHaveBeenCalledTimes(2);
    expect(ask.mock.calls[0][0].body).toContain('west: no pipeline gone');
    expect(ask.mock.calls[1][0].body).toContain('west cannot load abc');
    expect(deploy.mock.calls.map((c) => c[0])).toEqual([false, true]);
  });

  it('says what stops where a group loads with errors', async () => {
    ask.mockReset().mockResolvedValue(true);
    const errors = {
      ok: false,
      errors: [],
      doesNotCompile: [{ group: 'west', why: 'pipeline p, step s: nope' }],
    } as unknown as BranchMutationResult;
    const deploy = vi.fn(async (confirm: boolean) => (confirm ? done : errors));
    expect(await deployAsking('abc', deploy)).toBe(done);
    expect(ask.mock.calls[0][0].body).toContain('west: pipeline p, step s: nope');
    expect(ask.mock.calls[1][0].body).toContain('west will run abc');
    expect(ask.mock.calls[1][0].body).not.toContain('keep running');
  });

  it('asks about a start clash in its own words, then deploys with confirm', async () => {
    ask.mockReset().mockResolvedValue(true);
    const clash = {
      ok: false,
      errors: [],
      startClashes: [
        { group: 'west', why: 'Sources share consumer group "g" but have different starts.' },
      ],
    } as unknown as BranchMutationResult;
    const deploy = vi.fn(async (confirm: boolean) => (confirm ? done : clash));
    expect(await deployAsking('abc', deploy)).toBe(done);
    expect(ask.mock.calls[0][0].title).toBe('different starts');
    expect(ask.mock.calls[1][0].body).toContain(
      'The workers of the groups that share the consumer group will run abc',
    );
    expect(ask.mock.calls[1][0].body).not.toContain('errors');
  });

  it('deploys nothing when the person declines', async () => {
    ask.mockReset().mockResolvedValue(false);
    const deploy = vi.fn(async () => refused);
    expect(await deployAsking('abc', deploy)).toBeNull();
    expect(deploy).toHaveBeenCalledExactlyOnceWith(false);
  });
});
