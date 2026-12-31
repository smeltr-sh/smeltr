import { describe, expect, it, vi } from 'vitest';

import type { Question } from './Confirm.svelte';

const ask = vi.hoisted(() => vi.fn<(q: Question) => Promise<boolean | null>>());
vi.mock('./Confirm.svelte', () => ({ ask }));

import { deployAsking } from './deployAnyway';
import type { BranchMutationResult } from './api/changes';

const refused = {
  ok: false,
  errors: [],
  problems: [
    { group: 'west', why: 'no pipeline gone.', effect: 'west keeps.' },
    { group: 'east', why: 'no pipeline lost.', effect: 'east runs.' },
    { group: 'east', why: 'no source lost.', effect: 'east runs.' },
  ],
} as unknown as BranchMutationResult;
const done = { ok: true, errors: [] } as unknown as BranchMutationResult;

describe('deployAsking', () => {
  it('deploys without asking where nothing is wrong', async () => {
    ask.mockReset();
    const deploy = vi.fn(async () => done);
    expect(await deployAsking(deploy)).toBe(done);
    expect(deploy).toHaveBeenCalledExactlyOnceWith(false);
    expect(ask).not.toHaveBeenCalled();
  });

  it('asks what is wrong, then says once what each group does, then deploys with confirm', async () => {
    ask.mockReset().mockResolvedValue(true);
    const deploy = vi.fn(async (confirm: boolean) => (confirm ? done : refused));
    expect(await deployAsking(deploy)).toBe(done);
    expect(ask).toHaveBeenCalledTimes(2);
    expect(ask.mock.calls[0][0].body).toBe(
      'Worker group west: no pipeline gone. Worker group east: no pipeline lost. Worker group east: no source lost.',
    );
    expect(ask.mock.calls[1][0].body).toBe(
      'west keeps. east runs. To avoid this, cancel and fix the problems on a branch.',
    );
    expect(deploy.mock.calls.map((c) => c[0])).toEqual([false, true]);
  });

  it('deploys nothing when the person declines', async () => {
    ask.mockReset().mockResolvedValue(false);
    const deploy = vi.fn(async () => refused);
    expect(await deployAsking(deploy)).toBeNull();
    expect(deploy).toHaveBeenCalledExactlyOnceWith(false);
  });
});
