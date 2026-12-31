import { ask } from './Confirm.svelte';
import type { BranchMutationResult } from './api/changes';

/** Runs `deploy`. When it answers what is wrong with what it deploys, asks
 * twice -- what is wrong, and what the workers will do -- then runs it again
 * with `confirm`. Returns `null` when the person declines; that answers the
 * question, so it is not shown as an error. */
export async function deployAsking(
  deploy: (confirm: boolean) => Promise<BranchMutationResult>,
): Promise<BranchMutationResult | null> {
  const res = await deploy(false);
  if (res.ok || !res.problems) return res;
  const first = await ask({
    title: 'problems found',
    body: res.problems.map((p) => `Worker group ${p.group}: ${p.why}`).join(' '),
    action: 'Continue',
    danger: true,
  });
  if (!first) return null;
  const effects = new Set(res.problems.map((p) => p.effect));
  const anyway = await ask({
    title: 'deploy anyway',
    body: [...effects, 'To avoid this, cancel and fix the problems on a branch.'].join(' '),
    action: 'Deploy anyway',
    danger: true,
  });
  return anyway ? deploy(true) : null;
}
