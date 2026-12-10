import { ask } from './Confirm.svelte';
import type { BranchMutationResult } from './api';

/** Runs `deploy`. When it answers that a group does not load what it deploys,
 * asks twice -- which groups, and what their workers will do -- then runs it
 * again with `confirm`. Returns `null` when the person declines; that answers
 * the question, so it is not shown as an error. `what` names what deploys. */
export async function deployAsking(
  what: string,
  deploy: (confirm: boolean) => Promise<BranchMutationResult>,
): Promise<BranchMutationResult | null> {
  const res = await deploy(false);
  const broken = res.ok ? undefined : res.doesNotLoad;
  if (!broken?.length) return res;
  const groups = broken.map((b) => b.group).join(', ');
  const first = await ask({
    title: 'does not load',
    body: `At ${what}, ${broken.length === 1 ? 'this group does' : 'these groups do'} not load: ${broken.map((b) => `${b.group}: ${b.why}`).join('; ')}.`,
    action: 'Continue',
    danger: true,
  });
  if (!first) return null;
  const anyway = await ask({
    title: 'deploy anyway',
    body: `The workers in ${groups} will refuse ${what} and keep running what they run now. Fix it on a branch and deploy that to move them.`,
    action: 'Deploy anyway',
    danger: true,
  });
  return anyway ? deploy(true) : null;
}
