import { ask } from './Confirm.svelte';
import type { BranchMutationResult } from './api';

/** Run `deploy`. Where a group does not load at what it deploys, ask twice --
 * which groups, and what their workers will do -- then run it again with
 * `confirm`. `null` when the person declines, which is the answer to the
 * refusal, so it is not shown again as an error. `what` names what deploys. */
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
