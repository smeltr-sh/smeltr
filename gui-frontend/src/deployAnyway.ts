import { ask } from './Confirm.svelte';
import type { BranchMutationResult } from './api';

/** Runs `deploy`. When it answers that a group does not load what it deploys,
 * or that groups read one consumer group from different starts at what it deploys, asks
 * twice -- which groups, and what their workers will do -- then runs it again
 * with `confirm`. Returns `null` when the person declines; that answers the
 * question, so it is not shown as an error. `what` names what deploys. */
export async function deployAsking(
  what: string,
  deploy: (confirm: boolean) => Promise<BranchMutationResult>,
): Promise<BranchMutationResult | null> {
  const res = await deploy(false);
  const broken = (!res.ok && res.doesNotLoad) || [];
  const clashes = (!res.ok && res.startClashes) || [];
  if (!broken.length && !clashes.length) return res;
  const groups = (list: { group: string }[]) => [...new Set(list.map((b) => b.group))].join(', ');
  const found = [];
  const then = [];
  if (broken.length) {
    found.push(
      `At ${what}, ${broken.length === 1 ? 'this group does' : 'these groups do'} not load: ${broken.map((b) => `${b.group}: ${b.why}`).join('; ')}.`,
    );
    then.push(
      `The workers in ${groups(broken)} will refuse ${what} and keep running what they run now.`,
    );
  }
  if (clashes.length) {
    found.push(`At ${what}: ${clashes.map((c) => c.why).join(' ')}`);
    then.push(
      `The workers of the groups that share the consumer group will run ${what}. Each deploy of either group moves the partitions they share to its own start, away from the other's.`,
    );
  }
  then.push(
    broken.length
      ? 'Fix it on a branch and deploy that to move them.'
      : 'Give the sources the same start, or separate consumer groups, on a branch, and deploy that.',
  );
  const first = await ask({
    title: broken.length ? 'does not load' : 'different starts',
    body: found.join(' '),
    action: 'Continue',
    danger: true,
  });
  if (!first) return null;
  const anyway = await ask({
    title: 'deploy anyway',
    body: then.join(' '),
    action: 'Deploy anyway',
    danger: true,
  });
  return anyway ? deploy(true) : null;
}
