import { ask } from './Confirm.svelte';
import type { BranchMutationResult } from './api';

/** Runs `deploy`. When it answers that a group has errors in what it
 * deploys, or that groups read one consumer group from different starts at what it deploys, asks
 * twice -- which groups, and what their workers will do -- then runs it again
 * with `confirm`. Returns `null` when the person declines; that answers the
 * question, so it is not shown as an error. `what` names what deploys. */
export async function deployAsking(
  what: string,
  deploy: (confirm: boolean) => Promise<BranchMutationResult>,
): Promise<BranchMutationResult | null> {
  const res = await deploy(false);
  const unloaded = (!res.ok && res.doesNotLoad) || [];
  const uncompiled = (!res.ok && res.doesNotCompile) || [];
  const broken = [...unloaded, ...uncompiled];
  const clashes = (!res.ok && res.startClashes) || [];
  if (!broken.length && !clashes.length) return res;
  const groups = (list: { group: string }[]) => [...new Set(list.map((b) => b.group))].join(', ');
  const found = [];
  const then = [];
  if (broken.length) {
    found.push(
      `At ${what}, ${broken.length === 1 ? 'this worker group has' : 'these worker groups have'} errors: ${broken.map((b) => `${b.group}: ${b.why}`).join('; ')}.`,
    );
  }
  if (unloaded.length) {
    then.push(
      `The workers in ${groups(unloaded)} cannot load ${what}. They will keep running what they run now.`,
    );
  }
  if (uncompiled.length) {
    then.push(
      `The workers in ${groups(uncompiled)} will run ${what}. The sources and destinations that the errors affect will stop until you deploy a fix.`,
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
      ? 'To avoid this, cancel and fix the errors on a branch.'
      : 'Give the sources the same start, or separate consumer groups, on a branch, and deploy that.',
  );
  const first = await ask({
    title: broken.length ? 'configuration errors' : 'different starts',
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
