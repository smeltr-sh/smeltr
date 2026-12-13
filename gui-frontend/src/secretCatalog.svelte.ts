/**
 * The secret catalog every credential picker on screen offers (`SecretRefInput`). Read when the first picker mounts
 * after none were, so a page shows the catalog as it is when opened, and read again when a picker adds a secret.
 * The leader lists it to an editor somewhere; to anyone else it stays empty.
 */

import { holdsSomewhere } from './access';
import { listSecrets, type SecretDto } from './api';

let listed = $state.raw<SecretDto[]>([]);
let pickers = 0;
/** The newest read, so an older one answering late does not replace it. */
let reads = 0;

export const secretCatalog = (): SecretDto[] => listed;

/** Reads the catalog again. A failure keeps the one shown: a variable can still be named. */
export async function readSecrets(): Promise<void> {
  if (!holdsSomewhere('editor')) return;
  const read = ++reads;
  const fresh = await listSecrets('quiet').catch(() => undefined);
  if (fresh && read === reads) listed = fresh;
}

/** Counts a picker as shown until the returned function is called: an `$effect`'s body and cleanup. */
export function showingSecrets(): () => void {
  if (pickers++ === 0) void readSecrets();
  return () => {
    pickers--;
  };
}
