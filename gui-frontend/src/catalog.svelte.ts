/**
 * The lists the leader keeps that pickers on screen offer: its secrets (`SecretRefInput`) and its certificates
 * (`CertificatePicker`). Each is read when the first of its pickers mounts after none were, so a page shows the list
 * as it is when opened, and read again when a picker adds to it. The leader lists each to a viewer somewhere; to
 * anyone else it is empty.
 */

import { holdsSomewhere } from './access';
import { listCertificates, listSecrets, type CertificateDto, type SecretDto } from './api';

export interface Catalog<T> {
  /** The list, `undefined` until the first read answers, so a name it does not hold is not shown as missing early. */
  listed(): T[] | undefined;
  /** Reads the list again. A failure keeps the one shown: a name can still be written. Someone who may not list it
   * is shown none, whoever was signed in before them in this tab. */
  read(): Promise<void>;
  /** Counts a picker as shown until the returned function is called: an `$effect`'s body and cleanup. */
  showing(): () => void;
}

function catalog<T>(list: () => Promise<T[]>): Catalog<T> {
  let listed = $state.raw<T[] | undefined>();
  let pickers = 0;
  /** The newest read, so an older one answering late does not replace it. */
  let reads = 0;
  async function read() {
    const at = ++reads;
    if (!holdsSomewhere('viewer')) {
      listed = [];
      return;
    }
    const fresh = await list().catch(() => undefined);
    if (fresh && at === reads) listed = fresh;
  }
  return {
    listed: () => listed,
    read,
    showing() {
      if (pickers++ === 0) void read();
      return () => {
        pickers--;
      };
    },
  };
}

export const secrets: Catalog<SecretDto> = catalog(() => listSecrets('quiet'));
export const certificates: Catalog<CertificateDto> = catalog(() => listCertificates('quiet'));
