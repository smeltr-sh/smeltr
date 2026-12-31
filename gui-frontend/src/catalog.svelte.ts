/**
 * The lists the leader keeps that pickers on screen offer: its secrets (`SecretRefInput`) and its certificates
 * (`CertificatePicker`). Each list is read when one of its pickers mounts and no other is on screen, so a page shows
 * the list as it is when opened. It is read again when a picker adds to it.
 */

import { listCertificates, listSecrets, type CertificateDto, type SecretDto } from './api/secrets';
import { Latest } from './latest.svelte';

export interface Catalog<T> {
  /** The list, `undefined` until the first read answers, so a name it does not hold is not shown as missing early. */
  listed(): T[] | undefined;
  /** Reads the list again. A failure keeps the one shown: a name can still be written. */
  read(): Promise<void>;
  /** Counts a picker as shown until the returned function is called: an `$effect`'s body and cleanup. */
  showing(): () => void;
}

function catalog<T>(list: () => Promise<T[]>): Catalog<T> {
  let listed = $state.raw<T[] | undefined>();
  let pickers = 0;
  const reading = new Latest();
  function read() {
    return reading.ask(list, (fresh) => (listed = fresh));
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
