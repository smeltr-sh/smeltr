// Secrets and certificates.
//
// A secret is a name with a declared custody. Nothing here carries a value:
// there is no route that returns one, and `verify` is how an admin checks
// one without being shown it.

import type { Weight } from '../errors.svelte';
import {
  currentBranch,
  MAIN_BRANCH,
  needsBranch,
  noBranchChosen,
  SAVED_EVENT,
  startBranch,
} from './branch';
import { apiJson, json, readJson, type ApiError } from './client';
import type { AdminActionResult } from './fleet';

/** One stored value. */
export type SecretVersionDto = {
  version: number;
  setAt: number;
  /** Whether the leader can hand this value out. `false` is a credential
   * the fleet cannot obtain, so what names it does not open, as with an
   * unset variable. */
  usable: boolean;
  /** What the value is shaped as, read from it when stored (`store::SecretFormat`). Missing for one stored before
   * the leader read it. */
  format?: SecretFormat;
};

/** What a stored value is shaped as, which decides the fields it can fill. */
export type SecretFormat = 'text' | 'private-key' | 'service-account-key';

/** One catalog row. */
export type SecretDto = {
  name: string;
  custody: 'worker-local' | 'leader-stored';
  description: string;
  /** Every version still held, oldest first. Empty for worker-local
   * custody, whose value the leader never had. */
  versions: SecretVersionDto[];
  /** The version each deployed group's bundle quotes. Empty means nothing
   * running names it -- which is what says a value just stored has not
   * reached the fleet. */
  deployed: [string, number][];
};

/** The newest version held, which is what a reference written today quotes. */
export const currentVersion = (s: { versions: SecretVersionDto[] }): SecretVersionDto | undefined =>
  s.versions.at(-1);

export async function listSecrets(weight: Weight = 'bar'): Promise<SecretDto[]> {
  return (await readJson<{ secrets: SecretDto[] }>('/api/secrets', weight)).secrets;
}

/** `value` is required for leader-stored custody and refused for
 * worker-local, whose value is never the leader's to hold. */
export function createSecret(
  name: string,
  custody: SecretDto['custody'],
  description: string,
  value?: string,
): Promise<AdminActionResult> {
  return apiJson(
    '/api/secrets',
    json('POST', { name, custody, description, ...(value === undefined ? {} : { value }) }),
  );
}

/** Stores a value as a new version, keeping the ones still in use. It is
 * staged, not live: what deploys it is a bundle quoting that version. */
export function storeSecretValue(name: string, value: string): Promise<AdminActionResult> {
  return apiJson(`/api/secrets/${encodeURIComponent(name)}/versions`, json('POST', { value }));
}

/** What a rotation's second half is: a change, drafted on `branch`, pointing
 * every reference to this secret at `version`. Any version the leader holds,
 * so naming an older one is a credential rollback. */
export type PointSecretResult = {
  ok: boolean;
  errors: ApiError[];
  commit: string | null;
  files: string[];
  groups: string[];
  references: number;
  openedChange: boolean;
};

export async function pointSecretAt(
  name: string,
  version: number,
  branch: string,
): Promise<PointSecretResult> {
  const result = await apiJson<PointSecretResult>(
    `/api/secrets/${encodeURIComponent(name)}/references`,
    json('POST', { version, branch }),
  );
  // A config write like any other -- it drafts or advances a change -- but it goes through
  // apiJson rather than configWrite, since it takes its branch in the body and carries no base
  // commit for the leader to check. That must not also cost it the one other
  // thing a write's response does: telling the review bar a change just moved.
  if (result.ok && result.commit && typeof window !== 'undefined') {
    window.dispatchEvent(new CustomEvent(SAVED_EVENT));
  }
  return result;
}

/** Points every reference to `name` at `version`, on the branch already
 * being edited -- asking for one first if that is `main` (W1) and something
 * names it. What an admin storing a new value triggers, so neither the
 * version nor the branch is theirs to pick. */
export async function pointSecretNow(name: string, version: number): Promise<PointSecretResult> {
  if (needsBranch(currentBranch(), 'PUT')) {
    // Asked on main, the leader writes nothing, and refuses only when there is
    // something to move: a value nothing names needs no branch.
    const onMain = await pointSecretAt(name, version, MAIN_BRANCH);
    if (onMain.ok) return onMain;
    if (!(await startBranch(`secret-${name}`))) {
      return {
        ...noBranchChosen<PointSecretResult>(),
        commit: null,
        files: [],
        groups: [],
        references: 0,
        openedChange: false,
      };
    }
  }
  return pointSecretAt(name, version, currentBranch());
}

/** Refused while a deployed bundle names it: the value is gone afterward,
 * and those workers could not get it back. */
export function deleteSecret(name: string): Promise<AdminActionResult> {
  return apiJson(`/api/secrets/${encodeURIComponent(name)}`, { method: 'DELETE' });
}

/** One certificate in the list: a chain and its private key, kept like a leader-stored secret. */
export type CertificateDto = {
  name: string;
  description: string;
  /** Every version still held, oldest first. */
  versions: SecretVersionDto[];
  /** The newest version's chain, leaf first. Empty where this leader cannot open it. */
  chain: DescribedCertificate[];
  /** Whether the leader serves a copy of it. */
  served: boolean;
  /** Whether the newest version can be served, which a receiver and the leader do. */
  forServers: boolean;
  /** Whether the newest version can be presented by a connector connecting out. */
  forClients: boolean;
  /** Whether the newest version can be presented by a Kafka connector, whose TLS cannot sign with an ML-DSA key. */
  forKafka: boolean;
  /** Whether the newest version's key may sign, which IAM Roles Anywhere requires. */
  forSigning: boolean;
  /** How this leader keeps it up to date, where it renews it. */
  kept?: 'issued' | 'acme';
};

export async function listCertificates(weight: Weight = 'bar'): Promise<CertificateDto[]> {
  return (await readJson<{ certificates: CertificateDto[] }>('/api/certificates', weight))
    .certificates;
}

/** `certificate` is PEM, leaf first, ending with its root for a private authority; `privateKey` is its PEM key. */
export function createCertificate(
  name: string,
  description: string,
  certificate: string,
  privateKey: string,
): Promise<AdminActionResult> {
  return apiJson(
    '/api/certificates',
    json('POST', { kind: 'supplied', name, description, certificate, privateKey }),
  );
}

/** The type of a key this leader makes (`leader::tls::KeyType`). */
export type KeyType = 'p384' | 'p256' | 'rsa3072' | 'mldsa87';
/** The type the leader makes when none is chosen (`KeyType::default`). */
export const DEFAULT_KEY_TYPE: KeyType = 'p384';

/** Has this leader issue a certificate for `names` under its own authority, with a key of `keyType` at every
 * version. */
export function issueCertificate(
  name: string,
  description: string,
  names: string[],
  validityDays: number,
  keyType: KeyType,
): Promise<AdminActionResult> {
  return apiJson(
    '/api/certificates',
    json('POST', { kind: 'issued', name, description, names, validityDays, keyType }),
  );
}

/** The lifetimes offered for a certificate this leader issues. Each renewal lasts the same. */
export const ISSUED_VALIDITY_DAYS = [90, 365, 2 * 365, 3 * 365] as const;

/** Stores a new version, which the leader serves too where it serves this certificate. */
export function replaceCertificate(
  name: string,
  certificate: string,
  privateKey: string,
): Promise<AdminActionResult> {
  return apiJson(
    `/api/certificates/${encodeURIComponent(name)}`,
    json('PUT', { certificate, privateKey }),
  );
}

/** Whether a candidate is the stored value -- what answers "does this still
 * need rotating" without the value reaching the browser. Bounded to a few
 * attempts a minute per secret, and every attempt is logged by the leader. */
export function verifySecret(
  name: string,
  version: number,
  candidate: string,
): Promise<{ matches: boolean }> {
  return apiJson(
    `/api/secrets/${encodeURIComponent(name)}/verify`,
    json('POST', { version, candidate }),
  );
}

/** Where the secrets encryption key stands (`EncryptionKeyOut`). `missing` and
 * `mismatched` refuse every stored secret until the key is restored or
 * regenerated. */
export interface EncryptionKeyDto {
  state: 'absent' | 'held' | 'missing' | 'mismatched';
  /** Absent where there is no key file. */
  keyId: string | null;
  path: string;
  /** Each value whose newest copy the key cannot open: what to enter again. */
  unopenable: { kind: 'secret' | 'certificate' | 'setting'; name: string; label: string }[];
}

export function getEncryptionKey(): Promise<EncryptionKeyDto> {
  return readJson('/api/settings/encryption-key');
}

/** Writes a new key in place of a missing or mismatched one. */
export function regenerateEncryptionKey(): Promise<
  { ok: boolean; errors: ApiError[] } & Partial<EncryptionKeyDto>
> {
  return apiJson('/api/settings/encryption-key/regenerate', { method: 'POST' });
}

/** What one certificate says about itself. Epoch milliseconds, like every
 * other time the leader sends. */
export interface DescribedCertificate {
  subject: string;
  /** SHA-256 over its DER, lowercase hex. [`shownFingerprint`] is how a person reads it. */
  fingerprint: string;
  names: string[];
  notBeforeMillis: number;
  notAfterMillis: number;
}
