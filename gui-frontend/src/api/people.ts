// Accounts, roles and keys.

import { bareError, errors, type Weight } from '../errors.svelte';
import { csrf, recheck, signedOut, type AccessDto, type AccessLevel } from '../session';
import { answered, apiJson, failed, gzipped, json, readJson, type ApiError } from './client';

// -- accounts ---------------------------------------------------------------
//
// The roster and what an administrator does to it (`api/accounts.rs`). Every
// mutation but a rename re-asks for the acting administrator's own password:
// a session alone is not enough to create an administrator or end somebody's
// access, which is what stands between a walked-away-from browser and either.

/** An account as the roster shows it. No verifier, no password state beyond
 * whether one must be changed, and never a key. */
export interface AccountDto {
  id: string;
  username?: string;
  displayName: string;
  enabled: boolean;
  /** How the account signs in: `local` (a password), `oidc` (the provider) or `key`. */
  authSource: 'local' | 'oidc' | 'key';
  /** What the provider last called an OIDC account: its email, else its preferred username. */
  providerLogin?: string;
  createdAt: number;
  updatedAt: number;
  /** The roles this account holds: those an OIDC account's provider groups give, or the roles a
   * local or key account was given. */
  roles: string[];
  /** Every group the provider named at the last sign-in or refresh, exactly as named. Empty for any other account. */
  groups: string[];
  access: AccessDto;
  /** A key account's keys in force. Absent for any other account. */
  keys?: KeyDto[];
}

/** A generated password, shown once and never retrievable. */
export interface TemporaryPasswordDto {
  userId: string;
  username: string;
  temporaryPassword: string;
}

/** What a refused account call answers, so a form can say why rather than
 * that something went wrong. */
export type AccountRefusal = { status: number; error: string };

/** Every account, however it signs in, oldest first. */
export async function listAccounts(): Promise<AccountDto[]> {
  return (await readJson<{ accounts: AccountDto[] }>('/api/accounts')).accounts;
}

/** `POST`, `PATCH` and the two actions all answer the envelope, whose first error the
 * form shows as it is on a refusal. */
export async function accountCall<T>(
  url: string,
  init: RequestInit,
  weight: Weight = 'bar',
): Promise<T | AccountRefusal> {
  const headers = new Headers(init.headers);
  const token = csrf();
  if (token !== null) headers.set('x-smeltr-csrf', token);
  headers.set('content-type', 'application/json');

  const call = errors.call(init.method ?? 'GET', url, weight);
  let res: Response;
  try {
    res = await fetch(url, { ...init, headers, body: await gzipped(init.body, headers) });
  } catch (e) {
    throw failed(call, e);
  }
  if (res.status === 401) {
    signedOut();
    return { status: 401, error: 'your session ended -- sign in again' };
  }
  if (res.status === 403) void recheck();
  const body = (await res.json().catch(() => ({}))) as { errors?: ApiError[] };
  if (!res.ok) {
    const error = body.errors?.[0]?.message || 'that did not work';
    errors.report(call, [bareError(error)]);
    return { status: res.status, error };
  }
  // A setting the leader read and would not take answers as a refusal of its own.
  answered(call, body);
  return body as T;
}

/** A local account holding the roles given, answered with the temporary password to hand over. */
export function createLocalAccount(
  username: string,
  displayName: string,
  roles: string[],
): Promise<TemporaryPasswordDto | AccountRefusal> {
  return accountCall(
    '/api/accounts',
    json('POST', { authSource: 'local', username, displayName, roles }),
  );
}

/** An enabled key account holding no key yet. */
export function createKeyAccount(
  displayName: string,
  roles: string[],
): Promise<AccountDto | AccountRefusal> {
  return accountCall('/api/accounts', json('POST', { authSource: 'key', displayName, roles }));
}

/** One change to an account. Roles are only for a local or key account. */
export type AccountChange = { displayName: string } | { enabled: boolean } | { roles: string[] };

export function changeAccount(
  id: string,
  change: AccountChange,
): Promise<AccountDto | AccountRefusal> {
  return accountCall(`/api/accounts/${encodeURIComponent(id)}`, json('PATCH', change));
}

export function resetAccountPassword(id: string): Promise<TemporaryPasswordDto | AccountRefusal> {
  return accountCall(`/api/accounts/${encodeURIComponent(id)}/reset-password`, {
    method: 'POST',
  });
}

/** `ended` is the wire field: how many sessions this ended. */
export function revokeAccountSessions(id: string): Promise<{ ended: number } | AccountRefusal> {
  return accountCall(`/api/accounts/${encodeURIComponent(id)}/revoke-sessions`, {
    method: 'POST',
  });
}

/** Delete a disabled account for good. Its username and provider identity are free afterwards. */
export function deleteAccount(id: string): Promise<object | AccountRefusal> {
  return accountCall(`/api/accounts/${encodeURIComponent(id)}`, { method: 'DELETE' });
}

// -- roles --------------------------------------------------------------------
//
// A role is what holding it gives, and the provider groups that give it (`api/roles.rs`).
// Administrators only, like the roster.

export interface RoleDto {
  name: string;
  /** The administrator role, which holds everything, gives no level in an area, and is never removed. */
  builtIn: boolean;
  /** The provider groups that give it, exactly as the groups claim names them. */
  groups: string[];
  /** Empty for the administrator role, which holds every area. */
  areas: Record<string, AccessLevel>;
}

/** Every role, sorted by name. */
export async function listRoles(): Promise<RoleDto[]> {
  return (await readJson<{ roles: RoleDto[] }>('/api/roles')).roles;
}

/** Creates the role or replaces its groups and what it gives. */
export function putRole(
  name: string,
  groups: string[],
  areas: Record<string, AccessLevel>,
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(`/api/roles/${encodeURIComponent(name)}`, json('PUT', { groups, areas }), 'quiet');
}

export function deleteRole(name: string): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(`/api/roles/${encodeURIComponent(name)}`, { method: 'DELETE' }, 'quiet');
}

// -- keys ---------------------------------------------------------------------
//
// A key account is an account a script calls the API as, with one of its keys (`api/key_accounts.rs`).
// Administrators only, like the roster.

/** A key not revoked, expired or not. Never the key itself, which only `createKey` answers. */
export interface KeyDto {
  id: string;
  label: string;
  createdAt: number;
  /** Null for a key that never expires. */
  expiresAt: number | null;
  /** To the minute; null for a key never used. */
  lastUsedAt: number | null;
}

/** A key just made: the one answer that carries it. */
export interface CreatedKeyDto {
  id: string;
  label: string;
  createdAt: number;
  expiresAt: number | null;
  key: string;
}

/** How long a key lasts unless whoever makes it says otherwise. The leader's default is the same. */
export const DEFAULT_KEY_DAYS = 90;

/** `expiresInDays` null makes a key that never expires. */
export function createKey(
  id: string,
  label: string,
  expiresInDays: number | null,
): Promise<CreatedKeyDto | AccountRefusal> {
  return accountCall(
    `/api/accounts/${encodeURIComponent(id)}/keys`,
    json('POST', { label, expiresInDays }),
  );
}

export function revokeKey(id: string, key: string): Promise<object | AccountRefusal> {
  return accountCall(`/api/accounts/${encodeURIComponent(id)}/keys/${encodeURIComponent(key)}`, {
    method: 'DELETE',
  });
}
