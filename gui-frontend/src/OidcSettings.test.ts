import { describe, expect, it } from 'vitest';
import { keepsStoredSecret, missingForSignIn } from './OidcSettings.svelte';

describe('missingForSignIn', () => {
  const complete = {
    issuer: 'https://example.okta.com',
    clientId: 'smeltr',
    secretHeld: true,
  };

  it('lacks nothing when every part is there', () => {
    expect(missingForSignIn(complete)).toEqual([]);
  });

  it('names each missing part, in the order the form shows them', () => {
    expect(missingForSignIn({ issuer: ' ', clientId: '', secretHeld: false })).toEqual([
      'issuer URL',
      'client ID',
      'client secret',
    ]);
  });

  it('needs a secret, new or stored', () => {
    expect(missingForSignIn({ ...complete, secretHeld: false })).toEqual(['client secret']);
  });
});

describe('keepsStoredSecret', () => {
  const stored = { clientSecretSet: true, issuer: 'https://idp', clientId: 'smeltr' };

  it('keeps it while the issuer and client id stay the same', () => {
    expect(keepsStoredSecret(stored, ' https://idp ', 'smeltr')).toBe(true);
  });

  it('forgets it when either changes, as the leader does', () => {
    expect(keepsStoredSecret(stored, 'https://other', 'smeltr')).toBe(false);
    expect(keepsStoredSecret(stored, 'https://idp', 'other')).toBe(false);
  });

  it('has nothing to keep when none is stored', () => {
    expect(keepsStoredSecret({ ...stored, clientSecretSet: false }, 'https://idp', 'smeltr')).toBe(
      false,
    );
  });
});
