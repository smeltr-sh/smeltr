import { describe, expect, it } from 'vitest';
import {
  batchedFormat,
  headerRefusal,
  headerValueRefusal,
  type HttpApiSource,
  onLoopback,
  setBatched,
  setSingle,
  tlsRefusal,
  urlProblem,
  urlWarning,
  type HttpDestination,
} from './http';

const http = (over: Partial<HttpDestination> = {}): HttpDestination => ({
  id: 'h',
  type: 'http',
  url: 'http://collector.internal/ingest',
  ...over,
});

const api = (over: Partial<HttpApiSource> = {}): HttpApiSource => ({
  id: 'a',
  type: 'httpApi',
  url: 'https://api.example.com/events',
  ...over,
});

describe('an HTTP API source’s header row', () => {
  it('refuses what its client sets itself, and takes what a destination owns', () => {
    for (const name of ['Host', 'content-length', 'Transfer-Encoding'])
      expect(headerRefusal(name, api())).toBe('smeltr sets this header itself');
    expect(headerRefusal('Content-Type', api())).toBeUndefined();
  });

  it('refuses Authorization while it signs in as an app, and takes it when it does not', () => {
    expect(headerRefusal('Authorization', api())).toBeUndefined();
    expect(headerRefusal('authorization', api({ clientId: 'c', clientSecret: 'S' }))).toBe(
      'the app sign-in sends its token in this header; remove this one or the sign-in',
    );
    expect(headerRefusal('Authorization', api({ clientId: 'c', privateKey: 'K' }))).toBe(
      'the app sign-in sends its token in this header; remove this one or the sign-in',
    );
  });

  it('refuses Authorization beside any part of an app sign-in, as the save does', () => {
    for (const part of [
      { tokenUrl: 'https://idp/token' },
      { issuer: 'https://idp' },
      { scope: 'read' },
    ])
      expect(headerRefusal('Authorization', api(part))).toBe(
        'the app sign-in sends its token in this header; remove this one or the sign-in',
      );
  });
});

describe('a header row', () => {
  it('takes an ordinary header in either table', () => {
    expect(headerRefusal('X-Source', {})).toBeUndefined();
    expect(headerRefusal('Authorization', {})).toBeUndefined();
    expect(headerRefusal('X-Api-Key', {})).toBeUndefined();
    expect(headerRefusal('', {})).toBeUndefined();
  });

  it('refuses a header smeltr sets itself, in any case', () => {
    for (const name of [
      'Content-Type',
      'content-encoding',
      'CONTENT-LENGTH',
      'Transfer-Encoding',
      'Host',
      'Cookie',
    ])
      expect(headerRefusal(name, {})).toMatch(/smeltr sets/);
  });

  it('refuses the remote_write version header on a prometheus destination only', () => {
    const name = 'X-Prometheus-Remote-Write-Version';
    expect(headerRefusal(name, { type: 'prometheus' })).toMatch(/smeltr sets/);
    expect(headerRefusal(name, { type: 'http' })).toBeUndefined();
  });

  it('refuses a name that is not an HTTP token', () => {
    expect(headerRefusal('X Source', {})).toMatch(/not a header name/);
    expect(headerRefusal('X-Source:', {})).toMatch(/not a header name/);
    expect(headerRefusal("X-!#$%&'*+.^_`|~1", {})).toBeUndefined();
  });

  it('refuses one header set twice, across the tables or within one, whatever its case', () => {
    const across = { headers: { 'x-tenant': 'a' }, credentials: { 'X-Tenant': 'T' } };
    expect(headerRefusal('X-Tenant', across)).toMatch(/set twice/);
    expect(headerRefusal('x-tenant', across)).toMatch(/set twice/);
    const within = { headers: { 'X-Source': 'a', 'x-source': 'b' } };
    expect(headerRefusal('X-Source', within)).toMatch(/set twice/);
    expect(headerRefusal('X-Source', { headers: { 'X-Source': 'a' } })).toBeUndefined();
  });

  it('refuses a value holding a line break or control character, and takes a tab', () => {
    expect(headerValueRefusal('a\r\nX-Evil: 1')).toMatch(/line break/);
    expect(headerValueRefusal('a\u0000')).toMatch(/control/);
    expect(headerValueRefusal('a\u0085')).toMatch(/control/);
    expect(headerValueRefusal('a\tb')).toBeUndefined();
    expect(headerValueRefusal('plain value')).toBeUndefined();
  });
});

describe('the URL', () => {
  it('names this host by localhost or a loopback address', () => {
    expect(onLoopback('http://localhost:8080/x')).toBe(true);
    expect(onLoopback('http://127.0.0.1/')).toBe(true);
    expect(onLoopback('http://[::1]:9000')).toBe(true);
    expect(onLoopback('http://user@LOCALHOST')).toBe(true);
    expect(onLoopback('http://collector.internal')).toBe(false);
    expect(onLoopback('http://localhost.evil.com')).toBe(false);
  });

  it('warns about credentials over plain HTTP off this host, and saves them', () => {
    expect(tlsRefusal('http://collector.internal', {})).toBeUndefined();
    expect(urlWarning('http://collector.internal', true)).toMatch(/unencrypted/);
    expect(urlWarning('http://collector.internal', false)).toBeUndefined();
    expect(urlWarning('http://localhost:8080', true)).toBeUndefined();
    expect(urlWarning('HTTPS://collector.internal', true)).toBeUndefined();
  });

  it('recommends Basic auth for a user and password in the URL', () => {
    expect(urlWarning('https://me:pw@collector.internal', false)).toMatch(/^Put the user/);
    expect(urlWarning('http://me@collector.internal/a@b', false)).toMatch(
      /unencrypted.*Basic auth/,
    );
    expect(urlWarning('http://me:pw@localhost', false)).not.toMatch(/unencrypted/);
    expect(urlWarning('https://collector.internal/a@b', false)).toBeUndefined();
  });

  it('refuses TLS settings on plain HTTP, even on this host', () => {
    expect(tlsRefusal('http://localhost', { certificate: 'acme' })).toMatch(/certificate/);
    expect(tlsRefusal('http://localhost', { trustPublic: false })).toMatch(/certificate/);
    expect(tlsRefusal('https://x', { certificate: 'acme' })).toBeUndefined();
  });

  it('leaves whether the address is a URL to the save', () => {
    expect(tlsRefusal('collector.internal/ingest', { certificate: 'acme' })).toBeUndefined();
    expect(tlsRefusal('ftp://collector.internal', { certificate: 'acme' })).toBeUndefined();
  });
});

describe('the batched and single choices', () => {
  it('reads body and format as one batched choice', () => {
    expect(batchedFormat(http())).toBe('ndjson');
    expect(batchedFormat(http({ body: 'jsonArray' }))).toBe('jsonArray');
    expect(batchedFormat(http({ format: 'text', field: 'msg' }))).toBe('text');
  });

  it('writes a batched choice as body and format, leaving out defaults', () => {
    const h = http({ format: 'text', field: 'msg' });
    setBatched(h, 'jsonArray');
    expect(h).toEqual(http({ body: 'jsonArray' }));
    setBatched(h, 'text');
    expect(h).toEqual(http({ format: 'text' }));
  });

  it('keeps bytes when a single destination is batched, as base64 lines', () => {
    const h = http({ body: 'single', format: 'bytes', field: 'payload' });
    setSingle(h, false);
    expect(h).toEqual(http({ format: 'bytes', field: 'payload' }));
    expect(batchedFormat(h)).toBe('bytes');
    setSingle(h, true);
    expect(h).toEqual(http({ body: 'single', format: 'bytes', field: 'payload' }));
  });

  it('batches text as lines or a JSON array, keeping its field', () => {
    const h = http({ format: 'text', field: 'msg' });
    setBatched(h, 'textArray');
    expect(h).toEqual(http({ body: 'jsonArray', format: 'text', field: 'msg' }));
    expect(batchedFormat(h)).toBe('textArray');
    setBatched(h, 'text');
    expect(h).toEqual(http({ format: 'text', field: 'msg' }));
    setBatched(h, 'bytesArray');
    expect(h).toEqual(http({ body: 'jsonArray', format: 'bytes' }));
  });

  it('keeps newlines only while text goes as lines', () => {
    const lines = () => http({ format: 'text', newlines: 'refuse' });
    const h = lines();
    setBatched(h, 'text');
    expect(h).toEqual(lines());
    setBatched(h, 'textArray');
    expect(h).toEqual(http({ body: 'jsonArray', format: 'text' }));
    const single = lines();
    setSingle(single, true);
    expect(single).toEqual(http({ body: 'single', format: 'text' }));
  });

  it('batches bytes as base64 lines or a JSON array, keeping their field', () => {
    const h = http({ format: 'bytes', field: 'payload' });
    setBatched(h, 'bytesArray');
    expect(h).toEqual(http({ body: 'jsonArray', format: 'bytes', field: 'payload' }));
    expect(batchedFormat(h)).toBe('bytesArray');
    setBatched(h, 'text');
    expect(h).toEqual(http({ format: 'text' }));
  });
});

describe('urlProblem', () => {
  it('takes what the leader takes', () => {
    for (const ok of [
      'https://example.okta.com',
      'HTTPS://example.okta.com',
      'https://login.example.com/realms/smeltr/',
      'http://localhost:8180/realms/smeltr',
      'http://127.0.0.1:8080',
      'http://[0:0:0:0:0:0:0:1]:8080',
      '',
    ]) {
      expect(urlProblem(ok, 'Issuer URL', 'issuer'), ok).toBe('');
    }
    expect(urlProblem('https://hooks.example.com/x?token=1', 'URL', 'query')).toBe('');
    for (const ok of [
      'http://collector.internal',
      'https://a.example/a b',
      'https://me:pw@a.example?x#y',
    ]) {
      expect(urlProblem(ok, 'url', 'web'), ok).toBe('');
    }
  });

  it('tells a URL with no scheme, or another one, to start with http:// or https://', () => {
    for (const rule of ['web', 'issuer', 'query'] as const) {
      for (const bad of [
        'localhost:8000',
        'id.example.com',
        '127.0.0.1:8000',
        'ftp://id.example.com',
      ]) {
        expect(urlProblem(bad, 'Endpoint URL', rule), bad).toBe(
          '`Endpoint URL` needs to start with http:// or https://',
        );
      }
    }
  });

  it('says what else to change for the leader to take it, naming the field', () => {
    for (const [bad, rule, said] of [
      ['https://id p.example.com', 'issuer', 'Remove spaces and backslashes from `X`.'],
      ['https://a b.example', 'web', '`X` is not a URL.'],
      ['https:///realms', 'issuer', 'Name the host in `X`.'],
      ['https://user@idp', 'issuer', 'Remove the user name and password from `X`.'],
      ['https://idp?x=1', 'issuer', 'Remove anything after ? or # from `X`.'],
      ['https://idp#top', 'issuer', 'Remove anything after ? or # from `X`.'],
      ['https://idp?x=1#top', 'query', 'Remove anything after # from `X`.'],
      ['http://id.example.com', 'issuer', 'Start `X` with https://.'],
      ['http://hooks.example.com', 'query', 'Start `X` with https://.'],
    ] as const) {
      expect(urlProblem(bad, 'X', rule), bad).toBe(said);
    }
  });
});
