import { describe, expect, it } from 'vitest';
import { render } from 'svelte/server';
import IcebergFields from './IcebergFields.svelte';
import { tableDeliveryModified } from './TableDelivery.svelte';
import { tableModified } from './TableSettings.svelte';
import {
  catalogRefusal,
  storageModified,
  inS3Tables,
  namespaceRefusal,
  partitionRefusal,
  regionRefusal,
  setSignIn,
  signInOf,
  signingNameRefusal,
  signingRegion,
  type IcebergDestination,
} from './iceberg';

const iceberg = (): IcebergDestination => ({
  id: 'lake',
  type: 'iceberg',
  catalog: 'https://polaris.example.com/api/catalog',
  namespace: 'analytics.web',
  table: 'access_log',
});

describe('an Iceberg destination', () => {
  it('is refused nothing when it names a catalog, a namespace and a table', () => {
    const d = iceberg();
    expect(catalogRefusal(d)).toBeUndefined();
    expect(namespaceRefusal(d.namespace)).toBeUndefined();
    expect(regionRefusal(d)).toBeUndefined();
    expect(signingNameRefusal(d)).toBeUndefined();
  });

  it('looks like S3 Tables by its sign-in, or by the warehouse Glue names a table bucket by', () => {
    const glue = { ...iceberg(), signingName: 'glue' };
    expect(inS3Tables(iceberg())).toBe(false);
    expect(inS3Tables(glue)).toBe(false);
    expect(inS3Tables({ ...glue, warehouse: '123456789012' })).toBe(false);
    expect(inS3Tables({ ...glue, warehouse: '123456789012:s3tablescatalog/lake' })).toBe(true);
    expect(inS3Tables({ ...iceberg(), signingName: 's3tables' })).toBe(true);
  });

  it('signs in one way at a time, and switching unsets the last way', () => {
    const d = iceberg();
    expect(signInOf(d)).toBe('none');
    setSignIn(d, 'client');
    expect(d).toMatchObject({ clientId: '', clientSecret: '' });
    d.tokenUrl = 'https://auth.example.com/token';
    d.scope = 'PRINCIPAL_ROLE:ALL';
    setSignIn(d, 'token');
    expect(signInOf(d)).toBe('token');
    expect(d.token).toBe('');
    for (const key of ['clientId', 'clientSecret', 'tokenUrl', 'scope'])
      expect(d).not.toHaveProperty(key);
    setSignIn(d, 'aws');
    expect(d.signingName).toBe('glue');
    expect(d).not.toHaveProperty('token');
    setSignIn(d, 'none');
    expect(d).toEqual(iceberg());
  });

  it('refuses TLS settings over plain HTTP, and leaves whether the catalog is a URL to the save', () => {
    expect(catalogRefusal({ ...iceberg(), catalog: 'polaris:8181' })).toBeUndefined();
    expect(catalogRefusal({ ...iceberg(), catalog: '' })).toBeUndefined();
    const plain = { ...iceberg(), catalog: 'http://localhost:8181' };
    expect(catalogRefusal(plain)).toBeUndefined();
    expect(catalogRefusal({ ...plain, trustedAuthorities: 'lake-ca' })).toMatch(/https/);
  });

  it('refuses a namespace with an empty level', () => {
    expect(namespaceRefusal('logs..web')).toMatch(/single dots/);
    expect(namespaceRefusal('.logs')).toMatch(/single dots/);
    expect(namespaceRefusal('logs')).toBeUndefined();
  });

  it('reads partition terms as the load does', () => {
    for (const good of ['host', 'day(ts)', ' bucket(16, user.id) ', 'truncate(4,name)', 'hour(ts)'])
      expect(partitionRefusal(good)).toBeUndefined();
    for (const bad of ['', 'day()', 'bucket(0, id)', 'bucket(id)', 'week(ts)', 'day(ts', 'a..b'])
      expect(partitionRefusal(bad)).toMatch(/no partition term/);
  });

  it('needs a region to sign for when the catalog address names none', () => {
    const glue = { ...iceberg(), catalog: 'https://glue.us-east-2.amazonaws.com/iceberg' };
    expect(signingRegion(glue.catalog)).toBe('us-east-2');
    expect(regionRefusal({ ...glue, signingName: 'glue' })).toBeUndefined();
    const proxied = { ...iceberg(), signingName: 's3tables' };
    expect(regionRefusal(proxied)).toMatch(/Set the storage region under Advanced/);
    expect(regionRefusal({ ...proxied, region: 'eu-west-1' })).toBeUndefined();
    expect(signingRegion('https://amazonaws.com')).toBeUndefined();
    expect(signingNameRefusal({ ...iceberg(), signingName: 's3' })).toMatch(/glue or s3tables/);
  });

  it('marks each Advanced section for what it hides, and not at the defaults', () => {
    const d = iceberg();
    expect(storageModified(d)).toBe(false);
    expect(tableDeliveryModified({ ...d, compression: 'zstd', fileIntervalSecs: 300 })).toBe(false);
    expect(tableModified(d)).toBe(false);
    expect(tableModified({ ...d, sortedFileClusterBytes: '8 GiB' })).toBe(true);
    expect(storageModified({ ...d, warehouse: 'analytics' })).toBe(false);
    expect(storageModified({ ...d, region: 'eu-west-1' })).toBe(true);
    expect(storageModified({ ...d, accessKeyId: 'AWS_ACCESS_KEY_ID' })).toBe(true);
    expect(tableDeliveryModified({ ...d, compression: 'snappy' })).toBe(true);
    expect(tableDeliveryModified({ ...d, fileIntervalSecs: 120 })).toBe(true);
  });

  it('shows the sign-in its config names, and that sign-in only', () => {
    const shown = (d: IcebergDestination) => render(IcebergFields, { props: { value: d } }).body;
    const none = shown(iceberg());
    expect(none).toContain('catalog sign-in');
    expect(none).not.toMatch(/client id\b/);
    const client = shown({ ...iceberg(), clientId: 'smeltr', clientSecret: 'CATALOG_SECRET' });
    expect(client).toMatch(/client id\b/);
    expect(client).not.toContain('signing service');
    const aws = shown({ ...iceberg(), signingName: 's3tables' });
    expect(aws).toContain('signing service');
    expect(aws).toContain('Set the storage region under Advanced');
  });

  it('warns of the first sort column that partitions its tables without a transform', () => {
    const shown = (d: Partial<IcebergDestination>) =>
      render(IcebergFields, {
        props: { value: { ...iceberg(), ...d } as IcebergDestination },
      }).body.replace(/<!--.*?-->/g, '');
    const partitionBy = ['day(time)', 'host', 'http.method'];
    const warned = (column: string) => new RegExp(`Sort by <code[^>]*>${column}</code> only if`);
    const both = shown({ partitionBy, sortOrder: ['time', 'http.method', 'host'] });
    expect(both).toMatch(warned('http.method'));
    expect(both).not.toMatch(warned('host'));
    expect(shown({ partitionBy, sortOrder: ['time', 'user'] })).not.toContain('Sort by');
    expect(shown({ sortOrder: ['host'] })).not.toContain('Sort by');
  });
});
