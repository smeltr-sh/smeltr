import { describe, expect, it } from 'vitest';
import type { DestinationDto } from './api';
import { compressionModified, setCompression, type Compressed } from './compression';
import { blankDestination, DESTINATION_TYPES, setFormat, type Formatted } from './destinations';

const ZSTD = { compression: 'zstd', compressionLevel: 1 };
const GZIP = { compression: 'gzip' };

describe('a new destination', () => {
  it.each<[DestinationDto['type'], object]>([
    ['kafka', ZSTD],
    ['s3', ZSTD],
    ['gcs', ZSTD],
    ['azureBlob', ZSTD],
    ['sftp', ZSTD],
    ['iceberg', ZSTD],
    ['delta', ZSTD],
    ['elasticsearch', GZIP],
    ['splunkHec', GZIP],
    ['otlp', GZIP],
  ])('names the compression of %s', (type, compression) => {
    expect(blankDestination(type, [])).toMatchObject(compression);
  });

  it.each(['http', 'eventHubs', 'prometheus', 'logAnalytics', 'postgres'] as const)(
    'names no compression for %s',
    (type) => {
      expect(blankDestination(type, [])).not.toHaveProperty('compression');
      expect(blankDestination(type, [])).not.toHaveProperty('compressionLevel');
    },
  );

  it('is at its defaults, whatever its type', () => {
    for (const { type } of DESTINATION_TYPES)
      expect(compressionModified(blankDestination(type, [])), type).toBe(false);
  });
});

describe('the compression marker', () => {
  it('is on for a destination saved with another codec or level', () => {
    expect(compressionModified({ type: 'kafka' })).toBe(true);
    expect(compressionModified({ type: 's3', compression: 'zstd' })).toBe(true);
    expect(compressionModified({ type: 'otlp', compression: 'none' })).toBe(true);
    expect(compressionModified({ type: 'http', compression: 'gzip' })).toBe(true);
  });

  it('is off for a table read back without the zstd the leader leaves out', () => {
    expect(compressionModified({ type: 'delta', compressionLevel: 1 })).toBe(false);
    expect(compressionModified({ type: 'iceberg' })).toBe(true);
  });
});

it('sets zstd at level 1, and any other codec at no level', () => {
  const d: Compressed = { compression: 'gzip', compressionLevel: 3 };
  setCompression(d, 'zstd');
  expect(d).toEqual(ZSTD);
  setCompression(d, 'snappy');
  expect(d).toEqual({ compression: 'snappy' });
});

it('keeps the level of zstd, and not of gzip, between parquet and another format', () => {
  const zstd: Formatted = { compression: 'zstd', compressionLevel: 1 };
  setFormat(zstd, 'parquet', 'ndjson', 'file');
  expect(zstd).toMatchObject(ZSTD);
  const gzip: Formatted = { compression: 'gzip', compressionLevel: 3 };
  setFormat(gzip, 'parquet', 'ndjson', 'file');
  expect(gzip).not.toHaveProperty('compressionLevel');
});
