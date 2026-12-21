/** What a destination compresses with: what a new one is given, and what a change of codec sets. */
import type { Compression, DestinationDto } from './api';

/** The settings a destination compresses by. */
export type Compressed = { compression?: Compression; compressionLevel?: number };

/** zstd at the level a new destination gets. The leader reads an absent level as a different one. */
const ZSTD = { compression: 'zstd', compressionLevel: 1 } as const;

/** What a new destination of `type` compresses with. A generic HTTP service or an Event Hubs tier may refuse gzip, so
 * a new destination of either is given no compression. */
export function newCompression(type: DestinationDto['type']): Compressed {
  switch (type) {
    case 'kafka':
    case 's3':
    case 'gcs':
    case 'azureBlob':
    case 'sftp':
    case 'iceberg':
    case 'delta':
      return ZSTD;
    case 'elasticsearch':
    case 'splunkHec':
    case 'otlp':
      return { compression: 'gzip' };
    default:
      return {};
  }
}

/** Compresses `d` with `codec`, at the level a destination is given with it. */
export function setCompression(d: Compressed, codec: Compression) {
  d.compression = codec;
  if (codec === 'zstd') d.compressionLevel = ZSTD.compressionLevel;
  else delete d.compressionLevel;
}

/** Whether `d` compresses differently from a new destination of its type, for the Advanced header's marker. */
export function compressionModified(d: Compressed & { type: DestinationDto['type'] }): boolean {
  const { compression = 'none', compressionLevel } = newCompression(d.type);
  // The leader reads an absent codec as zstd for a table, so a table's destination that names none counts as zstd.
  const absent = d.type === 'iceberg' || d.type === 'delta' ? 'zstd' : 'none';
  return (d.compression ?? absent) !== compression || d.compressionLevel !== compressionLevel;
}
