/** What a destination is, by its type: its name, where it writes, and a new one of it. */
import {
  LIMITS,
  type CloudStore,
  type Compression,
  type DestinationDto,
  type Newlines,
  type ObjectStore,
  type OtherKeys,
  type SchemaRegistry,
} from './api/types';
import { byteCount } from './bytes';
import { accessModified } from './ConnectorAccess.svelte';
import { requestDeliveryModified } from './RequestDelivery.svelte';
import { compressionModified } from './RequestCompression.svelte';
import { tlsSet, type HeaderedDestination } from './http';
import type { CatalogType } from './TypeCatalog.svelte';
import { SYSTEM_GLYPHS, SYSTEM_LABELS } from './systemGlyphs';
import { suggestId } from './ids';

/** What the shared format select edits: a destination's `format`, the `field` only `text` and `bytes` write,
 * the `newlines` only `text` and `bytes` read, the `variant` only `parquet` reads, the other keys only `parquet`,
 * `avro` and `csv` write, the `compressionLevel` whose range `parquet` changes, the `schemaRegistry` only a
 * stream's `avro` registers in, and the `compression` an Avro file has no `lz4` of. */
export type Formatted = OtherKeys & {
  format?: string;
  field?: string;
  newlines?: Newlines;
  variant?: string;
  compressionLevel?: number;
  schemaRegistry?: SchemaRegistry;
  compression?: Compression;
};

/** Sets `d`'s format, `fallback` when absent, and drops what the new format does not take. A `stream`'s
 * compression is its client's, which takes lz4 with any format; a `file`'s is the file's own. */
export function setFormat(
  d: Formatted,
  format: string,
  fallback: string,
  writes: 'stream' | 'file',
) {
  const was = d.format ?? fallback;
  // text and bytes default their field apart, so one named for either does not carry to the other.
  if (format !== was) delete d.field;
  if (format === fallback) delete d.format;
  else d.format = format;
  // Only text and bytes read newlines; the load refuses it beside any other format.
  if (format !== 'text' && format !== 'bytes') delete d.newlines;
  // Only parquet reads variant.
  if (format !== 'parquet') delete d.variant;
  // Only a format that writes the record type writes other keys.
  if (format !== 'parquet' && format !== 'avro' && format !== 'csv') {
    delete d.otherKeys;
    delete d.otherKeysColumn;
  }
  // The parquet writer compresses a parquet file, and its levels are not smeltr's.
  if ((format === 'parquet') !== (was === 'parquet')) delete d.compressionLevel;
  // Only a stream's Avro registers in a schema registry.
  if (format !== 'avro') delete d.schemaRegistry;
  else if (writes === 'stream') d.schemaRegistry ??= { url: '' };
  // An Avro file has no lz4 codec, and a level set for lz4 means nothing to the codec that replaces it.
  if (writes === 'file' && format === 'avro' && d.compression === 'lz4') {
    delete d.compression;
    delete d.compressionLevel;
  }
}

/** A destination that writes objects to a cloud's bucket or files to an SFTP server's directory. */
export type ObjectDestination = Extract<DestinationDto, { type: ObjectStore }>;
/** An object destination reached over HTTPS, which takes a storage class and TLS settings. */
export type CloudDestination = Extract<DestinationDto, { type: CloudStore }>;

export function isObjectStore(d: DestinationDto): d is ObjectDestination {
  return isCloud(d) || d.type === 'sftp';
}

export function isCloud(d: DestinationDto): d is CloudDestination {
  return d.type === 's3' || d.type === 'gcs' || d.type === 'azureBlob';
}

/** The codec a file destination compresses with: when none is set, zstd for Parquet and gzip for every other format. */
export function fileCompression(d: Formatted): Compression {
  return d.compression ?? (d.format === 'parquet' ? 'zstd' : 'gzip');
}

/** Drives the Advanced header's marker: the access fields and every shared setting it hides. */
export function objectModified(d: ObjectDestination): boolean {
  return (
    accessModified(d.type, d) ||
    (d.type === 's3' && d.kmsKeyId !== undefined) ||
    fileCompression(d) !== fileCompression({ format: d.format }) ||
    d.compressionLevel !== undefined ||
    (isCloud(d) && d.storageClass !== undefined) ||
    (d.inFlight ?? LIMITS.inFlight.default) !== LIMITS.inFlight.default ||
    byteCount(d.maxObjectBytes, LIMITS.maxObjectBytes.default) !== LIMITS.maxObjectBytes.default ||
    (d.stallAfterSecs ?? LIMITS.stallAfterSecs.default) !== LIMITS.stallAfterSecs.default ||
    (d.fileIntervalSecs ?? LIMITS.fileIntervalSecs.default) !== LIMITS.fileIntervalSecs.default
  );
}

/** Drives the HTTP, Prometheus and OTLP Advanced header's marker: the TLS settings and every delivery setting it
 * hides. */
export function httpModified(d: HeaderedDestination): boolean {
  return (
    tlsSet(d) ||
    d.zoneUrls !== undefined ||
    (d.type !== 'prometheus' && compressionModified(d)) ||
    requestDeliveryModified(
      d,
      'maxRequestBytes',
      (d.type === 'http' ? LIMITS.httpRequestBytes : LIMITS.maxRequestBytes).default,
    )
  );
}

/** Drives the Log Analytics Advanced header's marker: the TLS settings, the sign-in's auth endpoint and every
 * delivery setting it hides. */
export function logAnalyticsModified(
  d: Extract<DestinationDto, { type: 'logAnalytics' }>,
): boolean {
  return (
    tlsSet(d) ||
    accessModified('logAnalytics', d) ||
    requestDeliveryModified(d, 'maxRequestBytes', LIMITS.logAnalyticsRequestBytes.default)
  );
}

/** Where a destination writes, as its row says it. */
/** Whether `d` sends a credential besides one in its URL, as `UrlField` and `ZoneUrls` take it: Elasticsearch's
 * auth, Splunk's token, or an HTTP, Prometheus or OTLP credential header. */
export function sendsCredential(d: DestinationDto): boolean {
  if (d.type === 'elasticsearch') return d.auth !== undefined || d.password !== undefined;
  if (d.type === 'splunkHec') return true;
  if (d.type === 'http' || d.type === 'prometheus' || d.type === 'otlp')
    return Object.keys(d.credentials ?? {}).length > 0;
  return false;
}

export function writes(d: DestinationDto): string {
  switch (d.type) {
    case 'kafka':
      return d.defaultTopic;
    case 'eventHubs':
      return d.defaultEventHub;
    case 'elasticsearch':
      return d.defaultIndex;
    case 'splunkHec':
      return d.index ?? '';
    case 'http':
    case 'prometheus':
      return '';
    case 'otlp':
      return d.signal ?? 'logs';
    case 'logAnalytics':
      return d.stream;
    case 's3':
    case 'gcs':
      return d.bucket;
    case 'azureBlob':
      return d.container;
    case 'sftp':
      return d.directory ?? '~';
    case 'iceberg':
      return d.namespace && d.table ? `${d.namespace}.${d.table}` : d.table;
    case 'delta':
      return d.unityCatalog?.table ?? d.location ?? '';
    case 'postgres':
      return d.table;
  }
}

/** `ObjectPrefix::DEFAULT`. */
export const OBJECT_PREFIX = '%Y/%m/%d/%H/';

/** The prefix a destination writes under, as its field shows it. */
export const prefixOf = (d: ObjectDestination) => d.prefix ?? OBJECT_PREFIX;

/** What a destination connects to, as its row says it. */
export function at(d: DestinationDto): string {
  switch (d.type) {
    case 'kafka':
      return d.brokers;
    case 'eventHubs':
      return d.namespace;
    case 'elasticsearch':
    case 'splunkHec':
    case 'http':
    case 'prometheus':
    case 'otlp':
      return d.url;
    case 'logAnalytics':
      return d.endpoint;
    case 'azureBlob':
      return d.account;
    case 'sftp':
    case 'postgres':
      return d.host;
    case 'iceberg':
      return d.catalog;
    case 'delta':
      return d.unityCatalog?.workspace ?? '';
    default:
      return '';
  }
}

/** A destination the map draws as the HTTP requests it sends, so it has no system label or glyph of its own. */
const HTTP_LABELS: Record<'prometheus' | 'otlp' | 'logAnalytics', string> = {
  prometheus: 'Prometheus remote_write',
  otlp: 'OTLP',
  logAnalytics: 'Log Analytics workspace',
};
function isHttpDrawn(type: DestinationDto['type']): type is keyof typeof HTTP_LABELS {
  return type in HTTP_LABELS;
}

/** A destination type as the page names it. */
export function typeLabel(type: DestinationDto['type']): string {
  return isHttpDrawn(type) ? HTTP_LABELS[type] : SYSTEM_LABELS[type];
}

/** Every type a destination may be, with the category the add dialog lists it under. */
export const DESTINATION_TYPES: CatalogType<DestinationDto['type']>[] = (
  [
    ['kafka', 'Streams'],
    ['eventHubs', 'Streams'],
    ['elasticsearch', 'Log analytics'],
    ['splunkHec', 'Log analytics'],
    ['logAnalytics', 'Log analytics'],
    ['http', 'Web'],
    ['prometheus', 'Observability'],
    ['otlp', 'Observability'],
    ['s3', 'Object storage'],
    ['gcs', 'Object storage'],
    ['azureBlob', 'Object storage'],
    ['sftp', 'Object storage'],
    ['iceberg', 'Tables'],
    ['delta', 'Tables'],
    ['postgres', 'Tables'],
  ] as const
).map(([type, category]) => ({
  type,
  category,
  label: typeLabel(type),
  glyph: SYSTEM_GLYPHS[isHttpDrawn(type) ? 'http' : type],
}));

/** A new destination of `type`, named after it and clear of every id in `taken`. */
export function blankDestination(type: DestinationDto['type'], taken: string[]): DestinationDto {
  const id = suggestId(type, taken);
  switch (type) {
    case 'kafka':
      return { id, type, brokers: '', defaultTopic: '' };
    case 'eventHubs':
      return { id, type, namespace: '', defaultEventHub: '', connectionString: '' };
    case 'elasticsearch':
      return { id, type, url: '', defaultIndex: '' };
    case 'splunkHec':
      return { id, type, url: '', token: '' };
    case 'http':
    case 'prometheus':
    case 'otlp':
      return { id, type, url: '' };
    case 'logAnalytics':
      return { id, type, endpoint: '', ruleId: '', stream: '' };
    case 's3':
    case 'gcs':
      return { id, type, bucket: '' };
    case 'azureBlob':
      return { id, type, account: '', container: '' };
    case 'sftp':
      return { id, type, host: '', username: '', password: '', hostKey: '' };
    case 'iceberg':
      return { id, type, catalog: '', namespace: '', table: '' };
    case 'delta':
      return { id, type, location: '' };
    case 'postgres':
      return { id, type, host: '', database: '', user: '', table: '' };
  }
}
