// Typed client for the config-bundle REST API (`src/leader/api/`).
// Every handler answers with a JSON body carrying `ok`, on any status, so the
// status is what says whether a body is an answer or a refusal. A non-JSON body
// is a framework rejection (a request body the handler could not deserialize).
// Both surface as a thrown error.

import type { ByteSpan } from './errorMarks';

export interface ApiError {
  /** The pipeline this came from, by its id, where one is known. */
  pipeline: string | null;
  /** The step that produced it, by its own id. What places a message on a
   * step: the compiler's index cannot, because a `call` is one step in the
   * editor and its callee's steps once inlined. */
  step: string | null;
  function: number | null;
  /** The eval assignment, by its position in the step's own list. Kept in
   * step with `PreviewError`'s own field (`pipeline.ts`) so the two share one
   * shape for `errorsByStep`. */
  assignmentIndex: number | null;
  /** The source or destination this is about: its section of the
   * bundle and its id there. */
  item: { section: string; id: string } | null;
  /** The setting this is about, by its name in the file: a key of `item`, or
   * of the assignment. What `Validation` places a message by. */
  field: string | null;
  /** The route's delivery rule `field` is a setting of, by its position in
   * the route's `deliver`. */
  rule: number | null;
  /** The part of `field`'s text at fault, where the compiler places it. */
  span: ByteSpan | null;
  message: string;
}

/** A branch that is not where the editor read it, as two commits rather than
 * as a sentence. The editor holds the only copy of the refused change, so it
 * has to know what it has and what the branch became without reading the
 * message. */
export type SaveConflict = {
  /** The commit the editor read and saved against. */
  base: string;
  /** Where the branch is now. Absent when it is gone. */
  now?: string;
};

export interface MutationResult {
  ok: boolean;
  errors: ApiError[];
  /** The commit this save produced. Absent when the save was refused. */
  commit?: string;
  /** Present when the branch moving is why the save was refused. */
  conflict?: SaveConflict;
}

import { editedBy, suggestBranchName } from './branchNames';
import { store, stored } from './stored';
import { csrf, recheck, session, signedOut, type AccessDto, type AccessLevel } from './session';
import { bareError, errors, Reported, type Call, type Weight } from './errors.svelte';
import { heldTable, tableRecords } from './capture';

export function errorText(errors: ApiError[]): string {
  return errors.map((e) => e.message).join('; ');
}

/** The message of a caught value, for display. */
export function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

// -- DTO shapes: the JSON wire format of `src/config_file/dto.rs` ----------

/** A credential a bundle names, never carries. A bare string names an
 * environment variable on the worker's own host; an object names a value
 * the leader holds, at the version the deployment is built for. */
export type SecretRef = string | LeaderSecret;
export type LeaderSecret = { secret: string; version: number };

/** Whether this names a value the leader holds rather than a variable on the
 * worker's host. */
export const isLeaderStored = (r: SecretRef | undefined): r is LeaderSecret =>
  typeof r === 'object' && r !== null;

/** The TLS a connector speaks of its own: what it presents to the far end, and what it verifies the far end
 * against. A client under none presents no certificate and trusts the public roots; a receiver under none serves
 * plain TCP. Mirrors `config_file::dto::TlsDto`. */
export type TlsDto = {
  /** The certificate it presents, from the list on Admin -> Certificates, by name. A worker presents the newest
   * version. A receiver serves TLS only with one. */
  certificate?: string;
  /** PEM. What the far end's certificate must chain to; several may follow one another. A receiver also admits a
   * sender whose own certificate is one of these. */
  trustedAuthorities?: string;
  /** Absent is true: a client trusts the public roots and `trustedAuthorities` both. False trusts `trustedAuthorities` alone. */
  trustPublic?: boolean;
  /** A receiver's: senders it admits by their own certificate, whoever issued it, as RFC 5425 writes a fingerprint,
   * `sha-256:AB:CD:…`. Mirrors `config_file::dto::ServedTlsDto`. */
  senderFingerprints?: string[];
  /** A receiver's: it admits only senders whose certificate is issued to one of these hosts. */
  senderNames?: string[];
};

/** Extra librdkafka properties, split by whether the value is a secret.
 *
 * `properties` is committed to the config repository, so it holds only
 * values that belong there (`security.protocol`, `ssl.ca.location`).
 * `credentials` maps a property name to where its value lives, so a
 * password reaches a worker without reaching git. The loader refuses a
 * credential-valued property in the first map.
 *
 * Properties smeltr sets itself (`brokers`, `groupId`, `compression`,
 * `start`) are refused in both maps, and so are the fetch and queue sizes the worker
 * sizes to its memory. */
export type KafkaProps = {
  properties?: Record<string, string>;
  credentials?: Record<string, SecretRef>;
};

import type { ByteCount } from './bytes';
import type { StartPosition, StopPosition } from './kafka';
export type { StartPosition, StopPosition } from './kafka';
import type { Answer, AnswerName, ExceptionsDto } from './exceptions';
export type { Answer, ExceptionsDto } from './exceptions';

/** Where an SQL source or destination connects, and as whom. */
export interface SqlConnection extends TlsDto {
  id: string;
  host: string;
  /** Absent is the kind's own: 5432 for `postgres`, 3306 for `mysql`. */
  port?: number;
  database: string;
  user: string;
  /** The credential holding the user's password. Absent is a server that asks for none. */
  password?: SecretRef;
  /** Absent is `require`, which encrypts and verifies the server's certificate and name. */
  tls?: 'require' | 'disable';
}

/** Where an SQL source connects, and what it reads: `postgres` and `mysql` alike. */
export interface SqlRead extends SqlConnection {
  /** A `SELECT` or a `WITH`, with no `ORDER BY` or `LIMIT` of its own. */
  query: string;
  mode: SqlMode;
  /** Each field of the record, read from the result column of the same name. */
  fields: SqlField[];
  /** Absent is 60. */
  pollIntervalSecs?: number;
  /** The most rows a poll reads by a position, and the most an Every poll result may hold. Absent is 100,000. */
  batch?: number;
}

/** The folder a list files an object under (`ObjectList`). Nothing else reads it. */
export type Filed = { folder?: string };

/** A source. Switching `type` replaces the whole object. */
export type SourceDto = Filed & SourceSettings;

/** A source's settings, by its `type`. */
export type SourceSettings =
  | (TlsDto & {
      id: string;
      type: 'kafka';
      brokers: string;
      topics: string[];
      /** The consumer group it reads as. Absent is its worker group's own, `smeltr.<worker group>`. */
      groupId?: string;
      /** Where the read begins. Absent is `earliest`, which is what a
       * source that decided nothing gets. */
      start?: StartPosition;
      /** Where it ends, exclusive. Absent keeps reading. */
      stop?: StopPosition;
      /** `auto` (absent) detects each record's encoding; anything else is a
       * WHATWG label the save validates. */
      encoding?: string;
    } & StreamReadFormat &
      KafkaProps)
  | (EventHubsSignIn & {
      id: string;
      type: 'eventHubs';
      /** The namespace: its name in Azure's public cloud, its host name in
       * another cloud, or `host:port`. */
      namespace: string;
      /** The event hubs it reads, each a Kafka topic. */
      eventHubs: string[];
      consumerGroup: string;
      /** As a Kafka source's. */
      start?: StartPosition;
      stop?: StopPosition;
      encoding?: string;
    } & StreamReadFormat)
  | (TlsDto &
      S3Access & {
        id: string;
        type: 's3Sqs';
        /** The queue's own URL, which names its region and account. */
        queueUrl: string;
        /** As a Kafka source's. */
        encoding?: string;
        visibilitySecs?: number;
      } & FramingSettings &
      ReadFormat)
  | (TlsDto &
      AzureAccess & {
        id: string;
        type: 'azureBlobQueue';
        /** The Storage queue's own URL. */
        queueUrl: string;
        encoding?: string;
        visibilitySecs?: number;
        /** Receives before a message is moved to `<queue>-poison`. */
        maxDeliveries?: number;
      } & FramingSettings &
      ReadFormat)
  | (TlsDto &
      GcsAccess & {
        id: string;
        type: 'gcsPubSub';
        /** `projects/<project>/subscriptions/<subscription>`. */
        subscription: string;
        /** Another Pub/Sub address, such as an emulator's. Absent is Google's. */
        pubsubEndpoint?: string;
        encoding?: string;
        /** The ack deadline: at most `LIMITS.ackDeadlineSecs.max`. */
        visibilitySecs?: number;
      } & FramingSettings &
      ReadFormat)
  | (TlsDto &
      S3Access &
      ListingSettings & {
        id: string;
        type: 's3List';
        bucket: string;
      })
  | (TlsDto &
      GcsAccess &
      ListingSettings & {
        id: string;
        type: 'gcsList';
        bucket: string;
      })
  | (TlsDto &
      AzureAccess &
      ListingSettings & {
        id: string;
        type: 'azureBlobList';
        container: string;
      })
  | (SftpAccess &
      ListingSettings & {
        id: string;
        type: 'sftp';
        /** Absolute, or under the user's home directory. Absent is the home directory. */
        directory?: string;
      })
  | (ApiSettings &
      FramingSettings & {
        id: string;
        type: 'httpApi';
        /** The whole address asked, with any fixed query parameters. */
        url: string;
        /** Absent is `GET`. */
        method?: 'GET' | 'POST';
        /** The JSON every POST carries. Absent is a POST of nothing. */
        body?: unknown;
        /** Header name to its value, committed to the config repository. */
        headers?: Record<string, string>;
        /** Header name to where its value lives. */
        credentials?: Record<string, SecretRef>;
        /** Whether a poll follows each answer's `Link: rel="next"`. Absent is not. */
        followLinks?: boolean;
        /** The query parameter that asks for what happened since a time. Absent reads everything every poll. */
        sinceParam?: string;
        /** Seconds before the last poll's start `sinceParam` asks from. Absent is 0. */
        sinceOverlapSecs?: number;
        /** The OAuth client it signs in as, with `clientSecret` or `privateKey`. Absent sends only its headers. */
        clientId?: string;
        clientSecret?: SecretRef;
        /** An RSA key as PEM PKCS#8, in place of `clientSecret`. */
        privateKey?: SecretRef;
        /** Which of the client's keys `privateKey` is, for a client with several. */
        keyId?: string;
        /** Where the token is obtained. A sign-in names `tokenUrl` or `issuer`, never both. */
        tokenUrl?: string;
        /** The OpenID issuer whose discovery document names the token endpoint. */
        issuer?: string;
        scope?: string;
        /** As a Kafka source's. */
        encoding?: string;
      })
  | (ApiSettings & {
      id: string;
      type: 'oktaLogs';
      /** The org's address, as `https://acme.okta.com`. */
      org: string;
      /** An API token. A source names a token or a service app, never both. */
      token?: SecretRef;
      /** The service app's client id, with `privateKey`. */
      clientId?: string;
      privateKey?: SecretRef;
      /** Which of the app's keys `privateKey` is, for an app with several. */
      keyId?: string;
    })
  | (ReceiverSettings &
      ConnectionLimits &
      FramingSettings & {
        id: string;
        type: 'httpReceiver';
        /** The path senders POST to. Absent is `/`. */
        path?: string;
        /** Token name to the credential holding a token a sender presents as `Authorization: Bearer`. */
        tokens?: Record<string, SecretRef>;
        /** As a Kafka source's. */
        encoding?: string;
      })
  | (ReceiverSettings &
      ConnectionLimits & {
        id: string;
        type: 'hecReceiver';
        /** Token name to a token a sender presents as `Authorization: Splunk`. */
        tokens?: Record<string, HecToken>;
        /** Sourcetype to where a raw request's events end, by the request's `sourcetype`. A sourcetype not named
         * here is an event per line. */
        sourcetypes?: Record<string, Sourcetype>;
      })
  | (ReceiverSettings &
      ConnectionLimits & {
        id: string;
        type: 'otlpReceiver';
        /** The signal it takes. Absent is `logs`. The receivers of other signals may share its port. */
        signal?: OtlpSignal;
        /** Token name to the credential holding a token an exporter presents as `Authorization: Bearer`. */
        tokens?: Record<string, SecretRef>;
      })
  | (ReceiverSettings &
      ConnectionLimits & {
        id: string;
        type: 'prometheusReceiver';
        /** Token name to the credential holding a token a sender presents as `Authorization: Bearer`. */
        tokens?: Record<string, SecretRef>;
      })
  | (ReceiverSettings &
      ConnectionLimits & {
        id: string;
        type: 'elasticReceiver';
        /** Token name to the credential holding a token a sender presents as `Authorization: Bearer` or `ApiKey`, or
         * as a Basic password. */
        tokens?: Record<string, SecretRef>;
      })
  | (ReceiverSettings &
      ConnectionLimits & {
        id: string;
        type: 's2sReceiver';
        /** Token name to the credential holding a token a forwarder presents, its outputs.conf `token`. */
        tokens?: Record<string, SecretRef>;
        /** Sourcetype to where its events end. A sourcetype not named here is an event per line. */
        sourcetypes?: Record<string, Sourcetype>;
      })
  | (ReceiverSettings &
      ConnectionLimits &
      FramingSettings & {
        id: string;
        type: 'socketReceiver';
        /** The networks a sender may connect from, as CIDR blocks such as `10.0.0.0/8`. Nothing it receives carries a
         * token, so the receiver needs these, authorities a sender's certificate must chain to, fingerprints it must
         * match, or a combination; with networks and a certificate check, a sender must connect from a listed network
         * and present a certificate that passes. */
        allowFrom?: string[];
        /** As a Kafka source's. */
        encoding?: string;
        /** The transport senders use. Absent is `tcp`. Over `udp` each datagram is a record, served without TLS, and
         * takes no framing but `syslog`. */
        transport?: 'tcp' | 'udp';
      })
  | (SqlRead & { type: 'postgres' })
  | (SqlRead & { type: 'mysql' })
  | (DeltaTable & TableRead & { type: 'delta' })
  | (IcebergTable & TableRead & { type: 'iceberg' })
  | { id: string; type: 'metrics'; bucketSeconds: number }
  | {
      id: string;
      type: 'logs';
      /** The lowest level it carries: `error`, `warn`, `info` (absent),
       * `debug` or `trace`. A line its process did not keep is not there to
       * read. */
      minLevel?: string;
    };

/** How an SQL source knows a row is due, mirroring `config_file::SqlModeDto`. A position names the column that
 * orders the result, then the columns that tell apart rows with the same value in it. */
export type SqlMode =
  | {
      type: 'incrementing' | 'updatedAt';
      position: string[];
      /** How long to wait for late commits. */
      settleSecs?: number;
      /** Where a source with no progress begins. Absent is `now`. */
      start?: 'now' | 'beginning' | 'from';
      /** Where `from` begins: an integer, or an ISO 8601 time with its offset. */
      startFrom?: number | string;
    }
  | { type: 'comparing'; key: string[] }
  | { type: 'everyPoll' };

/** How a source that reads payloads makes them its record. Absent `format` decodes each as text into `_raw`. With
 * `avro`, each payload is read into `fields`, and every top-level field they do not name is kept. An object is an
 * Avro container file, which holds its own schema. */
export interface ReadFormat {
  format?: 'avro';
  fields?: SqlField[];
}

/** A stream's `ReadFormat`: its Avro payloads are Confluent-framed with their schema's id in `schemaRegistry`. */
export interface StreamReadFormat extends ReadFormat {
  schemaRegistry?: SchemaRegistry;
}

/** A schema registry answering Confluent's API. `username` and `password` sign in together. */
export interface SchemaRegistry {
  url: string;
  username?: string;
  password?: SecretRef;
}

/** One field a source declares of its record: an SQL result's column or an Avro record's field, and the type it is
 * read as. */
export interface SqlField {
  name: string;
  type: string;
}

/** The types a source can declare a field as. */
export const FIELD_TYPES = [
  'i64',
  'f64',
  'bool',
  'str',
  'datetime',
  'duration',
  'bytes',
  'variant',
];

/** What Run found out about an SQL source's query (`heartbeat::SqlRun`). */
export interface SqlRun {
  columns: SqlColumn[];
  /** What the database plans for a poll, for a mode that reads past the last row. */
  verdict?: SqlVerdict;
}

/** One column of the query's result. */
export interface SqlColumn {
  name: string;
  /** As the database names it, such as `int8`. */
  databaseType: string;
  /** The smeltr type it reads as unless declared otherwise. */
  suggested: string;
  /** The table it is read from, schema-qualified, when it is a plain column of one. */
  table?: string;
  /** Whether the column is unique on that table by itself. */
  unique: boolean;
}

/** What the database plans for a poll: through `indexes`, or a scan of all of `relation`. `indexes` is empty when the
 * database reads small tables without an index. `rows` is what it expects to read. */
export type SqlVerdict =
  | { type: 'indexed'; indexes: string[]; rows: number }
  | { type: 'fullScan'; relation: string; rows: number };

/** What fills one placeholder of an SQL statement: a column's value in the last row sent, or the value the source
 * starts from, or the value a poll noted before it waited for late commits. */
export type SqlBind = { last: string } | 'start' | 'noted';

export interface SqlStatement {
  sql: string;
  binds: SqlBind[];
}

export interface SqlStatementsResult {
  ok: boolean;
  errors: ApiError[];
  /** What a poll runs before any row is sent. */
  first?: SqlStatement;
  /** What a poll runs once a row is sent, for a mode that reads past the last row. */
  later?: SqlStatement;
  /** What Run runs: the result from the beginning, a few rows. */
  run?: SqlStatement;
  /** What Run reads but a save refuses. */
  warning?: string;
}

/** The statements an SQL source runs, built by the leader as a poll builds them. Nothing connects. */
export function sqlStatement(source: SourceDto): Promise<SqlStatementsResult> {
  return post('/api/preview/sql', { source }, 'quiet');
}

/** Which of OpenTelemetry's signals an OTLP receiver takes or an OTLP destination sends, mirroring
 * `plan::fields::Signal`. */
export type OtlpSignal = 'logs' | 'metrics' | 'traces';

/** The bulk action an Elasticsearch destination writes each document with: what a second document with the same
 * id does. */
export type BulkAction = 'create' | 'index';

/** A destination's codecs, mirroring `config_file::dto::CompressionDto`. A
 * closed set, so the editor offers a dropdown and no save can refuse one. */
export type Compression = 'none' | 'gzip' | 'snappy' | 'lz4' | 'zstd';
/** What an HTTP destination's requests may be compressed with: what `Content-Encoding` a service reliably takes. */
export type HttpCompression = Extract<Compression, 'none' | 'gzip'>;

/** How an HTTP destination puts a batch into requests, mirroring `config_file::dto::RequestBodyDto`: one JSON
 * document per line, one JSON array, or one row per request. */
export type HttpBody = 'lines' | 'jsonArray' | 'single';
export const COMPRESSIONS: Compression[] = ['none', 'gzip', 'snappy', 'lz4', 'zstd'];

/** Whose code compresses a destination's output, mirroring `config_file::dto::Compressor`. */
export type Compressor = 'smeltr' | 'librdkafka' | 'parquet';

/** The levels `codec` takes where `by` compresses (`LIMITS`), or undefined for a codec that takes none there. */
export function compressionLevels(
  codec: Compression,
  by: Compressor,
): { min: number; max: number; default: number } | undefined {
  if (codec === 'gzip') {
    if (by === 'librdkafka') return LIMITS.kafkaGzipLevel;
    if (by === 'parquet') return LIMITS.parquetGzipLevel;
    return LIMITS.gzipLevel;
  }
  if (codec === 'zstd') {
    if (by === 'librdkafka') return LIMITS.kafkaZstdLevel;
    if (by === 'parquet') return LIMITS.parquetZstdLevel;
    return LIMITS.zstdLevel;
  }
  if (codec === 'lz4' && by === 'librdkafka') return LIMITS.kafkaLz4Level;
  return undefined;
}

/** How many replicas hold a Kafka batch before it counts as delivered, mirroring `config_file::dto::AcksDto`. */
export const ACKS = ['none', 'one', 'all'] as const;
export type Acks = (typeof ACKS)[number];

/** Bounds and defaults of the numeric delivery settings, mirroring the
 * newtypes in `config_file::dto` (`BulkBytes`, `ObjectBytes`, ...). The Rust
 * side is the authority, and `config_file::load`'s
 * `the_gui_offers_the_bounds_a_save_enforces` keeps these equal to it, so the
 * inputs never offer a value the save would reject. */
export const LIMITS = {
  inFlight: { min: 1, max: 64, default: 4 },
  /** The levels each codec takes where smeltr, librdkafka or the parquet writer compresses, as
   * `CompressionDto::levels` gives them. */
  gzipLevel: { min: 0, max: 3, default: 1 },
  zstdLevel: { min: 1, max: 22, default: 1 },
  kafkaGzipLevel: { min: 1, max: 9, default: 6 },
  kafkaZstdLevel: { min: 1, max: 12, default: 1 },
  kafkaLz4Level: { min: 0, max: 12, default: 0 },
  parquetGzipLevel: { min: 1, max: 9, default: 6 },
  parquetZstdLevel: { min: 1, max: 22, default: 1 },
  templatePriority: { min: 0, max: 4294967295, default: 1000 },
  maxBulkBytes: { min: 64 * 1024, max: 100 * 1024 * 1024, default: 5 * 1024 * 1024 },
  maxRequestBytes: { min: 4 * 1024, max: 100 * 1024 * 1024, default: 1024 * 1024 },
  /** An HTTP destination's `maxRequestBytes` (`HttpRequestBytes`): one whole batch by default. */
  httpRequestBytes: { min: 4 * 1024, max: 100 * 1024 * 1024, default: 4 * 1024 * 1024 },
  /** A Log Analytics destination's `maxRequestBytes`: at most what the Logs Ingestion API takes in one call. */
  logAnalyticsRequestBytes: { min: 4 * 1024, max: 1024 * 1024, default: 1024 * 1024 },
  /** A receiver's `maxRequestBytes` (`MaxRequestBytes`): at most what one request may hold of its inbox. */
  receiverRequestBytes: { min: 2048, default: 64 * 1024 * 1024 },
  /** A receiver's `maxConnections` (`ConnectionLimits::MOST`), on each worker. Absent, the worker's budget. */
  maxConnections: { min: 1, max: 1_000_000 },
  maxObjectBytes: { min: 64 * 1024, max: 64 * 1024 * 1024 * 1024, default: 512 * 1024 * 1024 },
  stallAfterSecs: { min: 1, max: 3600, default: 30 },
  /** An object store or table destination's `fileIntervalSecs` (`FileInterval`). */
  fileIntervalSecs: { min: 5, max: 3600, default: 300 },
  visibilitySecs: { min: 1, max: 43_200, default: 60 },
  /** A Pub/Sub/GCS source's `visibilitySecs`: Pub/Sub's ack deadline is at most ten minutes. */
  ackDeadlineSecs: { min: 1, max: 600, default: 60 },
  maxDeliveries: { min: 1, max: 1000, default: 5 },
  pollIntervalSecs: { min: 1, default: 60 },
  listConnections: { min: 1, max: 32, default: 1 },
  sqlBatch: { min: 1, max: 100_000, default: 100_000 },
} as const;

/** What the HTTP, Prometheus and OTLP destinations share: each POSTs to its url over the HTTP destination core. */
type HttpRequestsDto = TlsDto & {
  id: string;
  exceptions?: ExceptionsDto;
  /** Zone to the address a worker in that zone sends to instead of `url`. */
  zoneUrls?: Record<string, string>;
  /** Header name to its value, committed to the config repository. */
  headers?: Record<string, string>;
  /** Header name to where its value lives. */
  credentials?: Record<string, SecretRef>;
  inFlight?: number;
  maxRequestBytes?: ByteCount;
  stallAfterSecs?: number;
};

/** A destination, discriminated on `type`. A union rather than one flat
 * shape: the two kinds share only `id`, and the loader rejects unknown
 * fields, so a Kafka field left on an Elasticsearch destination would stop
 * the bundle loading. */
export type DestinationDto = Filed & DestinationSettings;

/** A destination's settings, by its `type`. */
export type DestinationSettings =
  | (TlsDto & {
      id: string;
      type: 'kafka';
      exceptions?: ExceptionsDto;
      brokers: string;
      defaultTopic: string;
      /** How each record is written. Absent is `json`. `avro` frames each row with its record's schema's id in
       * `schemaRegistry`. */
      format?: StreamFormat | 'avro';
      /** The field `text` or `bytes` writes, and only those. Absent is `_raw` for `text`, `__source.bytes` for
       * `bytes`. */
      field?: string;
      compression?: Compression;
      compressionLevel?: number;
      /** Absent is `all`. */
      acks?: Acks;
      idempotent?: boolean;
      stallAfterSecs?: number;
      /** Where `format` is `avro`: the registry each route's record is registered with. */
      schemaRegistry?: SchemaRegistry;
    } & OtherKeys &
      KafkaProps)
  | (EventHubsSignIn & {
      id: string;
      type: 'eventHubs';
      exceptions?: ExceptionsDto;
      /** The namespace: its name in Azure's public cloud, its host name in
       * another cloud, or `host:port`. */
      namespace: string;
      /** The event hub a row goes to when it names none. */
      defaultEventHub: string;
      /** As a Kafka destination's. */
      format?: StreamFormat | 'avro';
      field?: string;
      /** Event Hubs takes no other codec. */
      compression?: 'none' | 'gzip';
      compressionLevel?: number;
      stallAfterSecs?: number;
      schemaRegistry?: SchemaRegistry;
    } & OtherKeys)
  | (TlsDto & {
      id: string;
      type: 'elasticsearch';
      exceptions?: ExceptionsDto;
      url: string;
      /** Zone to the address a worker in that zone sends to instead of `url`. */
      zoneUrls?: Record<string, string>;
      defaultIndex: string;
      auth?: SecretRef;
      /** Basic auth, in place of `auth`: `username` and `password` together. */
      username?: string;
      password?: SecretRef;
      action?: BulkAction;
      /** The row field each document's id is read from. Absent is `__destination.id`. */
      idField?: string;
      /** Absent is `gzip`. */
      compression?: HttpCompression;
      compressionLevel?: number;
      inFlight?: number;
      maxBulkBytes?: ByteCount;
      stallAfterSecs?: number;
      /** Whether a worker learns the cluster's nodes from `url` and spreads its requests across them. */
      sniff?: boolean;
      /** The node attribute naming a node's zone. Only with `sniff`; absent is `zone`. */
      zoneAttribute?: string;
      /** Whether a worker creates the data streams it writes to. Only with `create`. */
      autoCreate?: boolean;
      /** The admin's component templates each created index template lists. Only with `autoCreate`. */
      componentTemplates?: string[];
      /** Only with `autoCreate`. */
      templatePriority?: number;
    })
  | (TlsDto & {
      id: string;
      type: 'splunkHec';
      exceptions?: ExceptionsDto;
      /** The collector's base address; the destination adds the endpoint paths. */
      url: string;
      /** Zone to the address a worker in that zone sends to instead of `url`. */
      zoneUrls?: Record<string, string>;
      token: SecretRef;
      index?: string;
      sourcetype?: string;
      source?: string;
      host?: string;
      endpoint?: SplunkEndpoint;
      /** How each record is written: `json` or `text` on the event endpoint, any on the raw. Absent is `json`. */
      format?: StreamFormat;
      /** The field `text` or `bytes` writes, and only those. Absent is `_raw` for `text`, `__source.bytes` for
       * `bytes`. */
      field?: string;
      acknowledgement?: SplunkAcknowledgement;
      /** Absent is `gzip`. */
      compression?: HttpCompression;
      compressionLevel?: number;
      inFlight?: number;
      maxRequestBytes?: ByteCount;
      stallAfterSecs?: number;
    })
  | (HttpRequestsDto & {
      type: 'http';
      /** The whole address each request is POSTed to. */
      url: string;
      /** How a batch goes into requests. Absent is `lines`. */
      body?: HttpBody;
      /** How each record is written. Absent is `json`. A JSON array holds only `json`; `bytes` goes only
       * `single`. */
      format?: StreamFormat;
      /** The field `text` or `bytes` writes, and only those. Absent is `_raw` for `text`, `__source.bytes` for
       * `bytes`. */
      field?: string;
      /** What `text` in `lines` does with a row that holds a line break, and only that. Absent is `escape`. */
      newlines?: Newlines;
      /** Absent is `none`. */
      compression?: HttpCompression;
      compressionLevel?: number;
    })
  | (HttpRequestsDto & {
      type: 'prometheus';
      /** The store's remote_write endpoint, the whole address each request is POSTed to. */
      url: string;
      /** The remote_write protocol version sent. Absent is `1.0`. */
      version?: '1.0' | '2.0';
    })
  | (HttpRequestsDto & {
      type: 'otlp';
      /** The OTLP endpoint. Each request goes to its signal's path after it: `/v1/logs`, `/v1/metrics` or
       * `/v1/traces`. */
      url: string;
      /** The signal it sends. Absent is `logs`. */
      signal?: OtlpSignal;
      /** Absent is `gzip`. */
      compression?: HttpCompression;
      compressionLevel?: number;
    })
  | (TlsDto &
      EntraSignIn & {
        id: string;
        type: 'logAnalytics';
        exceptions?: ExceptionsDto;
        /** The rule's logs ingestion endpoint, or the data collection endpoint linked to it. */
        endpoint: string;
        /** The rule's immutable id, `dcr-` and 32 hex digits. */
        ruleId: string;
        /** The rule's stream the rows go to, such as `Custom-Events_CL`. */
        stream: string;
        inFlight?: number;
        maxRequestBytes?: ByteCount;
        stallAfterSecs?: number;
      })
  | (ObjectSettings &
      CloudSettings &
      S3Access & {
        id: string;
        type: 's3';
        exceptions?: ExceptionsDto;
        bucket: string;
        kmsKeyId?: string;
      })
  | (ObjectSettings &
      CloudSettings &
      GcsAccess & {
        id: string;
        type: 'gcs';
        exceptions?: ExceptionsDto;
        bucket: string;
      })
  | (ObjectSettings &
      CloudSettings &
      AzureAccess & {
        id: string;
        type: 'azureBlob';
        exceptions?: ExceptionsDto;
        container: string;
      })
  | (ObjectSettings &
      SftpAccess & {
        id: string;
        type: 'sftp';
        exceptions?: ExceptionsDto;
        /** Absolute, or under the user's home directory. Absent is the home directory. It must exist. */
        directory?: string;
      })
  | (IcebergTable & {
      id: string;
      type: 'iceberg';
      exceptions?: ExceptionsDto;
      /** The partition spec a created table takes: `host`, `day(ts)`, `bucket(16, id)`, `truncate(4, name)`. */
      partitionBy?: string[];
      /** The columns a table is sorted by when the pipeline names no sort order. */
      sortOrder?: string[];
      /** The format version a created table takes. Absent is 2. */
      formatVersion?: 2 | 3;
      /** How each Parquet file compresses its columns. Absent is `zstd`. */
      compression?: Compression;
      compressionLevel?: number;
      /** Parts of one file uploading at once. */
      inFlight?: number;
      maxObjectBytes?: ByteCount;
      stallAfterSecs?: number;
      /** Seconds files stay open before they are committed. Within `LIMITS.fileIntervalSecs`. */
      fileIntervalSecs?: number;
      /** Whether each commit adds its rows to the table's distinct-value counts. Absent is on. */
      countDistinctValues?: boolean;
    } & OtherKeys &
      TableChanges)
  | (DeltaTable & {
      id: string;
      type: 'delta';
      exceptions?: ExceptionsDto;
      /** The columns a created table is partitioned by, each a top-level column of the record. */
      partitionBy?: string[];
      /** The columns a table is sorted by when the pipeline names no sort order. */
      sortOrder?: string[];
      /** How each Parquet file compresses its columns. Absent is `zstd`. */
      compression?: Compression;
      compressionLevel?: number;
      /** Parts of one file uploading at once. */
      inFlight?: number;
      maxObjectBytes?: ByteCount;
      stallAfterSecs?: number;
      /** Seconds files stay open before they are committed. Within `LIMITS.fileIntervalSecs`. */
      fileIntervalSecs?: number;
    } & OtherKeys &
      TableChanges)
  | (SqlConnection & {
      type: 'postgres';
      exceptions?: ExceptionsDto;
      /** The table, as `schema.table` or `table`. It must exist. */
      table: string;
      inFlight?: number;
      stallAfterSecs?: number;
    } & OtherKeys);

/** Whether a table destination creates its missing table, adds the record's new fields to it as columns, and
 * maintains it after each commit. Absent is on, except that `maintainTable` is off by default for a
 * table in S3 Tables (`iceberg.ts`, `inS3Tables`). */
export interface TableChanges {
  autoCreate?: boolean;
  evolveSchema?: boolean;
  maintainTable?: boolean;
  /** The size of a sorted file cluster. If absent, 100 GiB. */
  sortedFileClusterBytes?: ByteCount;
}

/** What a destination that writes the route's record type writes of an object's other keys, the keys an open
 * struct holds that none of its fields declares. Absent `otherKeys` is `column`: all of them in one column, named
 * by `otherKeysColumn`, or `rest` when that is absent. `each` writes each key in a column of its own. */
export interface OtherKeys {
  otherKeys?: 'column' | 'drop' | 'each';
  otherKeysColumn?: string;
}

/** What a Delta or Iceberg source reads of its table. */
export interface TableRead {
  id: string;
  /** Each field of the record, read from the table's column of the same name. */
  fields: SqlField[];
  /** Where it starts the first time it runs, a time being when rows were committed. Absent is `earliest`. */
  start?: StartPosition;
  /**
   * What it sends of a commit that replaces files, when neither row tracking nor change data files tell which rows
   * changed. Absent is `read`.
   */
  rewrittenFiles?: 'read' | 'skip';
  /** Absent is 60. */
  pollIntervalSecs?: number;
}

/** Where an Iceberg table's catalog is and how it is signed in to, and how the table's storage is reached and signed
 * for, as the Iceberg source and destination both name it. */
export type IcebergTable = TlsDto &
  S3Access & {
    /** The REST catalog's base address, before `/v1`. */
    catalog: string;
    /** Absent is the catalog's default warehouse. */
    warehouse?: string;
    /** The table's namespace, its levels joined by `.`. */
    namespace: string;
    table: string;
    /** A bearer token for the catalog. Not with `clientId` or `signingName`. */
    token?: SecretRef;
    /** OAuth client credentials: `clientId` and `clientSecret` together. */
    clientId?: string;
    clientSecret?: SecretRef;
    /** Where client credentials are exchanged for a token. Absent is the catalog's own `/v1/oauth/tokens`. */
    tokenUrl?: string;
    scope?: string;
    /** Signs every catalog call with AWS Signature Version 4 for this service, `glue` or `s3tables`. Not with
     * `token` or `clientId`. */
    signingName?: string;
  };

/** Where a Delta table is, and how its storage is reached and signed for, as the Delta source and destination both
 * name it. */
export type DeltaTable = TlsDto &
  S3Access & {
    /** The table's root, `s3://bucket/path`. Exactly one of `location` and `unityCatalog`. */
    location?: string;
    /** A Unity Catalog external table, whose root and storage credentials the catalog gives. */
    unityCatalog?: UnityCatalog;
  };

/** A Databricks Unity Catalog table, signed in to as a service principal with OAuth client credentials. */
export interface UnityCatalog {
  /** The workspace's address and nothing after its host, as `https://dbc-1234.cloud.databricks.com`. */
  workspace: string;
  /** The table's three-part name, `catalog.schema.table`. */
  table: string;
  /** The service principal's OAuth client id. */
  clientId: string;
  clientSecret: SecretRef;
}

/** Where Google Cloud is reached and how its requests are signed, as the GCS destination and the Pub/Sub/GCS source
 * both name it. */
export interface GcsAccess {
  /** Another Cloud Storage address, such as an emulator's. Absent is Google's. */
  endpoint?: string;
  /** A service account's JSON key. Absent takes the host's Application Default Credentials. */
  serviceAccountKey?: SecretRef;
}

/** Where an Azure storage account is reached and how its requests are signed, as the Azure Blob destination and the
 * Queue/Azure Blob source both name it. */
export interface AzureAccess {
  account: string;
  /** Another address, such as Azurite's or a sovereign cloud's. Absent is the public cloud's. */
  endpoint?: string;
  /** Where `clientSecret` is exchanged for a token. Absent is the one in the cloud `endpoint` is in. */
  authEndpoint?: string;
  /** At most one of `accessKey`, `sasToken`, `clientSecret` and `managedIdentityClientId`. None takes the host's
   * managed identity. */
  accessKey?: SecretRef;
  sasToken?: SecretRef;
  /** A service principal: all three or none. */
  tenantId?: string;
  clientId?: string;
  clientSecret?: SecretRef;
  /** Which of the host's managed identities signs in: a user-assigned one's client id. */
  managedIdentityClientId?: string;
}

/** How an Event Hubs source or destination signs in to its namespace. */
export interface EventHubsSignIn {
  /** At most one of `connectionString`, `clientSecret` and `managedIdentityClientId`. None takes the host's managed
   * identity. */
  connectionString?: SecretRef;
  /** A service principal: all three or none. */
  tenantId?: string;
  clientId?: string;
  clientSecret?: SecretRef;
  /** Where `clientSecret` is exchanged for a token. Absent is the one in the cloud the namespace is in. */
  authEndpoint?: string;
  /** Which of the host's managed identities signs in: a user-assigned one's client id. */
  managedIdentityClientId?: string;
}

/** How a client signs in to an Azure service with Entra ID, as `EventHubsSignIn` does less its connection string. */
export type EntraSignIn = Omit<EventHubsSignIn, 'connectionString'>;

/** Where AWS is reached and how its requests are signed, as the S3 destination and the SQS/S3 source both name it. */
export interface S3Access {
  /** Absent takes the host's. */
  region?: string;
  /** An S3-compatible service's address. Absent is AWS. */
  endpoint?: string;
  /** Where `roleArn` is assumed: STS, or IAM Roles Anywhere. Absent means the region's STS, or Roles Anywhere in
   * the trust anchor's region. */
  authEndpoint?: string;
  /** Both or neither. Neither takes the host's credentials. */
  accessKeyId?: SecretRef;
  secretAccessKey?: SecretRef;
  /** A role to assume, for a bucket in another account. */
  roleArn?: string;
  /** What the role's trust policy asks the caller to quote. Only STS reads it. */
  externalId?: string;
  /** All three or none: the certificate, from Admin -> Certificates, that signs in to assume `roleArn` through IAM
   * Roles Anywhere in place of an access key, and the trust anchor and the profile that admit it. */
  rolesAnywhereCertificate?: string;
  trustAnchorArn?: string;
  profileArn?: string;
}

/** Where an SFTP server is reached, which server it must be, and how this side signs in, as the SFTP source and
 * destination both name it. */
export interface SftpAccess {
  host: string;
  /** Absent is `SFTP_PORT`. */
  port?: number;
  username: string;
  /** Exactly one of `password` and `privateKey`. */
  password?: SecretRef;
  /** An OpenSSH private key, unencrypted. */
  privateKey?: SecretRef;
  /** The server's public key as OpenSSH writes it, `ssh-ed25519 AAAA…`: the one server this connects to. */
  hostKey: string;
}

/** `SftpAccessDto::DEFAULT_PORT`. */
export const SFTP_PORT = 22;

/** The shortest `stallAfterSecs` an SFTP destination takes
 * (`config_file::load::destination::sftp::SFTP_MIN_STALL_AFTER`): a write is cut off at it, and a sign-in must finish
 * within it. */
export const SFTP_MIN_STALL_AFTER = 15;

/** What a listing source reads first: every object its first listing finds, or only what arrives after it. `new`
 * needs `afterCommit` `keep`, whose ledger records the first listing as read. */
export type ListStart = 'everything' | 'new';

/** When a listing source reads an object it lists: as soon as a listing shows it, once two listings in a row find it
 * unchanged, or once the poll interval has passed since its last write. */
export type ReadWhen = 'immediately' | 'unchanged' | 'settled';

/** What a listing source does with an object once every record of it is committed: leaves it and records it in
 * its ledger, deletes it, or moves it under `movePrefix`. */
export type AfterCommit = 'keep' | 'delete' | 'move';

/** What every receiver takes, mirroring `config_file::dto::ReceiverSettingsDto`: where it listens, the TLS it serves
 * and how large a request it reads. Every worker of the group listens on `port`, at the address its own startup
 * settings name. */
export interface ReceiverSettings extends Pick<
  TlsDto,
  'certificate' | 'trustedAuthorities' | 'senderFingerprints' | 'senderNames'
> {
  port: number;
  /** Absent is `LIMITS.receiverRequestBytes.default`. */
  maxRequestBytes?: number;
  /** Absent answers a request once received. Only a receiver that answers each request takes it. */
  answerAfterDelivery?: boolean;
}

/** How many connections a receiver holds open over TCP, mirroring `config_file::dto::ConnectionLimitsDto`. */
export interface ConnectionLimits {
  /** Absent, as many as the worker's budget for every receiver's connections. */
  maxConnections?: number;
  /** Absent, as many as `maxConnections`. */
  maxConnectionsPerSender?: number;
  /** Absent keeps an idle connection open while there is room. */
  idleTimeoutSecs?: number;
}

/** A token a HEC receiver admits, mirroring `config_file::dto::HecTokenDto`. */
export type HecToken = {
  token: SecretRef;
  /** Whether its senders use indexer acknowledgement, as Splunk's `useACK`. Absent is not. */
  acknowledgement?: boolean;
};

/** How an S2S receiver breaks one sourcetype's stream into events, mirroring `config_file::dto::SourcetypeDto`. */
export type Sourcetype = {
  /** A pattern whose first capture group is where an event ends, the group dropped, as Splunk's `LINE_BREAKER`. */
  lineBreaker?: string;
};

/** What every API source takes besides where it asks and how it signs in. */
export interface ApiSettings extends TlsDto {
  /** Seconds from the start of one poll to the start of the next. Absent is `LIMITS.pollIntervalSecs.default`. */
  pollIntervalSecs?: number;
  /** What the first poll asks for. Absent is `everything`. */
  start?: ListStart;
}

/** What every listing source takes besides where it lists and how it signs in. */
export interface ListingSettings extends ReadFormat, FramingSettings {
  /** Only keys that start with it. Absent is all of them. */
  prefix?: string;
  /** As a Kafka source's. */
  encoding?: string;
  /** Seconds from the start of one listing to the start of the next. Absent is
   * `LIMITS.pollIntervalSecs.default`. */
  pollIntervalSecs?: number;
  /** How many ranges of the keys are listed at once. Only for a kind that `LISTED` says lists in ranges. Absent is
   * `LIMITS.listConnections.default`. */
  listConnections?: number;
  /** Absent is `everything`. */
  start?: ListStart;
  /** Absent is `keep`. */
  afterCommit?: AfterCommit;
  /** Where `move` puts an object, in place of `prefix`. Named with `move` and only then. */
  movePrefix?: string;
  /** Absent is the kind's default, `LISTED`'s `readWhen`. */
  readWhen?: ReadWhen;
}

/** What a row written as one line does when it holds a line break. */
export type Newlines = 'escape' | 'refuse';

/** How a stream's bytes become records, an object source's objects, what a socket receiver's senders send over
 * TCP, an HTTP receiver's request bodies or an HTTP API's answers: one per line, the whole stream as one, one per
 * line, its escapes read back as a smeltr destination wrote them, one per message or record that says its own
 * length, one per so many bytes, or one per syslog message (RFC 6587).
 * `lines` and `syslog` take the source's `lineBreaker`, a regex whose first capture group is where a record ends,
 * the group dropped, as Splunk's `LINE_BREAKER`; absent, a record ends at a line end. */
export type Framing = 'lines' | 'object' | 'escapedLines' | 'lengthPrefix' | 'fixed' | 'syslog';

/** Mirrors `config_file::dto::FramingSettingsDto`. */
export interface FramingSettings {
  /** Absent is the kind's own: `object` for the two HTTP kinds, `lines` for the rest. */
  framing?: Framing;
  lineBreaker?: string;
  /** `lengthPrefix` only, and required there. */
  lengthPrefix?: LengthPrefix;
  /** `fixed` only, and required there: how many bytes every record is. */
  fixedBytes?: number;
}

/** Where a message's or record's length is and what it counts, mirroring `config_file::dto::LengthPrefixDto`. */
export interface LengthPrefix {
  /** How many bytes come before the length. Absent is none. */
  offset?: number;
  /** How many bytes the length is, 1 to 8. */
  bytes: number;
  /** Absent is `big`. */
  order?: 'big' | 'little';
  /** What the length counts: the bytes after it, or the whole message or record, its header and length included.
   * Absent is `rest`. */
  counts?: 'rest' | 'message';
}

/** An object store's kind, as a destination names it and as an object source's access is drawn. */
export type ObjectStore = CloudStore | 'sftp';

/** An object store reached over HTTPS: a cloud's. */
export type CloudStore = 's3' | 'gcs' | 'azureBlob';

/** What every object store destination writes, and how much at once. */
export interface ObjectSettings extends OtherKeys {
  /** What every object key starts with, for a row with no `__destination.prefix`. `%Y %m %d %H %M` are the
   * write time, UTC. Absent is `OBJECT_PREFIX`. */
  prefix?: string;
  /** How each record is written: one JSON document per line, a JSON array, a Parquet file, the bare text of
   * `field`, or the bytes of `field`. Absent is `ndjson`. */
  format?: ObjectFormat;
  /** The field `text` or `bytes` writes, and only those. Absent is `_raw` for `text`, `__source.bytes` for
   * `bytes`. */
  field?: string;
  /** What `text` or `bytes` does with a row that holds a line break. Absent is `escape`. */
  newlines?: Newlines;
  /** How `parquet` holds a variant: its JSON text, or Parquet's own variant. Absent is `json`. */
  variant?: 'json' | 'native';
  /** Absent is `zstd` for `parquet`, and `gzip` for every other format. */
  compression?: Compression;
  compressionLevel?: number;
  inFlight?: number;
  maxObjectBytes?: ByteCount;
  stallAfterSecs?: number;
  /** Seconds a file stays open, taking batch after batch, before it is finished. */
  fileIntervalSecs?: number;
}

/** What an object store destination reached over HTTPS takes besides its `ObjectSettings`. */
export interface CloudSettings extends TlsDto {
  /** One of `STORAGE_CLASSES` for the kind. Absent is the bucket's default. */
  storageClass?: string;
}

export type ObjectFormat = 'ndjson' | 'json' | 'parquet' | 'avro' | 'csv' | 'text' | 'bytes';

/** What a Kafka, Splunk HEC or HTTP destination writes: the record as JSON, one field's text, or one field's bytes. */
export type StreamFormat = 'json' | 'text' | 'bytes';

/** What each cloud takes as an object's storage class, mirroring `io::objects` (`S3_STORAGE_CLASSES`,
 * `GCS_STORAGE_CLASSES`, `AZURE_ACCESS_TIERS`). The load refuses any other. */
export const STORAGE_CLASSES: Record<CloudStore, readonly string[]> = {
  s3: [
    'STANDARD',
    'REDUCED_REDUNDANCY',
    'STANDARD_IA',
    'ONEZONE_IA',
    'INTELLIGENT_TIERING',
    'GLACIER',
    'GLACIER_IR',
    'DEEP_ARCHIVE',
    'SNOW',
  ],
  gcs: ['STANDARD', 'NEARLINE', 'COLDLINE', 'ARCHIVE'],
  azureBlob: ['Hot', 'Cool', 'Cold', 'Archive'],
};

export type SplunkEndpoint = 'event' | 'raw';
export type SplunkAcknowledgement = 'indexer' | 'receipt';

/** One delivery rule: an optional condition over the pipeline's output,
 * and the destination ids a matching row goes to.
 *
 * `when` sees every field the pipeline left live plus the reserved names,
 * and the pipeline's exception tag. It must resolve to Bool. */
export type DeliverRuleDto = { when?: string; to: string[] };

export interface RouteDto {
  id: string;
  source: string;
  condition: string | null;
  pipeline: string;
  /** Where this route's output goes. Rules are additive: a row matching
   * two goes to the union of their destinations, once each. Omitted or
   * empty delivers nowhere. */
  deliver?: DeliverRuleDto[];
  /** Laid over the group's `exceptions`, for every kind but the delivery ones. */
  exceptions?: ExceptionsDto;
}

/** The tag field's default, which the config omits. */
export const TAG_FIELD = 'smeltr.exception';

/** Whether `path` is the default tag field or within it. */
export function isTagField(path: string): boolean {
  return path === TAG_FIELD || path.startsWith(`${TAG_FIELD}.`);
}

/** `steps` stays raw `StepDto[]` JSON; `pipeline.ts`'s `stepsFromDto`
 * converts it on demand, so the pipelines list never pays for that. */
export interface PipelineDto extends Filed {
  id: string;
  name: string;
  steps: unknown[];
  /** The schemas its rows are held to, by their ids in the bundle. */
  produces?: string[];
}

/** A shared lookup table, referenced by id from any `lookup` step. A file's
 * columns are read from the file itself (`getLookupColumns`).
 *
 * `path` is relative to the bundle declaring the table (`lookups/<name>`,
 * which is what the upload hands back), so the same commit resolves on the
 * leader and on every worker. An absolute path is for a file a deployment
 * mounts rather than commits. */
/** A lookup table, and the type of each column or MMDB path it names in `fields`: one it does not name reads as a
 * `variant`. A type is in a declared field's spelling. */
export type LookupTableDto = { fields?: { name: string; type: unknown }[] } & (
  | {
      id: string;
      type: 'csv';
      path: string;
      delimiter: string;
      /** Edited rows, as the file's whole text: Save writes it as a new file and sets `path` to
       * it. Sent only for a table whose rows were edited. */
      contents?: string;
    }
  | { id: string; type: 'inline'; headers: string[]; rows: string[][] }
  | { id: string; type: 'mmdb'; path: string }
);

/** A named grok pattern, declared once for a bundle and named as `%{id}` from any grok in its group. */
export interface GrokPatternDto {
  id: string;
  pattern: string;
}

/** A bundle's own schema (`src/schema.rs`): a table of fields, named by id from the pipelines that produce it and
 * the destinations that accept it. */
export interface SchemaDto {
  id: string;
  /** Shown for it. The id where absent. */
  title?: string;
  description?: string;
  fields: SchemaFieldDto[];
}

/** How much a schema asks of a row for one field, inside the object its path names where that object is there. A
 * row lacking a required field breaks the schema; one lacking a recommended field is told so. */
export type Requirement = 'required' | 'recommended' | 'optional';

/** One field of a schema: a row of its table. */
export interface SchemaFieldDto {
  /** Its keys from the record's root, dotted. */
  field: string;
  /** What it must hold, spelled as a declaration spells a type: `str`, `array<i64>`, `{...}` for an object. */
  type: string;
  /** Whether a row must hold it, should, or may. Absent is optional. */
  requirement?: Requirement;
  description?: string;
  /** A value it may hold, as text. */
  example?: string;
  /** How it maps in an Elasticsearch index: its mapping, laid over the one its type has. */
  elasticsearch?: { type: string; [parameter: string]: unknown };
}

export interface FileConfigDto {
  version: number;
  /** What each exception does to its row, under each route's own. Absent leaves the built-in answers. The group's
   * own manifest, so `shared/` never carries one. */
  exceptions?: ExceptionsDto;
  sources: SourceDto[];
  destinations: DestinationDto[];
  pipelines: PipelineDto[];
  routes: RouteDto[];
  lookupTables: LookupTableDto[];
  grokPatterns: GrokPatternDto[];
  schemas?: SchemaDto[];
  /** A group's display name, from its manifest. Absent shows the id. */
  name?: string;
}

/** Reads are lenient: `config` holds whatever parsed, and `errors` says
 * what does not currently validate. `ok: false` with a populated `config`
 * is a warning, not a failed load. */
export interface GetConfigResult {
  ok: boolean;
  errors: ApiError[];
  config: FileConfigDto | null;
  /** The commit this was read at. */
  commit?: string;
}

export interface ListPipelinesResult {
  ok: boolean;
  errors: ApiError[];
  pipelines: PipelineDto[];
  commit?: string;
}

export interface GetPipelineResult {
  ok: boolean;
  errors: ApiError[];
  pipeline: PipelineDto | null;
  commit?: string;
}

/** Methods that change nothing, so the leader asks nothing of them beyond a
 * session. Everything else echoes the CSRF value. */
const SAFE = new Set(['GET', 'HEAD', 'OPTIONS']);

/** The one place every call goes, which is why the session lives here rather
 * than in each of them: the CSRF header on unsafe methods, and a refusal
 * reported once so the shell can show the sign-in screen instead of
 * thirty-seven screens each showing an error.
 *
 * Every failure is reported to the error bar the same way (`errors.svelte.ts`),
 * by `weight`: a refusal, an answer that is not JSON, or no answer at all. An
 * answer the caller shows itself (`HANDLED`) is not a failure to show. */
async function apiJson<T>(url: string, init?: RequestInit, weight: Weight = 'bar'): Promise<T> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const call = errors.call(method, url, weight);
  let answer: T;
  try {
    answer = await send<T>(url, method, init);
  } catch (e) {
    throw failed(call, e);
  }
  answered(call, answer);
  return answer;
}

/** What a call that threw throws on: reported, unless it is quiet and its caller shows it. */
function failed(call: Call, e: unknown): unknown {
  if (call.weight === 'quiet' || e instanceof Reported) return e;
  errors.report(call, [bareError(errorMessage(e))]);
  return new Reported(errorMessage(e), { cause: e });
}

/** Reports what `answer` refused, or what a change it made broke, or clears what `call` reported last. */
function answered(call: Call, answer: unknown): void {
  const body = answer as Record<string, unknown> | null;
  const handled = HANDLED.some((field) => {
    const v = body?.[field];
    return Array.isArray(v) ? v.length > 0 : v !== undefined && v !== null;
  });
  // A save lands whatever it breaks, and answers what it broke beside the commit.
  const changed = !SAFE.has(call.key.split(' ')[0]);
  const shown = body?.ok === false || changed;
  if (shown && Array.isArray(body?.errors) && body.errors.length > 0 && !handled) {
    errors.report(call, body.errors as ApiError[], body.errors as ApiError[]);
  } else {
    errors.cleared(call);
  }
}

/** The fields of an answer that its caller shows itself, errors and all: files
 * both sides changed and what is wrong with a deploy (each a question the
 * page asks), and a read that came back with files it could not read beside
 * the ones it could (`UnreadableFiles`). */
const HANDLED = ['conflicts', 'problems', 'config', 'samples', 'pipelines'];

/** The session ended: the shell shows the sign-in screen, so no page shows it as an error. */
class SignedOut extends Reported {}

/** A request body longer than this goes gzipped. The leader inflates any
 * request; below it, gzip saves next to nothing. */
const GZIP_OVER = 1024;

/** `body` as the leader is sent it: gzipped, with `headers` saying so, when it
 * is text longer than `GZIP_OVER`. */
async function gzipped(body: BodyInit | null | undefined, headers: Headers) {
  if (typeof body !== 'string' || body.length <= GZIP_OVER) return body;
  headers.set('content-encoding', 'gzip');
  const stream = new Response(body).body!.pipeThrough(new CompressionStream('gzip'));
  return new Response(stream).arrayBuffer();
}

async function send<T>(url: string, method: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  if (!SAFE.has(method)) {
    const token = csrf();
    if (token !== null) headers.set('x-smeltr-csrf', token);
  }
  // The leader refuses a body it was not told the type of, so a caller that
  // sends one never has to remember to say so. Never for FormData: the browser
  // sets `multipart/form-data` with the boundary it generated, and naming a
  // type here would strip the boundary and make the body unreadable.
  const body = init?.body;
  if (
    body !== undefined &&
    body !== null &&
    !(body instanceof FormData) &&
    !headers.has('content-type')
  ) {
    headers.set('content-type', 'application/json');
  }

  const res = await fetch(url, { ...init, headers, body: await gzipped(body, headers) });
  if (res.status === 401) {
    signedOut();
    throw new SignedOut('your session ended -- sign in again');
  }
  // What this page was offered came from the access it last read, which a role change can leave
  // behind.
  if (res.status === 403) void recheck();

  const text = await res.text();
  let answer: unknown;
  try {
    answer = JSON.parse(text);
  } catch {
    throw new Error(`HTTP ${res.status}: ${text.slice(0, 300) || res.statusText}`);
  }
  // A refusal is the envelope at its status, and goes to the caller like any answer: a save
  // places its errors on the fields they name. An answer at a failing status that is not one
  // came from something other than the leader.
  if (!res.ok && !refusedAnswer(answer)) {
    throw new Error(`HTTP ${res.status}: ${text.slice(0, 300) || res.statusText}`);
  }
  return answer as T;
}

/** An answer the leader refused: `ok` false, and its errors say why. */
type RefusedAnswer = { ok: false; errors: ApiError[] };

function refusedAnswer(answer: unknown): answer is RefusedAnswer {
  const body = answer as Partial<RefusedAnswer> | null;
  return body?.ok === false && Array.isArray(body.errors);
}

/** A read whose answer is the thing asked for. */
async function readJson<T>(url: string, weight: Weight = 'bar'): Promise<T> {
  return taken(await apiJson<T | RefusedAnswer>(url, undefined, weight), weight);
}

/** `answer`, where it is the thing asked for. A refusal is thrown rather than handed back as that
 * thing: a worker list that came back refused is not an empty fleet. */
function taken<T>(answer: T | RefusedAnswer, weight: Weight): T {
  if (!refusedAnswer(answer)) return answer;
  const why = answer.errors.map((e) => e.message).join('; ');
  // `apiJson` reported it already, unless the caller shows it itself.
  throw weight === 'quiet' ? new Error(why) : new Reported(why);
}

/** A listing in which some files could not be read has `ok` false, with the errors beside the files that were read. A
 * listing refused outright has only `ok` and `errors`, and is thrown as `readJson` throws it. */
async function listing<T>(read: Promise<T | RefusedAnswer>): Promise<T> {
  const answer = await read;
  return Object.keys(answer as object).length > 2 ? (answer as T) : taken(answer, 'bar');
}

// -- the branch being edited ----------------------------------------------
//
// Every config call names the branch it reads or writes and the commit it
// last saw. The leader refuses a save against a branch that has moved past
// that commit, so `configJson` is the one place both travel from.

/** What the fleet runs. It always exists, which is why it is where a
 * branch that stops existing sends you. */
export const MAIN_BRANCH = 'main';
const BRANCH_KEY = 'smeltr-branch';

/** Remembered across visits: a branch is work in flight, and reloading a page
 * onto someone else's default would read a different config than the one that
 * was on screen. A browser that remembers none opens on `main`, what the fleet
 * runs, so its first edit asks where to go (W1). */
function loadBranch(): string {
  return stored(BRANCH_KEY) || MAIN_BRANCH;
}

let branch = loadBranch();
let baseCommit: string | null = null;

export function currentBranch(): string {
  return branch;
}

/** Leave `name` if it is the branch in hand, because it no longer exists:
 * deploying a change deletes its branch, and so does deleting one by hand.
 * Answers whether it had to move, since the caller then owes a reload --
 * a page holds what it read, and what it read was branch-scoped. */
export function leaveBranch(name: string): boolean {
  if (branch !== name) return false;
  setBranch(MAIN_BRANCH);
  return true;
}

/** Raised when a first write starts branch `detail.to` from `main` (W1). The new branch forks from what was read on
 * `main`, so what was typed there is still about it (`edits.ts`). */
export const BRANCH_STARTED_EVENT = 'smeltr:branch-started';

/** Moves to `chosen`, a branch a first write is starting from `main`. */
function startBranch(chosen: string): void {
  setBranch(chosen);
  if (typeof window !== 'undefined')
    window.dispatchEvent(new CustomEvent(BRANCH_STARTED_EVENT, { detail: { to: chosen } }));
}

/** Switch branches. The commit is dropped with it: it names a place on the
 * branch being left. */
export function setBranch(name: string): void {
  branch = name;
  baseCommit = null;
  store(BRANCH_KEY, name);
}

/** Where a call against `current` must land. `main` is what deploys move
 * and is never written to directly (W1); a mutation starting there asks which
 * branch to go on, offering a fresh name, and the first edit starts it. A
 * read, and a mutation already on another branch, stay put. */
export function needsBranch(current: string, method: string | undefined): boolean {
  const mutating = !!method && method !== 'GET';
  return mutating && current === MAIN_BRANCH;
}

/** How a write asks which branch to go to when the editor is on `main` (W1).
 * The shell registers this once; a write that finds nobody registered is
 * refused rather than moved somewhere nobody chose. Answering `null` refuses
 * the write, as when the writer chooses not to save or the prompt is already
 * open for another write. */
let askForBranch: ((suggested: string) => Promise<string | null>) | null = null;

export function onBranchNeeded(ask: (suggested: string) => Promise<string | null>) {
  askForBranch = ask;
}

/** The name the branch prompt offers for an edit of `what`: whoever is signed in, and `what`, numbered past any
 * branch that already has it. Unnumbered when the branches cannot be read; the prompt still checks. */
async function branchFor(what: string): Promise<string> {
  const me = session();
  const who = me.username ?? me.providerLogin?.split('@')[0] ?? '';
  let taken: string[] = [];
  try {
    taken = (await listBranches()).branches.map((b) => b.name);
  } catch {
    // Offered as it is; answering with a branch that exists already takes the ordinary switch.
  }
  return suggestBranchName(who, what, taken);
}

/** What a write refused for want of a branch answers. Not a failure: nothing
 * broke, and the writer can save again. */
function noBranchChosen<T>(): T {
  return {
    ok: false,
    errors: [bareError('not saved -- no branch was chosen to save it on')],
  } as T;
}

// -- the scope being edited -------------------------------------------------
//
// Which bundle a config call reads or writes within the branch: the one every
// group draws on, or one group's own (design doc, Control plane). Kept the
// same way the
// branch is -- module state, persisted, a setter that says a reload is owed --
// so a page that holds what it read is never wrong about which bundle that was.

/** Matches `config_file::SHARED_DIR`. Always exists, which is why it is
 * where a scope that stops existing sends you. */
export const SHARED_SCOPE = 'shared';
const SCOPE_KEY = 'smeltr-scope';

function loadScope(): string {
  return stored(SCOPE_KEY) || SHARED_SCOPE;
}

let scope = loadScope();

/** Whether this browser has a scope stored, rather than starting on `shared`. */
export function scopeStored(): boolean {
  return Boolean(stored(SCOPE_KEY));
}

export function currentScope(): string {
  return scope;
}

/** Switch to scope `name`, and open `hash` there when given. The shell mounts
 * the page in view afresh on a switch, so nothing read under the old scope
 * outlives it. The commit is dropped with it, for the reason `setBranch` gives
 * -- a different scope is a different bundle. */
export function setScope(name: string, hash?: string): void {
  scope = name;
  baseCommit = null;
  store(SCOPE_KEY, name);
  if (typeof window !== 'undefined') {
    // The shell draws the scope -- the chip, the rail's hue and the page
    // itself -- from its own copy. A scope switched from anywhere else has to
    // reach it, or the page says one group while the writes go to another.
    window.dispatchEvent(new CustomEvent(SCOPE_EVENT));
    if (hash !== undefined) location.hash = hash;
  }
}

/** The scope moved. */
export const SCOPE_EVENT = 'smeltr:scope';

/** Leave `name` if it is the scope in hand, because the group it names no
 * longer exists -- a group's manifest can live only on a branch, and that
 * branch can go. Same treatment as `leaveBranch`, and for the same reason: a
 * page holds what it read, and what it read was scope-branded.
 *
 * `setScope` drops the base commit with the scope, since it ordinarily named a bundle this scope
 * no longer reads. `keepBase` overrides that for the one case where it does not: the write that
 * made `name` worth leaving -- deleting the group it named -- already moved the base past that
 * write, on the branch as a whole rather than on any one scope's bundle, and a leave right after
 * must not throw that away and send the next write with no base at all. */
export function leaveScope(name: string, keepBase?: string | null): boolean {
  if (scope !== name) return false;
  setScope(SHARED_SCOPE);
  if (keepBase) baseCommit = keepBase;
  return true;
}

function branched(url: string, name: string = branch): string {
  const sep = url.includes('?') ? '&' : '?';
  return `${url}${sep}branch=${encodeURIComponent(name)}`;
}

/** `rest` within area `inArea`, the chip's unless named: `/api/areas/<area><rest>`. */
function inArea(rest: string, area: string = scope): string {
  return `/api/areas/${encodeURIComponent(area)}${rest}`;
}

/** What a config call needs beyond its URL and its body. Each field is
 * documented on `configJson`, the only thing that reads one. */
interface ConfigCall {
  adopt?: boolean;
  base?: string | null;
  /** How a failure is shown (`apiJson`). */
  weight?: Weight;
}

/** A config call: branch in the query, base commit on a write, and the
 * commit in the answer kept for the next one. A write reaching `main` asks
 * for a branch first (`needsBranch`), so no caller here can forget and every
 * one of them lands the same way a first edit always has.
 * A refused save carries no commit, so the base stays what it was until a
 * read moves it.
 *
 * `adopt` decides whether this call's commit becomes the shared base, and
 * defaults to true: ordinarily a GET here is the page's own primary read,
 * the one its own save is meant to land against, same as a write's commit
 * becomes the base for the write that follows it. Pass `false` for a GET
 * that is not that -- an auxiliary roster fetched beside the page's real
 * read, say -- so it cannot race that read and silently move the base to a
 * commit the editor never actually saw its content at, hiding a real
 * conflict on the save that follows.
 *
 * `base` is the commit this write was made against, for a caller that knows
 * its own. The shared base is the commit of the last adopting read, which is
 * the write's own read for as long as the editor that made it stays on
 * screen. An edit that outlives its read does not have that: the read that
 * would notice the branch moved is the same read that adopts the new head,
 * so by the time such an edit is saved the shared base is the head and the
 * leader has nothing left to refuse. Passing the commit the edit was read at
 * is what keeps the check real. Absent means the shared base, which is right
 * wherever the two are the same thing; `null` means this write is against no
 * commit, which sends no header and skips the check, where absent would fall
 * back to a commit the write was never against. */
async function configJson<T extends { commit?: string | null }>(
  url: string,
  init?: RequestInit,
  { adopt = true, base, weight }: ConfigCall = {},
): Promise<T> {
  const method = init?.method;
  const write = !!method && method !== 'GET';
  if (needsBranch(branch, method)) {
    const chosen = askForBranch ? await askForBranch(await branchFor(editedBy(url))) : null;
    if (!chosen) {
      const refused = noBranchChosen<T>();
      answered(errors.call(method ?? 'GET', url, weight ?? 'bar'), refused);
      return refused;
    }
    // `askForBranch` answers only with a branch this names for the first time -- an existing one
    // takes the caller straight to a reload instead, so its own unseen state is never in play
    // here. The branch a write like that starts still forks from whatever `main` actually is by
    // the time it lands, which can have moved past what the editor read. `setBranch` would drop
    // that reading along with the branch it belonged to; carrying it through as this first
    // write's base lets the server refuse if `main` did move, the same compare-and-swap check
    // every other write already gets.
    const reviewed = baseCommit;
    startBranch(chosen);
    baseCommit = reviewed;
  }
  const headers = new Headers(init?.headers);
  // The two empty values mean different things, so this cannot take a default
  // the way `adopt` does: `undefined` is "I did not say", which
  // takes the shared base, and `null` is "against no commit", which sends
  // nothing.
  const against = base === undefined ? baseCommit : base;
  if (write && against) {
    headers.set('x-smeltr-base-commit', against);
  }
  const result = await apiJson<T>(branched(url), { ...init, headers }, weight);
  if (result.commit && adopt) {
    baseCommit = result.commit;
  }
  // A refused save carries no commit, so this fires only where the branch
  // really moved. The shell's review bar counts what is waiting on it, and
  // nothing else would tell it that number just changed.
  if (result.commit && write && typeof window !== 'undefined') {
    window.dispatchEvent(new CustomEvent(SAVED_EVENT));
  }
  return result;
}

/** A request sending `body` as JSON; `send` names its type. */
function json(method: 'POST' | 'PUT' | 'PATCH' | 'DELETE', body: unknown): RequestInit {
  return { method, body: JSON.stringify(body) };
}

export function getConfig(): Promise<GetConfigResult> {
  return configJson(inArea(''));
}

/** A save landed on the branch it was aimed at. */
export const SAVED_EVENT = 'smeltr:saved';

/** One branch's configuration in one scope, read without moving the branch
 * or the scope the rest of the app is pointed at. Naming a change means
 * comparing a branch against `main` in every scope it touched, and none of
 * those reads is where the editor happens to be. */
export function configAt(onBranch: string, inScope: string, at?: string): Promise<GetConfigResult> {
  const q = new URLSearchParams({ branch: onBranch });
  if (at) q.set('at', at);
  return apiJson(`${inArea('', inScope)}?${q}`);
}

/** Pipeline `id` in one scope of one branch, at commit `at`, read as `configAt` reads the whole bundle. Null where
 * that commit has no such pipeline. A standard's schemas run to megabytes, so a check of one pipeline reads it alone. */
export async function pipelineAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<PipelineDto | null> {
  const q = new URLSearchParams({ branch: onBranch, at });
  const res = await apiJson<GetPipelineResult>(
    `${inArea(`/pipelines/${encodeURIComponent(id)}`, inScope)}?${q}`,
    undefined,
    'quiet',
  );
  // A commit read with the pipeline missing answers with that commit; a read that failed answers with none.
  if (!res.ok && !res.commit) throw new Error(res.errors.map((e) => e.message).join('; '));
  return res.pipeline;
}

/** `shared/`'s bundle on the current branch, which a group's pages show beside the group's own, since a group
 * runs the two merged. Null in `shared/` itself, which draws on nothing, and when it cannot be read. */
export async function sharedConfig(): Promise<FileConfigDto | null> {
  if (currentScope() === SHARED_SCOPE) return null;
  return (await configAt(currentBranch(), SHARED_SCOPE)).config ?? null;
}

/** The sources a sample of this scope may stand for, by id: its own, then those of `shared/`. With them, this scope's
 * own and the commit they were read at, which a source added beside them is saved with. */
export async function sourcesInScope(): Promise<{
  ids: string[];
  own: SourceDto[];
  readAt: string | null;
}> {
  // Read as `configAt` reads, so the base commit a save is checked against stays where the page read it.
  const [mine, shared] = await Promise.all([
    configAt(currentBranch(), currentScope()),
    sharedConfig(),
  ]);
  const own = mine.config?.sources ?? [];
  return {
    ids: [...own, ...(shared?.sources ?? [])].map((s) => s.id),
    own,
    readAt: mine.commit ?? null,
  };
}

/** A section of a bundle, by its key in `FileConfigDto`. */
export type ConfigSection =
  'sources' | 'destinations' | 'routes' | 'lookupTables' | 'grokPatterns' | 'schemas' | 'pipelines';

/** What Undo changes puts back: one object, or one file no section owns by
 * its path in the scope's bundle. */
export type UndoTarget = { section: ConfigSection; id: string } | { path: string };

/** Undo changes: put `what` back the way it was where `onBranch` left
 * `main`, as a new save on that branch. Names the branch and scope itself,
 * since a review can act on a branch the editor is not on. `base` is the
 * commit the caller read the branch at; the leader refuses the save if the
 * branch has moved past it. */
export async function undoChanges(
  onBranch: string,
  inScope: string,
  what: UndoTarget,
  base: string,
): Promise<MutationResult> {
  const q = new URLSearchParams({ branch: onBranch });
  // Refused beside the undo that asked.
  const result = await apiJson<MutationResult>(
    `${inArea('/undo', inScope)}?${q}`,
    {
      method: 'POST',
      headers: { 'x-smeltr-base-commit': base },
      body: JSON.stringify(what),
    },
    'quiet',
  );
  if (result.commit && typeof window !== 'undefined') {
    window.dispatchEvent(new CustomEvent(SAVED_EVENT));
  }
  return result;
}

export function putDestinations(
  destinations: DestinationDto[],
  base?: string | null,
): Promise<MutationResult> {
  return configJson(inArea('/destinations'), json('PUT', destinations), { base });
}

/** What the leader reads out of a PEM: every certificate in it, or why it is
 * not one. Asked of the leader because `leader::tls` already reads PEM, and a
 * second reading in the browser would drift from the one a save is judged by. */
export async function describeCertificates(
  pem: string,
): Promise<{ certificates: DescribedCertificate[] } | { error: string }> {
  const answer = await post<{
    ok: boolean;
    errors: ApiError[];
    certificates?: DescribedCertificate[];
  }>('/api/preview/certificate', { pem }, 'quiet');
  return answer.ok
    ? { certificates: answer.certificates ?? [] }
    : { error: answer.errors.map((e) => e.message).join('; ') };
}

/** Any of the sources, the routes and a group's `exceptions` setting, in one commit. A part left out stays as it is;
 * a `null` `exceptions` gives the built-in answers. `shared/` takes no `exceptions`. */
export function putSourcesAndRoutes(
  saved: {
    sources?: SourceDto[];
    routes?: RouteDto[];
    exceptions?: ExceptionsDto | null;
  },
  base?: string | null,
): Promise<MutationResult> {
  return configJson(inArea('/sources-and-routes'), json('PUT', saved), { base });
}

export function putGrokPatterns(
  grokPatterns: GrokPatternDto[],
  base?: string | null,
): Promise<MutationResult> {
  return configJson(inArea('/grok-patterns'), json('PUT', grokPatterns), { base });
}

export function putSchemas(schemas: SchemaDto[], base?: string | null): Promise<MutationResult> {
  return configJson(inArea('/schemas'), json('PUT', schemas), { base });
}

export function putLookupTables(
  lookupTables: LookupTableDto[],
  base?: string | null,
): Promise<MutationResult> {
  return configJson(inArea('/lookups'), json('PUT', lookupTables), { base });
}

/** A lookup file upload: one commit on the branch, like every other save. */
export interface UploadLookupResult {
  ok: boolean;
  errors: ApiError[];
  /** The path a lookup table should name, relative to its bundle. */
  path?: string;
  commit?: string;
}

/** `delimiter` is a CSV table's own, which the leader reads the file with. `base` is the
 * commit the caller read, as `putLookupTables` takes it. */
export function uploadLookupFile(
  file: File,
  delimiter?: string,
  base?: string | null,
): Promise<UploadLookupResult> {
  const body = new FormData();
  body.append('file', file);
  const q = delimiter ? `?${new URLSearchParams({ delimiter })}` : '';
  return configJson(
    inArea(`/lookups/upload${q}`),
    { method: 'POST', body },
    { base, weight: 'quiet' },
  );
}

/** A CSV lookup file's whole text. */
type LookupFileResult = { ok: boolean; errors: ApiError[]; text?: string; commit?: string };

export function getLookupFile(path: string): Promise<LookupFileResult> {
  const q = new URLSearchParams({ path });
  return configJson(inArea(`/lookups/file?${q}`), undefined, { adopt: false, weight: 'quiet' });
}

/** A CSV lookup file's whole text at commit `at` of `onBranch`, as `configAt` reads a bundle. */
export function lookupFileAt(
  onBranch: string,
  inScope: string,
  path: string,
  at: string,
): Promise<LookupFileResult> {
  const q = new URLSearchParams({ branch: onBranch, path, at });
  return apiJson(`${inArea('/lookups/file', inScope)}?${q}`, undefined, 'quiet');
}

/** An MMDB file's metadata, and with `ip` the record for that address: `null` on a miss. */
export interface LookupMmdbResult {
  ok: boolean;
  errors: ApiError[];
  databaseType: string;
  buildEpoch: number;
  ipVersion: number;
  languages: string[];
  networks: number;
  record?: unknown;
  commit?: string;
}

export interface LookupColumnsResult {
  ok: boolean;
  errors: ApiError[];
  columns?: string[];
  /** Each column with the type its values are guessed to have, as a table's `fields` types it. */
  guessed?: { name: string; type: string }[];
  commit?: string;
}

/** The columns a lookup step can read from a table's file: a CSV's header row, or every path an
 * MMDB file's records give a value at. `area` is the area that declares the table; when absent,
 * the open area. */
export function getLookupColumns(
  table: Extract<LookupTableDto, { type: 'csv' | 'mmdb' }>,
  area?: string,
): Promise<LookupColumnsResult> {
  const q = new URLSearchParams({ path: table.path, type: table.type });
  if (table.type === 'csv') q.set('delimiter', table.delimiter);
  return configJson(inArea(`/lookups/columns?${q}`, area), undefined, {
    adopt: false,
    weight: 'quiet',
  });
}

export function getLookupMmdb(path: string, ip?: string): Promise<LookupMmdbResult> {
  const q = new URLSearchParams(ip ? { path, ip } : { path });
  return configJson(inArea(`/lookups/mmdb?${q}`), undefined, { adopt: false, weight: 'quiet' });
}

// -- files that do not load --------------------------------------------------
//
// A file that does not parse never reaches the section editor that owns it, so it is reached
// here instead: by its path in its area's bundle, as raw text. Saving and deleting one are
// writes like any other, on the branch and against its base.

/** One file of a bundle that does not load. */
export interface UnreadableFileDto {
  /** Its full path in the repository: `shared/system.json`, `groups/west/pipelines/x.json`. */
  path: string;
  why: string;
  /** False for a group's `system.json`, which the group cannot exist without. */
  deletable: boolean;
}

export interface UnreadableFilesResult {
  ok: boolean;
  errors: ApiError[];
  files: UnreadableFileDto[];
  commit?: string;
}

/** The files of `inScope`'s bundle that do not load. Not the page's own read, so it does not
 * move the base. */
export function unreadableFiles(inScope: string = scope): Promise<UnreadableFilesResult> {
  return configJson(inArea('/unreadable', inScope), undefined, { adopt: false });
}

/** `unreadableFiles` at commit `at` of `onBranch`, as `configAt` reads a bundle. */
export function unreadableAt(
  onBranch: string,
  inScope: string,
  at: string,
): Promise<UnreadableFilesResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea('/unreadable', inScope)}?${q}`);
}

export interface ConfigFileResult {
  ok: boolean;
  errors: ApiError[];
  path: string;
  text: string;
  commit?: string;
}

/** The route of a file by its full path in the repository, as `unreadableFiles` lists it: the area the path
 * names, and the rest of it within that area's bundle (`policy::area_of_path`). */
function fileRoute(path: string): string {
  const [top, ...rest] = path.split('/');
  const [area, within] = top === 'groups' ? [rest[0] ?? '', rest.slice(1)] : [top, rest];
  return inArea(`/files/${within.map(encodeURIComponent).join('/')}`, area);
}

/** One file's raw text, by its full path. The path names its area, so the chip's is not used. */
export function getConfigFile(path: string): Promise<ConfigFileResult> {
  return configJson(fileRoute(path));
}

export function putConfigFile(
  path: string,
  text: string,
  base?: string | null,
): Promise<MutationResult> {
  return configJson(fileRoute(path), json('PUT', { text }), { base });
}

export function deleteConfigFile(path: string, base?: string | null): Promise<MutationResult> {
  return configJson(fileRoute(path), { method: 'DELETE' }, { base });
}

export function listPipelines(): Promise<ListPipelinesResult> {
  return listing(configJson(inArea('/pipelines')));
}

export function getPipeline(id: string): Promise<GetPipelineResult> {
  return configJson(inArea(`/pipelines/${encodeURIComponent(id)}`));
}

export function putPipeline(
  id: string,
  pipeline: PipelineDto,
  base?: string | null,
): Promise<MutationResult> {
  return configJson(inArea(`/pipelines/${encodeURIComponent(id)}`), json('PUT', pipeline), {
    base,
  });
}

export function deletePipeline(id: string): Promise<MutationResult> {
  return configJson(inArea(`/pipelines/${encodeURIComponent(id)}`), { method: 'DELETE' });
}

// -- export -----------------------------------------------------------------
//
// One pipeline and what it reads, as a bundle in a zip (`config_file::export`). With `routes`, the export also
// includes the routes that run it, with their sources and destinations.

/** A lookup table an export holds, with the file it reads and that file's size. An inline table reads none. */
export interface ExportTable {
  id: string;
  file?: string;
  bytes?: number;
}

/** A pipeline or route: its id, and its name, which a reader sees in place of an id nobody chose. */
export interface Named {
  id: string;
  name: string;
}

/** What an export holds, by kind and id. */
export interface ExportContents {
  pipelines: Named[];
  lookupTables: ExportTable[];
  grokPatterns: string[];
  schemas: string[];
  /** Each test with the sample it runs over: a sample is exported while a test that reads it is. */
  tests: { id: string; sample: string }[];
  routes: Named[];
  sources: string[];
  destinations: string[];
  /** Each secret and certificate an exported source or destination names, and which of them name it. */
  credentials: ImportCredential[];
}

export type ExportContentsResult = {
  ok: boolean;
  errors: ApiError[];
  commit?: string;
} & Partial<ExportContents>;

function exportRoute(id: string, routes: boolean, rest = '', leftOut: PartId[] = []): string {
  const query = new URLSearchParams();
  if (routes) query.set('routes', 'true');
  if (leftOut.length > 0) query.set('leftOut', JSON.stringify(leftOut));
  const q = query.size > 0 ? `?${query}` : '';
  return inArea(`/pipelines/${encodeURIComponent(id)}/export${rest}${q}`);
}

/** Everything the export of `id` can hold, so a person can choose what to leave out. */
export function exportContents(id: string, routes: boolean): Promise<ExportContentsResult> {
  return configJson<ExportContentsResult>(exportRoute(id, routes, '/contents'), undefined, {
    adopt: false,
  });
}

/** The export itself, without `leftOut`. A plain link rather than a fetch: the browser names the file and puts it
 * where downloads go. */
export function exportUrl(id: string, routes: boolean, leftOut: PartId[]): string {
  return branched(exportRoute(id, routes, '', leftOut));
}

// -- import -----------------------------------------------------------------
//
// An export read into this area (`config_file::Objects`). Sent once without answers, it writes nothing and lists what
// the file holds; sent again with an answer for each taken id and credential, it saves.

/** The kinds of object an export holds. */
export type ImportPart =
  | 'pipeline'
  | 'lookupTable'
  | 'grokPattern'
  | 'schema'
  | 'sample'
  | 'test'
  | 'route'
  | 'source'
  | 'destination';

/** One object the file holds, and how it stands beside this area. A taken one carries both versions as JSON. */
export interface ImportListed {
  part: ImportPart;
  id: string;
  /** What a reader calls a pipeline or route in place of its id, which nobody chose. */
  name?: string;
  standing: 'new' | 'same' | 'taken';
  imported?: string;
  here?: string;
  /** The one here is in shared and the import is into a group, so it can be kept or renamed beside, not replaced. */
  inShared?: boolean;
}

/** A secret or certificate the file's sources and destinations name, and which of them name it. */
export interface ImportCredential {
  name: string;
  certificate: boolean;
  namedBy: string[];
}

/** The answer for a taken id: keep the imported object, keep the one here, or keep both, the imported one renamed. */
export type ImportKeep = { keep: 'imported' } | { keep: 'here' } | { keep: 'renamed'; as: string };

/** One object an import or an export leaves out. */
export interface PartId {
  part: ImportPart;
  id: string;
}

export interface ImportAnswers {
  taken: ({ part: ImportPart; id: string } & ImportKeep)[];
  /** The secret here each one the file names is matched to, by name. */
  secrets: Record<string, string>;
  certificates: Record<string, string>;
  /** The objects not to import. The save is refused if what is left names one that isn't already held where it is imported. */
  leftOut: PartId[];
}

export type ImportResult = {
  ok: boolean;
  errors: ApiError[];
  listed?: ImportListed[];
  credentials?: ImportCredential[];
  /** The commit the area was read at, which the answers are sent against. */
  at?: string;
  /** The commit the import was saved in. */
  commit?: string;
};

/** `file` read into the area `into`, shared or a group: listed when `answers` is absent, saved against `at` when it
 * is present. */
export function importExport(
  file: File,
  into: string,
  answers?: ImportAnswers,
  at?: string,
): Promise<ImportResult> {
  const body = new FormData();
  body.append('file', file);
  if (answers) body.append('answers', JSON.stringify(answers));
  const path = answers ? '/imports' : '/preview/imports';
  return configJson(inArea(path, into), { method: 'POST', body }, { base: at ?? null });
}

/** What a person calls each kind of object, capitalized, as a list of them shows it. */
export const PART_NAMES: Record<ImportPart, string> = {
  pipeline: 'Pipeline',
  lookupTable: 'Lookup table',
  grokPattern: 'Grok pattern',
  schema: 'Schema',
  sample: 'Sample',
  test: 'Test',
  route: 'Route',
  source: 'Source',
  destination: 'Destination',
};

/** One object a move lists: how it stands where it goes, whether it goes, and whether the move needs it. */
export interface MoveRow extends ImportListed {
  ticked: boolean;
  needed: boolean;
}

/** What a move answers: each object it lists, why the ticks cannot move as they are, the commit both areas were read
 * at, and once written, the commit the move made. */
export type MoveResult = MutationResult & {
  rows?: MoveRow[];
  exceptions?: string[];
  at?: string;
};

/** What a mover asks: the object, where it goes, and what goes with it (absent, the least the move takes). What goes
 * replaces whatever the other area holds under its id. */
export interface MoveAsk {
  part: ImportPart;
  id: string;
  to: string;
  also?: { part: ImportPart; id: string }[];
  ticked?: { part: ImportPart; id: string }[];
}

/** What moving `ask` from the chip's area would do. Writes nothing. */
export function previewMove(ask: MoveAsk, base?: string | null): Promise<MoveResult> {
  return configJson(inArea('/preview/moves'), json('POST', ask), { base });
}

/** `ask` from the chip's area, written in one commit against `base`. */
export function moveObjects(ask: MoveAsk, base?: string | null): Promise<MoveResult> {
  return configJson(inArea('/moves'), json('POST', ask), { base });
}

// -- samples ----------------------------------------------------------------
//
// A capture's table under a name, saved beside the config it is authored against
// (`config_file::sample`). A paste and an uploaded file both land here, so a
// preview always runs over a saved sample rather than over whatever was in a
// text box.

/** One record, as the root object a pipeline reads, `$`: its fields, and
 * under `__source` every field its source set. A byte source's record is
 * `{ _raw: text }`. A pasted record was read from nowhere and has no
 * `__source`. One captured at a destination also has the `__destination`
 * fields it was sent with. */
export type SampleRecordDto = Record<string, unknown>;

/** Whether the root key of `path`, a field's path, is internal: smeltr's own, starting `__`, as
 * `plan::tree::is_internal` reads one. A root key the path has to quote
 * (`["__a.b"]`) counts as well. */
export function isInternal(path: string): boolean {
  return path.startsWith('__') || path.startsWith('["__');
}

/** The fields a sample record's source set, if it was read from one. */
export function sampleSource(record: SampleRecordDto): Record<string, unknown> | undefined {
  const source = record.__source;
  return source !== null && typeof source === 'object'
    ? (source as Record<string, unknown>)
    : undefined;
}

/** A record as one line, without the `__source` fields its source set: a byte
 * record's text as it is, any other record as compact JSON. */
export function recordLine(record: Record<string, unknown>): string {
  if ('__source' in record) {
    const { __source: _, ...fields } = record;
    record = fields;
  }
  const keys = Object.keys(record);
  if (keys.length === 1 && keys[0] === '_raw' && typeof record._raw === 'string')
    return record._raw;
  return JSON.stringify(record);
}

/** A sample is its capture's table under a name. */
export interface SampleDto extends CaptureBatchDto {
  /** Stable across renames; the filename is its slug. */
  id: string;
  name: string;
  /** The source these records stand for. Routing selects on a source, so a
   * sample naming none can be run through a pipeline but not through a route. */
  source?: string;
}

/** When `sample` was captured, in unix milliseconds, if it was. */
export function capturedAt(sample: { captured?: string }): number | undefined {
  const at = sample.captured ? Date.parse(sample.captured) : NaN;
  return Number.isNaN(at) ? undefined : at;
}

/** A library listing: everything but the records. */
export interface SampleSummary {
  id: string;
  name: string;
  source?: string;
  records: number;
  /** Unix seconds: when the leader last wrote the sample. */
  written?: number;
  /** When its records were captured, RFC 3339: the first record's
   * `__capture.timestamp`. A pasted or uploaded sample has none. */
  captured?: string;
}

export interface ListSamplesResult {
  ok: boolean;
  errors: ApiError[];
  samples: SampleSummary[];
  commit?: string;
}

export interface GetSampleResult {
  ok: boolean;
  errors: ApiError[];
  sample?: SampleDto;
  commit?: string;
}

export function listSamples(): Promise<ListSamplesResult> {
  return listing(configJson(inArea('/samples')));
}

export function getSample(id: string): Promise<GetSampleResult> {
  return configJson(inArea(`/samples/${encodeURIComponent(id)}`));
}

/** One sample of `inScope` at commit `at` of `onBranch`, read as `configAt` reads a bundle. */
export function sampleAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<GetSampleResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea(`/samples/${encodeURIComponent(id)}`, inScope)}?${q}`);
}

/** Create or replace, by the sample's own id. */
export function putSample(sample: SampleDto): Promise<MutationResult> {
  return configJson(inArea(`/samples/${encodeURIComponent(sample.id)}`), json('PUT', sample));
}

export function deleteSample(id: string): Promise<MutationResult> {
  return configJson(inArea(`/samples/${encodeURIComponent(id)}`), { method: 'DELETE' });
}

// -- pipeline preview ---------------------------------------------------
//
// Runs one pipeline over a saved sample in memory (`leader::preview::run_preview`).
// Nothing is saved. `now()` reads the instant the sample was taken, so a
// preview and a test over one sample read the same instant.

export interface PreviewRequest {
  /** A whole `FileConfigDto` bundle, serialized. */
  config: string;
  /** Defaults to the config's first pipeline. */
  pipeline?: string;
  /** A saved sample, by id, or a capture the caller holds, as `heldChoice` names it. Omitted runs no records. */
  sample?: string;
  /** Show `__`-prefixed control variables in the output. */
  showInternal?: boolean;
  /** A Bool over the pipeline's output: only the rows it is true for come back.
   * One that does not parse fails at the `filterParse` stage, and one that parses but does not compile at the
   * `filter` stage. */
  filter?: string;
  /** Say which steps changed each row's fields and dropped it. The leader
   * runs the pipeline once more per step for it. */
  attribution?: boolean;
  /** The pipeline has more steps than `config` includes, so a field that a destination's list of columns names may not
   * exist yet. */
  stopsEarly?: boolean;
  /** Also return these fields and rows of the output as a sample holds them (`PreviewResult.as_sample`), to save as
   * one. */
  asSample?: { rows: number[]; fields?: string[] };
  /** A test of this pipeline over this sample, by id: the rows are compared with it (`PreviewResult.verdict`). */
  test?: string;
}

/** Where an expression sits, which decides what its names read: at the start
 * of a step of the request's pipeline, a source's record as it arrives (a
 * route's condition, a capture filter there), a route's pipeline's output (its
 * `when`s), or what every route delivering to a destination gives it (a capture
 * filter there). Each by its id. */
export type DotAt =
  { step: string } | { source: string } | { when: string } | { destination: string };

/** What may follow a `.`: the type of what it follows, as the engine spells
 * it (absent where it does not resolve), an object's fields, and each
 * function a call there may name, with what its first parameter takes. */
export interface Completions {
  /** False where the dot follows no value. */
  value: boolean;
  ty?: string;
  fields: [string, string][];
  methods: { name: string; takes: string; fits: boolean }[];
}

/** Asks what may follow the `.` at `dot` in `text`, an expression at `at`: `completions` over the bundle being edited. */
export type AskAt = (at: DotAt) => (text: string, dot: number) => Promise<Completions | null>;

export interface PreviewException {
  /** The answer the exception's kind takes. */
  answer: 'ignore' | 'tag' | 'drop' | 'block';
  message: string;
  /** The step that raised it, by id; absent for one raised reading the record. */
  step?: string;
}

export interface PreviewRow {
  row: number;
  /** `null` when the row did not survive the pipeline. */
  json: unknown | null;
  exceptions: PreviewException[];
  /** With `attribution`: each field a step changed or added, by path, and
   * those steps by id in the order they ran. */
  steps?: Record<string, string[]>;
  /** With `attribution`: the step after which the row was gone. */
  droppedBy?: string;
}

/** One field a parser step read from the sample. `suggested` is a declared
 * field's type, or the declaration an undeclared field's values suggest: one
 * of the named types, `array(<named type>)`, or `struct` (not
 * representable as a declared field in the pipeline editor). */
export interface ParserFieldProposal {
  name: string;
  declared: boolean;
  suggested: string;
  rows: number;
  present: number;
  kinds: [string, number][];
  failed?: number;
  /** Rows whose value read as a time; every present row is a field to declare a `datetime`. */
  times?: number;
}

/** One parser step's proposal, in the order that step ran. */
export interface ParserProposal {
  fields: ParserFieldProposal[];
}

export interface PreviewResult {
  ok: boolean;
  stage: string | null;
  errors: ApiError[];
  rows: PreviewRow[];
  /** How many rows there were before the request's filter. Absent with no filter. */
  unfiltered?: number;
  /** One entry per parser step, in run order -- what the field-declaration
   * panel reads to propose fields from a sample. */
  parsers: ParserProposal[];
  /** Each grok step's fields as the pipeline types them, by step id. Absent when the pipeline did not compile. */
  parsed_fields?: Record<string, { name: string; type: unknown }[]>;
  /** The warnings a field's declared type answers: the warning, the field's path, and the type the produced schemas
   * agree on (`leader::preview::SchemaFix`). */
  fixes?: { message: string; path: string; type: unknown }[];
  /** The record the pipeline writes. Absent when it did not compile. */
  dictionary?: DictionaryOut;
  /** What these rows make of `PreviewRequest.test`. Absent over another sample than the test's. */
  verdict?: Verdict;
  /** What compiles but is likely a mistake, each placed at its step as an error is. */
  warnings?: ApiError[];
  /** Each column that a step names in `__destination.sortOrder`: the step's id, the column, and its type where a Delta
   * table's files have no lowest or highest value for it. */
  sort_columns?: [string, string, string | null][];
  /** Each description the pipeline gives a field in `__destination.columnDescriptions`: the id of the step that gives it,
   * the field's path and the text. */
  column_descriptions?: [string, string, string][];
  /** How many of `warnings` are where the rows break the schemas the pipeline produces. */
  schema_findings?: number;
  /** The fields the schemas the pipeline produces require or recommend and its rows lack. */
  missing?: MissingField[];
  /** The fields the rows show to be worth a bloom filter. Absent where the pipeline sets its own. */
  bloom_filters?: string[];
  /** The fields the rows show to be worth sorting a table by. Absent where the pipeline sets its own sort order. */
  sort_fields?: string[];
  /** The text fields with no Elasticsearch type in a schema that have a value in the rows too long to search there. */
  long_text?: string[];
  /** Answers `PreviewRequest.asSample`. */
  as_sample?: CaptureBatchDto;
}

/** A field a schema requires or recommends that a pipeline's rows lack (`schema::Missing`). */
export interface MissingField {
  path: string;
  /** What a pipeline writes to keep it, as a declaration spells a type. */
  written_as: string;
  /** The schema's title. */
  schema: string;
  requirement: 'required' | 'recommended';
}

/** What a preview that did not run says went wrong. */
export function previewFailure(res: Pick<PreviewResult, 'stage' | 'errors'>): string {
  return res.errors.map((e) => e.message).join('; ') || `${res.stage} failed`;
}

/** One record type: each field with its type spelled, and as an
 * Elasticsearch mapping. */
export interface Dictionary {
  fields: [string, string][];
  elasticsearch: unknown;
}

/** The record by its compiled types alone, and with the sample's output
 * filling what only a row knows; `sampled` is null with no sample. */
export interface DictionaryOut {
  compiled: Dictionary;
  sampled: Dictionary | null;
}

/** A capture the caller holds, named where a sample's id goes. No sample id starts with a NUL. */
const HELD = '\0capture:';
export function heldChoice(session: string): string {
  return `${HELD}${session}`;
}
/** The capture's session `choice` names, if it names one rather than a sample. */
export function heldSession(choice: string): string | undefined {
  return choice.startsWith(HELD) ? choice.slice(HELD.length) : undefined;
}

/** How a request names `choice`: a saved sample, or a capture the caller holds. */
function sampleOrCapture(choice?: string) {
  const capture = choice && heldSession(choice);
  return { sample: (!capture && choice) || null, capture: capture || null };
}

export function previewPipeline(req: PreviewRequest): Promise<PreviewResult> {
  return post(
    branched(inArea('/preview/pipeline')),
    {
      config: req.config,
      pipeline: req.pipeline ?? null,
      ...sampleOrCapture(req.sample),
      show_internal: req.showInternal ?? false,
      filter: req.filter ?? null,
      attribution: req.attribution ?? false,
      stops_early: req.stopsEarly ?? false,
      as_sample: req.asSample ?? null,
      dictionary: true,
      test: req.test ?? null,
    },
    'quiet',
  );
}

/** What may follow the `.` at `dot` in `text`, an expression at `at` in `config`. Null where the dot follows no
 * value, or the engine could not say. */
export async function completions({
  sample,
  ...asked
}: Pick<PreviewRequest, 'config' | 'pipeline' | 'sample'> & {
  text: string;
  dot: number;
  at: DotAt;
}): Promise<Completions | null> {
  const res = await post<{ ok: boolean } & Completions>(
    branched(inArea('/preview/completions')),
    { ...asked, ...sampleOrCapture(sample) },
    'quiet',
  );
  return res.ok && res.value ? res : null;
}

/** How many routes delivering to a destination a capture filter there runs on, and each it passes over with why: it
 * does not compile against that route's output. */
export interface CaptureFilterCheck {
  reads: number;
  skips: { route: string; error: string }[];
}

/** What a capture filter at `destination` makes of each route delivering there, over `config`. */
export async function checkCaptureFilter(
  config: string,
  text: string,
  destination: string,
): Promise<CaptureFilterCheck | null> {
  const res = await post<{ ok: boolean } & CaptureFilterCheck>(
    branched(inArea('/preview/capture-filter')),
    { config, text, destination },
    'quiet',
  );
  return res.ok ? res : null;
}

/** Whether a save would take a line breaker, asked as one is typed. Not `ok` when it would refuse it, with why, in
 * the save's words. */
export interface LineBreakerVerdict {
  ok: boolean;
  errors: ApiError[];
}

export function lineBreakerVerdict(pattern: string): Promise<LineBreakerVerdict> {
  return post('/api/preview/line-breaker', { pattern }, 'quiet');
}

/** Pipeline code laid out in the style, or `code: null` where it does not parse yet. */
export interface Formatted {
  ok: boolean;
  errors: ApiError[];
  code: string | null;
}

export function formatCode(code: string, kind: 'expr' | 'block'): Promise<Formatted> {
  return post('/api/preview/format', { code, kind }, 'quiet');
}

// -- onboarding -----------------------------------------------------------
//
// What a capture of a source reads as (`leader::onboard`): the steps that parse its records and the condition a
// route takes them under. Nothing is saved.

/** A capture's proposal. `steps` are `StepDto`s, none where the records arrive as fields (`structured`) or no
 * format read them; `read` of `of` records read as `format`. `condition` is there when every record came under one
 * sourcetype or index. */
export interface OnboardProposal {
  steps?: unknown[];
  format?:
    | 'json'
    | 'xml'
    | 'cef'
    | 'keyValue'
    | 'csv'
    | 'syslog'
    | 'syslog5424'
    | 'ciscoAsa'
    | 'commonLog'
    | 'combinedLog';
  read: number;
  of: number;
  structured: boolean;
  condition?: string;
}

/** The most records the leader reads a format from (`onboard::PROPOSED_FROM`): enough to tell one, and few enough
 * to stay inside what one request to it may carry however long each is. */
const PROPOSED_FROM = 200;

// Only the records the format is read from go whole; the route condition must hold for every captured record, so
// each one's `__source` goes too.
export function proposeOnboard(records: SampleRecordDto[]): Promise<OnboardProposal> {
  const filed = records.map((r) => r.__source ?? null);
  const body = { records: records.slice(0, PROPOSED_FROM), filed };
  return post<OnboardProposal | RefusedAnswer>('/api/preview/onboard', body, 'quiet').then((a) =>
    taken(a, 'quiet'),
  );
}

// -- tests --------------------------------------------------------------
//
// A test locks a pipeline's expected output over a saved sample, at the
// instant it ran (`config_file::test`). Locking is a save like any other,
// through `configJson`. Running writes nothing: a result is not a
// function of the commit alone, since `now()` and a reference-less
// `parseTime` read the clock, so it is computed on every ask.

export type TestSummary = {
  id: string;
  name: string;
  /** Absent names an end-to-end test: the sample routed by its source, not one pipeline. */
  pipeline?: string;
  /** Which area this test is in. `id` is unique only within an area, so a review running more than one
   * area's tests at once needs this to tell two groups' same-named tests apart. */
  area: string;
  sample: string;
  rowsIn: number;
  /** The fields it checks. */
  fields: string[];
  /** How many rows it checks. */
  rows: number;
  /** Every pipeline this test exercises: what `pipeline` names, for a pipeline test; each route's pipeline,
   * read off the outcomes, for an end-to-end test. A record can match more than one route, so this can name
   * more than one pipeline even where `pipeline` names none. */
  pipelines: string[];
  /** Every route the outcomes carry a document through. Absent for a pipeline test, which has none. */
  routes?: string[];
};

/** Where an end-to-end test's document went, by names -- never the runtime ids those name. */
export type Sent = { pipeline: string; route: string; destinations: string[] };

/** One document a run made on a checked row, cut down to the test's fields; or none, for a row that
 * made none. Mirrors `config_file::Outcome`. */
export type Outcome = {
  /** The row as the records grid numbers it: a pipeline test's output row, or an end-to-end test's
   * record. */
  row: number;
  /** The test's fields the document holds, by name; a field it lacks is absent. Absent when the row made
   * no document. */
  values?: Record<string, unknown>;
  /** End-to-end only: where the document went. */
  sent?: Sent;
};

export type TestDto = {
  /** Stable across renames; the filename is its slug. */
  id: string;
  name: string;
  /** The pipeline whose output is checked. Absent routes the sample by its source instead -- the route
   * preview, which needs `SampleDto.source`. */
  pipeline?: string;
  sample: string;
  /** Records the sample held when this was locked. */
  rowsIn: number;
  /** The rows checked, under the fields checked, each field named as the records grid names its column and
   * typed as the run typed it. A field a row lacks is null, and so is every field of a row that made none. */
  table: CaptureBatchDto;
  /** Each row of `table`, in its order. */
  shown: Shown[];
};

/** Which row of a run a test's table row is, and how it was made. Mirrors `config_file::Shown`. */
export type Shown = {
  row: number;
  /** The row made no document: a pipeline dropped it, or no route kept it. */
  dropped?: boolean;
  /** End-to-end only: where the document went. */
  sent?: Sent;
};

/** The fields `test` checks. */
export function testFields(test: TestDto): string[] {
  return test.table.columns.map((c) => c.name);
}

/** What `test` checks of each row, as a run's documents are cut down to its fields: `TestDto::outcomes`. */
export function testOutcomes(test: TestDto): Outcome[] {
  const { columns, rows } = heldTable(test.table);
  return test.shown.map((shown, i) => ({
    row: shown.row,
    ...(shown.dropped
      ? {}
      : {
          values: Object.fromEntries(
            columns.flatMap((c, j) => {
              const value = rows[i]?.values[j];
              return value == null ? [] : [[c.name, value]];
            }),
          ),
        }),
    ...(shown.sent ? { sent: shown.sent } : {}),
  }));
}

/** What locking a test asks for: a `TestDto` without what the run made. The leader makes that itself from
 * the same run a test run compares, so a test passes the moment it is locked. Mirrors `config_file::Lock`. */
export type Lock = {
  name: string;
  /** Absent routes the sample by its source, as `TestDto.pipeline`. */
  pipeline?: string;
  sample: string;
  /** Absent checks every field the run made. */
  fields?: string[];
  /** Absent checks every row the run made. */
  rows?: number[];
};

/** What a lock holds of a run: a `TestDto`'s `rowsIn`, `table` and `shown`. Mirrors `config_file::Locked`. */
export type Locked = { rowsIn: number; table: CaptureBatchDto; shown: Shown[] };

export type LockedResult = Partial<Locked> & { ok: boolean; errors: ApiError[] };

/** The fields and rows on screen, `__` fields shown included: what Lock locks and Save output as sample saves. */
export type ShownCut = { fields: string[]; rows: number[] };

/** Where a run first stopped matching what a test locks, on one checked row: what the test expects there and
 * what the run made, one document at a time. Either side is absent past its own end. */
export type Difference = {
  row: number;
  /** Which of the row's documents, counted from 0 in the order they were made. */
  document: number;
  expected?: Outcome;
  actual?: Outcome;
  /** The values that differ, where both sides made a document. */
  fields?: FieldDifference[];
};

/** A field a run types otherwise than the test locked it: its values may read the same and still differ, as `10`
 * and `10.0` do. */
export type Retyped = { field: string; locked: string; now: string };

/** What a run made of a test: whether it passed, and where it did not. */
export type Verdict = {
  passed: boolean;
  /** Every document that differs, row by checked row, each row's documents in the order they were made. */
  differences?: Difference[];
  /** Each field the run types otherwise than the test locked it. */
  retyped?: Retyped[];
  /** Present when the sample no longer holds the records it held at lock: a
   * changed input, which fails the test whatever the output says. */
  rowsIn?: { locked: number; now: number };
};

export type TestResult = {
  id: string;
  name: string;
  /** Absent for an end-to-end test, which names no pipeline. */
  pipeline?: string;
  /** The sample it runs over; absent when the test itself could not be read. */
  sample?: string;
  /** Which area this ran in, same reason `TestSummary.area` carries one. */
  area: string;
  /** Absent when the run could not happen at all. */
  verdict?: Verdict;
  /** Why there is no verdict: a missing sample, a pipeline that will not
   * compile. Not a failing test, and never shown as one. */
  error?: string;
};

export interface ListTestsResult {
  ok: boolean;
  errors: ApiError[];
  tests: TestSummary[];
}

export interface GetTestResult {
  ok: boolean;
  errors: ApiError[];
  test: TestDto | null;
}

/** Why a change reaches a pipeline or route, mirroring `config_file::Reason`.
 * Internally tagged on `type`; a variant's own fields keep their Rust names
 * (`rename_all` on the enum renames variants, not a struct variant's
 * fields). */
export type Reason =
  | { type: 'edited' }
  | { type: 'readsTable'; table: string }
  | { type: 'namesGrokPattern'; pattern: string }
  | { type: 'calls'; pipeline: string }
  | { type: 'sourceChanged'; source: string }
  | { type: 'destinationChanged'; destination: string };

/** One pipeline or route a change reaches, and every reason -- reached two
 * ways at once keeps both. */
export type Reached = { id: string; reasons: Reason[] };

/** A scope and an id, combined into one opaque key. An id is unique only within a scope (`TestSummary.scope`'s
 * doc), so joining a run's results, a test list, or a touched `Reached` by id alone across scopes would
 * collide two groups' same-named tests or pipelines. */
export function scopedKey(scope: string, id: string): string {
  return `${scope} ${id}`;
}

/** Everything a change reaches. `pipelines` and `routes` are separate lists:
 * `RouteDto.id` and `PipelineDto.id` are different namespaces. `pipelineNames` holds every pipeline on
 * either side of the change, by id, to the name a reader sees in its place; a leader that predates it omits
 * it. */
export type Impact = {
  pipelines: Reached[];
  routes: Reached[];
  pipelineNames?: Record<string, string>;
};

/** One area's `Impact`, tagged with the area -- `Reached.id` is unique only within an area, the same
 * reason `TestSummary.area` carries one. */
export type ScopedImpact = { area: string } & Impact;

export interface RunTestsResult {
  ok: boolean;
  errors?: ApiError[];
  results: TestResult[];
  /** Present when asked with `touched: true`: one entry per scope the run reached anything in, each
   * naming every pipeline and route that scope's change reaches, against `main`, with why. Something
   * named here that no result covers -- by id for a pipeline test, by
   * `TestSummary.pipelines`/`.routes` for an end-to-end one -- is reached and untested. */
  touched?: ScopedImpact[];
}

/** Every test's summary: the branch's own scope (the chip) when `onBranch` is absent, or -- when it names
 * a branch under review -- every scope that branch's own change reaches, never the chip's (a review reads
 * another open change's tests without switching the nav's own scope, any more than it switches its
 * branch). */
export function listTests(onBranch?: string): Promise<ListTestsResult> {
  return listing(
    apiJson(
      onBranch ? `/api/branches/${encodeURIComponent(onBranch)}/tests` : branched(inArea('/tests')),
    ),
  );
}

export function getTest(id: string): Promise<GetTestResult> {
  return apiJson(branched(inArea(`/tests/${encodeURIComponent(id)}`)));
}

/** One test of `inScope` at commit `at` of `onBranch`, read as `configAt` reads a bundle. */
export function testAt(
  onBranch: string,
  inScope: string,
  id: string,
  at: string,
): Promise<GetTestResult> {
  const q = new URLSearchParams({ branch: onBranch, at });
  return apiJson(`${inArea(`/tests/${encodeURIComponent(id)}`, inScope)}?${q}`);
}

/** A value that differs from what a test locked, by its path; an array names each element that differs. `locked` is
 * absent where the test locked no value, and `made` says whether the run made one. */
export type FieldDifference = { path: string; locked?: unknown; made: boolean };

/** Lock test `id`, or replace the one under that id, holding the fields and rows of the preview on screen. Locking
 * needs the pipeline saved, so the branch runs what the preview ran. */
export function putTest(id: string, lock: Lock): Promise<MutationResult> {
  return configJson(inArea(`/tests/${encodeURIComponent(id)}`), json('PUT', lock));
}

export function deleteTest(id: string): Promise<MutationResult> {
  return configJson(inArea(`/tests/${encodeURIComponent(id)}`), { method: 'DELETE' });
}

/** Run tests against a branch, other than the one being edited when `onBranch` names one -- a change under
 * review is not what the picker in the nav has open, and runs across that change's own scopes rather than
 * the chip's (`listTests`'s doc). Empty `ids` runs every test in scope. */
export function runTests(
  opts: { ids?: string[]; touched?: boolean } = {},
  onBranch?: string,
): Promise<RunTestsResult> {
  const url = onBranch
    ? `/api/branches/${encodeURIComponent(onBranch)}/test-runs`
    : branched(inArea('/test-runs'));
  return post(url, { ids: opts.ids ?? [], touched: opts.touched ?? false }, 'quiet');
}

// -- route preview ----------------------------------------------------------
//
// Where a sample's records would go: which routes match, what each matched
// pipeline produces, and which destinations the delivery rules choose
// (`runtime::preview::preview_routes`). Distinct from `preview/pipeline`, which runs one
// pipeline over a sample and answers rows in, rows out.

/** One document a route produced, and where it would go. */
export interface RoutePreviewDocument {
  /** The document as it would leave, serialized. */
  document: string;
  /** Destination ids the delivery rules chose. Empty is a row every rule declined. */
  destinations: number[];
  dlq?: number;
  /** Every `__destination` value that steers the document, by its name under `__destination`. */
  destination?: Record<string, string>;
}

/** One route a record went through. */
export interface RoutePreviewThrough {
  route: number;
  /** More than one when the pipeline unrolls an array; none when it was
   * dropped or blocked. */
  documents: RoutePreviewDocument[];
  /** Each exception this route's pipeline raised on the record. */
  exceptions: { kind: string; message: string }[];
  /** The joined answer to them; `ignore` when there are none. */
  answer: AnswerName;
}

export interface RoutePreviewRow {
  row: number;
  /** Every route whose condition selected this record. */
  matched: number[];
  /** What each matched route made of it. */
  through: RoutePreviewThrough[];
  /** Why this record stopped short, where it did: it asked for more memory
   * than a preview may hold, it blocks its source, or another record of the
   * sample does -- a block holds every record polled with it. */
  refused?: string;
}

export interface RoutePreviewResult {
  ok: boolean;
  errors: ApiError[];
  /** What this run made of the request's test (`routePreview`'s `test`). */
  verdict?: Verdict;
  /** The pipeline each route dispatches to, by route index. */
  route_pipelines: string[];
  /** The id of the pipeline each route dispatches to, position-parallel to
   * `route_pipelines`: what a locked test records. */
  route_pipeline_ids: string[];
  /** `RouteDto.id` by route index, position-parallel to `route_pipelines` --
   * resolves an index in `matched`/`through` to the id the config gave that
   * route, which an edit keeps and a delete-and-insert does not. */
  route_ids: string[];
  /** Each route's name, by route index (`routeName`). */
  route_names: string[];
  destination_names: Record<number, string>;
  /** What happens to a row no route matched, with the destination by its author's id. */
  unmatched: Answer;
  rows: RoutePreviewRow[];
}

/** Routes `sample`, a saved sample's id or a held capture's choice (`heldChoice`), through `config`.
 *
 * `config` is the whole bundle as the editor has it, so unsaved route edits
 * are what gets previewed. `source` is the source the records stand for where
 * the sample names none. */
export function routePreview(
  config: string,
  sample: string,
  { source, test }: { source?: string; test?: string } = {},
): Promise<RoutePreviewResult> {
  const capture = heldSession(sample);
  return post(
    branched(inArea('/preview/routes')),
    {
      config,
      sample: capture ? null : sample,
      capture: capture ?? null,
      source: source ?? null,
      test: test ?? null,
    },
    'quiet',
  );
}

// -- capture ----------------------------------------------------------------
//
// Records taken from a source by the workers themselves. The leader hands
// every worker the same invitation on its next heartbeat and merges what
// comes back (`leader::capture`); a source's capture ends by being saved as a
// sample, which is where it and a paste become the same thing. A destination's
// is read and discarded.

/** Which bound ended one worker's capture. A bound reached is its own name; a failure
 * carries what went wrong, so "Failed" is never all a reader gets. */
export type CaptureEndDto = 'matches' | 'bytes' | 'deadline' | { failed: string };

/** What to show for a capture's end: the bound's name, or what failed. */
export function captureEndText(end: CaptureEndDto): string {
  return typeof end === 'string' ? end : `failed — ${end.failed}`;
}

/** Which catalog entry raised a warning (`src/leader/warnings.rs`). The catalog is
 * fixed, so a reader switches on this and a new entry is a type error rather than a
 * blank label. */
export type WarningCondition =
  | 'workerSilent'
  | 'workerNeverHeartbeated'
  | 'sourceBlocked'
  | 'sourceRefused'
  | 'sourceWaiting'
  | 'sourceUnreachable'
  | 'destinationRefusing'
  | 'destinationUnreachable'
  | 'lagClimbing'
  | 'destinationMemoryBound'
  | 'sourceRowsBelow'
  | 'sourceRowsAbove'
  | 'sendersBelow'
  | 'groupNotDeployed'
  | 'workerNotDeployingItsTarget'
  | 'workerOnAnotherBuild'
  | 'workerMemoryHigh'
  | 'workerCpuHigh'
  | 'authorityExpiring'
  | 'authorityAging'
  | 'enrollmentCodeNamesOutgoingAuthority'
  | 'certificateExpiring'
  | 'workerLoggedWarnings'
  | 'deployHeld'
  | 'remoteNotFollowed'
  | 'deployDoesNotLoad'
  | 'deployFailsTests'
  | 'deployBreaksSchemas'
  | 'declaredFieldFailing'
  | 'declaredFieldGone'
  | 'streamUnrouted'
  | 'newerRelease'
  | 'workerOnAnotherRelease'
  | 'secretsKeyUnusable'
  | 'secretNeedsValue'
  | 'acmeRenewalFailing'
  | 'leaderCertificateRunningOut'
  | 'issuedCertificateNotRenewed'
  | 'apiKeyExpiring'
  | 'alertChannelFailing';

/** *Failed*: the thing is not doing its job. *Warning*: it works and something is off. *Info*: a fact worth
 * knowing that asks nothing; the views that judge health leave it out, and the Issues page asks for it
 * (`listWarnings({ info: true })`). */
export type WarningSeverity = 'failed' | 'warning' | 'info';

/** A named condition about one object, derived fresh by the leader on every poll. Nothing
 * stores it and nothing acknowledges it: it is gone when its fact is. */
export interface WarningDto {
  condition: WarningCondition;
  subjectKind:
    | 'source'
    | 'destination'
    | 'worker'
    | 'group'
    | 'leader'
    | 'enrollmentCode'
    | 'pipeline'
    | 'secret'
    | 'certificate'
    | 'apiKey';
  /** Unique only within `group`, not fleet-wide -- a worker's own id is the exception. */
  subjectId: string;
  /** What a reader calls the subject, where that is not `subjectId`: a pipeline's name, or the
   * account that holds a key. */
  subjectName?: string;
  /** Which group this is about, or null where there is none to report -- an enrolled worker
   * that never heartbeated has never said which group it belongs to. */
  group: string | null;
  severity: WarningSeverity;
  /** When the condition began, or null where the leader cannot know -- an enrolled worker
   * that never heartbeated may have just enrolled, or been quiet since before a restart. */
  sinceMillis: number | null;
  message: string;
  /** The class and type of the log line a `workerLoggedWarnings` is about: one worker raises
   * it once per class and type. Absent on every other condition, and `class` on a library's
   * line said outside any span. */
  class?: string;
  type?: string;
  /** The area whose bundle declares a pipeline subject: `shared` or its group. Absent on every
   * other subject, and where the deployed commit does not say. */
  area?: string;
  /** When the senders a `sendersBelow` names went below normal: one source raises it once for each
   * reading senders crossed on. Absent on every other condition. */
  crossedMillis?: number;
  /** An editor said this `sourceRowsBelow` was normal, so the level it reads is
   * being learned and it ends once it is. Absent on every other condition. */
  saidNormal?: boolean;
}

/** What a reader scans before the sentence. */
export function conditionLabel(condition: WarningCondition): string {
  switch (condition) {
    case 'workerSilent':
      return 'Worker silent';
    case 'workerNeverHeartbeated':
      return 'Never heartbeated';
    case 'sourceBlocked':
      return 'Source blocked';
    case 'sourceRefused':
      return 'Blocked by destination refusals';
    case 'sourceWaiting':
      return 'Waiting on destination';
    case 'sourceUnreachable':
      return 'Source error';
    case 'destinationRefusing':
      return 'Refusing writes';
    case 'destinationUnreachable':
      return 'Destination unreachable';
    case 'lagClimbing':
      return 'Lag climbing';
    case 'destinationMemoryBound':
      return 'Held back by memory';
    case 'sourceRowsBelow':
      return 'Rows below normal';
    case 'sourceRowsAbove':
      return 'Rows above normal';
    case 'sendersBelow':
      return 'Senders below normal';
    case 'groupNotDeployed':
      return 'Worker group not deployed';
    case 'workerNotDeployingItsTarget':
      return 'Not deploying its target';
    case 'workerOnAnotherBuild':
      return 'On another build';
    case 'workerMemoryHigh':
      return 'Memory near its limit';
    case 'workerCpuHigh':
      return 'CPU near its limit';
    case 'authorityExpiring':
      return 'Authority expiring';
    case 'authorityAging':
      return 'Authority running out';
    case 'enrollmentCodeNamesOutgoingAuthority':
      return 'Enrollment code names the outgoing authority';
    case 'certificateExpiring':
      return 'Certificate expiring';
    case 'workerLoggedWarnings':
      return 'Logged a warning';
    case 'deployHeld':
      return 'Deploy held';
    case 'remoteNotFollowed':
      return 'Remote not followed';
    case 'deployDoesNotLoad':
      return 'Deployed config does not load';
    case 'deployFailsTests':
      return 'Test failing';
    case 'deployBreaksSchemas':
      return 'Rows do not fit a schema';
    case 'declaredFieldFailing':
      return 'Field not its declared type';
    case 'declaredFieldGone':
      return 'Field no longer arriving';
    case 'streamUnrouted':
      return 'Stream unrouted';
    case 'newerRelease':
      return 'Newer release';
    case 'workerOnAnotherRelease':
      return 'On another release';
    case 'secretsKeyUnusable':
      return 'Secrets encryption key unusable';
    case 'secretNeedsValue':
      return 'Secret or certificate needs a new value';
    case 'acmeRenewalFailing':
      return 'ACME renewal failing';
    case 'leaderCertificateRunningOut':
      return 'Leader certificate running out';
    case 'issuedCertificateNotRenewed':
      return 'Certificate not renewed';
    case 'apiKeyExpiring':
      return 'API key expiring';
    case 'alertChannelFailing':
      return 'Alert channel failing';
  }
}

/** The catalog the caller sees. Info entries come only with `info`: every view that judges health reads without
 * it, so info can never make anything look unhealthy. */
export async function listWarnings(opts: { info?: boolean } = {}): Promise<WarningDto[]> {
  const url = opts.info ? '/api/warnings?info=true' : '/api/warnings';
  return (await readJson<{ warnings: WarningDto[] }>(url)).warnings;
}

/** One column of a captured batch, as sent. A column with `value` is constant: every row
 * has that value, and no row's `values` holds a place for it. */
export interface CaptureColumnDto {
  name: string;
  type: string;
  value?: unknown;
}

/** One captured row, as sent: the values of the batch's non-constant columns, in column
 * order. `failed` indexes into these `values`. */
export interface CapturedRowDto {
  values: unknown[];
  failed?: number[];
  /** The worker that sent it. */
  worker?: string;
}

/** Rows a capture took under one column list, the same at a source and at a destination
 * (`heartbeat::CaptureBatch`). */
export interface CaptureBatchDto {
  columns: CaptureColumnDto[];
  rows: CapturedRowDto[];
}

/** A record a capture holds, to show, and the worker that sent it. A value that is not of its field's type is kept as
 * its source read it, its column named in `failed`; a record a block holds says why under `__exception.message`. */
export interface HeldRecord {
  worker?: string;
  record: SampleRecordDto;
  failed?: string[];
}

/** One worker in a capture, and where it stands. */
export interface CaptureWorkerDto {
  worker: string;
  /** `waiting` has sent no report the capture folded in. `filling` has, and has
   * not yet said why it stopped; the capture may hold none of its records.
   * `answered` has said why. */
  state: 'waiting' | 'filling' | 'answered';
}

export interface CaptureStatusDto {
  session: string;
  /** The source a capture of one reads: what a sample saved from it stands for. */
  source?: string;
  done: boolean;
  /** Ended by whoever was watching, before its deadline or its total. What it
   * holds is what it will ever hold. */
  stopped: boolean;
  /** How many records the capture asked for in all. */
  maxMatches: number;
  /** Every worker the capture knows of -- expected when it opened, or handed the
   * invitation since -- in name order. No worker leaves the list for the
   * capture's life. */
  workers: CaptureWorkerDto[];
  /** How many records it holds. They are read on their own (`captureRecords`). */
  records: number;
  /** Moves each time what it holds changes, which is when its records are
   * worth reading again. */
  revision: number;
  /** Why each worker stopped, so a short sample says which bound it hit. A failure
   * carries the reason the worker had: the source it could not open, the filter that
   * would not compile. */
  ended: [string, CaptureEndDto][];
  secondsLeft: number;
  /**
   * Workers that were expected to answer and have not yet. Empty on a
   * finished capture that heard from everyone. Once a capture is over, only a
   * worker named here that had stopped before it ended may still say why;
   * the rest never answer.
   */
  waitingOn: string[];
  /** Whether the byte ceiling dropped records a worker sent. */
  truncated: boolean;
  /** What Run found out about an SQL source's query. */
  sql?: SqlRun;
  /** The fields of the newest Avro writer's schema a worker read with, in its order. */
  avro?: AvroField[];
  /** The key the server of an SFTP source that names none offered. */
  hostKey?: HostKey;
}

/** The key an SFTP server offered (`heartbeat::HostKey`). */
export interface HostKey {
  /** As OpenSSH writes it: what an SFTP source's `hostKey` takes. */
  key: string;
  /** As `ssh-keygen -l` writes it, `SHA256:…`. */
  fingerprint: string;
}

/** One field an Avro writer's schema declares (`heartbeat::AvroField`). */
export interface AvroField {
  /** A nested record's field is named with dots. */
  name: string;
  /** As the schema spells it, such as `long` or `union[null, string]`. */
  avroType: string;
  /** The type it reads as unless declared otherwise. */
  suggested: string;
}

/** A capture's status with what it holds: its columns, each named and typed once, and its records. */
export interface CaptureStatus extends Omit<CaptureStatusDto, 'records'> {
  columns: { name: string; type: string }[];
  records: HeldRecord[];
  /** The order its records are in, as the leader last said: sent back to read only the records after these. */
  order?: number;
}

export interface StartCaptureResult {
  ok: boolean;
  errors: ApiError[];
  session?: string;
  /** What the bounds actually became, which matters when a request was clamped. */
  maxMatches?: number;
  maxBytes?: number;
  deadlineSecs?: number;
}

export interface CaptureStatusResult {
  ok: boolean;
  errors: ApiError[];
  capture?: CaptureStatus;
}

type Held = Pick<CaptureStatus, 'columns' | 'records' | 'order'>;

/** `res`'s capture with what it holds: `prior`'s records while its revision stands, and once it moves, `prior`'s
 * records with the ones after them. */
async function withRecords(
  res: Promise<Omit<CaptureStatusResult, 'capture'> & { capture?: CaptureStatusDto }>,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  const { capture, ...rest } = await res;
  if (!capture) return rest;
  const had = prior?.session === capture.session ? prior : undefined;
  const held: Held =
    had?.revision === capture.revision
      ? { columns: had.columns, records: had.records, order: had.order }
      : await heldRecords(capture.session, had);
  return { ...rest, capture: { ...capture, ...held } };
}

/** What `session` holds so far, running or over: as many of `had`'s records as the leader says still stand (its
 * `from`), with the ones after them. When their order moved, that is none, and these are all of them. */
async function heldRecords(session: string, had?: Held): Promise<Held> {
  const after = had?.order === undefined ? '' : `?after=${had.records.length}&order=${had.order}`;
  const res: {
    ok: boolean;
    errors: ApiError[];
    from?: number;
    order?: number;
  } & Partial<CaptureBatchDto> = await apiJson(
    `/api/captures/${encodeURIComponent(session)}/records${after}`,
    undefined,
    'quiet',
  );
  if (!res.ok) throw new Error(errorText(res.errors) || "the capture's records could not be read");
  const table = { columns: res.columns ?? [], rows: res.rows ?? [] };
  const records = tableRecords(table);
  const from = res.from ?? 0;
  return {
    columns: table.columns,
    records: had && from > 0 ? [...had.records.slice(0, from), ...records] : records,
    order: res.order,
  };
}

export interface SaveCaptureResult {
  ok: boolean;
  errors: ApiError[];
  commit?: string;
  records?: number;
}

/** What one sample holds (`config_file::MAX_SAMPLE_RECORDS`), and so the most a
 * capture may ask for: the leader clamps a larger total to it. */
export const MAX_SAMPLE_RECORDS = 1000;

/** The bounds a capture asks for; the leader clamps them and says what they became. */
interface CaptureBounds {
  /** How many records in all, at most MAX_SAMPLE_RECORDS. Each worker is handed
   * the same number as its own bound, so any one of them can fill the capture
   * alone. */
  maxMatches?: number;
  maxBytes?: number;
  deadlineSecs?: number;
}

/** A capture at a source or at a destination. `source` is the source as the
 * author has it: the invitation carries the configuration, since a worker
 * follows main and may never have seen it. `destination` names one the group's
 * workers already run: what it reads is what they send, and a worker that
 * does not send there answers so. Only a source's capture can be saved as a
 * sample. */
export function startCapture(
  body: CaptureBounds &
    (
      | {
          /** The worker group to ask. Only its workers are handed the source's
           * configuration. */
          group: string;
          source: SourceDto;
          filter?: string;
          /** Where a Kafka or Event Hubs source's capture starts. Absent, it reads from the latest. */
          start?: StartPosition;
          /** A receiver captured as sent: what arrives before it frames any of it. Takes no filter. */
          raw?: boolean;
        }
      | {
          group: string;
          /** The destination, by the id its configuration gives it. */
          destination: string;
          /** Reads the row as its pipeline finished it: the fields the pipeline writes. */
          filter?: string;
          /** Captures the records that blocked it, as their sources read them. Takes no filter. */
          original?: boolean;
        }
    ),
): Promise<StartCaptureResult> {
  return post('/api/captures', body, 'quiet');
}

/** The capture the leader holds for whoever is signed in, which a preview may run over. */
export function myCapture(): Promise<CaptureStatusResult> {
  return withRecords(apiJson('/api/captures/mine', undefined, 'quiet'));
}

/** Hold records the person wrote, standing for `source` where they name one, as the capture they hold in place of
 * any other: every preview runs over them, and they save as a capture does. */
export function holdPaste(
  records: SampleRecordDto[],
  source?: string,
): Promise<CaptureStatusResult> {
  return withRecords(post('/api/captures/paste', { group: scope, source, records }, 'quiet'));
}

/** A capture's records. */
export async function capturedRecords(session: string): Promise<SampleRecordDto[]> {
  return (await heldRecords(session)).records.map((held) => held.record);
}

/** Where `session` stands. Its records are read again only when they changed
 * since `prior`, the last answer for it. */
export function captureStatus(
  session: string,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  return withRecords(
    apiJson(`/api/captures/${encodeURIComponent(session)}`, undefined, 'quiet'),
    prior,
  );
}

/** End a capture where it stands. What it holds can then be saved or discarded;
 * what arrives after is dropped. */
export function stopCapture(
  session: string,
  prior?: CaptureStatus | null,
): Promise<CaptureStatusResult> {
  return withRecords(
    apiJson(`/api/captures/${encodeURIComponent(session)}/stop`, { method: 'POST' }, 'quiet'),
    prior,
  );
}

/** Saving is a commit on a branch, so it goes through `configJson` like every
 * other save. `id` is the new sample's, minted by `mintSampleId`. */
export function saveCapture(
  session: string,
  id: string,
  name: string,
  {
    source,
    base,
    into,
  }: {
    /** The source the records stand for where they name none, such as a capture at a destination or a paste with
     * none. Records that name one keep their own. */
    source?: string;
    /** As `configJson`'s: the commit the caller read, when it keeps its own. */
    base?: string | null;
    /** The scope the sample is saved into, when it is not the chip's: the source's own. */
    into?: string;
  } = {},
): Promise<SaveCaptureResult & { commit?: string }> {
  return configJson(
    inArea('/samples', into),
    json('POST', { capture: session, id, name, source }),
    // A capture says what went wrong in its own flow, from start to save.
    { base, weight: 'quiet' },
  );
}

export function discardCapture(session: string): Promise<{ ok: boolean }> {
  return apiJson(`/api/captures/${encodeURIComponent(session)}`, { method: 'DELETE' }, 'quiet');
}

/** A pasted or uploaded file, as records. The whole text is tried as one
 * JSON value first: an array becomes one record per element, any other
 * value becomes one record. That covers a pretty-printed object and a JSON
 * array, which one-record-per-line does not. Anything that is not one JSON
 * value -- NDJSON, JSONL, a plain log file -- falls back to one record per
 * non-empty line. Each record is a byte record whose `_raw` is one line: a
 * parsed element is re-serialized with `JSON.stringify`. An object that has a
 * `_raw` field is a whole record already, internal fields and all, and is
 * taken as it is. */
export function recordsFromText(text: string): SampleRecordDto[] {
  const elements = pastedElements(text);
  if (elements) return elements.map((el) => wholeRecord(el) ?? { _raw: JSON.stringify(el) });
  return text
    .split('\n')
    .map((s) => s.trim())
    .filter((s) => s.length > 0)
    .map((line) => wholeRecord(parsedLine(line)) ?? { _raw: line });
}

/** `value` when it is a record: an object with a `_raw` field. */
function wholeRecord(value: unknown): SampleRecordDto | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) && '_raw' in value
    ? (value as SampleRecordDto)
    : null;
}

function parsedLine(line: string): unknown {
  try {
    return JSON.parse(line);
  } catch {
    return null;
  }
}

/** `text` as one JSON value's records: an array's elements, or the value itself. `null` when `text` is not one JSON
 * value, and is read a line a record. */
export function pastedElements(text: string): unknown[] | null {
  try {
    const parsed: unknown = JSON.parse(text);
    return Array.isArray(parsed) ? parsed : [parsed];
  } catch {
    return null;
  }
}

// -- the fleet's workers (`src/leader/mod.rs`, served by the leader) --------

export type PartitionRef = { topic: string; partition: number };

export type MetricValueDto =
  | { kind: 'counter'; value: number }
  | { kind: 'float_counter'; value: number }
  | { kind: 'gauge'; value: number };

export type MetricSampleDto = { metric: string; labels: [string, string][]; value: MetricValueDto };

/** What a reporting thread does. Each stage is sized by something the
 * others cannot influence, so a worker's thread count is three numbers.
 * `worker` is the process itself, not a thread: a worker with nothing
 * deployed reports it alone, so it learns a directive, and a deployed one
 * reports its deployment-wide gauges under it. `null` is no thread either:
 * the report has samples that name none of the worker's running threads. */
export type ThreadKind = 'reader' | 'transform' | 'egress' | 'worker';

/** What a worker process is spending against what it is allowed to run in, as reported on its
 * most recent heartbeat. Worker-level, like `commit`: repeated onto every thread the same way.
 * `cpuPercent` is `null` on a worker's first heartbeat -- a rate needs a previous reading. A
 * `Limited` flag true means the matching `Bytes`/`Percent` figure is measured against a real
 * container limit; false means it is measured against the whole host instead. */
/** What a worker's supervisor says it is doing. Only what the GUI reads is typed here. */
export type Supervising = {
  /** Every receiver the running deployment reads, and where it listens. Absent while nothing runs. */
  listens?: Listening[];
  /** The name the worker's host goes by. Absent where the host would not say. */
  hostName?: string;
};

/** One receiver's address, as its worker listens on it. */
export type Listening = {
  source: string;
  transport: 'tcp' | 'udp';
  /** `ip:port`, `[ip]:port` for IPv6. An unspecified IP is every address of the host. */
  address: string;
};

export type ResourceReport = {
  cpuPercent: number | null;
  /** How many cores `cpuPercent` is a percentage of. Fractional under a container quota, which is
   * what a k8s `cpu: 500m` limit is. Absent from a worker older than this field. */
  cpuLimitCores?: number;
  cpuLimited: boolean;
  memoryUsedBytes: number;
  memoryLimitBytes: number | null;
  memoryLimited: boolean;
  /** Free and total bytes of the filesystem under this worker's state directory -- the one volume
   * a worker owns. Absent from a worker older than these fields, and from one whose filesystem
   * would not answer. */
  diskFreeBytes?: number;
  diskTotalBytes?: number;
  /** How many files the worker may hold open. Absent from a worker older than this field, and where the
   * platform sets no such limit. */
  openFileLimit?: number;
  /** How many connections the worker's receivers may hold together. Absent from a worker older than this field. */
  connectionBudget?: number;
};

/** One worker thread as last heartbeated. `lastSeenMillisAgo` is the only
 * liveness signal: the leader keeps no online flag. `stopAfterUnreachableSecs`
 * is a worker startup setting (`smeltr.toml`), reported on every heartbeat and
 * repeated onto each thread the same way `groupId` already is -- one worker's
 * threads always agree with each other, but two workers in the same group can
 * disagree. `null` covers both "reported no limit" and "never heartbeated". */
export type ThreadHealth = {
  workerId: string;
  threadId: string;
  groupId: string;
  kind: ThreadKind | null;
  partitionsOwned: PartitionRef[];
  lastSeenMillisAgo: number;
  stopAfterUnreachableSecs: number | null;
  /** The commit whose bundle this worker reported running. `null` from a
   * worker running nothing: one that has not deployed yet, or whose
   * deployment stopped. Not read off `main` -- a worker that refused a
   * commit keeps running the one before it, and only it knows which. */
  commit: string | null;
  /** This worker's own build, as reported on its most recent heartbeat. Absent from a worker older than
   * this field. */
  smeltrVersion?: string;
  /** The release that build is, `1.2.0`. Absent on any other build, and from a worker older than this field. */
  release?: string;
  /** Absent from a worker older than this field. */
  resources?: ResourceReport;
  /** What this worker's supervisor says it is doing. Absent from a worker older than this field. */
  supervising?: Supervising;
  /** When this worker said it was stopping, where that is the last thing it
   * said. Absent from a worker that has said anything else since. */
  stoppedAtMillis?: number;
  metrics: MetricSampleDto[];
};

/** The groups the fleet runs that the person views. */
export async function liveGroups(): Promise<WorkerGroupDto[]> {
  const { groups } = await readJson<{ groups: WorkerGroupDto[] }>(
    '/api/worker-groups?deployed=true',
  );
  return groups;
}

/** A worker group as the repository holds it (`api::worker_groups::WorkerGroupOut`):
 * exists whether or not any thread reports into it. What it runs is not
 * stored: every group runs `main`'s head. */
export type WorkerGroupDto = {
  id: string;
  name: string;
  /** `true` once `main` holds this group's subtree, which is what makes it
   * real and live (design doc, Control plane). `false` is a group created on a branch
   * and not yet deployed. */
  deployed: boolean;
  /** The hue the group is drawn in, in degrees. Assigned when the group is
   * created and changed by an admin, so it is the group's own and never moves
   * under it. Absent on a group made before hues existed -- `scope.ts` gives
   * that one a slot. */
  hue?: number;
};

/** A worker credential. Every worker that has ever enrolled has one,
 * revoked or not, whether or not it is heartbeating. */
/** What a worker being gone means to the leader, from the enrollment code that brought it in.
 * `permanent`: missed until it comes back or is revoked. `ephemeral`: forgotten. */
export type WorkerKind = 'permanent' | 'ephemeral';

/** What an operator can ask of a worker, which it takes on its next heartbeat. */
export type DirectiveAction = 'restart' | 'shutdown';

/** Where a worker stands, by the leader's own rule, the one `workerSilent` is raised on. */
export type WorkerStatus = 'revoked' | 'online' | 'silent' | 'neverHeartbeated' | 'stopped';

export type WorkerDto = {
  workerId: string;
  revoked: boolean;
  /** Absent only where the roster has no entry for a worker that is heartbeating. */
  kind?: WorkerKind;
  status: WorkerStatus;
  /** Its threads in the groups the person views, by thread id. */
  threads: ThreadHealth[];
  /** What it can be asked now; absent unless the worker is online and takes directives. */
  accepts?: DirectiveAction[];
  /** What it has been asked and has not yet taken. */
  asked?: DirectiveAction;
};

// -- fleet management (`src/leader/mod.rs`, worker groups via
//    `src/leader/api/worker_groups.rs`) --------------------------------
//
// Enrollment codes and revocation act on the fleet itself -- unbranched, and
// gated by the same operator cookie as everything else under `/api`. A worker
// group is different: it is a manifest in the config repository (design
// doc, Control plane), so listing and creating one names the branch,
// through `branched()` -- never an area, since a group's own id is its area
// (`api::worker_groups::create_group_in`) and listing reads the whole tree.

/** What a worker-revoking call answers. */
export type AdminActionResult = { ok: boolean; errors: ApiError[] };

export interface ListWorkerGroupsResult {
  ok: boolean;
  errors: ApiError[];
  groups: WorkerGroupDto[];
  /** `shared`'s hue, in degrees. Absent where nothing has been chosen for it. */
  sharedHue?: number;
  /** The commit this list read the branch at. Adopted as the base for a write that follows without
   * one of its own to read first -- delete, in particular. */
  commit?: string;
}

/** Every group the branch being edited holds, each marked `deployed` when `main` holds it too.
 * `asBase` adopts the commit this reads as the base for a write that follows -- the Groups page's
 * own delete workflow, which has nothing else to read first. Every other caller -- a picker's
 * roster, the map -- leaves it false, so a read racing the page's own does not silently move the
 * base out from under an edit already in flight. */
export function listWorkerGroups(asBase = false): Promise<ListWorkerGroupsResult> {
  return configJson('/api/worker-groups', undefined, { adopt: asBase });
}

export interface CreateWorkerGroupResult {
  ok: boolean;
  errors: ApiError[];
  /** The commit this produced. Absent when the create was refused. */
  commit?: string;
  /** Present when the branch moving underneath it is why. */
  conflict?: SaveConflict;
}

/** Writes the group's manifest on the branch being edited. Does not open a
 * change -- the group is not live until one carrying it deploys (design
 * doc, Control plane). */
/** `hue` is the group's color in degrees; omitted takes the first default no
 * group holds. */
export function createWorkerGroup(
  id: string,
  name: string,
  hue?: number,
): Promise<CreateWorkerGroupResult> {
  return configJson(
    '/api/worker-groups',
    json('POST', { id, name, ...(hue === undefined ? {} : { hue }) }),
  );
}

/** Renames an existing group. A config write on a branch like any other, so
 * it is live once a change carrying it deploys. Creating and renaming are
 * separate calls because an id that is taken and an id that is free need
 * different answers. */
export function updateWorkerGroup(id: string, name: string): Promise<CreateWorkerGroupResult> {
  return configJson(
    `/api/worker-groups/${encodeURIComponent(id)}`,
    json('PUT', { name }),
    // Refused beside the name being edited.
    { weight: 'quiet' },
  );
}

/** Removes an existing group. A config write on a branch like any other. It
 * goes live once a change carrying it deploys, and the commit can be
 * reverted like any other. It does not touch workers: once it deploys, one
 * still running under this id has nothing to run and stops its pipelines
 * until it is moved to another group or shut down. */
export function deleteWorkerGroup(id: string): Promise<CreateWorkerGroupResult> {
  return configJson(`/api/worker-groups/${encodeURIComponent(id)}`, { method: 'DELETE' });
}

export type SetGroupHueResult = { ok: boolean; errors: ApiError[] };

/** Sets `id`'s color, in degrees. Immediate: unlike every other worker-group
 * write, this is not a config write and needs no branch or deploy -- valid
 * for any id, including `SHARED_SCOPE`. */
export function updateGroupHue(id: string, hue: number): Promise<SetGroupHueResult> {
  return apiJson(`/api/worker-groups/${encodeURIComponent(id)}/hue`, json('PUT', { hue }), 'quiet');
}

/** An enrollment code, as it is shown the once. The leader keeps only the hash
 * of what is inside `value`, so there is no reading it back. */
export interface MintedEnrollmentCode {
  id: string;
  /** The whole pasteable value: the secret and the authority to verify the
   * leader with, together. */
  value: string;
  groupId: string;
  kind: WorkerKind;
  /** `null`: no expiry of its own. */
  expiresAtMillis: number | null;
  /** `null`: no cap on how many workers it brings in. */
  maxUses: number | null;
}

export type MintEnrollmentCodeResult = {
  ok: boolean;
  errors: ApiError[];
  code: MintedEnrollmentCode | null;
};

/** What to mint. A permanent enrollment code names how many workers it brings in
 * and for how long; an ephemeral one has no cap and no expiry, and names neither. */
export type MintEnrollmentCodeRequest =
  | { groupId: string; kind: 'permanent'; maxUses: number; lifetimeHours: number }
  | { groupId: string; kind: 'ephemeral' };

export function mintEnrollmentCode(
  request: MintEnrollmentCodeRequest,
): Promise<MintEnrollmentCodeResult> {
  return apiJson('/api/enrollment-codes', json('POST', request));
}

/** An enrollment code that can still be used, or that brought in a worker the leader still has. */
export interface EnrollmentCodeDto {
  id: string;
  groupId: string;
  mintedBy: string;
  mintedAtMillis: number;
  kind: WorkerKind;
  /** `null`: no expiry of its own. */
  expiresAtMillis: number | null;
  /** `null`: no cap on how many workers it brings in. */
  maxUses: number | null;
  uses: number;
  /** The workers it brought in. When an enrollment code leaks, this is what to revoke. */
  usedBy: string[];
  /** When an operator withdrew it. Set means it brings nobody else in, whatever
   * its other dates say. */
  withdrawnAtMillis: number | null;
  /** Which authority it names, and so how long it goes on bringing a worker in.
   * `served`: the one the leader serves under and will still serve under once any
   * open rotation finishes. `untilCutover`: the one being rotated away from -- it
   * works until the cutover. `replaced`: one the leader has
   * already stopped serving under, so it brings nobody in. */
  namesAuthority: 'served' | 'untilCutover' | 'replaced';
}

export interface ListEnrollmentCodesResult {
  ok: boolean;
  errors: ApiError[];
  codes: EnrollmentCodeDto[];
}

export function listEnrollmentCodes(): Promise<ListEnrollmentCodesResult> {
  return readJson('/api/enrollment-codes');
}

export function withdrawEnrollmentCode(id: string, weight?: Weight): Promise<AdminActionResult> {
  return apiJson(`/api/enrollment-codes/${encodeURIComponent(id)}`, { method: 'DELETE' }, weight);
}

export type Workers = {
  workers: WorkerDto[];
  /** How long a worker may go without a heartbeat before it is silent. */
  silentAfterMs: number;
};

export function listWorkers(): Promise<Workers> {
  return readJson('/api/workers');
}

/** How long an ephemeral worker may be silent before the leader forgets it.
 * Seconds on the wire; the bounds come from the leader, so the form does not
 * restate them and drift. */
export interface WorkerSettingsDto {
  ephemeralForgetAfterSeconds: number;
  defaultSeconds: number;
  minSeconds: number;
  maxSeconds: number;
}

export type WorkerSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: WorkerSettingsDto | null;
};

export function getWorkerSettings(): Promise<WorkerSettingsResult> {
  return apiJson('/api/settings/workers');
}

export function putWorkerSettings(
  ephemeralForgetAfterSeconds: number,
): Promise<WorkerSettingsResult> {
  return apiJson('/api/settings/workers', json('PUT', { ephemeralForgetAfterSeconds }));
}

/** The level the lines one override names are kept at. It names a class and a type, a class,
 * or a service (`heartbeat::LevelOverride`). */
export interface LevelOverrideDto {
  class?: string;
  type?: string;
  service?: string;
  level: string;
}

/** The levels the fleet keeps its log lines at: `default` for every line no override names. An absent default
 * is each process's startup log level. */
export interface LogLevelsDto {
  default?: string;
  overrides?: LevelOverrideDto[];
}

export type LogLevelsResult = {
  ok: boolean;
  errors: ApiError[];
  levels: LogLevelsDto | null;
  /** Every class a line can be in, and every service one can name. */
  classes: string[];
  services: string[];
  /** The levels, most severe first. */
  labels: string[];
};

export function getLogLevels(): Promise<LogLevelsResult> {
  return apiJson('/api/settings/log-levels');
}

export function putLogLevels(levels: LogLevelsDto): Promise<LogLevelsResult> {
  return apiJson('/api/settings/log-levels', json('PUT', levels));
}

/** Whether this leader looks for a newer release. */
export interface UpdateSettingsDto {
  check: boolean;
}

export type UpdateSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: UpdateSettingsDto | null;
};

export function getUpdateSettings(): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates');
}

export function putUpdateSettings(check: boolean): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates', json('PUT', { check }));
}

/** Looks for a newer release now, answering once the look is recorded. */
export function checkForRelease(): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates/check', { method: 'POST' });
}

/** Why the last sync did not leave `main` at the remote's head. */
export interface RemoteFailureDto {
  commit: string | null;
  message: string;
  /** Unix millis. */
  since: number;
}

/** The git remote this leader follows (`src/leader/remote.rs`). The token is
 * never sent back, only whether one is stored. */
export interface RemoteSettingsDto {
  /** Empty when no remote is set. */
  url: string;
  user: string;
  tokenSet: boolean;
  /** 0 is off: Sync now only. */
  pollSeconds: number;
  /** Approve pushes to the remote's main. Off, changes are merged on the host. */
  approvePushes: boolean;
  minPollSeconds: number;
  maxPollSeconds: number;
  sync: {
    /** Unix millis. */
    syncedAt: number | null;
    remoteHead: string | null;
    failure: RemoteFailureDto | null;
  };
}

export type RemoteSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: RemoteSettingsDto | null;
};

export function getRemoteSettings(): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote');
}

/** `token` undefined keeps the stored one; empty removes it. An empty `url`
 * disconnects the remote and forgets its token. */
export function putRemoteSettings(req: {
  url: string;
  user: string;
  token?: string;
  pollSeconds: number;
  approvePushes: boolean;
}): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote', json('PUT', req));
}

export function syncRemote(): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote/sync', { method: 'POST' });
}

/** How a webhook's body is shaped. */
export type AlertFormat = 'genericJson' | 'slack' | 'teams' | 'pagerDuty';

export type AlertChannelKind =
  | { type: 'webhook'; url: string; format: AlertFormat; secretHeader?: string }
  | { type: 'email'; to: string[] };

/** One place warnings are sent. `groups` absent takes every group's, and the leader's own. */
export type AlertChannel = {
  id: string;
  name: string;
  kind: AlertChannelKind;
  groups?: string[];
  includeMessage: boolean;
  conditions: WarningCondition[];
  /** Epoch milliseconds. */
  mutedUntil?: number;
};

/** A send the channel did not take, held until one is. */
export type AlertFailing = { channel: string; since: number; last: number; message: string };

export type AlertChannelDto = AlertChannel & { secretSet: boolean; failing?: AlertFailing };

export type AlertMail = {
  enabled: boolean;
  host: string;
  port: number;
  encryption: 'startTls' | 'tls';
  from: string;
  username?: string;
};

/** A heading the issues a channel can take are listed under. */
export type AlertSection =
  | 'workers'
  | 'sourcesAndDestinations'
  | 'deploys'
  | 'pipelines'
  | 'certificatesAndSecrets'
  | 'leader';

export function sectionLabel(section: AlertSection): string {
  switch (section) {
    case 'workers':
      return 'Workers';
    case 'sourcesAndDestinations':
      return 'Sources and destinations';
    case 'deploys':
      return 'Deploys';
    case 'pipelines':
      return 'Pipelines';
    case 'certificatesAndSecrets':
      return 'Certificates and secrets';
    case 'leader':
      return 'Leader';
  }
}

export type AlertSettingsDto = {
  mail: (AlertMail & { passwordSet: boolean }) | null;
  channels: AlertChannelDto[];
  /** What a channel can take, by section, each in the catalog's order. */
  sections: { section: AlertSection; conditions: WarningCondition[] }[];
};

export type AlertSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: AlertSettingsDto | null;
};

export function getAlertSettings(): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts');
}

/** `password` undefined keeps the stored one; empty removes it. */
export function putAlertMail(req: AlertMail & { password?: string }): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts/mail', json('PUT', req));
}

/** Every channel; one left out is removed. `secret` undefined keeps the stored one; empty removes it. */
export function putAlertChannels(
  channels: (AlertChannel & { secret?: string })[],
): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts/channels', json('PUT', { channels }));
}

export type AlertTestResult = { ok: boolean; errors: ApiError[]; host?: string; status?: number };

/** Send one test to `channel` as given, saved or not. Quiet: the dialog shows what it found. */
export function testAlertChannel(
  channel: AlertChannel & { secret?: string },
): Promise<AlertTestResult> {
  return apiJson('/api/settings/alerts/test', json('POST', channel), 'quiet');
}

/** Asks a heartbeating worker to restart its deployment, on its next heartbeat. */
export function restartWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/restart`,
    { method: 'POST' },
    'quiet',
  );
}

/** Asks a heartbeating worker to drain and exit, on its next heartbeat. */
export function shutdownWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/shutdown`,
    { method: 'POST' },
    'quiet',
  );
}

/** Removes a worker that is not heartbeating, for good: revoked, and gone from
 * every list. Its id is never enrolled again. */
export function removeWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(`/api/workers/${encodeURIComponent(workerId)}`, { method: 'DELETE' }, 'quiet');
}

/** Soft revocation: refuses the credential from its next request. Does not
 * touch a process already running on it. */
export function revokeWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/revoke`,
    { method: 'POST' },
    'quiet',
  );
}

// -- the secret catalog, `src/leader/mod.rs` -----------------------------
//
// A secret is a name with a declared custody. Nothing here carries a value:
// there is no route that returns one, and `verify` is how an admin checks
// one without being shown it.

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
  // apiJson rather than configJson, since it takes its branch in the body and carries no base
  // commit for configJson's compare-and-swap to track. That must not also cost it the one other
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
  if (needsBranch(branch, 'PUT')) {
    // Asked on main, the leader writes nothing, and refuses only when there is
    // something to move: a value nothing names needs no branch.
    const onMain = await pointSecretAt(name, version, MAIN_BRANCH);
    if (onMain.ok) return onMain;
    const chosen = askForBranch ? await askForBranch(await branchFor(`secret-${name}`)) : null;
    if (!chosen) {
      return {
        ...noBranchChosen<PointSecretResult>(),
        commit: null,
        files: [],
        groups: [],
        references: 0,
        openedChange: false,
      };
    }
    startBranch(chosen);
  }
  return pointSecretAt(name, version, branch);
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

// -- flow (E2), `src/leader/mod.rs` ----------------------------------------
//
// Each object's counts over a window the caller chooses -- the leader's own durable series,
// so they survive a reload.

/** The Status page's table over the window: its chart reads the same counters from `getSeries`
 * (`flow.ts`, `FLOW_METRICS`). */
export type FlowResponseDto = {
  /** Every source's reading against its normal. */
  normals: FlowNormalDto[];
};

/** What the Status page's flow table lists. */
export type FlowKind = 'source' | 'pipeline' | 'route' | 'destination';

/** One source's reading against its normal at the width it is shown at (`throughput::Reading::shown`), in rows
 * per second: its normal holds `low` to `high`. */
export type FlowNormalDto = {
  group: string;
  subjectId: string;
  now: number;
  low: number;
  high: number;
};

/** Clamped leader-side to at least one minute and at most thirty days. */
/** One log the fleet delivered. `fields` is the list of
 * `[name, {kind, value}]` pairs the call site passed, carried through
 * rather than reshaped -- see `logs.ts`'s `fields` for reading it. */
export type LogRowDto = {
  id: number;
  atMillis: number;
  workerId: string;
  group?: string | null;
  thread?: string | null;
  level: string;
  /** Absent on a library's line said outside any span. */
  class?: string | null;
  type: string;
  service?: string | null;
  message: string;
  fields: unknown[];
};

export type LogsResponseDto = {
  rows: LogRowDto[];
  /** The page size actually used, after clamping. */
  limit: number;
  /** How long a message may be before the heartbeat cuts it, so the screen
   * can say that search stops there. */
  messageLimit: number;
  /** The cursor for "older", present only while a row exists below the page.
   * Absent means these are the last rows the filter has. */
  nextBefore: number | null;
  /** The cursor for "newer", present only while a row exists above the page.
   * Absent from the head, which a page reached with no cursor already is. */
  nextAfter: number | null;
  /** Every class a line can be in, and every service one can name. */
  classes: string[];
  services: string[];
};

/** `query` is `logs.ts`'s `toQuery` output: the filters plus a limit. */
export function getLogs(query: string): Promise<LogsResponseDto> {
  return readJson(`/api/logs?${query}`);
}

export function getFlow(): Promise<FlowResponseDto> {
  return readJson('/api/flow');
}

/** How a counter is drawn: its rate, or what each minute, hour or day added up to (`leader::query::Draw`). */
export type SeriesDraw = 'perSecond' | 'totals';

/** One series of `GET /api/series`: the subjects whose split labels hold `values`, added together
 * (`leader::query::Split`). */
export type SeriesSplitDto = { name: string; values: string[]; points: [number, number][] };

/** `GET /api/series` (`leader::query::SeriesAnswer`). */
export type SeriesAnswerDto = {
  metric: string;
  counter: boolean;
  draw: SeriesDraw;
  pointMillis: number;
  fromMillis: number;
  series: SeriesSplitDto[];
};

/** One metric the leader keeps series of, each label with the values they hold (`leader::query::StoredMetric`). */
export type StoredMetricDto = { name: string; counter: boolean; labels: Record<string, string[]> };

export function getSeries(query: string): Promise<SeriesAnswerDto> {
  return readJson(`/api/series?${query}`);
}

export async function getSeriesMetrics(): Promise<StoredMetricDto[]> {
  return (await readJson<{ metrics: StoredMetricDto[] }>('/api/series/metrics')).metrics;
}

/** One span of a source's past year, or a sender's, and whether its normal learns from it
 * (`throughput::PastSpan`): a warning only once an editor answered it was normal. A warning's
 * `fromMillis` is when it began, which names it to `markWarning`, and `markedBy` who answered
 * what it was: Normal where it is `learned`, else Outage. `holds` on the warning that holds,
 * which runs until now. */
export type PastSpan = {
  fromMillis: number;
  toMillis: number;
  learned: boolean;
  holds?: boolean;
  markedBy?: string;
  reason?: WarningReason;
};

/** Why a below normal warning began (`throughput::Reason`): its rows per second over the width
 * that warned against that width's range then, or a quiet spell longer than the source may make. */
export type WarningReason =
  | { kind: 'width'; windowMillis: number; perSecond: number; low: number; high: number }
  | { kind: 'gap'; silenceMillis: number; edgeMillis: number };

/** One value of one field of a source's records that sends it rows (`senders::Sender`). */
export type Sender = { field: string; value: string };

/** The path under a source for it, or for one of its `sender`s, with `query`. */
function subjectPath(source: string, sender: Sender | undefined, path: string, query = {}): string {
  const q = new URLSearchParams(query);
  const at = `/sources/${encodeURIComponent(source)}${sender ? '/senders' : ''}/${path}`;
  return q.size > 0 ? `${at}?${q}` : at;
}

/** How soon a source, or its senders, warns of a drop against how often a brief dip warns too
 * (`throughput::Preset`). */
export type Preset = 'fast' | 'sensitive' | 'balanced' | 'quiet' | 'off';

/** A source's, or one of its senders', past year (`throughput::Past`): its below normal warnings,
 * newest first, which an editor may say were normal, and its longest quiet spells, longest first
 * (none for a sender); the preset it is judged at; and, while either is to come, when it is first
 * judged and when its weekdays are told apart. */
export type SourcePastResponse = {
  ok: boolean;
  errors: ApiError[];
  warnings: PastSpan[];
  silences: PastSpan[];
  preset: Preset;
  judgedFromMillis?: number;
  weekdaysFromMillis?: number;
  /** How long a source may go without a row before it warns, while its quiet spells judge it. */
  quietLimitMillis?: number;
};

/** `group`'s `source`'s past year, or its `sender`'s. */
export function getSourcePast(
  group: string,
  source: string,
  sender?: Sender,
): Promise<SourcePastResponse> {
  return apiJson(inArea(subjectPath(source, sender, 'past', sender), group));
}

/** Answers the below normal warning of `group`'s `source`, or of its `sender`, that began at
 * `sinceMillis` was normal, so its normal learns from it, or an outage, so it does not. Either
 * turns it into info. */
export function markWarning(
  group: string,
  source: string,
  sinceMillis: number,
  was: 'normal' | 'outage',
  sender?: Sender,
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(subjectPath(source, sender, 'mark'), group),
    json('POST', { ...sender, sinceMillis, was }),
  );
}

/** A source's rows, or a sender's, against its range over a span (`throughput::Chart`): rows per
 * second in each point, by when it began, and the range it was expected to read. */
export type SourceChartResponse = {
  ok: boolean;
  errors: ApiError[];
  pointMillis: number;
  points: [number, number][];
  expected: ExpectedPointDto[];
};

/** `group`'s `source`'s chart from `fromMillis` until `toMillis`, or its `sender`'s; at
 * `windowMillis`, the rate over that width against that width's range. */
export function getSourceChart(
  group: string,
  source: string,
  fromMillis: number,
  toMillis: number,
  sender?: Sender,
  windowMillis?: number,
): Promise<SourceChartResponse> {
  const query = {
    ...sender,
    fromMillis: String(fromMillis),
    toMillis: String(toMillis),
    ...(windowMillis ? { windowMillis: String(windowMillis) } : {}),
  };
  return apiJson(inArea(subjectPath(source, sender, 'chart', query), group));
}

/** Picks the preset `group`'s `source` is judged at (`rows`), the one its senders are, or both. */
export function putSourcePreset(
  group: string,
  source: string,
  picked: { rows?: Preset; senders?: Preset },
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(`/sources/${encodeURIComponent(source)}/preset`, group),
    json('PUT', picked),
  );
}

/** What the pick read of one field of a source today (`senders::FieldPick`). */
export type FieldPickDto =
  | { state: 'watched'; values: string[] }
  | { state: 'learning'; untilMillis: number }
  | { state: 'oneValue' }
  | { state: 'tooMany' };

/** One sender of a source, and what it reads (`senders::SenderNow`). `points` are rows per second
 * in each five-minute bucket of the last day, by when it began; `now`, `low` and `high` are null
 * while no width judges it. */
export type SenderNowDto = {
  value: string;
  points: [number, number][];
  expected: ExpectedPointDto[];
  now: number | null;
  low: number | null;
  high: number | null;
  below: boolean;
  /** When its warning that holds began, which names it to `markWarning`. */
  sinceMillis: number | null;
  /** Who answered what its warning that holds was; answered and not `saidNormal`, it was an outage. */
  markedBy: string | null;
  /** An editor answered its warning that holds was normal. */
  saidNormal: boolean;
  /** How many below normal warnings about it held in the last 30 days. */
  warned: number;
};

/** One field of a source and its watched senders, those below normal first (`senders::FieldNow`).
 * `pick` is null before the pick has read any of the field. */
export type FieldNowDto = {
  field: string;
  checked: boolean;
  added: boolean;
  new: boolean;
  pick: FieldPickDto | null;
  senders: SenderNowDto[];
};

export type SourceSendersResponse = {
  ok: boolean;
  errors: ApiError[];
  fields: FieldNowDto[];
  watchesNew: boolean;
  /** The preset its senders are judged at. */
  preset: Preset;
};

export function getSourceSenders(group: string, source: string): Promise<SourceSendersResponse> {
  return apiJson(inArea(`/sources/${encodeURIComponent(source)}/senders`, group));
}

/** Sets which of `group`'s `source`'s fields an editor stopped watching, which they added and, once
 * new fields are not watched, which stay watched (`locked`, null while new fields are watched), whole. */
export function putSenderFields(
  group: string,
  source: string,
  edits: { unchecked: string[]; added: string[]; locked: string[] | null },
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(`/sources/${encodeURIComponent(source)}/senders/fields`, group),
    json('PUT', edits),
  );
}

/** Resets `group`'s `source`'s history, so its normal is learned again from now. */
export function resetSourceHistory(
  group: string,
  source: string,
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(inArea(`/sources/${encodeURIComponent(source)}/reset-history`, group), {
    method: 'POST',
  });
}

// -- the topology map (design doc "The map", `src/leader/map.rs`) ---------
//
// The whole fleet's compiled topology, one band per worker group: every source, pipeline and
// destination a route or delivery rule actually names, marked by the warning catalog. Reads what
// is committed, not an editor's in-progress buffer -- there is no draft form of a map, and no
// area either: the map has its own group filter, below the branch chip, unrelated to the
// scope an editor is working in (design doc "One fleet, many groups": "a group is a filter on that view rather than a mode that hides the rest").

export type MapNodeKind = 'source' | 'pipeline' | 'destination';

/** The system behind a source or destination -- what its glyph on the map says. Mirrors
 * `leader::map::System`; a variant added there is added here. */
export type MapSystem =
  | 'kafka'
  | 'eventHubs'
  | 'elasticsearch'
  | 'splunkHec'
  | 'http'
  | 's3'
  | 's3Sqs'
  | 'azureBlobQueue'
  | 'gcsPubSub'
  | 'gcs'
  | 'azureBlob'
  | 'sftp'
  | 'postgres'
  | 'mysql'
  | 'metrics'
  | 'logs'
  | 'iceberg'
  | 'delta';

/** One source, pipeline or destination, compiled inside one worker group. `authorId` and `name`
 * coincide for a source or destination -- neither has a display name apart from the id its
 * author gave it; a pipeline's differ.
 *
 * `group` is part of a node's identity, not a label on it: an author id is unique only within
 * one group plus `shared/`, never across the fleet, so two groups holding a source of the same
 * id are two nodes here. `${group} ${authorId}` (`map.ts`'s `nodeKey`) is this map's actual key. */
export type MapNode = {
  group: string;
  authorId: string;
  name: string;
  kind: MapNodeKind;
  /** Absent for a pipeline, and for a source or destination whose settings do not load. */
  system?: MapSystem;
  /** A source's or destination's `type`, as its config names it. Absent for a pipeline. */
  type?: SourceDto['type'] | DestinationDto['type'];
  /** Declared in `shared/` rather than in this group's own subtree -- still one running thing
   * per group that merges it in, just not authored here. */
  shared: boolean;
  /** The warning catalog names this object in this group. Always `false` for a pipeline: no
   * catalog entry has one as its subject. */
  warning: boolean;
};

/** A source→pipeline edge: one route, inside one group. */
export type RouteEdge = {
  group: string;
  route: string;
  /** What a person reads: the route's `routeName`. */
  name: string;
  condition?: string;
  source: string;
  pipeline: string;
};

/** A pipeline→destination edge: one destination out of one delivery rule on one route, inside
 * one group. A rule naming several destinations is several edges. */
export type DeliverEdge = {
  group: string;
  route: string;
  when?: string;
  pipeline: string;
  destination: string;
};

/** A source→destination edge: one of the deployment's unmatched destinations, for a source a row can fall
 * through. No route and no pipeline sit on this path -- the row arrives as it was read, skipping
 * the map's middle column.
 *
 * Drawn from configuration: an unmatched row is an ongoing disposition, so the path exists
 * whether or not anything is on it right now. */
export type UnmatchedEdge = {
  group: string;
  source: string;
  destination: string;
};

/** A source→destination edge: a destination the deployment's `unprocessable` answer names, for a source that
 * has actually diverted a batch to it.
 *
 * Drawn from traffic, unlike `UnmatchedEdge`: every source can panic on a batch, so
 * configuration says "all of them", and every source lined up against one node says nothing. */
export type PoisonEdge = {
  group: string;
  source: string;
  destination: string;
  /** Batches, not rows: nothing processed a poisoned batch, so it has none to count. Always
   * present -- a reading is what draws this edge. */
  throughput: number;
};

/** A node→destination edge: an exception answer delivering there -- from a pipeline, for the kinds
 * its route answers with deliver; from a destination, for what it refuses. Drawn from
 * configuration, like `UnmatchedEdge`. */
export type ExceptionEdge = {
  group: string;
  fromKind: 'pipeline' | 'destination';
  from: string;
  /** The route whose answer this is; absent for a destination's. */
  route?: string;
  destination: string;
  kinds: string[];
};

/** What is wrong in one group: why it did not load, or why a worker would refuse some of its sources
 * and destinations. Plain strings: there is no second, structured form of the same message. */
export type MapGroupError = {
  group: string;
  errors: string[];
};

/** The fleet's map, or why it has none at all. `ok` is false only for a problem that kept every
 * group from being read at all; one group failing to load does not clear `nodes` -- it is named
 * in `groupErrors` while every other group still draws. */
export type MapResponse = {
  ok: boolean;
  errors: ApiError[];
  nodes: MapNode[];
  routes: RouteEdge[];
  delivers: DeliverEdge[];
  unmatched: UnmatchedEdge[];
  exceptions: ExceptionEdge[];
  poison: PoisonEdge[];
  groupErrors: MapGroupError[];
  /** The commit this was compiled from. `MeasurementsResponse.commit` moving away from it means
   * the topology has changed since. */
  commit?: string;
};

/** Branch only -- never an area, which names an editor's own bundle and has nothing to do with
 * what the fleet runs. */
export function getMap(): Promise<MapResponse> {
  return apiJson(`/api/map?branch=${encodeURIComponent(branch)}`, undefined, 'quiet');
}

// -- map measurements (design doc "The map") -------------------------------
//
// What each source and destination reports now, read off the registry alone so the map can poll
// it without recompiling the fleet (`src/leader/measurements.rs`). A node with nothing to report
// is absent rather than zeroed.

/** One destination's queues, by its busiest current worker -- never an average, which would hide
 * one full worker among idle ones. */
export type QueueSummaryDto = {
  /** The fullest current worker's held bytes over its budget. Can pass 1. Absent when no current
   * worker reports. */
  busiest?: number;
  /** Current workers at or past 90% of their budget. */
  nearCapacity: number;
  /** Workers whose current heartbeat reports this queue. */
  fresh: number;
  /** Workers that reported it but whose last heartbeat is stale. */
  stale: number;
  /** Every worker the leader knows in the group, silent ones included. */
  workers: number;
};

/** One source or destination in one group, keyed like `MapNode` by group, kind and author id. */
export type NodeReadingDto = {
  group: string;
  kind: MapNodeKind;
  id: string;
  /** Rows per second over the newest closed bucket: read for a source, acknowledged for a
   * destination. Absent when that bucket is not current. */
  rate?: number;
  /** When the newest bucket with any traffic closed. Present without `rate`, it dates a stale
   * reading. */
  lastSeenMillis?: number;
  queue?: QueueSummaryDto;
  /** A source's lag, in what its system counts (`LAG_COUNTS`), summed over the partitions reporting now. */
  lag?: number;
  /** An estimate of how long the source needs to read the lag of its furthest-behind partition. Absent with `lag`
   * present: it finished nothing over the last 30 minutes. */
  behindMillis?: number;
  /** The worker a single-worker source is assigned to, which alone reads it. Absent when it is assigned to none. */
  assignedWorker?: string;
  /** When the leader last heard from `assignedWorker`. Absent with `assignedWorker` present: not heard since the
   * leader started. */
  assignedWorkerHeardMillis?: number;
  /** How many entries the assigned source's ledger has. Absent when it is assigned to no worker. */
  ledgerEntries?: number;
  /** A source's rows per second that no route claimed, over the same bucket as `rate`. Absent when
   * that bucket is not current. */
  unmatched?: number;
  /** A source's normal rows per second at this time of day, at the width it is shown at
   * (`throughput::Reading::shown`).
   * Absent while it has too little history to have one. */
  expected?: { low: number; high: number };
  /** The warning catalog's warnings naming this node, one per condition. */
  warnings: WarningDto[];
};

export type MeasurementsResponse = {
  ok: boolean;
  errors: ApiError[];
  /** The commit the branch is at now. */
  commit?: string;
  /** The leader's clock when it answered. */
  nowMillis: number;
  /** How many milliseconds a rate is read over. */
  bucketMillis: number;
  nodes: NodeReadingDto[];
  /** The catalog's warnings naming a group but no source or destination in it: a worker's. */
  groupWarnings: WarningDto[];
};

export function getMapMeasurements(): Promise<MeasurementsResponse> {
  return apiJson(`/api/map/measurements?branch=${encodeURIComponent(branch)}`, undefined, 'quiet');
}

// -- streams (design doc, Observability: Streams) ----------------------------

/** One stream of rows a source received that no route took (`series::StoredStreamKey`). */
export type StreamKeyDto = {
  key: string;
  rows: number;
  firstSeenMs: number;
  lastSeenMs: number;
  /** The route condition that takes this stream. Absent where the group's deployed bundle does not declare the
   * source. */
  condition?: string;
  /** Rows came under it within the hour: its source's `streamUnrouted` warning names it. */
  recent: boolean;
};

/** What one group's workers saw arrive at one source that no route took (`series::StoredUnmatched`). */
export type UnmatchedStreamsDto = {
  groupId: string;
  source: string;
  rows: number;
  keysDropped: number;
  firstSeenMs: number;
  lastSeenMs: number;
  keys: StreamKeyDto[];
};

/** One field a Parser produced in production (`series::StoredFieldShape`). */
export type FieldShapeDto = {
  name: string;
  declared: boolean;
  suggested: string;
  present: number;
  bools: number;
  ints: number;
  floats: number;
  strings: number;
  arrays: number;
  objects: number;
  failed: number;
  times: number;
  firstSeenMs: number;
  lastSeenMs: number;
};

/** What one group's workers saw one Parser step produce, on one source's route (`series::StoredParserShape`). */
export type ParserShapeDto = {
  groupId: string;
  source: string;
  route: string;
  pipeline: string;
  step: string;
  rows: number;
  fieldsDropped: number;
  firstSeenMs: number;
  lastSeenMs: number;
  fields: FieldShapeDto[];
};

type StreamsDto = { parsers: ParserShapeDto[]; unmatched: UnmatchedStreamsDto[] };

/** `GET /api/streams` at the groups that run `scope`: its own group, or every group for `shared`. A Parser's counts
 * are those of the last `windowMinutes`, or of every bucket the leader keeps when it is absent. */
function streamsAt(scope: string, windowMinutes?: number): Promise<StreamsDto> {
  const at = (g: { groupId: string }) => scope === SHARED_SCOPE || g.groupId === scope;
  const query = windowMinutes === undefined ? '' : `?windowMinutes=${windowMinutes}`;
  // Best-effort everywhere it is read: what production saw is offered, never needed.
  return apiJson<StreamsDto>(`/api/streams${query}`, undefined, 'quiet').then((r) => ({
    parsers: r.parsers.filter(at),
    unmatched: r.unmatched.filter(at),
  }));
}

/** What arrived that no route took, at the groups that run `scope`. */
export function streamsIn(scope: string): Promise<UnmatchedStreamsDto[]> {
  return streamsAt(scope).then((r) => r.unmatched);
}

/** What the Parser steps of `scope`'s pipelines produced in production over the last `windowMinutes`, at the groups
 * that run `scope`. */
export function parsersIn(scope: string, windowMinutes: number): Promise<ParserShapeDto[]> {
  return streamsAt(scope, windowMinutes).then((r) => r.parsers);
}

// -- object stats (design doc "The map": the focus view) -------------------
//
// One node's counts over a window, for the view a stats control opens. Only one ratio here is
// exact: `unmatched / polled` counts the same rows twice at the same place. A route's `matched`
// is an upper bound on what it delivered -- the pipeline can drop a row and a delivery rule's
// `when` can decline it -- and every route sees every row, so the shares can sum past `polled`.
// That is routing, not an error to reconcile.

/** One route out of a source, and how much of that source it took. Named by the pipeline it
 * feeds, since a route's own id is minted rather than authored (`mintRouteId`). */
export type RouteShareDto = {
  route: string;
  pipeline: string;
  condition?: string;
  matched: number;
};

/** One bucket of a spread: when it started and what it measured. */
export type SpreadPointDto = { bucketMillis: number; value: number };

/** How one figure moved across the window's buckets, oldest first. The bucket holding now is left
 * out, since a rate off a part of a bucket reads low; a bucket nothing wrote is absent, so `mean`
 * is over the buckets present. Absent from its DTO when no bucket qualifies. */
export type SpreadDto = {
  min: number;
  max: number;
  mean: number;
  buckets: SpreadPointDto[];
};

export type SourceStatsDto = {
  polled: number;
  unmatched: number;
  unmatchedPolicy: Answer;
  routes: RouteShareDto[];
  /** Rows read per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Payload bytes read per second, bucket by bucket. */
  bytesRate?: SpreadDto;
  /** Microseconds inside the source's own read per row read, over the buckets that read a row. */
  pollPerRow?: SpreadDto;
  /** Its lag, bucket by bucket: each partition's highest reading, summed. Absent for a
   * source that reports no lag. */
  lag?: SpreadDto;
  /** What the source was expected to read per second, span by span, oldest first. Absent while it
   * has too little history (`throughput::expected_over`). */
  expected?: ExpectedPointDto[];
};

/** The rows per second a source was expected to read from `fromMillis` to `toMillis`. */
export type ExpectedPointDto = {
  fromMillis: number;
  toMillis: number;
  low: number;
  high: number;
};

/** One step of a pipeline, and what it did to the rows that reached it. `errored` is summed across
 * every kind of error; which kind is not broken out. */
export type StepShareDto = {
  step: string;
  dropped: number;
  errored: number;
  micros: number;
};

/** Both counts are exact: a route's matched mask is the batch the pipeline runs over, and a row
 * leaves only through a step that drops it. */
export type PipelineStatsDto = {
  rowsIn: number;
  rowsOut: number;
  /** Absent when no row reached it, where a rate would be a division by zero dressed as an
   * answer. Per row rather than a total, which would only say how busy the window was. */
  microsPerRow?: number;
  steps: StepShareDto[];
  /** Rows handed to it per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Microseconds its steps spent per row, over the buckets that took a row. */
  perRow?: SpreadDto;
};

/** Rows one source had refused by this destination -- the only count carrying both ends. */
export type SourceRefusalsDto = { source: string; rejected: number };

export type DestinationStatsDto = {
  /** Rows handed to this destination. Counted before dispatch, before any attempt has left. */
  received: number;
  /** Sends that failed for a reason that may pass: retried, not lost. */
  sendFailed: number;
  /** Refused for good, which no retry would change. */
  rejected: number;
  /** Acknowledged by the destination. The only count here that means a row actually arrived. */
  delivered: number;
  stalls: number;
  /** Worst first; empty when nothing was refused. What *arrived* cannot be split this way:
   * `received` names the destination alone. */
  rejectedBySource: SourceRefusalsDto[];
  /** What each worker's queue for this destination holds right now, fullest first. Empty where no
   * worker running it has heartbeated recently. */
  queues: QueueFillDto[];
  /** The mean round trip to the brokers in milliseconds, from the freshest worker reporting one.
   * `null` for a destination that does not measure it, or that nobody is running. */
  roundTripMs: number | null;
  /** Milliseconds the far end held requests back over the window, summed over concurrent requests. Above zero the
   * far end binds. */
  throttledMs: number;
  /** Rows acknowledged per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Bytes acknowledged per second, bucket by bucket, as the queue measured them. */
  bytesRate?: SpreadDto;
  /** The round trip in milliseconds, bucket by bucket. A gauge's bucket keeps its highest reading,
   * so each point is that bucket's peak and `min` is the lowest peak, not the lowest sample. */
  roundTrip?: SpreadDto;
};

/** One worker's queue for a destination, as of its freshest heartbeat.
 *
 * The one figure on this panel that is not a total over the window. A queue's fill is a level: it
 * is true at the instant the worker read it and means nothing added up, so the leader takes it off
 * the latest beat rather than the series (`src/leader/stats.rs`, `Live`).
 *
 * That instant is not the beat. The egress thread reads its own queue, and stops while it sits out
 * a retry backoff, so a stalling destination reports the least it was holding. */
export type QueueFillDto = {
  /** The worker holding it. A destination has one queue per worker running it. */
  worker: string;
  /** Bytes held: queued, plus sent and not yet acknowledged. */
  bytes: number;
  /** What that worker may hold before it refuses an offer. */
  budget: number;
  /** The worker's last heartbeat is too old to count: this is the last fill it reported, not
   * what it holds now. Stale workers come after every current one. */
  stale: boolean;
};

/** `ok` is false for a subject the leader cannot answer for -- one the group does not declare --
 * rather than zeroes, which would read as "nothing happened". Exactly one of
 * `source`/`pipeline`/`destination` is present, the one matching `kind`. */
export type StatsResponse = {
  ok: boolean;
  errors: ApiError[];
  group: string;
  kind: MapNodeKind;
  id: string;
  windowMillis: number;
  /** The leader's clock when it answered: the clock the buckets are on, and where a spread's grid
   * ends. The browser's clock may sit a bucket off it. */
  nowMillis: number;
  /** The bucket width behind the totals: how coarse the answer is. */
  bucketMillis: number;
  source?: SourceStatsDto;
  pipeline?: PipelineStatsDto;
  destination?: DestinationStatsDto;
  /** The warnings about a source or destination that held at any time in the window, oldest
   * first (`warnings::WarningSpan`). */
  warnings?: WarningSpanDto[];
};

/** When one warning held. `endedMillis` is absent while it still holds. */
export type WarningSpanDto = {
  condition: WarningCondition;
  severity: WarningSeverity;
  startedMillis: number;
  endedMillis?: number;
  reason?: WarningReason;
};

export function getStats(
  group: string,
  kind: MapNodeKind,
  id: string,
  windowMinutes: number,
): Promise<StatsResponse> {
  const q = new URLSearchParams({ branch, kind, id, windowMinutes: String(windowMinutes) });
  return apiJson(`${inArea('/stats', group)}?${q}`);
}

// -- pipeline callers -----------------------------------------------------
//
// Direct callers only, read off `Call` steps alone (`config_file::Links`), so a pipeline
// mid-edit that does not currently compile still answers this. The map's `calls:` search reads it.

export type PipelineCallersResponse = {
  ok: boolean;
  errors: ApiError[];
  /** Pipeline id -> the pipelines that call it, directly. */
  callers: Record<string, string[]>;
};

export function getPipelineCallers(): Promise<PipelineCallersResponse> {
  return apiJson(branched(inArea('/pipeline-callers')), undefined, 'quiet');
}

// -- connections (blast radius, user story A5) ----------------------------
//
// What a change to one object reaches, on the branch being edited (`leader::connections`).

export type ConnectionKind =
  'source' | 'route' | 'pipeline' | 'destination' | 'lookupTable' | 'grokPattern';

export type Connected = {
  kind: ConnectionKind;
  id: string;
  /** The group that declares it, or `shared`. */
  area: string;
};

export type ConnectionsResponse = {
  ok: boolean;
  errors: ApiError[];
  /** What it holds a contract with on fields, though upstream: a pipeline's sources, a destination's
   * pipelines. Empty for every other kind. */
  upstream: Connected[];
  downstream: Connected[];
  /** The groups that run it, of those the caller may see. */
  groups: string[];
  /** Of `groups`, those whose map draws it. */
  drawnIn: string[];
  /** Whether any destination in `downstream` is an Iceberg one. */
  iceberg: boolean;
  /** Whether any destination in `downstream` is a Delta one. */
  delta: boolean;
  /** Whether any Iceberg or Delta destination in `downstream` has no default sort order. */
  unsortedTable: boolean;
  /** The destinations in `downstream` that partition the tables they create by a column's own value, by column. */
  partitionedBy: Record<string, string[]>;
  /** Whether any destination in `downstream` creates Elasticsearch data streams. */
  dataStreams: boolean;
  /** Whether any destination in `downstream` writes each field as a column, so a null field keeps its column. */
  writesColumns: boolean;
};

/** The section of an area's path that holds each kind of object. */
const SECTION_OF: Record<ConnectionKind, string> = {
  source: 'sources',
  route: 'routes',
  pipeline: 'pipelines',
  destination: 'destinations',
  lookupTable: 'lookups',
  grokPattern: 'grok-patterns',
};

export function getConnections(kind: ConnectionKind, id: string): Promise<ConnectionsResponse> {
  const object = `/${SECTION_OF[kind]}/${encodeURIComponent(id)}/connections`;
  return apiJson(branched(inArea(object)), undefined, 'quiet');
}

// -- branches -------------------------------------------------------------

/** A branch opened for review. `state` is `open` or `closed`; `reason` is why
 * it was closed, and is empty while it is open. Times are unix seconds. */
export type ChangeDto = {
  state: string;
  title: string;
  description: string;
  opened: number;
  updated: number;
  reason: string;
  /** Who opened the change, as their name. */
  author: string;
  /** The opener's account, when the change was opened by a signed-in account. */
  authorId?: string;
};

/** `commits` is what the branch has that `main` does not, `behind` what `main`
 * has that it does not -- which is what makes a change stale. */
export type BranchDto = {
  name: string;
  head: string;
  /** The commit the branch left `main` at: what its objects are compared against. */
  base: string;
  lastSave: number;
  commits: number;
  behind: number;
  touches: string[];
  change?: ChangeDto;
  /** Present only while a git remote is set. */
  push?: PushDto;
};

/** Where a branch stands against the host's branch of the same name. `waiting` is not pushed yet, or
 * a push that failed and will be retried; its `message` is why it failed, and empty when it is simply
 * next in line. `refused` is the host's branch holding commits this leader did not push; `hostTip` is
 * the host's commit, absent when the host has no such branch. */
export type PushDto = {
  state: 'pushed' | 'waiting' | 'refused';
  message: string;
  hostTip?: string;
};

export interface ListBranchesResult {
  branches: BranchDto[];
  /** The remote's URL, present only while one is set. Review and merge then happen on the host, unless
   * `approvePushes`. */
  remote?: string;
  /** Approve pushes to the remote's main. */
  approvePushes: boolean;
}

/** Every branch but `main`, which is what deploys move rather than work in
 * flight. */
export function listBranches(): Promise<ListBranchesResult> {
  return readJson('/api/branches');
}

/** What every branch, change and deploy call answers. `head` is where the ref
 * ended up, so an editor can send it as its base on the next save. `warning`
 * is about the state the call succeeded into -- a merge that landed on a tree
 * that no longer loads -- and is not an error. */
export interface BranchMutationResult {
  ok: boolean;
  errors: ApiError[];
  head?: string;
  warning?: string;
  /** What bringing a change current needs a side chosen for; nothing was written. */
  conflicts?: MergeConflicts;
  /** What is wrong with deploying the commit a deploy was asked for, and what
   * each group's workers do once it is deployed. Nothing was deployed; the same
   * request with `confirm` deploys it. */
  problems?: { group: string; why: string; effect: string }[];
}

/** A side of a merge: `main`, or the branch being brought current with it. */
export type MergeSide = 'main' | 'work';

/** One file both sides changed, or one object (`id`) of a section file. A
 * version is `null` on a side that does not have it. */
export interface MergeConflict {
  path: string;
  id?: string;
  base: string | null;
  main: string | null;
  work: string | null;
}

/** The conflicts, and the two tips they were found at. A choice is only good
 * against the same two. */
export interface MergeConflicts {
  main: string;
  work: string;
  conflicts: MergeConflict[];
}

function post<T>(url: string, body?: unknown, weight?: Weight): Promise<T> {
  return apiJson(url, json('POST', body ?? {}), weight);
}

export function createBranch(name: string): Promise<BranchMutationResult> {
  return post('/api/branches', { name });
}

export function deleteBranch(name: string): Promise<BranchMutationResult> {
  return apiJson(`/api/branches/${encodeURIComponent(name)}`, { method: 'DELETE' });
}

export interface OverwriteResult {
  ok: boolean;
  errors: ApiError[];
}

/** Push a refused branch at `tip` over the host's, but only while the branch is still at `tip`
 * and the host at `hostTip` -- the commits the person was shown and agreed to. `null` is the host
 * having no such branch. */
export function overwriteBranch(
  name: string,
  tip: string,
  hostTip: string | null,
): Promise<OverwriteResult> {
  return post(`/api/branches/${encodeURIComponent(name)}/overwrite`, { tip, hostTip }, 'quiet');
}

/** `status` is `A`, `M` or `D`. */
export type FileChangeDto = {
  path: string;
  status: string;
  added: number;
  removed: number;
};

export interface DiffResult {
  ok: boolean;
  errors: ApiError[];
  files: FileChangeDto[];
  /** Unified diff, for the whole change or for `path` alone. */
  diff: string;
}

export function branchDiff(name: string, path?: string): Promise<DiffResult> {
  const q = path ? `?path=${encodeURIComponent(path)}` : '';
  return apiJson(`/api/branches/${encodeURIComponent(name)}/diff${q}`);
}

/** What landed between two commits. A refused save names both, and this is
 * what the writer holding the only copy of their change reads. */
export function commitDiff(from: string, to: string, path?: string): Promise<DiffResult> {
  const q = new URLSearchParams({ from, to });
  if (path) q.set('path', path);
  return apiJson(`/api/main/diff?${q}`);
}

/** A change was opened, closed or retitled. */
export const CHANGE_EVENT = 'smeltr:change';

/** The shell's review bar says whether a branch is open for review, and the
 * page that changed that is still on screen, so no hash change tells it. */
async function announced(call: Promise<BranchMutationResult>): Promise<BranchMutationResult> {
  const res = await call;
  if (res.ok && typeof window !== 'undefined') window.dispatchEvent(new CustomEvent(CHANGE_EVENT));
  return res;
}

/** Open a branch for review against `main`. The title becomes the commit
 * message the deploy carries onto `main`. */
export function openChange(
  branch: string,
  title: string,
  description: string,
): Promise<BranchMutationResult> {
  return announced(
    post(`/api/branches/${encodeURIComponent(branch)}/open`, { title, description }, 'quiet'),
  );
}

/** Closing keeps the branch, so no work is lost. A reason is offered and
 * never required (W6). */
export function closeChange(branch: string, reason: string): Promise<BranchMutationResult> {
  return announced(post(`/api/branches/${encodeURIComponent(branch)}/close`, { reason }, 'quiet'));
}

/** Rename an open change. The title is `main`'s commit subject and the
 * description its body, so this is the last chance to say what shipped in
 * words a person chose. */
export function retitleChange(
  branch: string,
  title: string,
  description: string,
): Promise<BranchMutationResult> {
  return announced(
    apiJson(
      `/api/branches/${encodeURIComponent(branch)}`,
      json('PATCH', { title, description }),
      'quiet',
    ),
  );
}

/** What an inline comment sits on: an object of the change (and, for a
 * pipeline, one of its steps, by the step's id), or a line of a file as it
 * stood at the branch head the comment was written at. */
export type CommentAnchor =
  | { kind: 'object'; area: string; section: ConfigSection; objectId: string; step?: string }
  | { kind: 'line'; path: string; line: number };

/** One thing that happened to a change. `opened`, `renamed` and `reopened`
 * carry the title and description they left it with; `closed` carries the
 * reason as `text`, `comment` and the two review verdicts their body (a
 * verdict's may be empty), and `saved` the commit's subject and `commit`.
 *
 * A comment that starts a thread may carry an `anchor`; a reply carries
 * `replyTo`, the id of the comment that started its thread, and sits where
 * that one does. `resolved` and `unresolved` carry `replyTo` too, and the
 * latest of them says whether the thread is resolved. */
export interface TimelineEvent {
  kind:
    | 'opened'
    | 'renamed'
    | 'reopened'
    | 'closed'
    | 'comment'
    | 'saved'
    | 'approved'
    | 'changes-requested'
    | 'resolved'
    | 'unresolved';
  /** The marker commit that records the event; a save has none. */
  id?: string;
  /** Unix seconds. */
  time: number;
  author: string;
  authorId?: string;
  title?: string;
  description?: string;
  text?: string;
  commit?: string;
  /** The commit a save was made on. */
  parent?: string;
  anchor?: CommentAnchor;
  /** The branch head when the comment was written. */
  at?: string;
  replyTo?: string;
  /** A later save changed what the comment sits on. */
  outdated?: boolean;
}

export interface TimelineResult {
  ok: boolean;
  errors: ApiError[];
  /** Oldest first. */
  events: TimelineEvent[];
}

/** What happened to the change on `branch`, oldest first. */
export function changeTimeline(branch: string): Promise<TimelineResult> {
  return apiJson(`/api/branches/${encodeURIComponent(branch)}/timeline`);
}

/** Comment on the change on `branch`: on the change as a whole, on what
 * `anchor` names, or as a reply in the thread that `replyTo` started. */
export function commentOnChange(
  branch: string,
  body: string,
  opts: { anchor?: CommentAnchor; replyTo?: string } = {},
): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/comments`, { body, ...opts }, 'quiet');
}

/** Resolve the thread comment `id` started, or reopen it. */
export function resolveThread(
  branch: string,
  id: string,
  resolved: boolean,
): Promise<BranchMutationResult> {
  return post(
    `/api/branches/${encodeURIComponent(branch)}/threads/${encodeURIComponent(id)}`,
    {
      resolved,
    },
    'quiet',
  );
}

/** A reviewer's verdict on a change. */
export type ReviewVerdict = 'approve' | 'request-changes';

/** Review the change on `branch`. Refused on a closed change, for the change's own author, and for
 * a request for changes with no body. */
export function reviewChange(
  branch: string,
  verdict: ReviewVerdict,
  body: string,
): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/reviews`, { verdict, body }, 'quiet');
}

/** Approve: squash-merges onto `main` and deletes the branch. Merging is
 * deploying -- there is no separate deploy step (W5). A deploy with
 * something wrong is answered with `problems`, unless `confirm`. */
export function deployChange(branch: string, confirm = false): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/deploy`, { confirm }, 'severe');
}

/** Bring a change current with `main`, which a change behind it must be
 * before it can deploy (W4). */
export function bringCurrent(
  branch: string,
  chosen?: { conflicts: MergeConflicts; sides: MergeSide[] },
): Promise<BranchMutationResult> {
  const choices = chosen && {
    main: chosen.conflicts.main,
    work: chosen.conflicts.work,
    picks: chosen.conflicts.conflicts.map((c, i) => ({
      path: c.path,
      id: c.id,
      side: chosen.sides[i],
    })),
  };
  return post(`/api/branches/${encodeURIComponent(branch)}/bring-current`, { choices });
}

export type CommitDto = {
  commit: string;
  /** A deployed change's title, which is what the merge carried onto `main`. */
  subject: string;
  body: string;
  /** Unix seconds. */
  time: number;
  files: string[];
  /** Who wrote it, as they were called then. `smeltr-leader` for a commit no
   * person asked for, and for every commit written before smeltr recorded an
   * author at all. */
  author: string;
  /** The account behind that name, where the leader wrote the commit itself. */
  authorId?: string;
  /** Who deployed it. Present on a deploy commit and nowhere else; equal to
   * the author when somebody deployed their own change. */
  deployer?: string;
  deployerId?: string;
};

/** A rollback holding the fleet behind `main`'s head. */
export interface HeldDto {
  /** `main`'s head, which the fleet does not run. */
  head: string;
  /** Commits on `main` the fleet does not run. */
  behind: number;
  /** Who held it, and when, unix seconds. */
  by: string;
  byId?: string;
  since: number;
  /** A rollback holds it, which Approve & deploy does not end. */
  rolledBack: boolean;
}

export interface HistoryResult {
  ok: boolean;
  errors: ApiError[];
  /** What the fleet is running. */
  deployed?: string | null;
  /** Present while a rollback holds the fleet behind `main`'s head. */
  held?: HeldDto;
  commits: CommitDto[];
  /** What to send as `before` for the commits older than these, while there are any. */
  nextBefore?: string;
}

/** `main`'s history, newest first, with what the fleet runs and any hold. `before` is the `nextBefore` of the page
 * before. */
export function history(limit: number, before?: string): Promise<HistoryResult> {
  return readJson(`/api/main/history?limit=${limit}${before ? `&before=${before}` : ''}`);
}

/** Deploy a commit already in `main`'s history. A rollback is this and
 * nothing else (W7); deploying `main`'s head releases a hold. A deploy with
 * something wrong is answered with `problems`, unless `confirm`. */
export function deployCommit(commit: string, confirm = false): Promise<BranchMutationResult> {
  return post('/api/main/deploy', { commit, confirm }, 'severe');
}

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
async function accountCall<T>(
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

// -- agents -------------------------------------------------------------------
//
// The leader's agent, acting for a person within their agent permissions (`api/agents.rs`).

/** What a person lets their own agent use: up to `default` in each area and the level `areas` names in the ones it
 * names, and with `administrator` the administrator role, when the person holds it. The agent holds the lower of
 * this and what the person holds. */
export type AgentPermissionsDto = {
  administrator: boolean;
  default: AccessLevel;
  areas: Record<string, AccessLevel>;
};

export function getAgentPermissions(): Promise<AgentPermissionsDto> {
  return readJson('/api/me/agent-permissions');
}

export function putAgentPermissions(
  permissions: AgentPermissionsDto,
): Promise<AgentPermissionsDto | AccountRefusal> {
  return accountCall('/api/me/agent-permissions', json('PUT', permissions));
}

/** What a person tells their own agent to do in every conversation, and what the administrator tells everyone's. */
export type AgentInstructionsDto = {
  instructions: string;
  administratorInstructions: string;
};

export function getAgentInstructions(): Promise<AgentInstructionsDto> {
  return readJson('/api/me/agent-instructions');
}

export function putAgentInstructions(instructions: string): Promise<{ ok: true } | AccountRefusal> {
  return accountCall('/api/me/agent-instructions', json('PUT', { instructions }));
}

// -- what belongs to the leader rather than to a person ----------------------

/** The General tab of Admin -> System: this leader's own build. */
export interface SystemInfoDto {
  smeltrVersion: string;
  /** The release this build is, `1.2.0`; absent on any other build. */
  release?: string;
  /** The newest published release, when it is newer than this one. */
  newerRelease?: { release: string; url: string };
  /** The last look for a newer release: when, and why it failed if it did. Absent until the first, and on a build
   * that is no release. */
  releaseCheck?: { checkedAt: number; failure?: string };
  /** The SASL mechanisms this leader's build can select. A form offering
   * one that is not here would be offering a save the leader refuses. */
  saslMechanisms?: string[];
  /** The librdkafka properties a save refuses, each with why smeltr owns it. */
  kafkaReserved?: Record<string, string>;
  /** The librdkafka properties a save refuses beside a connector's own TLS settings. */
  kafkaTlsProps?: string[];
}

export function getSystemInfo(): Promise<SystemInfoDto> {
  return readJson('/api/system');
}

/** What this leader's build can do with a Kafka client: the SASL mechanisms it can select, the properties a save
 * refuses, each with why smeltr owns it, and those it refuses beside the TLS settings. */
export interface KafkaFacts {
  mechanisms: string[];
  reserved: Map<string, string>;
  tlsProps: Set<string>;
}

/** What this leader's build can do with a Kafka client, for a source's or destination's form. A failure offers none
 * rather than failing the form: no mechanism is offered that the save would refuse, and a property the form lets
 * through is still refused by the save. */
export function kafkaFacts(): Promise<KafkaFacts> {
  return getSystemInfo()
    .then((info) => ({
      mechanisms: info.saslMechanisms ?? [],
      reserved: new Map(Object.entries(info.kafkaReserved ?? {})),
      tlsProps: new Set(info.kafkaTlsProps ?? []),
    }))
    .catch(() => NO_KAFKA_FACTS);
}

/** What a form knows of Kafka before the leader has answered, or when it cannot. */
export const NO_KAFKA_FACTS: KafkaFacts = {
  mechanisms: [],
  reserved: new Map(),
  tlsProps: new Set(),
};

/** The Sessions tab of Admin -> System. Seconds on the wire; the form
 * converts to the minutes and hours a person thinks in. The bounds come from
 * the leader so the form does not restate them and drift. */
export interface SessionSettingsDto {
  idleSeconds: number;
  absoluteSeconds: number;
  minSeconds: number;
  maxSeconds: number;
}

export function getSessionSettings(): Promise<SessionSettingsDto> {
  return readJson('/api/settings/sessions');
}

export function putSessionSettings(
  idleSeconds: number,
  absoluteSeconds: number,
): Promise<SessionSettingsDto | AccountRefusal> {
  return accountCall('/api/settings/sessions', json('PUT', { idleSeconds, absoluteSeconds }));
}

/** The Single sign-on tab of Admin -> Accounts (`api/oidc.rs`). The client
 * secret is never sent back, only whether one is stored. */
export interface OidcSettingsDto {
  enabled: boolean;
  issuer: string;
  clientId: string;
  clientSecretSet: boolean;
  groupsClaim: string;
  /** What the administrator registers at the provider as the sign-in redirect. */
  redirectUri: string;
}

export type OidcSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: OidcSettingsDto | null;
};

export function getOidcSettings(): Promise<OidcSettingsResult> {
  return apiJson('/api/settings/oidc');
}

/** `clientSecret` undefined keeps the stored one, which the leader forgets on
 * its own when the issuer or client id changes. */
export function putOidcSettings(req: {
  enabled: boolean;
  issuer: string;
  clientId: string;
  clientSecret?: string;
  groupsClaim: string;
}): Promise<OidcSettingsResult | AccountRefusal> {
  return accountCall('/api/settings/oidc', json('PUT', req));
}

/** Which API the model endpoint speaks: Anthropic's Messages API, OpenAI's, or another service that speaks
 * OpenAI's. */
export type ModelProvider = 'anthropic' | 'openai' | 'openai-compatible';

/** The AI agents tab of Admin -> System (`api/agents.rs`). The API key is never sent back, only whether
 * one is stored. */
export interface AgentSettingsDto {
  enabled: boolean;
  provider: ModelProvider;
  endpoint: string;
  model: string;
  apiKeySet: boolean;
  /** How many days a conversation nobody adds to is kept. */
  keepDays: number;
  /** The tokens the model's context holds. */
  contextTokens: number;
  /** What the administrator tells every person's agent to do. */
  instructions: string;
  /** The sites whose pages agents may read, by host name. */
  sites: string[];
}

export type AgentSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: AgentSettingsDto | null;
};

export function getAgentSettings(): Promise<AgentSettingsResult> {
  return apiJson('/api/settings/agent');
}

/** `apiKey` undefined keeps the stored one, which the leader forgets on its own when the provider or endpoint
 * changes. */
export function putAgentSettings(req: {
  enabled: boolean;
  provider: ModelProvider;
  endpoint: string;
  model: string;
  apiKey?: string;
  keepDays?: number;
  contextTokens?: number;
  instructions?: string;
  sites?: string[];
}): Promise<AgentSettingsResult | AccountRefusal> {
  return accountCall('/api/settings/agent', json('PUT', req));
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

/** An authority being moved to. Workers are given it beside the one this leader
 * signs under today; nothing is signed under it until the leader cuts over. */
/** Where a served certificate comes from: this leader's own authority, an upload, or an order from a
 * certificate authority over ACME. */
export type CertificateSource = 'own' | 'upload' | 'acme';

export interface RotationDto {
  incoming: DescribedCertificate;
  startedMillis: number;
  /** When this leader signs under `incoming` on its own, whether or not the
   * fleet has taken it by then. */
  deadlineMillis: number;
  /** The latest `deadlineMillis` can move to. */
  latestDeadlineMillis: number;
  /** What the cutover puts in force: another authority of the leader's own,
   * an uploaded certificate, or the leader's own again. */
  installs: 'nextKey' | 'supplied';
  /** Where that comes from. */
  source: CertificateSource;
  /** Workers that verify this leader by an authority their operator gave
   * them, and so take none from it. The cutover does not wait for them. */
  notFollowing: string[];
  /** Each worker the cutover waits for, and whether it holds `incoming` yet. */
  workers: { id: string; holdsIncoming: boolean }[];
}

export interface CertificatesDto {
  /** Whether this leader terminates TLS itself. False behind a proxy, where the
   * certificate a browser checked belongs to the proxy, not to this process. */
  servingTls: boolean;
  /** What a worker must be given to verify this leader. `null` with no TLS here. */
  authority: DescribedCertificate | null;
  /** What a browser and a worker are shown. `null` with no TLS here. */
  served: DescribedCertificate | null;
  /** Whether an operator supplied what is being served. */
  supplied: boolean;
  source: CertificateSource;
  /** The list entry served, where one is. */
  entry: string | null;
  /** The names this leader answers to. A supplied certificate covers at least one. */
  names: string[];
  /** The name the worker inside this leader reaches it by, where one runs. A supplied certificate covers it. */
  workerName: string | null;
  /** Set while the entry above is not what clients are shown: a start could not serve it, so this leader serves
   * its own until a certificate is served again. Says why, and what to do. */
  unserved: string | null;
  /** Set while this leader is rotating to a new authority. */
  rotation: RotationDto | null;
}

export function getCertificates(): Promise<CertificatesDto> {
  return readJson('/api/settings/tls');
}

/** The authority's own download URL. A plain link rather than a fetch: the
 * browser names the file and puts it where downloads go. Ungated, because a
 * worker holding an enrollment code fetches the same bytes with no session. */
export const AUTHORITY_URL = '/api/worker/authority';

/** The certificate this leader issues itself and serves unless another is chosen (`tls::OWN_ENTRY`). */
export const OWN_CERTIFICATE = 'leader';

/** Serves the certificate `name` from the list. */
export function putCertificate(name: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls', json('PUT', { certificate: name }));
}

/** How long a rotation may wait for the fleet, mirroring
 * `api::certificates::MOST_WAIT_HOURS`. The leader is the authority; this
 * keeps the input from offering an hour count it would refuse anyway. */
export const ROTATION_WAIT_HOURS = { min: 1, max: 14 * 24 };

/** Supported lifetimes for a newly minted authority. */
export const AUTHORITY_VALIDITY_DAYS = [365, 3 * 365, 5 * 365, 10 * 365, 20 * 365] as const;

/** Mints a new authority with the selected lifetime and publishes it beside the
 * one this leader signs under today. Nothing served changes yet. */
export function beginRotation(
  waitHours: number,
  authorityValidityDays: number,
  keyType: KeyType,
): Promise<CertificatesDto | AccountRefusal> {
  return accountCall(
    '/api/settings/tls/rotation',
    json('POST', { waitHours, authorityValidityDays, keyType }),
  );
}

/** Signs under the incoming authority now. A worker that has not yet taken it
 * stops being able to verify this leader. `incoming` is the fingerprint of the
 * incoming root the page showed: the leader refuses unless that rotation is the open one. */
export function cutOverRotation(incoming: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls/rotation/cutover', json('POST', { incoming }));
}

/** Moves when the open rotation cuts over without the fleet. `incoming` as for
 * `cutOverRotation`. */
export function setRotationDeadline(
  incoming: string,
  deadlineMillis: number,
): Promise<CertificatesDto | AccountRefusal> {
  return accountCall(
    '/api/settings/tls/rotation/deadline',
    json('PUT', { incoming, deadlineMillis }),
  );
}

/** Drops the incoming authority. This leader keeps serving what it serves today.
 * `incoming` as for `cutOverRotation`. */
export function abandonRotation(incoming: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls/rotation', json('DELETE', { incoming }));
}

/** The ACME settings, and what the last order left. */
export interface AcmeDto {
  enabled: boolean;
  directory: string;
  contact: string;
  names: string[];
  challenge: AcmeChallenge;
  authority: string;
  eabKeyId: string;
  /** Whether an external account HMAC key is stored. The key itself is never sent back. */
  eabHmacSet: boolean;
  dnsProvider: AcmeDnsProvider;
  /** The type of the key of each order's certificate. */
  keyType: KeyType;
  /** Whether a Cloudflare API token is stored. The token itself is never sent back. */
  cloudflareTokenSet: boolean;
  /** Where this leader answers an authority's HTTP-01 challenge. */
  httpPort: number;
  /** The dates of the certificate the last order stored. `null` before any. */
  notAfterMillis: number | null;
  renewAfterMillis: number | null;
  lastAttemptMillis: number | null;
  lastError: string | null;
  /** How long an order may take before the leader gives up on it, by challenge. */
  orderWithinSecs: Record<AcmeChallenge, number>;
  /** The order running now, and the step it is on. */
  ordering: { step: AcmeStep; sinceMillis: number } | null;
}

/** Where a running order is (`leader::acme::Step`). */
export type AcmeStep =
  'queued' | 'account' | 'proving' | 'publishing' | 'propagating' | 'validating' | 'installing';

export type AcmeChallenge = 'tls-alpn-01' | 'http-01' | 'dns-01';

/** Who publishes a DNS-01 record. */
export type AcmeDnsProvider = 'cloudflare';

export interface AcmeSettings {
  enabled: boolean;
  directory: string;
  contact: string;
  names: string[];
  challenge: AcmeChallenge;
  authority: string;
  eabKeyId: string;
  /** `null` keeps the stored key; empty removes it. */
  eabHmac: string | null;
  dnsProvider: AcmeDnsProvider;
  keyType: KeyType;
  /** `null` keeps the stored token; empty removes it. */
  cloudflareToken: string | null;
}

/** The directories the page offers by name. Any other is typed as a URL. */
export const ACME_DIRECTORIES = [
  {
    value: 'https://acme-v02.api.letsencrypt.org/directory',
    label: "Let's Encrypt",
    terms: 'https://letsencrypt.org/repository/',
  },
] as const;

export function getAcme(): Promise<AcmeDto> {
  return readJson('/api/settings/tls/acme');
}

export function putAcme(settings: AcmeSettings): Promise<AcmeDto | AccountRefusal> {
  return accountCall('/api/settings/tls/acme', json('PUT', settings));
}

/** Begins ordering a certificate from the authority the settings name, served once issued: at once under the
 * root in force, else as the switch an upload under another root begins. Answers the settings with the step the
 * order is on; one already running goes on instead. */
export function orderAcme(): Promise<AcmeDto | AccountRefusal> {
  return accountCall('/api/settings/tls/acme/order', {
    method: 'POST',
  });
}

/** Narrows a call's answer to the refusal side. */
export function refused<T extends object>(result: T | AccountRefusal): result is AccountRefusal {
  return 'status' in result && 'error' in result;
}

/** One of the caller's conversations with their agent (`api/chat.rs`). */
export interface ConversationSummaryDto {
  id: string;
  title: string;
  createdAt: number;
  updatedAt: number;
  running: boolean;
}

/** What was said, asked and answered in a conversation, in order. */
export type ConversationItem =
  | { kind: 'message'; text: string }
  /** Where the person was when they said the message after it. */
  | { kind: 'page'; trail: string[] }
  | { kind: 'answer'; text: string }
  | {
      kind: 'call';
      id: string;
      input: { method?: string; path?: string; query?: Record<string, string>; body?: unknown };
    }
  | { kind: 'result'; callId: string; output: string; isError: boolean }
  | { kind: 'unreadable'; error: string }
  /** Where the agent's reading begins again: from this summary, or from nothing where it was cleared. */
  | { kind: 'fresh'; summary: string | null }
  /** Where the provider summarized what is before, in a summary it does not show. */
  | { kind: 'compacted' };

export interface ConversationDto extends ConversationSummaryDto {
  /** How the last turn ended: `answered`, `stopped` or `rounds`. */
  ended: 'answered' | 'stopped' | 'rounds' | null;
  error: string | null;
  items: ConversationItem[];
  /** What its last answer was made with, so the next message starts from them. */
  model?: string;
  effort?: Effort;
  /** How much of its model's context the last request filled, in tokens. */
  context?: { used: number; window: number };
  /** While a turn runs, the answer its model is writing, so far. */
  writing?: string;
  /** How many turns the conversation holds. */
  turns: number;
}

/** How hard the model works at an answer. Unset, the provider's default. */
export type Effort = 'low' | 'medium' | 'high' | 'xhigh' | 'max';

/** A model the stored key reaches. Only Anthropic says how much it holds and which efforts it takes. */
export interface AgentModelDto {
  id: string;
  name: string;
  contextTokens?: number;
  efforts?: Effort[];
}

/** The models the agent may answer with, and the one the administrator set, which a new conversation starts
 * from. */
export function listAgentModels(): Promise<
  { models: AgentModelDto[]; default: string } | AccountRefusal
> {
  return accountCall('/api/agent/models', { method: 'GET' });
}

/** What a message is answered with: the model and effort picked for it, or the conversation's last. */
export interface Asked {
  model?: string;
  effort?: Effort;
  page?: AgentPage;
}

/** The page a person was on when they said something, which tells what "this" means. */
export interface AgentPage {
  /** The page's breadcrumb labels, outermost first. */
  trail: string[];
  hash: string;
  /** The area the GUI was set to. */
  area: string;
  /** The branch the GUI was set to. */
  branch: string;
}

/** Where one conversation, or what is under it, is read and changed. */
function conversationPath(id: string, under = ''): string {
  return `/api/agent/conversations/${encodeURIComponent(id)}${under}`;
}

export function listConversations(): Promise<
  { conversations: ConversationSummaryDto[] } | AccountRefusal
> {
  return accountCall('/api/agent/conversations', { method: 'GET' });
}

/** The conversation with the items of its turns after the first `since`, and how many turns it holds. */
export function getConversation(
  id: string,
  since: number,
): Promise<{ conversation: ConversationDto } | AccountRefusal> {
  return accountCall(conversationPath(id, `?since=${since}`), { method: 'GET' });
}

export function startConversation(
  message: string,
  asked: Asked = {},
): Promise<{ id: string } | AccountRefusal> {
  return accountCall('/api/agent/conversations', json('POST', { message, ...asked }));
}

export function sendToConversation(
  id: string,
  message: string,
  asked: Asked = {},
): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/messages'), json('POST', { message, ...asked }));
}

export function stopConversation(id: string): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/stop'), { method: 'POST' });
}

/** Begin the agent's reading of the conversation again: from a summary of it the model writes, or from nothing.
 * A summary is written in the background, like a turn. */
export function restartConversation(
  id: string,
  summarize: boolean,
): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/context'), json('POST', { summarize }));
}

export function deleteConversation(id: string): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id), { method: 'DELETE' });
}

// -- schemas ----------------------------------------------------------------
// A standard's file in, a schema out in an export format (`src/leader/api/schema.rs`). A bundle's schemas are its config, saved with `putSchemas`.

export interface ReadSchema {
  ok: boolean;
  errors: ApiError[];
  /** The schema the file declares. */
  schema: SchemaDto;
  /** Asked for, what a CSV holds before it is read. */
  preview?: CsvPreview;
}

/** Which column of a CSV holds what, each by its index from 0. */
export type CsvColumns = Partial<
  Record<'field' | 'type' | 'requirement' | 'description' | 'example' | 'elasticsearch', number>
>;

/** A CSV before its columns are chosen: its header, its rows to show, the columns its header names, and each value of
 * its type column. */
export interface CsvPreview {
  header: string[];
  /** The first rows, and after them the first row of each type value they do not hold. */
  rows: string[][];
  /** How many of `rows` are the file's first; those after are added for their type values. */
  first: number;
  columns: CsvColumns;
  /** In the order the file first holds them. */
  types: CsvTypeValue[];
}

/** One value of a CSV's type column. */
export interface CsvTypeValue {
  value: string;
  /** The type it reads as, null where the reader does not know it. */
  readsAs: string | null;
  /** How many rows hold it. */
  fields: number;
}

/** A file a schema is read from: JSON Schema, ECS's `fields.csv` or `ecs_flat.yml`, `ocsf-schema-compiler`'s output,
 * or a CSV of fields under a header row. */
export type SchemaReadFormat = 'json-schema' | 'ecs' | 'ocsf' | 'csv' | 'otlp';

/** Whose requirements an ECS schema's fields take: ECS's own, or Elastic Security's in their place. */
export type EcsRequirements = 'ecs' | 'elastic-security';

/** A release of a standard the leader carries. */
export interface StandardRelease {
  version: string;
  /** Where the release is published. */
  source: string;
}

/** An OCSF class: its name, which a schema is read by, its caption, its category (empty for none), and the profiles
 * it takes. */
export interface OcsfClass {
  name: string;
  caption: string;
  category: string;
  profiles: OcsfProfile[];
}

/** An OCSF profile: its name, which a schema is read with, and its caption. */
export interface OcsfProfile {
  name: string;
  caption: string;
}

/** The releases of ECS and OCSF the leader carries, each newest first, which `readSchema` reads with `builtIn`. */
export interface SchemaStandards {
  ecs: StandardRelease[];
  /** With OCSF's classes. */
  ocsf: (StandardRelease & { classes: OcsfClass[] })[];
}

export function getSchemaStandards(): Promise<SchemaStandards> {
  return readJson('/api/preview/schema-standards', 'quiet');
}

/** `text`, a file in `format`, read as the schema `id`. Not `ok`, with why, where it does not read. */
export function readSchema(req: {
  id: string;
  format: SchemaReadFormat;
  text: string;
  /** Read a release of ECS or OCSF the leader carries rather than `text`. */
  builtIn?: boolean;
  /** The release `builtIn` reads, by its version; absent, the newest. */
  release?: string;
  /** Whose requirements an ECS schema's fields take. */
  requirements?: EcsRequirements;
  /** The OCSF class to read. */
  class?: string;
  /** How much of the OCSF class: how many keys deep, which requirement levels, and the attributes of which of its
   * profiles. */
  cut?: { depth: number; levels: Requirement[]; profiles: string[] };
  /** The OpenTelemetry signal whose records an `otlp` schema holds; absent, `logs`. */
  signal?: OtlpSignal;
  /** Which column of a CSV holds what; absent, its header says. */
  columns?: CsvColumns;
  /** The type of each value of a CSV's type column the reader does not know. */
  types?: Record<string, string>;
  /** Answer what a CSV holds rather than read it. */
  preview?: boolean;
}): Promise<ReadSchema> {
  return post('/api/preview/schema-read', req, 'quiet');
}

/** The schema `id` that `pipeline` of `config`, the bundle as the editor holds it, writes when run over the records of
 * `text`, an uploaded file, on the branch: each row it writes is a field. Not `ok`, with why, where the pipeline does not run
 * or a row is no field. */
export function importSchema(req: {
  id: string;
  title?: string;
  config: FileConfigDto;
  pipeline: string;
  /** The uploaded file, cut into records on the leader as a source cuts its bytes. */
  text: string;
  /** Where a record ends; absent, each line is one. */
  lineBreaker?: string;
}): Promise<ReadSchema> {
  return post(
    branched(inArea('/preview/schema-import')),
    {
      config: JSON.stringify(req.config),
      pipeline: req.pipeline,
      id: req.id,
      title: req.title ?? '',
      text: req.text,
      lineBreaker: req.lineBreaker,
    },
    'quiet',
  );
}

/** What a schema is exported as: a JSON Schema document, or an Elasticsearch index's mapping. */
export type ExportFormat = 'json-schema' | 'elasticsearch';

export interface ExportedSchema {
  ok: boolean;
  errors: ApiError[];
  document: Record<string, unknown>;
}

/** `schema` written as `format` has it. */
export function exportSchema(schema: SchemaDto, format: ExportFormat): Promise<ExportedSchema> {
  return post('/api/preview/schema-export', { schema, format }, 'quiet');
}

/** One schema finding at a branch's tip (`LoadedSystem::schema_findings`). */
export interface SchemaFindingDto {
  group: string;
  pipeline: string;
  /** The step that wrote the field. Absent for a field no step writes. */
  step?: string;
  message: string;
  /** False for recommended fields the rows lack, which review shows and does not count. */
  breaks: boolean;
  /** For recommended fields the rows lack, the schema's title and those fields' paths. */
  recommended?: { schema: string; fields: string[] };
}

/** What breaks a schema at `branch`'s tip, in every group its change reaches. */
export function branchSchemaFindings(
  branch: string,
): Promise<{ ok: boolean; errors: ApiError[]; findings: SchemaFindingDto[] }> {
  return apiJson(`/api/branches/${encodeURIComponent(branch)}/schema-findings`, undefined, 'quiet');
}

/** `fingerprint`, a [`DescribedCertificate`]'s, as RFC 5425 (4.2.1) writes one: `sha-256:AB:CD:…`. The form a
 * receiver's sender fingerprints take, and a syslog sender pins. */
export function shownFingerprint(fingerprint: string): string {
  return `sha-256:${(fingerprint.toUpperCase().match(/../g) ?? []).join(':')}`;
}

// -- the docs ---------------------------------------------------------------

/** One heading's Markdown, or the page's opening (`level` 1, no `id`). */
export interface DocsSectionDto {
  id: string;
  level: number;
  heading: string;
  text: string;
}

export interface DocsPageDto {
  path: string;
  title: string;
  sections: DocsSectionDto[];
}

export function docsPage(path: string): Promise<DocsPageDto> {
  return readJson(`/api/docs/page?whole=true&path=${encodeURIComponent(path)}`);
}
