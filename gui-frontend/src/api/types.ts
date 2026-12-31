// The JSON of a configuration, as `src/config_file/dto.rs` reads and writes it.

import type { ByteCount } from '../bytes';
import type { ExceptionsDto } from '../exceptions';
import type { StartPosition, StopPosition } from '../kafka';
import { post, type ApiError } from './client';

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
export type { StartPosition, StopPosition } from '../kafka';
export type { Answer, ExceptionsDto } from '../exceptions';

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
