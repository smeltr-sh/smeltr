// Schemas, and the standards they come from.
//
// A standard's file in, a schema out in an export format (`src/leader/api/schema.rs`). A bundle's schemas are its config, saved with `putSchemas`.

import { branched, inArea } from './branch';
import { apiJson, post, readJson, type ApiError } from './client';
import type { FileConfigDto, OtlpSignal, Requirement, SchemaDto } from './types';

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
