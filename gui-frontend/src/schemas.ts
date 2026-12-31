// Schemas as the GUI shows them: who uses a schema, a search over their fields, and a schema handed over as a file.

import { fileStem } from './download';
import type { PipelineDto, Requirement, SchemaDto } from './api/types';
import type { ExportFormat } from './api/schemas';

/** A field's requirements, in order: what a schema asks of a row, and OCSF's levels. */
export const REQUIREMENTS: Requirement[] = ['required', 'recommended', 'optional'];

/** A requirement, as every list of a schema's fields marks it (`RequirementMark`). */
export const REQUIREMENT_MARK: Record<Requirement, string> = {
  required: '* required',
  recommended: '° recommended',
  optional: 'optional',
};

/** The fields a list names before a button shows the rest, so a standard's long list stays short. */
export const NAMED_FIRST = 5;

/** Each schema id the pipelines produce, with the ids of the pipelines that produce it. */
export function producersOf(
  pipelines: Pick<PipelineDto, 'id' | 'produces'>[],
): Map<string, string[]> {
  const out = new Map<string, string[]>();
  for (const p of pipelines)
    for (const s of p.produces ?? []) {
      const list = out.get(s);
      if (!list) out.set(s, [p.id]);
      else if (!list.includes(p.id)) list.push(p.id);
    }
  return out;
}

/** How many matching fields a match names. */
const FIELDS_NAMED = 5;

/** Every schema whose id, title or a field's path holds `q`, ignoring case, by id, each with the first fields whose
 * path holds it: for someone who knows a field and not the schema it is in. Null while `q` is blank. */
export function matchesOf(
  schemas: Pick<SchemaDto, 'id' | 'title' | 'fields'>[],
  q: string,
): Map<string, string[]> | null {
  const needle = q.trim().toLowerCase();
  if (!needle) return null;
  const out = new Map<string, string[]>();
  for (const s of schemas) {
    const fields = s.fields
      .map((f) => f.field)
      .filter((path) => path.toLowerCase().includes(needle))
      .slice(0, FIELDS_NAMED);
    const named =
      s.id.toLowerCase().includes(needle) || (s.title ?? '').toLowerCase().includes(needle);
    if (named || fields.length > 0) out.set(s.id, fields);
  }
  return out;
}

/** A schema's file name as `format` exports it: its id, as `fileStem` makes it a file name. */
export function fileName(id: string, format: ExportFormat): string {
  const kind = format === 'json-schema' ? 'schema' : 'mapping';
  return `${fileStem(id)}.${kind}.json`;
}

/** The Elasticsearch type `type` maps to of itself, with no mapping of its own: `dynamic` for a variant, which
 * Elasticsearch maps by what each row holds. */
export function ownElasticsearchType(type: string): string {
  return /^(array<)*variant>*$/.test(type) ? 'dynamic' : (elasticsearchTypes(type)[0] ?? '');
}

/**
 * The Elasticsearch types a field of the type `type` may map to, as the leader checks them
 * (`io::elastic_mapping::types_for`): first the one it maps to of itself, where it has one. An array's are its
 * element's. A test of `types_for` holds the two equal, so each list stays one array literal.
 */
export function elasticsearchTypes(type: string): string[] {
  const array = /^array<(.*)>$/.exec(type.trim());
  if (array) return elasticsearchTypes(array[1]);
  const t = type.trim();
  if (t.startsWith('{')) return ['object', 'nested', 'flattened', 'geo_point'];
  switch (t) {
    case 'str':
      return [
        'keyword',
        'constant_keyword',
        'wildcard',
        'text',
        'match_only_text',
        'ip',
        'version',
        'date',
      ];
    case 'duration':
      return ['long', 'integer', 'short', 'byte', 'unsigned_long'];
    case 'i64':
      return [
        'long',
        'integer',
        'short',
        'byte',
        'unsigned_long',
        'double',
        'float',
        'half_float',
        'scaled_float',
        'date',
      ];
    case 'f64':
      return ['double', 'float', 'half_float', 'scaled_float'];
    case 'bool':
      return ['boolean'];
    case 'datetime':
      return ['date', 'date_nanos'];
    case 'bytes':
      return ['binary'];
    case 'variant':
      return [
        'keyword',
        'text',
        'wildcard',
        'long',
        'double',
        'boolean',
        'date',
        'object',
        'flattened',
        'binary',
      ];
    default:
      return [];
  }
}
