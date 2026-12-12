/** The Logs screen's pure parts: the hash a set of filters is, and the
 * shape a stored field list renders as. Kept out of the component so they
 * can be tested without one (`logs.test.ts`). */

import type { LogRowDto, MapNodeKind } from './api';
import { quoted, queryWords } from './map';
import { MAX_SUGGESTIONS } from './mapTerms';

/** The levels a filter may name, most severe first. Mirrors
 * `logs::LEVEL_LABELS`. */
export const LEVELS = ['error', 'warn', 'info', 'debug', 'trace'];

/** What the screen is looking at. Absent means "any", so an empty filter
 * asks for the newest of everything. */
export type Filters = {
  levels: string[];
  worker?: string;
  group?: string;
  class?: string;
  /** Matched anywhere in the type, or whole with `typeExact`: what clicking
   * a line's type asks for, since a type can be part of another's. */
  type?: string;
  typeExact?: boolean;
  service?: string;
  /** The source, destination or pipeline a line is about, by the id its
   * author gave it: what a map panel's Logs link asks for. */
  object?: { kind: MapNodeKind; id: string };
  q?: string;
  /** The pager's position: rows below/above this id
   * (`LogsResponseDto.nextBefore` / `.nextAfter`). Carried like a filter, in
   * the hash and in the request, since a page worth returning to is a link. */
  before?: number;
  after?: number;
};

export const NO_FILTERS: Filters = { levels: [] };

/** These filters as query parameters. One builder, so the hash a reader
 * copies and the request the screen makes cannot drift apart. */
function params(f: Filters): URLSearchParams {
  const params = new URLSearchParams();
  // One comma-separated key, not a repeated one: the leader decodes its
  // query with `serde_urlencoded`, which refuses a repeated key outright.
  if (f.levels.length > 0) params.set('level', f.levels.join(','));
  for (const [name, value] of [
    ['worker', f.worker],
    ['group', f.group],
    ['class', f.class],
    ['type', f.type],
    ['service', f.service],
    ['q', f.q],
  ] as const) {
    if (value) params.set(name, value);
  }
  if (f.type && f.typeExact) params.set('typeExact', 'true');
  if (f.object) params.set(f.object.kind, f.object.id);
  for (const [name, value] of [
    ['before', f.before],
    ['after', f.after],
  ] as const) {
    if (value !== undefined) params.set(name, String(value));
  }
  return params;
}

/** `f` with its page position dropped. A new search reads a different set of
 * rows, and a position in the old set means nothing in it, so every control
 * that changes a filter goes through this. */
export function resetCursor(f: Filters): Filters {
  const { before, after, ...rest } = f;
  return rest;
}

/** The hash these filters are, so a view worth showing someone is a link
 * and the back button walks the searches actually made. */
export function toHash(f: Filters): string {
  const query = params(f).toString();
  return query ? `#/status/logs?${query}` : '#/status/logs';
}

/** The query string for `GET /api/logs`: the same filters plus the page
 * size, which is the screen's business rather than the reader's and so
 * stays out of the hash. */
export function toQuery(f: Filters, limit: number): string {
  const q = params(f);
  q.set('limit', String(limit));
  return q.toString();
}

/** `levels` with `level` added or taken away -- what a level chip does.
 * Kept in `LEVELS` order so the same set is always the same hash. */
export function toggleLevel(levels: string[], level: string): string[] {
  const next = levels.includes(level) ? levels.filter((l) => l !== level) : [...levels, level];
  return LEVELS.filter((l) => next.includes(l));
}

/** True when anything is narrowed, which is what decides whether a "clear"
 * control has something to do. */
export function isFiltered(f: Filters): boolean {
  return (
    f.levels.length > 0 ||
    Boolean(f.worker || f.group || f.class || f.type || f.service || f.object || f.q)
  );
}

/** One field of a row, flattened for display from the delivered
 * `[name, {kind, value}]` pairs. A pair this build cannot read is dropped
 * rather than shown as `undefined`: the row is still worth reading. */
export type Field = { name: string; value: string };

export function fields(row: Pick<LogRowDto, 'fields'>): Field[] {
  if (!Array.isArray(row.fields)) return [];
  const out: Field[] = [];
  for (const pair of row.fields) {
    if (!Array.isArray(pair) || pair.length !== 2) continue;
    const [name, tagged] = pair;
    if (typeof name !== 'string' || tagged === null || typeof tagged !== 'object') continue;
    const value = (tagged as { value?: unknown }).value;
    if (value === undefined || value === null) continue;
    out.push({ name, value: String(value) });
  }
  return out;
}

/** Whether a message reached the leader whole. The heartbeat cuts one at
 * `messageLimit` characters, so a search cannot match past there and a
 * reader is owed that fact rather than left to wonder. */
export function wasTruncated(message: string, messageLimit: number): boolean {
  return message.length >= messageLimit;
}

/** The search box's terms, in the map search's `field:value` form (`mapTerms.ts`). What no term
 * names is searched for in the message. */
const TERMS = [
  'worker',
  'group',
  'source',
  'pipeline',
  'destination',
  'class',
  'type',
  'service',
] as const;
type TermField = (typeof TERMS)[number];

/** `f` as the text of the search box: a term for each narrowing, then the message search. */
export function toText(f: Filters): string {
  const terms: [TermField, string | undefined][] = [
    ['worker', f.worker],
    ['group', f.group],
    [f.object?.kind ?? 'source', f.object?.id],
    ['class', f.class],
    ['type', f.type],
    ['service', f.service],
  ];
  return [...terms.filter(([, v]) => v).map(([k, v]) => `${k}:${quoted(v!)}`), f.q ?? '']
    .join(' ')
    .trim();
}

/** The search box's text as filters, with `levels` kept from the level chips. */
export function fromText(text: string, levels: string[]): Filters {
  const f: Filters = { levels };
  const words: string[] = [];
  for (const { field, value } of queryWords(text)) {
    const term = TERMS.find((t) => t === field);
    if (!term || !value) {
      words.push(field === null ? value : `${field}:${value}`);
    } else if (term === 'source' || term === 'pipeline' || term === 'destination') {
      f.object = { kind: term, id: value };
    } else if (term === 'type') {
      f.type = value;
      f.typeExact = true;
    } else {
      f[term] = value;
    }
  }
  if (words.length > 0) f.q = words.join(' ');
  return f;
}

/** One suggestion of the search box: a term to add, under its section, with what a reader knows it
 * by beside it. */
export type Suggestion = { section: string; value: string; detail: string; label: string };

/** What the search box can offer: the workers and groups the leader knows, the classes and services
 * a line can name, and each object a line read here was about, with its group's name. */
export type Offered = {
  objects: { kind: MapNodeKind; id: string; group: string }[];
  workers: string[];
  groups: { id: string; name: string }[];
  classes: string[];
  services: string[];
};

/** What the box offers for `text` as typed: every term the word being typed is part of, or with
 * nothing being typed, every term, less those already in the text. */
export function suggestions(text: string, offered: Offered): Suggestion[] {
  const typing = text.endsWith(' ') ? '' : (text.split(/\s+/).pop() ?? '').toLowerCase();
  const used = new Set(text.split(/\s+/));
  const groupName = (id: string) => offered.groups.find((g) => g.id === id)?.name ?? id;
  const term = (
    section: string,
    field: string,
    id: string,
    detail = '',
    label = `${field} ${id}`,
  ) => ({
    section,
    value: `${field}:${id}`,
    detail,
    label,
  });
  const all: Suggestion[] = [
    ...offered.objects.map((o) => {
      const group = groupName(o.group);
      return term(
        'Objects',
        o.kind,
        quoted(o.id),
        group,
        `${o.kind} ${o.id}, worker group ${group}`,
      );
    }),
    ...offered.workers.map((w) => term('Workers', 'worker', w)),
    ...offered.groups.map((g) =>
      term('Worker groups', 'group', g.id, g.name, `worker group ${g.name}`),
    ),
    ...offered.classes.map((c) => term('Classes', 'class', c)),
    ...offered.services.map((v) => term('Services', 'service', v)),
  ];
  return all
    .filter((t) => !used.has(t.value) && t.value.toLowerCase().includes(typing))
    .slice(0, MAX_SUGGESTIONS);
}
