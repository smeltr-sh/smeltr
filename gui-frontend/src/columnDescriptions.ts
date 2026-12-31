// What a pipeline says of its own fields (`__destination.columnDescriptions`), which an opened record shows and writes.

import type { PreviewResult } from './api/preview';
import { type KeySpan, keySpans, pushKey } from './names';
import { newStep, type Step } from './pipeline';

const OBJECT = '__destination.columnDescriptions';

/** The keys of `name` joined with dots, which is how the preview and the schemas name a field. */
const keysOf = (name: string) =>
  keySpans(name)
    .map((span) => span.key)
    .join('.');

/** One description a step gives a field. */
export interface ColumnDescription {
  text: string;
  /** The step that gives it. */
  step: string;
  /** Whether the description can be changed beside the field: an Eval step assigns it by itself. */
  own: boolean;
}

/** The descriptions of a pipeline's fields. */
export interface Describing {
  descriptions: Map<string, ColumnDescription>;
  /** Describes the field at `path`; an empty `text` takes the description away. Absent where the pipeline is read
   * only. */
  ondescribe?: (path: string, text: string) => void;
  onjump: (step: string) => void;
}

/** The field that a description of the record's line at `path` describes. An array's elements share their fields, which
 * its first element's lines describe. Null for a line that no description names. */
export function describedField(path: string): string | null {
  const last = keySpans(path).length - 1;
  const spelled = (span: KeySpan) => path.slice(span.start, span.end);
  const field = keySpans(path).filter((span, i) => i === last || spelled(span) !== '[0]');
  // An index is spelled bare, and a key with brackets in quotes.
  if (field.some((span) => /^\[\d+\]$/.test(spelled(span)))) return null;
  return field.map((span) => span.key).join('.');
}

/** The assignment that describes the field at `path` in the last eval step that does. None when a later one writes the
 * descriptions whole. */
function assignmentOf(steps: Step[], path: string) {
  for (const step of steps.toReversed()) {
    if (step.type !== 'eval' || step.disabled) continue;
    const targets = step.assignments.map((a) => keysOf(a.target));
    const at = targets.findLastIndex((t) => t === OBJECT || t === `${OBJECT}.${path}`);
    if (at >= 0) return targets[at] === OBJECT ? undefined : { step, at };
  }
  return undefined;
}

/** The descriptions the pipeline's last preview found, by the field's path. */
export function describedBy(
  steps: Step[],
  result: PreviewResult | null,
): Map<string, ColumnDescription> {
  const found = result?.column_descriptions ?? [];
  return new Map(
    found.map(([step, path, text]) => [
      path,
      { text, step, own: assignmentOf(steps, path)?.step.id === step },
    ]),
  );
}

/** Describes the field at `path` as `text`, in the eval step that describes it, or else in the last one that describes
 * a field, or else in a new one at the end. An empty `text` takes the description away. */
export function describeColumn(steps: Step[], path: string, text: string) {
  const had = assignmentOf(steps, path);
  if (had && text) had.step.assignments[had.at].expr = JSON.stringify(text);
  else if (had) {
    had.step.assignments.splice(had.at, 1);
    if (had.step.assignments.length === 0) steps.splice(steps.indexOf(had.step), 1);
  } else if (text) {
    const assignment = { target: pushKey(OBJECT, path), expr: JSON.stringify(text) };
    const step = steps.findLast(
      (s) =>
        s.type === 'eval' &&
        !s.disabled &&
        s.assignments.some((a) => `${keysOf(a.target)}.`.startsWith(`${OBJECT}.`)),
    );
    if (step?.type === 'eval') step.assignments.push(assignment);
    else steps.push({ ...newStep('eval'), assignments: [assignment] } as Step);
  }
}
