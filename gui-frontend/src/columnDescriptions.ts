// What a pipeline says of its own fields (`__destination.columnDescriptions`), which the Fields menu shows and writes.

import type { PreviewResult } from './api';
import { newStep, type Step } from './pipeline';

const OBJECT = '__destination.columnDescriptions.';

/** One description a step gives a field. */
export interface ColumnDescription {
  text: string;
  /** The step that gives it. */
  step: string;
  /** Whether the Fields menu can change it: an eval step assigns it by itself. */
  own: boolean;
}

/** The descriptions of the fields a Fields menu lists. */
export interface Describing {
  descriptions: Map<string, ColumnDescription>;
  /** Describes the field at `path`; an empty `text` takes the description away. Absent where the pipeline is read
   * only. */
  ondescribe?: (path: string, text: string) => void;
  onjump: (step: string) => void;
}

/** The assignment in one of `steps`, an eval step, that describes the field at `path`. */
function assignmentOf(steps: Step[], step: string, path: string) {
  const found = steps.find((s) => s.id === step);
  if (found?.type !== 'eval') return undefined;
  const at = found.assignments.findIndex((a) => a.target === OBJECT + path);
  return at < 0 ? undefined : { step: found, at };
}

/** The descriptions the pipeline's last preview found, by the field's path. */
export function describedBy(
  steps: Step[],
  result: PreviewResult | null,
): Map<string, ColumnDescription> {
  const found = (result?.ok && result.column_descriptions) || [];
  return new Map(
    found.map(([step, path, text]) => [
      path,
      { text, step, own: assignmentOf(steps, step, path) !== undefined },
    ]),
  );
}

/** Describes the field at `path` as `text`, in the eval step that describes it, or else in the last one that describes
 * a field, or else in a new one at the end. An empty `text` takes the description away. `was` is the step that gives
 * the field its description now. */
export function describeColumn(steps: Step[], path: string, text: string, was?: string) {
  const had = was === undefined ? undefined : assignmentOf(steps, was, path);
  if (had && !text) {
    had.step.assignments.splice(had.at, 1);
    if (had.step.assignments.length === 0) steps.splice(steps.indexOf(had.step), 1);
  } else if (had) had.step.assignments[had.at].expr = JSON.stringify(text);
  else if (text) {
    const assignment = { target: OBJECT + path, expr: JSON.stringify(text) };
    const step = steps.findLast(
      (s) =>
        s.type === 'eval' && !s.disabled && s.assignments.some((a) => a.target.startsWith(OBJECT)),
    );
    if (step?.type === 'eval') step.assignments.push(assignment);
    else steps.push({ ...newStep('eval'), assignments: [assignment] } as Step);
  }
}
