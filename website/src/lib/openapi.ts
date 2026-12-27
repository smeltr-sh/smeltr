// What the leader's route list says of its operations. `openapi.json` is written from the list by `just openapi`.
import openapi from './openapi.json' with { type: 'json' };

type Operation = {
  summary: string;
  description: string;
  'x-smeltr-access': string;
  'x-smeltr-query': string | null;
  'x-smeltr-body': string | null;
  responses: Record<string, { description?: string }>;
};
const paths = openapi.paths as unknown as Record<string, Record<string, Operation>>;

/** The types that request bodies name, each written as a JSON object. */
export const types: Record<string, string> = openapi['x-smeltr-types'];

/** What an operation does, who may call it, the fields it takes and the statuses it refuses with, each with its causes. */
export function listed(method: string, path: string) {
  const operation = paths[path]?.[method.toLowerCase()];
  if (!operation) throw Error(`Not on the leader's route list: ${method} ${path}`);
  return {
    summary: operation.summary,
    note: operation.description,
    access: operation['x-smeltr-access'],
    queryFields: operation['x-smeltr-query'],
    schema: operation['x-smeltr-body'],
    refusals: Object.entries(operation.responses)
      .filter(([status]) => /^[45]/.test(status))
      .map(([status, { description }]) => ({ status, causes: (description ?? '').split('\n\n') })),
  };
}
