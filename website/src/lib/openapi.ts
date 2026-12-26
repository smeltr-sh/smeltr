// What the leader's route list says of its operations. `openapi.json` is written from the list by `just openapi`.
import openapi from './openapi.json' with { type: 'json' };

type Operation = {
  summary: string;
  description: string;
  'x-smeltr-access': string;
  'x-smeltr-query': string | null;
  'x-smeltr-body': string | null;
};
const paths = openapi.paths as unknown as Record<string, Record<string, Operation>>;

/** The types that request bodies name, each written as a JSON object. */
export const types: Record<string, string> = openapi['x-smeltr-types'];

/** What an operation does, who may call it and the fields it takes. */
export function listed(method: string, path: string) {
  const operation = paths[path]?.[method.toLowerCase()];
  if (!operation) throw Error(`Not on the leader's route list: ${method} ${path}`);
  return {
    summary: operation.summary,
    note: operation.description,
    access: operation['x-smeltr-access'],
    queryFields: operation['x-smeltr-query'],
    schema: operation['x-smeltr-body'],
  };
}
