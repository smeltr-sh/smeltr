// What the leader's route list says of its operations. `openapi.json` is written from the list by `just openapi`.
import openapi from './openapi.json' with { type: 'json' };

type Schema = {
  $ref?: string;
  type?: string | string[];
  items?: Schema;
  properties?: Record<string, Schema>;
  required?: string[];
  default?: unknown;
};
type Operation = {
  'x-smeltr-access': string;
  requestBody?: { content: { 'application/json': { schema: Schema } } };
};
const paths = openapi.paths as unknown as Record<string, Record<string, Operation>>;

/** Who may call an operation and its body's fields, or undefined for one not on the route list. */
export function listed(method: string, path: string) {
  const operation = paths[path.replace(/[:*](\w+)/g, '{$1}')]?.[method.toLowerCase()];
  if (!operation) return undefined;
  const body = operation.requestBody?.content['application/json'].schema;
  return { access: operation['x-smeltr-access'], schema: body && fields(body) };
}

function fields({ properties = {}, required = [] }: Schema) {
  return Object.entries(properties)
    .map(([name, schema]) => {
      // A null default says only that the field may be left out, which the `?` already does.
      const preset = schema.default == null ? '' : ` = ${JSON.stringify(schema.default)}`;
      return `${name}${required.includes(name) ? '' : '?'}: ${spelled(schema)}${preset}`;
    })
    .join(', ');
}

function spelled(schema: Schema): string {
  if (schema.$ref) return schema.$ref.replace(/^.*\/|Dto$/g, '');
  if (schema.items) return spelled(schema.items) + '[]';
  return [schema.type ?? 'any']
    .flat()
    .filter((type) => type !== 'null')
    .join('|');
}
