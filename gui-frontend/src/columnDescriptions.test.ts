import { expect, test } from 'vitest';
import type { PreviewResult } from './api/preview';
import { describeColumn, describedBy, describedField } from './columnDescriptions';
import type { Step } from './pipeline';

const target = (path: string) => `__destination.columnDescriptions.${path}`;

function evalStep(id: string, given: Record<string, string>, disabled = false): Step {
  const assignments = Object.entries(given).map(([path, text]) => ({
    target: target(path),
    expr: JSON.stringify(text),
  }));
  return { type: 'eval', id, filter: '', disabled, assignments };
}

const assigned = (steps: Step[]) =>
  steps.map((s) => (s.type === 'eval' ? s.assignments.map((a) => `${a.target} = ${a.expr}`) : []));

test('only a description that an eval step assigns by itself can be changed beside its field', () => {
  const steps: Step[] = [
    evalStep('own', { a: 'of a' }),
    { type: 'eval', id: 'whole', filter: '', disabled: false, assignments: [] },
    { type: 'code', id: 'code', filter: '', disabled: false, body: '' },
  ];
  const column_descriptions = [
    ['own', 'a', 'of a'],
    ['whole', 'b', 'of b'],
    ['code', 'c', 'of c'],
  ];
  const found = describedBy(steps, { ok: true, column_descriptions } as unknown as PreviewResult);
  expect([...found].map(([path, d]) => [path, d.text, d.step, d.own])).toEqual([
    ['a', 'of a', 'own', true],
    ['b', 'of b', 'whole', false],
    ['c', 'of c', 'code', false],
  ]);
  expect(describedBy(steps, null).size).toBe(0);
});

test('a new description goes in the last step that describes a field, or in a new one', () => {
  const steps: Step[] = [];
  describeColumn(steps, 'user', 'Who "signed" in');
  expect(assigned(steps)).toEqual([[`${target('user')} = "Who \\"signed\\" in"`]]);
  describeColumn(steps, 'risk', 'Risk');
  expect(assigned(steps)).toEqual([
    [`${target('user')} = "Who \\"signed\\" in"`, `${target('risk')} = "Risk"`],
  ]);
  // A disabled step describes nothing.
  const off = [evalStep('off', { a: 'x' }, true)];
  describeColumn(off, 'a', 'of a');
  expect(assigned(off)).toEqual([[`${target('a')} = "x"`], [`${target('a')} = "of a"`]]);
});

test('an object and a field in it each have a description, however their targets are written', () => {
  const steps: Step[] = [];
  describeColumn(steps, 'user', 'Who');
  describeColumn(steps, 'user.name', 'Name');
  describeColumn(steps, 'labels.app.kubernetes.io/name', 'App');
  const object = '__destination.columnDescriptions';
  expect(assigned(steps)).toEqual([
    [
      `${object}.user = "Who"`,
      `${object}["user.name"] = "Name"`,
      `${object}["labels.app.kubernetes.io/name"] = "App"`,
    ],
  ]);
  describeColumn(steps, 'user.name', '');
  expect(assigned(steps)[0]).toHaveLength(2);
  // A person may write the field's keys one by one.
  const written = [evalStep('one', { 'user.name': 'x', 'labels["a.b"]': 'y' })];
  describeColumn(written, 'user.name', 'Name');
  describeColumn(written, 'labels.a.b', 'Label');
  expect(assigned(written)).toEqual([
    [`${target('user.name')} = "Name"`, `${target('labels["a.b"]')} = "Label"`],
  ]);
});

test('a description that a later step replaces cannot be changed beside its field', () => {
  const steps: Step[] = [
    evalStep('own', { a: 'of a' }),
    { type: 'code', id: 'code', filter: '', disabled: false, body: '' },
  ];
  const column_descriptions = [['code', 'a', 'of code']];
  const found = describedBy(steps, { ok: true, column_descriptions } as unknown as PreviewResult);
  expect(found.get('a')?.own).toBe(false);
});

test('a description that a later assignment writes over whole cannot be changed beside its field', () => {
  const object = { target: '__destination.columnDescriptions', expr: '{ a: "new" }' };
  const step = evalStep('one', { a: 'old' });
  if (step.type === 'eval') step.assignments.push(object);
  const column_descriptions = [['one', 'a', 'new']];
  const found = describedBy([step], { ok: true, column_descriptions } as unknown as PreviewResult);
  expect(found.get('a')?.own).toBe(false);
  // A new description goes after the object, which would replace one before it.
  describeColumn([step], 'b', 'of b');
  expect(assigned([step])[0].at(-1)).toBe(`${target('b')} = "of b"`);
});

test('a description is changed where it is, and an empty one is taken away with a step left empty', () => {
  const steps = [evalStep('one', { a: 'of a', b: 'of b' }), evalStep('two', { c: 'of c' })];
  describeColumn(steps, 'a', 'changed');
  expect(assigned(steps)[0][0]).toBe(`${target('a')} = "changed"`);
  describeColumn(steps, 'a', '');
  describeColumn(steps, 'c', '');
  describeColumn(steps, 'd', '');
  expect(assigned(steps)).toEqual([[`${target('b')} = "of b"`]]);
});

test("a line's description is of its field, which an array's first element shows for all of them", () => {
  const fields = {
    user: 'user',
    'source.ip': 'source.ip',
    tags: 'tags',
    'users[0].name': 'users.name',
    'a[0].b[0].c': 'a.b.c',
    'labels["app.kubernetes.io/name"]': 'labels.app.kubernetes.io/name',
    'tags[0]': null,
    'users[1].name': null,
    'a[0].b[2].c': null,
    '["source.ip"]': 'source.ip',
    '["metric[0]"]': 'metric[0]',
    '["metric[1]"].max': 'metric[1].max',
    'users[0]["[0]"]': 'users.[0]',
  };
  for (const [path, field] of Object.entries(fields)) expect(describedField(path)).toBe(field);
});
