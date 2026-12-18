import { describe, expect, it } from 'vitest';
import { producersOf } from './schemas';

describe('who produces a schema', () => {
  it('names each pipeline once, in order, under each schema it produces', () => {
    const pipelines = [
      { id: 'web', produces: ['ecs', 'ecs'] },
      { id: 'auth', produces: ['ocsf', 'ecs'] },
      { id: 'raw' },
    ];
    expect([...producersOf(pipelines)]).toEqual([
      ['ecs', ['web', 'auth']],
      ['ocsf', ['auth']],
    ]);
  });
});
