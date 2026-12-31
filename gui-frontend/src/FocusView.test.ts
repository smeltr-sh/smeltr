import { describe, expect, it } from 'vitest';
import { render } from 'svelte/server';
import type { MapNode, MapSystem } from './api/stats';
import FocusView from './FocusView.svelte';

/** The panel of a source of `system`, as text. */
function panel(system: MapSystem): string {
  const node: MapNode = {
    group: 'main',
    authorId: 'lake',
    name: 'lake',
    kind: 'source',
    system,
    shared: false,
    warning: false,
  };
  const { body } = render(FocusView, {
    props: {
      node,
      system: '',
      tab: 'overview',
      alsoIn: [],
      connected: [],
      routes: [],
      delivers: [],
      pipelineName: (id) => id,
      tabHash: (tab) => `#${tab}`,
      rangeHash: (range) => `#${range}`,
      editHash: '#edit',
      onclose: () => {},
      wideHash: '#wide',
    },
  });
  return body;
}

describe('the backlog tab', () => {
  it('is on each source that reports a lag, and on no other', () => {
    for (const system of [
      'kafka',
      'eventHubs',
      's3Sqs',
      'azureBlobQueue',
      'delta',
      'iceberg',
    ] as const) {
      expect(panel(system), system).toContain('Backlog');
    }
    for (const system of ['s3', 'gcsPubSub', 'postgres'] as const) {
      expect(panel(system), system).not.toContain('Backlog');
    }
  });
});
