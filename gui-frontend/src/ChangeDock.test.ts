// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { mount, unmount, type ComponentProps } from 'svelte';
import ChangeDock from './ChangeDock.svelte';

let dock: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;

afterEach(() => {
  if (dock) unmount(dock);
  dock = undefined;
  target?.remove();
});

function shown(props: Partial<ComponentProps<typeof ChangeDock>>) {
  target = document.createElement('div');
  document.body.append(target);
  dock = mount(ChangeDock, {
    target,
    props: {
      reviews: { state: 'none' },
      tests: { total: 4, passed: 3, failed: 1, couldNotRun: 0 },
      testsLoading: false,
      testsError: '',
      behind: 0,
      onopen: () => {},
      bringingCurrent: false,
      bringCurrentDisabled: '',
      onbringcurrent: () => {},
      approvable: false,
      deploying: false,
      deployDisabledReason: '',
      ondeploy: () => {},
      ...props,
    },
  });
}

const button = (text: string) =>
  [...target.querySelectorAll('button')].find((b) => b.textContent === text)!;

describe('ChangeDock', () => {
  it('opens the tab that lists what a count counts', () => {
    const onopen = vi.fn();
    shown({ schemaFindings: 2, onopen });
    button('1 of 4 tests failing').click();
    button('2 schema findings').click();
    expect(onopen.mock.calls).toEqual([['tests'], ['schemas']]);
  });

  it('says that the tests could not be run, whatever an earlier run counted', () => {
    const onopen = vi.fn();
    for (const total of [0, 4]) {
      if (dock) unmount(dock);
      target?.remove();
      shown({
        tests: { total, passed: total, failed: 0, couldNotRun: 0 },
        testsError: 'the leader did not answer',
        onopen,
      });
      expect(target.textContent).not.toMatch(/No tests|passing/);
      button('Tests could not be run').click();
    }
    expect(onopen.mock.calls).toEqual([['tests'], ['tests']]);
  });
});
