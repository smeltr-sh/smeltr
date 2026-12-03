// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import DestinationFields from './DestinationFields.svelte';
import { NO_KAFKA_FACTS, type DestinationDto } from './api';

let shown: ReturnType<typeof mount> | undefined;
// Its fields read the leader's catalogs (certificates and the like), which no test here answers.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

it('locks acks at all while a Kafka destination is idempotent, and frees it after', () => {
  const destination = $state<DestinationDto>({
    id: 'out',
    type: 'kafka',
    brokers: 'k:9092',
    defaultTopic: 't',
    acks: 'one',
  });
  const target = document.body.appendChild(document.createElement('div'));
  shown = mount(DestinationFields, {
    target,
    props: { destination, secrets: [], kafka: NO_KAFKA_FACTS },
  });
  flushSync();
  const acks = () =>
    [...target.querySelectorAll('select')].find((s) =>
      [...s.options].some((o) => o.value === 'one'),
    )!;
  const idempotent = target.querySelector<HTMLInputElement>('input[aria-label="idempotent"]')!;
  expect(acks().disabled).toBe(false);
  expect(acks().value).toBe('one');

  idempotent.click();
  flushSync();
  expect(destination).toMatchObject({ idempotent: true });
  expect(destination).not.toHaveProperty('acks');
  expect(acks().disabled).toBe(true);
  expect(acks().value).toBe('all');

  idempotent.click();
  flushSync();
  expect(destination).not.toHaveProperty('idempotent');
  expect(acks().disabled).toBe(false);
  expect(acks().value).toBe('all');
});
