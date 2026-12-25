import { expect, test } from '@playwright/test';
import net from 'node:net';
import { freePort } from '../ports';

test('a free port is one the OS hands to nobody else, and comes once', async () => {
  const ports = [];
  for (let n = 0; n < 10; n++) ports.push(await freePort());
  expect(new Set(ports).size).toBe(10);
  expect(Math.max(...ports)).toBeLessThan(32_768);
});

test('a port something listens on is passed over', async () => {
  const next = (await freePort()) + 1;
  const holder = net.createServer();
  await new Promise<void>((listening) => holder.listen(next, '127.0.0.1', listening));
  expect(await freePort()).not.toBe(next);
  await new Promise((closed) => holder.close(closed));
});
