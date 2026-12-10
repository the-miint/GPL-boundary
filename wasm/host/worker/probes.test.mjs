// What the Worker host rests on, checked in node (worker_threads) and in
// Chrome (a page served cross-origin isolated, driven over the DevTools
// protocol): each probe (test/probes.mjs) starts Workers and returns what
// they saw, as plain data, and is checked here the same way in both.
//
// Run by scripts/check-wasm-hosts.sh with GB_DIST (each variant's module,
// beside its payloads), GB_FAMILIES (the variants that are tool families)
// and CHROME (the browser) set.

import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { after, before, describe, test } from 'node:test';
import { launchChrome } from './browser/cdp.mjs';
import { serve } from './browser/server.mjs';
import { run } from './test/probes.mjs';

const root = fileURLToPath(new URL('../../..', import.meta.url));
const chrome = process.env.CHROME;
const dist = process.env.GB_DIST;
const families = dist ? process.env.GB_FAMILIES.split(' ') : [];
// A probe of the modules: skipped without them.
const modules = !dist && 'GB_DIST unset: scripts/check-wasm-hosts.sh sets it';
// The smallest module, for a probe that needs one but not a tool.
const smallest = ['fasttree', 'bowtie2', 'prodigal'].find((name) => families.includes(name));

const PAGE = '/wasm/host/worker/browser/index.html';
const PROBES = '/wasm/host/worker/test/probes.mjs';

// Call `name` of the probes module in `page` with `args`, and return what it
// returns.
function inPage(page, name, ...args) {
  const list = args.map((arg) => JSON.stringify(arg)).join(', ');
  return page.evaluate(`import(${JSON.stringify(PROBES)}).then((probes) => probes.${name}(${list}))`);
}

// Each probe: where it runs, the options it is run with, and the check of
// what it returned.
const CHECKS = [
  {
    name: 'isolated',
    title: 'the page and its Workers are cross-origin isolated',
    where: ['chrome'],
    check(seen) {
      assert.deepEqual(seen, { page: true, worker: true });
    },
  },
  // A thread (as DuckDB's Worker) starts a Worker (the coordinator) and
  // blocks in Atomics.wait before its event loop turns again. Chrome starts
  // that Worker only once the loop turns (node at once), so a producer
  // waits for the coordinator to be ready before it blocks on it. Once
  // started, the Worker starts its leaves; the last to count wakes the
  // thread, or, after the block times out, its loop.
  {
    name: 'blockedParent',
    title: 'a Worker started by a thread that then blocks starts by the time its loop turns',
    where: ['node', 'chrome'],
    options: { ready: false, leaves: 3, blockMs: 1000 },
    check(seen) {
      assert.deepEqual(seen.later ?? seen.blocked, { wait: 'ok', leaves: 3 });
    },
  },
  // A running Worker (it has answered a message) starts Workers while the
  // thread that started it is blocked: the coordinator starts instance
  // Workers while DuckDB's thread waits on a reply.
  {
    name: 'blockedParent',
    title: 'a running Worker starts Workers while its parent is blocked',
    where: ['node', 'chrome'],
    options: { ready: true, leaves: 3 },
    check(seen) {
      assert.deepEqual(seen, { blocked: { wait: 'ok', leaves: 3 } });
    },
  },
  {
    name: 'waitAsync',
    title: 'Atomics.waitAsync is there, in a Worker too',
    where: ['node', 'chrome'],
    check(seen) {
      assert.deepEqual(seen, { here: 'function', worker: 'function' });
    },
  },
  // The coordinator's wait, as a Worker that takes notifications of a word
  // another Worker sets (each the newest of 50, a few ms apart) and is
  // posted a message every 5 ms: with waitAsync, and with the fallback for
  // an engine without it (a wait of at most 10 ms, then a turn of the event
  // loop). Latencies are reported; the bounds only catch a stall.
  ...['waitAsync', 'fallback'].map((mode) => ({
    name: 'latency',
    title: `the coordinator's wait (${mode}) takes notifications and messages without stalling`,
    where: ['node', 'chrome'],
    options: { mode, count: 50, sliceMs: 10, pingMs: 5 },
    check(seen, where, t) {
      t.diagnostic(`${where}, ${mode}: notification ms ${JSON.stringify(seen.notifications)}`);
      t.diagnostic(`${where}, ${mode}: message ms ${JSON.stringify(seen.messages)}; turns ${seen.turns}`);
      assert.equal(seen.last, 50, 'the last notification is taken');
      // A message posted as the last notification is taken may be left.
      assert.ok(seen.messages.count >= seen.posted - 3, `messages are taken while it waits (${seen.posted} posted)`);
      assert.ok(seen.notifications.max < 250, 'no notification waits a quarter second');
      assert.ok(seen.messages.max < 250, 'no message waits a quarter second');
    },
  })),
  // A producer's region is a shared memory that grows: a wait armed on a
  // view of it before it grows is woken by a notify through a view of the
  // grown memory (the same address).
  ...['waitAsync', 'wait'].map((kind) => ({
    name: 'grownWait',
    title: `a wait (${kind}) on shared memory, then grown, is woken through a view of the grown memory`,
    where: ['node', 'chrome'],
    options: { kind },
    check(seen) {
      assert.deepEqual(seen, { wait: 'ok', woken: 1, viewed: 65536, grown: 17 * 65536 });
    },
  })),
  // An instance Worker copies a producer's bytes from the region (another
  // agent's shared memory, grown after it was posted) into a block of its
  // instance, and from there back into the region: one set each way.
  {
    name: 'foreignMemory',
    title: 'an instance Worker copies between a foreign shared memory and its instance, one set each way',
    where: ['node', 'chrome'],
    skip: modules,
    options: { variant: smallest, length: 1 << 20 },
    check(seen) {
      assert.deepEqual(seen, { shared: false, sets: 2, same: true });
    },
  },
  // A tool's file, copied once into shared memory and mounted (canOwn,
  // not copied) in two instance Workers, is read by a tool in each, which
  // gives what it gives with the file copied into its instance.
  ...['prodigal', 'bowtie2'].map((variant) => ({
    name: 'sharedFiles',
    title: `a ${variant} file in shared memory, mounted in two instance Workers, is read by a tool in each`,
    where: ['node', 'chrome'],
    skip: modules || (!families.includes(variant) && `no ${variant} module`),
    options: { variant },
    check(seen) {
      assert.equal(seen.expected.success, true, seen.expected.error);
      assert.ok(seen.files > 0);
      assert.deepEqual(seen.owned, new Array(2 * seen.files).fill(true), 'each Worker mounts the shared bytes');
      assert.deepEqual(seen.replies, [seen.expected, seen.expected]);
    },
  })),
  // Evicting an instance Worker terminates it, and with it the Workers it
  // started (a threads build's pthreads): one that counts stops counting.
  {
    name: 'nestedTermination',
    title: 'terminating a Worker stops the Workers it started',
    where: ['node'],
    check(seen) {
      assert.deepEqual(seen, { counting: false });
    },
  },
];

for (const { name, title, where, skip, options = {}, check } of CHECKS) {
  if (where.includes('node')) {
    test(`node: ${title}`, { skip }, async (t) => check(await run(name, options), 'node', t));
  }
}

describe('chrome', { skip: !chrome && 'CHROME unset: scripts/check-wasm-hosts.sh sets it' }, () => {
  let server;
  let browser;

  before(async () => {
    server = await serve({ '/wasm/': `${root}/wasm`, ...(dist && { '/dist/': dist }) });
    browser = await launchChrome({ chrome, scratch: `${root}/target/scratch` });
  });

  after(async () => {
    await browser?.close();
    await server?.close();
  });

  for (const { name, title, where, skip, options = {}, check } of CHECKS) {
    if (!where.includes('chrome')) {
      continue;
    }
    test(title, { skip }, async (t) => {
      const page = await browser.open(`${server.origin}${PAGE}`);
      try {
        check(await inPage(page, 'run', name, options), 'chrome', t);
        assert.deepEqual(page.errors, [], 'no uncaught exception in the page or a Worker');
      } finally {
        await page.close();
      }
    });
  }

  // In Chrome, also by its targets: a terminated Worker's nested Worker is
  // gone from the browser's targets.
  test('terminating a Worker stops the Workers it started', async () => {
    const page = await browser.open(`${server.origin}${PAGE}`);
    const probeWorkers = async () =>
      (await page.targets('worker')).filter((target) => target.url.endsWith('/probe-worker.js')).length;
    try {
      assert.deepEqual(await inPage(page, 'nestedStart'), { counting: true });
      assert.equal(await probeWorkers(), 2, 'the Worker and the one it started');
      assert.deepEqual(await inPage(page, 'nestedStop'), { counting: false });
      let left = await probeWorkers();
      for (let tries = 0; left > 0 && tries < 50; tries++) {
        await new Promise((resolve) => setTimeout(resolve, 100));
        left = await probeWorkers();
      }
      assert.equal(left, 0, 'no Worker left');
      assert.deepEqual(page.errors, [], 'no uncaught exception in the page or a Worker');
    } finally {
      await page.close();
    }
  });
});
