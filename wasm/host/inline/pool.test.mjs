// The inline host's pool: at most maxInstances instances, each dropped once
// unused for idleMs, and nothing of an evicted instance kept. See
// fixtures.mjs.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import v8 from 'node:v8';
import vm from 'node:vm';
import {
  allocator,
  batch,
  createInlineHost,
  factory,
  family,
  fingerprint,
  host,
  live,
  payload,
  served,
  variant,
  wasm,
  withFiles,
} from './fixtures.mjs';

v8.setFlagsFromString('--expose-gc');
const gc = vm.runInNewContext('gc');

function run(gb, config) {
  const reply = gb.batch(batch(config), payload(family.payload), allocator().allocate);
  assert.equal(reply.success, true, reply.error);
}

test('a new instance past maxInstances evicts the least recently used', served, () => {
  const { gb } = host({ maxInstances: 2 });
  const [a, b, c] = family.configs;
  run(gb, a);
  run(gb, b);
  run(gb, c);
  assert.deepEqual(live(gb), [b, c].map(fingerprint));
  run(gb, b);
  run(gb, a);
  assert.deepEqual(live(gb), [b, a].map(fingerprint));
});

test('an instance unused for idleMs is dropped: by the timer, or by the next call when no timer ran', served, (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  const { gb, modules } = host({ idleMs: 60000 });
  const [a] = family.configs;
  run(gb, a);
  t.mock.timers.tick(59999);
  assert.deepEqual(live(gb), [fingerprint(a)]);
  t.mock.timers.tick(1);
  assert.deepEqual(live(gb), []);
  run(gb, a);
  // The clock moves on, and no timer runs (the Worker was busy). The next
  // call drops the instance before it runs, so `a` gets a new one; a sweep
  // after the call would have let `a` use the old one.
  t.mock.timers.setTime(Date.now() + 60000);
  assert.deepEqual(live(gb), [fingerprint(a)]);
  const count = modules.length;
  run(gb, a);
  assert.equal(modules.length, count + 1);
  assert.deepEqual(live(gb), [fingerprint(a)]);
});

test('asking an instance for a fingerprint is not a use of it', served, (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  const { gb } = host({ idleMs: 60000 });
  const [a, b] = family.configs;
  run(gb, a);
  t.mock.timers.setTime(59999);
  // b's fingerprint is asked of a's instance, the one used last.
  run(gb, b);
  t.mock.timers.tick(1);
  assert.deepEqual(live(gb), [fingerprint(b)]);
});

test('taking a file is a use of the instance it is taken from', withFiles, (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  const { gb } = host({ idleMs: 60000 });
  const [request, name] = family.files.make;
  const made = gb.batch(request, payload(name), allocator().allocate);
  assert.equal(made.success, true, made.error);
  const [path] = family.files.wrote(made);
  t.mock.timers.tick(59999);
  const taken = gb.takeFile({ tool: request.tool, config: request.config }, path, allocator().allocate);
  assert.equal(taken.success, true, taken.error);
  t.mock.timers.tick(1);
  assert.deepEqual(gb.stats().instances.map((instance) => instance.unusedMs), [1]);
});

test('with idleMs Infinity an instance is kept', served, (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  const { gb } = host({ idleMs: Infinity });
  run(gb, family.configs[0]);
  t.mock.timers.tick(10 ** 12);
  assert.deepEqual(live(gb), [fingerprint(family.configs[0])]);
});

test('an evicted instance is collected: the host keeps no reference to it', served, async () => {
  const instances = [];
  const gb = createInlineHost({
    families: {
      [variant]: {
        factory(module) {
          instances.push(new WeakRef(module));
          return factory(module);
        },
        wasm,
      },
    },
    maxInstances: 1,
  });
  run(gb, family.configs[0]);
  run(gb, family.configs[1]);
  assert.equal(instances.length, 2);
  for (let tries = 0; tries < 5 && instances[0].deref() !== undefined; tries += 1) {
    // A WeakRef holds its target until the job that read it ends.
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
  // Booleans: a failure that reported the instance itself would serialize
  // all of it.
  assert.equal(instances[0].deref() === undefined, true, 'the evicted instance is collected');
  assert.equal(instances[1].deref() === undefined, false, 'the live one is kept');
});
