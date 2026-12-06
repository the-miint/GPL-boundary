// The inline host (host.js) serving the variant's module: loading, init,
// describe, batches, copies and failures. See fixtures.mjs.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { instantiate } from '../../test/module.mjs';
import {
  HOST_VERSION,
  NONE_HELD,
  allocator,
  batch,
  copiesDuring,
  fail,
  family,
  fingerprint,
  held,
  host,
  payload,
  served,
  threads,
  withOutputs,
} from './fixtures.mjs';

test('the host refuses a build with threads, naming its family', { skip: !threads && 'a variant without threads' }, () => {
  assert.throws(() => host(), /bowtie2-threads.*thread/);
});

test('init reports the family\'s tools, the ABI and the host\'s version', served, () => {
  const { gb } = host();
  const init = gb.init();
  assert.equal(HOST_VERSION, 1);
  assert.equal(init.success, true);
  assert.equal(init.host_version, HOST_VERSION);
  assert.equal(init.abi_version, 1);
  assert.match(init.gpl_boundary_version, /^\d+\.\d+\.\d+/);
  assert.deepEqual(init.tools.map((tool) => tool.name), family.tools);
  for (const tool of init.tools) {
    assert.ok(Number.isInteger(tool.schema_version), tool.name);
  }
  // The instance init ran on is kept, serving no fingerprint yet.
  assert.deepEqual(gb.stats().instances.map((instance) => instance.fingerprint), [null]);
});

test('describe answers for each tool; an unknown tool is refused, a batch of one under its batch_id', served, () => {
  const { gb } = host();
  for (const tool of family.tools) {
    const reply = gb.describe(tool);
    assert.equal(reply.success, true, reply.error);
    assert.equal(typeof reply.description, 'object', tool);
  }
  assert.deepEqual(gb.describe('nope'), { success: false, error: 'Unknown tool: nope' });
  assert.deepEqual(gb.batch({ tool: 'nope', config: {}, batch_id: 9 }, new Uint8Array(), fail), {
    success: false,
    error: 'Unknown tool: nope',
    batch_id: 9,
  });
});

test('each fingerprint gets an instance of its own', served, () => {
  const { gb } = host();
  const input = payload(family.payload);
  const fingerprints = () => gb.stats().instances.map((instance) => instance.fingerprint).sort();
  gb.batch(batch(family.configs[0]), input, allocator().allocate);
  gb.batch(batch(family.configs[0]), input, allocator().allocate);
  assert.equal(fingerprints().length, 1);
  gb.batch(batch(family.configs[1]), input, allocator().allocate);
  gb.batch(batch(family.reordered), input, allocator().allocate);
  assert.deepEqual(fingerprints(), family.configs.slice(0, 2).map(fingerprint).sort());
});

test('a batch copies its input in once and each output out once, as the module wrote them', served, async () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  const before = gb.stats().copies;
  const { targets, allocate } = allocator();
  const [reply, copies] = copiesDuring(modules, () => gb.batch(batch(family.configs[0], 4), input, allocate));
  const fromInput = copies.filter(({ from }) => from?.buffer === input.buffer);
  assert.equal(fromInput.length, 1, 'the input is copied once');
  assert.equal(fromInput[0].intoMemory, true, 'into the instance');
  for (const { label, bytes } of targets) {
    const into = copies.filter((copy) => copy.into === bytes);
    assert.equal(into.length, 1, `${label} is copied once`);
    assert.equal(into[0].fromMemory, true, `${label}, from the instance`);
  }
  assert.equal(reply.success, true, reply.error);
  assert.equal(reply.batch_id, 4);
  assert.deepEqual(reply.outputs.map((output) => output.label), family.labels);
  assert.deepEqual(
    reply.outputs,
    targets.map(({ label, bytes }) => ({ label, size: bytes.length })),
    'each output as its label and size, filled through allocate in order',
  );
  const after = gb.stats().copies;
  const out = targets.reduce((sum, { bytes }) => sum + bytes.length, 0);
  assert.deepEqual(
    {
      in: after.in - before.in,
      bytesIn: after.bytesIn - before.bytesIn,
      out: after.out - before.out,
      bytesOut: after.bytesOut - before.bytesOut,
    },
    { in: 1, bytesIn: input.length, out: targets.length, bytesOut: out },
  );
  const direct = (await instantiate()).call({ batch: batch(family.configs[0], 4) }, input.slice());
  assert.equal(direct.success, true, direct.error);
  assert.deepEqual(
    targets.map(({ bytes }) => bytes),
    direct.outputs.map((output) => output.bytes),
  );
});

test('no module block or reply outlives a call', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  assert.deepEqual(held(modules), NONE_HELD, 'after a success');
  const refused = gb.batch(batch({ ...family.configs[0], no_such_knob: 1 }), input, fail);
  assert.equal(refused.success, false);
  assert.match(refused.error, /no_such_knob/);
  assert.deepEqual(held(modules), NONE_HELD, 'after an error reply');
  if (family.labels.length > 0) {
    assert.throws(
      () =>
        gb.batch(batch(family.configs[0]), input, () => {
          throw new Error('out of memory, as malloc says');
        }),
      /out of memory, as malloc says/,
    );
    assert.deepEqual(held(modules), NONE_HELD, 'after allocate threw');
  }
});

test('allocate must hand back a view of the size asked for', withOutputs, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  assert.throws(
    () => gb.batch(batch(family.configs[0]), input, (size) => new Uint8Array(size + 1)),
    /allocate.*\d+ bytes/,
  );
  assert.deepEqual(held(modules), NONE_HELD);
});

test('a call from inside allocate is refused, and the call allocating completes', withOutputs, () => {
  const { gb } = host();
  const input = payload(family.payload);
  let inner;
  const reply = gb.batch(batch(family.configs[0]), input, (size) => {
    try {
      gb.describe(family.tool);
    } catch (error) {
      inner = error;
    }
    return new Uint8Array(size);
  });
  assert.equal(reply.success, true, reply.error);
  assert.match(String(inner), /call is running/);
});

test('a call the module throws from discards the instance; the fingerprint\'s next batch gets a new one', served, () => {
  const { gb, modules } = host();
  const [request, name] = family.writes;
  const input = payload(name);
  // Fail the instance's next write, as emscripten's abort does: an
  // exception thrown inside the call.
  const [module] = modules;
  const write = module.FS.write;
  let throwing = true;
  module.FS.write = (...args) => {
    if (throwing) {
      throwing = false;
      throw new Error('the host ends this call');
    }
    return write(...args);
  };
  const reply = gb.batch({ ...request, batch_id: 3 }, input, allocator().allocate);
  assert.equal(throwing, false);
  assert.equal(reply.success, false);
  assert.equal(reply.dead, true);
  assert.equal(reply.batch_id, 3);
  // It reaches the host as thrown, or as a trap where it would unwind
  // through a frame that cannot (C calling a Rust callback).
  assert.match(reply.error, /the host ends this call|unreachable/);
  assert.deepEqual(gb.stats().instances, []);
  const again = gb.batch({ ...request, batch_id: 4 }, input, allocator().allocate);
  assert.equal(again.success, true, again.error);
  assert.equal(modules.length, 2);
  assert.equal(modules[0].held.failed, true);
  assert.deepEqual(held(modules), NONE_HELD);
});
