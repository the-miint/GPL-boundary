// The inline host (host.js) serving the variant's module: loading, init,
// describe, batches, copies, the argument checks and failures. See
// fixtures.mjs.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import vm from 'node:vm';
import { instantiate } from '../../test/module.mjs';
import {
  HOST_VERSION,
  NONE_HELD,
  allocator,
  assertOneCopyEachWay,
  batch,
  copiesDuring,
  createInlineHost,
  factory,
  fail,
  family,
  fingerprint,
  held,
  host,
  payload,
  served,
  threads,
  variant,
  wasm,
  withOutputs,
} from './fixtures.mjs';

const require = createRequire(import.meta.url);

// A host whose instances are made by `make(module)`, which calls the
// variant's factory itself.
function hostWith(make, options = {}) {
  return createInlineHost({ families: { [variant]: { factory: make, wasm } }, ...options });
}

test('the host refuses a build with threads, naming its family', { skip: !threads && 'a variant without threads' }, () => {
  assert.throws(() => host(), /family bowtie2-threads: a build with threads/);
});

test('host.js sets globalThis.GplBoundaryInlineHost where there is no CommonJS module', () => {
  const source = readFileSync(require.resolve('./host.js'), 'utf8');
  const context = vm.createContext({ TextEncoder, TextDecoder });
  vm.runInContext(source, context);
  assert.equal(vm.runInContext('GplBoundaryInlineHost.HOST_VERSION', context), HOST_VERSION);
  assert.equal(vm.runInContext('typeof GplBoundaryInlineHost.createInlineHost', context), 'function');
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

test('describe gives the module\'s description, starting no instance; an unknown tool is refused, a batch of one under its batch_id', served, async () => {
  const { gb, modules } = host({ maxInstances: 1 });
  const direct = await instantiate();
  for (const tool of family.tools) {
    assert.deepEqual(gb.describe(tool), direct.call({ describe: { tool } }));
  }
  assert.equal(modules.length, 1);
  assert.deepEqual(gb.describe('nope'), { success: false, error: 'Unknown tool: nope' });
  assert.deepEqual(gb.batch({ tool: 'nope', config: {}, batch_id: 9 }, new Uint8Array(), fail), {
    success: false,
    error: 'Unknown tool: nope',
    batch_id: 9,
  });
});

test('each fingerprint gets an instance of its own', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  const fingerprints = () => gb.stats().instances.map((instance) => instance.fingerprint).sort();
  // The module refuses a batch of another fingerprint than its instance's,
  // so each success is a check of the routing too.
  const run = (config) => {
    const reply = gb.batch(batch(config), input, allocator().allocate);
    assert.equal(reply.success, true, reply.error);
  };
  run(family.configs[0]);
  run(family.configs[0]);
  assert.equal(fingerprints().length, 1);
  run(family.configs[1]);
  run(family.reordered);
  assert.deepEqual(fingerprints(), family.configs.slice(0, 2).map(fingerprint).sort());
  assert.equal(modules.length, 2);
});

test('a batch copies its input in once and each output out once, as the module wrote them', served, async () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  const before = gb.stats().copies;
  const { targets, allocate } = allocator();
  const [reply, copies] = copiesDuring(modules, () => gb.batch(batch(family.configs[0], 4), input, allocate));
  assertOneCopyEachWay(copies, input, targets);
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

test('no module block or reply outlives a call; a refused batch keeps its batch_id, and the instance serves on', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  assert.deepEqual(held(modules), NONE_HELD, 'after a success');
  const refused = gb.batch(batch({ ...family.configs[0], no_such_knob: 1 }, 6), input, fail);
  assert.equal(refused.success, false);
  assert.equal(refused.batch_id, 6);
  assert.match(refused.error, /no_such_knob/);
  assert.deepEqual(held(modules), NONE_HELD, 'after an error reply');
  assert.equal(gb.batch(batch({ ...family.configs[0], no_such_knob: 1 }), input, fail).success, false);
  assert.equal(modules.length, 2, 'the refused config\'s instance');
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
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

test('a batch failing after allocate ran leaves the caller what it allocated, as on any failure', withOutputs, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  const [module] = modules;
  const free = module._gb_reply_free;
  const { targets, allocate } = allocator();
  // Once allocate has run, freeing the batch's reply fails.
  const reply = gb.batch(batch(family.configs[0], 5), input, (size, label) => {
    module._gb_reply_free = () => {
      module._gb_reply_free = free;
      throw new Error('the reply cannot be freed');
    };
    return allocate(size, label);
  });
  assert.equal(targets.length, family.labels.length, 'allocate ran for each output');
  assert.equal(reply.success, false);
  assert.equal(reply.dead, true);
  assert.equal(reply.batch_id, 5);
  assert.match(reply.error, /the reply cannot be freed/);
});

test('a module whose memory cannot hold the input refuses the batch, and serves on', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  const [module] = modules;
  const alloc = module._gb_alloc;
  module._gb_alloc = (size) => (size === input.length ? 0 : alloc(size));
  const reply = gb.batch(batch(family.configs[0], 8), input, fail);
  assert.deepEqual(reply, {
    success: false,
    error: `module memory is full: no room for an input of ${input.length} bytes`,
    batch_id: 8,
  });
  module._gb_alloc = alloc;
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  assert.deepEqual(held(modules), NONE_HELD);
});

test('createInlineHost throws for a module that does not compile, start or speak this ABI, a tool in two families, and bad options', served, () => {
  assert.throws(
    () => createInlineHost({ families: { [variant]: { factory, wasm: new Uint8Array([0, 1, 2, 3]) } } }),
    new RegExp(`family ${variant}: .*`),
  );
  // A start that fails after the module compiled and its exports exist.
  assert.throws(
    () =>
      hostWith((module) => {
        module.preRun = [
          () => {
            throw new Error('the start fails');
          },
        ];
        return factory(module);
      }),
    new RegExp(`family ${variant}: the module did not start`),
  );
  assert.throws(
    () =>
      hostWith((module) => {
        const started = factory(module);
        module._gb_abi_version = () => 2;
        return started;
      }),
    /speaks ABI 2; this host speaks 1/,
  );
  assert.throws(
    () => createInlineHost({ families: { one: { factory, wasm }, two: { factory, wasm } } }),
    new RegExp(`tool ${family.tools[0]} is in two families: one and two`),
  );
  for (const options of [
    { families: {} },
    { families: { [variant]: { factory, wasm } }, maxInstances: 0 },
    { families: { [variant]: { factory, wasm } }, idleMs: -1 },
    { families: { [variant]: { factory, wasm } }, idleMs: NaN },
    { families: { [variant]: { factory, wasm } }, maxInstance: 2 },
    { families: { [variant]: { factory, wasm, extra: 1 } } },
  ]) {
    assert.throws(() => createInlineHost(options), TypeError, JSON.stringify(options));
  }
});

test('an instance that does not start is a refused call, under the batch\'s batch_id', served, () => {
  let made = 0;
  const gb = hostWith((module) => {
    made += 1;
    if (made > 1) {
      module.preRun = [
        () => {
          throw new Error('the start fails');
        },
      ];
    }
    return factory(module);
  });
  const input = payload(family.payload);
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  const reply = gb.batch(batch(family.configs[1], 7), input, fail);
  assert.equal(reply.success, false);
  assert.equal(reply.batch_id, 7);
  assert.match(reply.error, new RegExp(`family ${variant}: the module did not start`));
});

test('arguments of the wrong type throw, and so does any call after close', served, () => {
  const { gb } = host();
  const input = payload(family.payload);
  const ok = allocator().allocate;
  for (const call of [
    () => gb.describe(7),
    () => gb.batch({ tool: 7, config: {} }, input, ok),
    () => gb.batch({ tool: family.tool, config: {}, batch_id: -1 }, input, ok),
    () => gb.batch({ tool: family.tool, config: {}, batch_id: '7' }, input, ok),
    () => gb.batch({ tool: family.tool, config: {}, batchId: 7 }, input, ok),
    () => gb.batch({ tool: family.tool, config: {} }, [...input], ok),
    () => gb.batch({ tool: family.tool, config: {} }, input, null),
    () => gb.putFile(7, new Uint8Array(1)),
    () => gb.putFile('relative', 'bytes'),
    () => gb.removeFile(7),
    () => gb.takeFile({ tool: family.tool, config: {}, batch_id: 1 }, '/tmp/x', ok),
    () => gb.takeFile({ tool: family.tool, config: {} }, 7, ok),
  ]) {
    assert.throws(call, TypeError, String(call));
  }
  assert.deepEqual(gb.stats().copies, { in: 0, bytesIn: 0, out: 0, bytesOut: 0 }, 'none of them ran');
  gb.close();
  assert.deepEqual(gb.stats().instances, []);
  assert.throws(() => gb.init(), /the host is closed/);
  assert.throws(() => gb.batch(batch(family.configs[0]), input, ok), /the host is closed/);
  assert.throws(() => gb.close(), /the host is closed/);
});

test('an instance is unused from the end of its batch, however long the batch ran', withOutputs, (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
  const { gb, modules } = host({ idleMs: 60000 });
  const input = payload(family.payload);
  // The batch runs past idleMs: the clock moves on while it runs.
  const { allocate } = allocator();
  const reply = gb.batch(batch(family.configs[0]), input, (size, label) => {
    t.mock.timers.setTime(Date.now() + 60001);
    return allocate(size, label);
  });
  assert.equal(reply.success, true, reply.error);
  const count = modules.length;
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  assert.equal(modules.length, count, 'the next batch runs on the same instance');
});

test('an instance failing as it is asked a fingerprint is discarded, and the batch runs on another', served, () => {
  const { gb, modules } = host();
  const input = payload(family.payload);
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  // The instance serving the first fingerprint is the one asked for the
  // second's; it traps.
  const [module] = modules;
  const call = module._gb_call;
  module._gb_call = () => {
    module._gb_call = call;
    throw new Error('a latent fault');
  };
  const reply = gb.batch(batch(family.configs[1], 2), input, allocator().allocate);
  assert.equal(reply.success, true, reply.error);
  assert.equal(modules.length, 2, 'a new instance');
  assert.deepEqual(gb.stats().instances.map((instance) => instance.fingerprint), [fingerprint(family.configs[1])]);
});

test('a new instance that fails as it starts, or cannot hold the put files, is a refused call', served, () => {
  let made = 0;
  let fault;
  const gb = hostWith((module) => {
    made += 1;
    const started = factory(module);
    if (made > 1) {
      fault(module);
    }
    return started;
  });
  const input = payload(family.payload);
  assert.equal(gb.batch(batch(family.configs[0]), input, allocator().allocate).success, true);
  fault = (module) => {
    module._gb_abi_version = () => {
      throw new Error('a trap');
    };
  };
  const failed = gb.batch(batch(family.configs[1], 3), input, fail);
  assert.equal(failed.batch_id, 3);
  assert.match(failed.error, new RegExp(`family ${variant}: the module failed as it started: a trap`));
  assert.deepEqual(gb.putFile('/work/held.bin', new Uint8Array([1, 2, 3])), { success: true });
  fault = (module) => {
    module.FS.writeFile = () => {
      throw new module.FS.ErrnoError(28);
    };
  };
  const full = gb.batch(batch(family.configs[1], 4), input, fail);
  assert.equal(full.batch_id, 4);
  assert.match(full.error, /a new instance cannot hold \/work\/held\.bin: ErrnoError 28/);
});
