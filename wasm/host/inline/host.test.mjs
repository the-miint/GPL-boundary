// The inline host (host.js) serving the variant's module: run by
// scripts/check-wasm.sh with GB_MODULE, GB_VARIANT and GB_ABI_PAYLOADS set.
// The payloads are Arrow IPC streams the Rust tests write
// (module::tests::test_the_javascript_tests_payloads).

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { instantiate } from '../../test/module.mjs';

const require = createRequire(import.meta.url);
const { HOST_VERSION, createInlineHost } = require('./host.js');

const loader = process.env.GB_MODULE;
assert.ok(loader, 'GB_MODULE: the module loader scripts/build-wasm.sh prints');
const factory = require(loader);
const wasm = (() => {
  const bytes = readFileSync(join(dirname(loader), 'gpl_boundary.wasm'));
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
})();

// Each family: its tools; a batch of one of them with two configs (the
// second's keys reordered gives the same fingerprint) and the labels of its
// outputs; and a batch that writes a file, or to stderr: either goes
// through the instance's FS.write.
const FAMILIES = {
  prodigal: {
    tools: ['prodigal', 'prodigal-train'],
    tool: 'prodigal',
    configs: [{}, { closed_ends: true, mask_regions: false }],
    reordered: { mask_regions: false, closed_ends: true },
    payload: 'anthus',
    labels: ['genes', 'contigs'],
    writes: [{ tool: 'prodigal-train', config: { training_path: '/model.bin' } }, 'anthus'],
  },
  fasttree: {
    tools: ['fasttree'],
    tool: 'fasttree',
    configs: [
      { seq_type: 'nucleotide', bootstrap: 0 },
      { seq_type: 'nucleotide', bootstrap: 0, seed: 7 },
    ],
    reordered: { seed: 7, bootstrap: 0, seq_type: 'nucleotide' },
    payload: 'alignment',
    labels: ['tree'],
    writes: [{ tool: 'fasttree', config: { seq_type: 'nucleotide', verbose: true } }, 'alignment'],
  },
  bowtie2: {
    tools: ['bowtie2-align', 'bowtie2-build'],
    tool: 'bowtie2-build',
    configs: [{ index_path: '/tmp/one' }, { index_path: '/tmp/two', seed: 1 }],
    reordered: { seed: 1, index_path: '/tmp/two' },
    payload: 'reference',
    labels: [],
    writes: [{ tool: 'bowtie2-build', config: { index_path: '/ref' } }, 'reference'],
  },
};

const variant = process.env.GB_VARIANT;
const threads = variant === 'bowtie2-threads';
const family = FAMILIES[variant];
assert.ok(family || threads, `GB_VARIANT: one of ${Object.keys(FAMILIES).join(' ')} bowtie2-threads`);
const served = { skip: threads && 'the inline host refuses a build with threads' };
const withOutputs = { skip: served.skip || (family.labels.length === 0 && `no ${family.tool} outputs`) };

function payload(name) {
  const dir = process.env.GB_ABI_PAYLOADS;
  assert.ok(dir, 'GB_ABI_PAYLOADS: the directory the Rust tests write the payloads to');
  const bytes = readFileSync(join(dir, `${name}.arrows`));
  // A view into a larger buffer, as a view of DuckDB's heap is.
  const heap = new Uint8Array(bytes.length + 64);
  heap.set(bytes, 32);
  return heap.subarray(32, 32 + bytes.length);
}

// A host serving the variant's module, and the instances it made: each the
// object passed to the factory, its exports wrapped (`spy`).
function host(options = {}) {
  const modules = [];
  const make = (module) => {
    const started = factory(module);
    spy(module);
    modules.push(module);
    return started;
  };
  const gb = createInlineHost({ families: { [variant]: { factory: make, wasm } }, ...options });
  return { gb, modules };
}

// Count, on `module.held`, the gb_alloc blocks and the replies the host
// holds: a payload block is the module's once passed to gb_call. A module
// whose export threw is marked failed (the host calls it no more).
function spy(module) {
  const held = { blocks: 0, replies: 0, failed: false };
  const wrap = (name, count) => {
    const real = module[name];
    module[name] = (...args) => {
      let result;
      try {
        result = real(...args);
      } catch (error) {
        held.failed = true;
        throw error;
      }
      count(result >>> 0, ...args.map((arg) => arg >>> 0));
      return result;
    };
  };
  wrap('_gb_alloc', (block) => (held.blocks += block === 0 ? 0 : 1));
  wrap('_gb_dealloc', (_, block) => (held.blocks -= block === 0 ? 0 : 1));
  wrap('_gb_call', (_, _request, _length, payload) => {
    held.blocks -= payload === 0 ? 0 : 1;
    held.replies += 1;
  });
  wrap('_gb_reply_free', () => (held.replies -= 1));
  module.held = held;
}

// The blocks and replies held on the instances whose exports never threw.
function held(modules) {
  const total = { blocks: 0, replies: 0 };
  for (const { held: { blocks, replies, failed } } of modules) {
    if (!failed) {
      total.blocks += blocks;
      total.replies += replies;
    }
  }
  return total;
}

const NONE_HELD = { blocks: 0, replies: 0 };

// Run `body`, recording each typed-array copy (`set`, `slice`) it makes:
// {from, into, fromMemory, intoMemory}, the last two saying whether the
// source or the target was an instance's memory when copied.
function copiesDuring(modules, body) {
  const proto = Object.getPrototypeOf(Uint8Array.prototype);
  const { set, slice } = proto;
  const memory = (view) => modules.some((module) => module.wasmMemory.buffer === view?.buffer);
  const copies = [];
  proto.set = function (source, offset) {
    copies.push({ from: source, into: this, fromMemory: memory(source), intoMemory: memory(this) });
    return set.call(this, source, offset);
  };
  proto.slice = function (...args) {
    copies.push({ from: this, into: null, fromMemory: memory(this), intoMemory: false });
    return slice.apply(this, args);
  };
  try {
    return [body(), copies];
  } finally {
    proto.set = set;
    proto.slice = slice;
  }
}

// An allocate callback that keeps what it hands out, in `targets`.
function allocator() {
  const targets = [];
  const allocate = (size, label) => {
    const bytes = new Uint8Array(size);
    targets.push({ label, bytes });
    return bytes;
  };
  return { targets, allocate };
}

const fail = () => assert.fail('allocate called for a reply without outputs');

function batch(config, batchId = 1) {
  return { tool: family.tool, config, batch_id: batchId };
}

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
  const [first, second] = family.configs.map((config) =>
    JSON.stringify([family.tool, Object.fromEntries(Object.entries(config).sort())]),
  );
  assert.deepEqual(fingerprints(), [first, second].sort());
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
