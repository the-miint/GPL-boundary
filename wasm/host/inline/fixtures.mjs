// What the inline host's tests share: the host (host.js) serving the
// variant's module, and the checks on it. The tests run under
// scripts/check-wasm.sh with GB_MODULE, GB_VARIANT and GB_ABI_PAYLOADS set.
// The payloads are Arrow IPC streams the Rust unit tests write.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { createGplBoundary, wasmBinary } from '../../test/module.mjs';

const require = createRequire(import.meta.url);
export const { HOST_VERSION, createInlineHost } = require('./host.js');

// The variant's module: its loader's factory, and its bytes.
export const factory = createGplBoundary;
export const wasm = wasmBinary;

// Each family: a batch of one of its tools with three configs (the
// second's keys reordered gives the same fingerprint) and the labels of its
// outputs; a batch that writes a file, or to stderr: either goes through
// the instance's FS.write; and, for a family with one, a tool's file another
// tool reads (`files`): the batch that `make`s it, the paths it wrote, where
// to put each, and the batch that `use`s them.
const FAMILIES = {
  prodigal: {
    tool: 'prodigal',
    configs: [{}, { closed_ends: true, mask_regions: false }, { mask_regions: true }],
    reordered: { mask_regions: false, closed_ends: true },
    payload: 'anthus',
    labels: ['genes', 'contigs'],
    writes: [{ tool: 'prodigal-train', config: { training_path: '/model.bin' } }, 'anthus'],
    files: {
      make: [{ tool: 'prodigal-train', config: { training_path: '/tmp/model.bin' } }, 'anthus'],
      wrote: () => ['/tmp/model.bin'],
      put: () => '/work/model.bin',
      use: (made) => [
        {
          tool: 'prodigal',
          config: { meta_mode: false, training_path: '/work/model.bin', training_sha256: made.result.training_sha256 },
        },
        'anthus',
        ['genes', 'contigs'],
      ],
    },
  },
  fasttree: {
    tool: 'fasttree',
    configs: [
      { seq_type: 'nucleotide', bootstrap: 0 },
      { seq_type: 'nucleotide', bootstrap: 0, seed: 7 },
      { seq_type: 'nucleotide', bootstrap: 0, seed: 11 },
    ],
    reordered: { seed: 7, bootstrap: 0, seq_type: 'nucleotide' },
    payload: 'alignment',
    labels: ['tree'],
    writes: [{ tool: 'fasttree', config: { seq_type: 'nucleotide', verbose: true } }, 'alignment'],
  },
  bowtie2: {
    tool: 'bowtie2-build',
    configs: [{ index_path: '/tmp/one' }, { index_path: '/tmp/two', seed: 1 }, { index_path: '/tmp/three' }],
    reordered: { seed: 1, index_path: '/tmp/two' },
    payload: 'reference',
    labels: [],
    writes: [{ tool: 'bowtie2-build', config: { index_path: '/ref' } }, 'reference'],
    files: {
      make: [{ tool: 'bowtie2-build', config: { index_path: '/tmp/sim' } }, 'reference'],
      wrote: (made) => made.result.index_files,
      put: (path) => path.replace('/tmp/', '/work/'),
      use: () => [{ tool: 'bowtie2-align', config: { index_path: '/work/sim' } }, 'reads', ['alignments']],
    },
  },
};

export const variant = process.env.GB_VARIANT;
// GB_THREADS is "yes" for the variant with threads (scripts/wasm-env.sh).
export const threads = process.env.GB_THREADS === 'yes';
export const family = FAMILIES[variant];
assert.ok(family || threads, `GB_VARIANT: one of ${Object.keys(FAMILIES).join(' ')}, or the variant with threads`);
export const served = { skip: threads && 'the inline host refuses a build with threads' };
export const withOutputs = { skip: served.skip || (family.labels.length === 0 && `no ${family.tool} outputs`) };
export const withFiles = { skip: served.skip || (!family.files && `no ${variant} tool reads another's file`) };

// Run a batch of the family's tool with `config`, which must succeed.
export function run(gb, config) {
  const reply = gb.batch(batch(config), payload(family.payload), allocator().allocate);
  assert.equal(reply.success, true, reply.error);
}

// The fingerprint each live instance serves, in the host's order.
export function live(gb) {
  return gb.stats().instances.map((instance) => instance.fingerprint);
}

// `bytes` as a caller's view of them: into a larger buffer, as a view of
// DuckDB's heap is.
export function inLargerBuffer(bytes) {
  const heap = new Uint8Array(bytes.length + 64);
  heap.set(bytes, 32);
  return heap.subarray(32, 32 + bytes.length);
}

export function payload(name) {
  const dir = process.env.GB_ABI_PAYLOADS;
  assert.ok(dir, 'GB_ABI_PAYLOADS: the directory the Rust tests write the payloads to');
  return inLargerBuffer(readFileSync(join(dir, `${name}.arrows`)));
}

// A host serving the variant's module, and the instances it made: each the
// object passed to the factory, its exports wrapped (`spy`).
export function host(options = {}) {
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
// holds: a payload block is the module's once passed to gb_call; the calls
// of each export (`calls`); and the calls after one threw (`afterFailure`),
// which marks the module failed.
export function spy(module) {
  const held = { blocks: 0, replies: 0, failed: false, calls: {}, afterFailure: 0 };
  const wrap = (name, count) => {
    const real = module[name];
    held.calls[name] = 0;
    module[name] = (...args) => {
      held.calls[name] += 1;
      if (held.failed) {
        held.afterFailure += 1;
      }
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
  for (const name of ['_gb_abi_version', '_gb_reply_json', '_gb_reply_json_len']) {
    wrap(name, () => {});
  }
  module.held = held;
}

// The blocks and replies held on the instances whose exports never threw;
// asserts that no export of one that threw was called after.
export function held(modules) {
  const total = { blocks: 0, replies: 0 };
  for (const [i, { held: { blocks, replies, failed, afterFailure } }] of modules.entries()) {
    assert.equal(afterFailure, 0, `instance ${i}: an export called after one threw`);
    if (!failed) {
      total.blocks += blocks;
      total.replies += replies;
    }
  }
  return total;
}

export const NONE_HELD = { blocks: 0, replies: 0 };

// Run `body`, recording each typed-array copy (`set`, `slice`) it makes:
// {from, into, fromMemory, intoMemory}, the last two saying whether the
// source or the target was an instance's memory when copied.
export function copiesDuring(modules, body) {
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
export function allocator() {
  const targets = [];
  const allocate = (size, label) => {
    const bytes = new Uint8Array(size);
    targets.push({ label, bytes });
    return bytes;
  };
  return { targets, allocate };
}

export const fail = () => assert.fail('allocate called for a reply without outputs');

// Assert that `copies` (copiesDuring's) copied `input` once, into an
// instance, and each of `targets` (allocator's) once, from an instance.
export function assertOneCopyEachWay(copies, input, targets) {
  const fromInput = copies.filter(({ from }) => from?.buffer === input.buffer);
  assert.equal(fromInput.length, 1, 'the input is copied once');
  assert.equal(fromInput[0].intoMemory, true, 'into the instance');
  for (const { label, bytes } of targets) {
    const into = copies.filter((copy) => copy.into === bytes);
    assert.equal(into.length, 1, `${label} is copied once`);
    assert.equal(into[0].fromMemory, true, `${label}, from the instance`);
  }
}

// The fingerprint of a batch of the family's tool with `config`, as the
// module gives it: [tool, config] as JSON, the keys sorted (the configs
// here are flat).
export function fingerprint(config) {
  return JSON.stringify([family.tool, Object.fromEntries(Object.entries(config).sort())]);
}

export function batch(config, batchId = 1) {
  return { tool: family.tool, config, batch_id: batchId };
}
