// The inline host serving every family at once, as miint's bridge will: run
// by scripts/check-wasm-hosts.sh with GB_DIST (the directory
// scripts/build-wasm.sh writes each variant's module to, each beside the
// payloads the Rust unit tests write), GB_FAMILIES (the variants that are
// tool families) and GB_THREADS_VARIANT (the one with threads) set, from
// scripts/wasm-env.sh.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { test } from 'node:test';

const require = createRequire(import.meta.url);
const { createInlineHost } = require('./host.js');

// scripts/check-wasm.sh runs this directory's tests on one variant's
// module, without GB_DIST: these are skipped there.
const dist = process.env.GB_DIST;
const all = { skip: !dist && 'GB_DIST unset: scripts/check-wasm-hosts.sh runs these on every family' };

// A variant's module, as createInlineHost takes a family.
function family(variant) {
  const bytes = readFileSync(join(dist, variant, 'gpl_boundary.wasm'));
  return {
    factory: require(join(dist, variant, 'gpl-boundary.js')),
    wasm: bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength),
  };
}

const names = dist ? process.env.GB_FAMILIES.split(' ') : [];
const families = Object.fromEntries(names.map((name) => [name, family(name)]));

function payload(variant, name) {
  return new Uint8Array(readFileSync(join(dist, variant, 'payloads', `${name}.arrows`)));
}

const keep = (size) => new Uint8Array(size);

// A batch of each tool, in order, with its family and that family's
// payload: the bowtie2-align batch reads the index the bowtie2-build batch
// wrote, taken out and put back (`then`).
const BATCHES = [
  { family: 'prodigal', payload: 'anthus', request: { tool: 'prodigal', config: {} } },
  {
    family: 'prodigal',
    payload: 'anthus',
    request: { tool: 'prodigal-train', config: { training_path: '/tmp/model.bin' } },
  },
  {
    family: 'fasttree',
    payload: 'alignment',
    request: { tool: 'fasttree', config: { seq_type: 'nucleotide', bootstrap: 0 } },
  },
  {
    family: 'bowtie2',
    payload: 'reference',
    request: { tool: 'bowtie2-build', config: { index_path: '/tmp/ref' } },
    then(gb, request, reply) {
      for (const path of reply.result.index_files) {
        let bytes;
        const taken = gb.takeFile(request, path, (size) => (bytes = new Uint8Array(size)));
        assert.equal(taken.success, true, taken.error);
        assert.equal(gb.putFile(path.replace('/tmp/', '/work/'), bytes).success, true);
      }
    },
  },
  { family: 'bowtie2', payload: 'reads', request: { tool: 'bowtie2-align', config: { index_path: '/work/ref' } } },
];

// Run each batch, after checking that they are a batch of each tool the
// host serves, on every family.
function runEachTool(gb) {
  const tools = gb.init().tools.map((tool) => tool.name);
  assert.deepEqual(
    BATCHES.map((batch) => batch.request.tool).sort(),
    tools,
    'a batch here of each tool: add one for a new tool',
  );
  assert.deepEqual([...new Set(BATCHES.map((batch) => batch.family))].sort(), [...names].sort());
  for (const { family: variant, payload: name, request, then } of BATCHES) {
    const reply = gb.batch(request, payload(variant, name), keep);
    assert.equal(reply.success, true, `${request.tool}: ${reply.error}`);
    then?.(gb, request, reply);
  }
}

// The family of each live instance, by its fingerprint's tool.
function familyOf(gb) {
  return Object.fromEntries(
    gb
      .stats()
      .instances.filter((instance) => instance.fingerprint !== null)
      .map((instance) => [JSON.parse(instance.fingerprint)[0], instance.family]),
  );
}

test('one host serves every family: init lists every tool, and each tool\'s batch runs on its family\'s instance', all, () => {
  const gb = createInlineHost({ families, maxInstances: BATCHES.length + names.length });
  assert.equal(gb.init().success, true);
  for (const tool of gb.init().tools) {
    assert.equal(gb.describe(tool.name).success, true, tool.name);
  }
  runEachTool(gb);
  assert.deepEqual(
    familyOf(gb),
    Object.fromEntries(BATCHES.map((batch) => [batch.request.tool, batch.family])),
  );
});

test('with fewer instances than families, every tool is still described and run', all, () => {
  const gb = createInlineHost({ families, maxInstances: 2 });
  assert.equal(gb.stats().instances.length, 2, 'the families started last');
  for (const tool of gb.init().tools) {
    assert.equal(gb.describe(tool.name).success, true, tool.name);
  }
  runEachTool(gb);
  assert.equal(gb.stats().instances.length, 2);
});

test('a build with threads among the families is refused, naming it', all, () => {
  const threads = process.env.GB_THREADS_VARIANT;
  assert.throws(
    () => createInlineHost({ families: { ...families, [threads]: family(threads) } }),
    new RegExp(`family ${threads}: a build with threads`),
  );
});
