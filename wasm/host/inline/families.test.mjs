// The inline host serving every family at once, as miint's bridge does: run
// by scripts/check-wasm-hosts.sh with GB_DIST set to the directory
// scripts/build-wasm.sh writes each variant's module to (target/wasm-dist),
// each beside the payloads scripts/check-wasm.sh had the Rust tests write
// (module::tests::test_the_javascript_tests_payloads).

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

const FAMILIES = ['prodigal', 'fasttree', 'bowtie2'];
const families = dist ? Object.fromEntries(FAMILIES.map((name) => [name, family(name)])) : {};

function payload(variant, name) {
  return new Uint8Array(readFileSync(join(dist, variant, 'payloads', `${name}.arrows`)));
}

const keep = (size) => new Uint8Array(size);

// A batch of each tool, on its family's payload: the bowtie2-align batch
// reads the index the bowtie2-build batch wrote, taken out and put back.
function runEachTool(gb) {
  const run = (request, variant, name) => {
    const reply = gb.batch(request, payload(variant, name), keep);
    assert.equal(reply.success, true, `${request.tool}: ${reply.error}`);
    return reply;
  };
  run({ tool: 'prodigal', config: {} }, 'prodigal', 'anthus');
  run({ tool: 'prodigal-train', config: { training_path: '/tmp/model.bin' } }, 'prodigal', 'anthus');
  run({ tool: 'fasttree', config: { seq_type: 'nucleotide', bootstrap: 0 } }, 'fasttree', 'alignment');
  const build = { tool: 'bowtie2-build', config: { index_path: '/tmp/ref' } };
  const built = run(build, 'bowtie2', 'reference');
  for (const path of built.result.index_files) {
    let bytes;
    const taken = gb.takeFile(build, path, (size) => (bytes = new Uint8Array(size)));
    assert.equal(taken.success, true, taken.error);
    assert.equal(gb.putFile(path.replace('/tmp/', '/work/'), bytes).success, true);
  }
  run({ tool: 'bowtie2-align', config: { index_path: '/work/ref' } }, 'bowtie2', 'reads');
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
  const gb = createInlineHost({ families, maxInstances: 8 });
  const init = gb.init();
  assert.equal(init.success, true);
  assert.deepEqual(
    init.tools.map((tool) => tool.name),
    ['bowtie2-align', 'bowtie2-build', 'fasttree', 'prodigal', 'prodigal-train'],
  );
  for (const tool of init.tools) {
    assert.equal(gb.describe(tool.name).success, true, tool.name);
  }
  runEachTool(gb);
  assert.deepEqual(familyOf(gb), {
    prodigal: 'prodigal',
    'prodigal-train': 'prodigal',
    fasttree: 'fasttree',
    'bowtie2-build': 'bowtie2',
    'bowtie2-align': 'bowtie2',
  });
});

test('with fewer instances than families, every tool is still described and run', all, () => {
  const gb = createInlineHost({ families, maxInstances: 2 });
  assert.equal(gb.stats().instances.length, 2, 'the families started last');
  assert.equal(gb.init().tools.length, 5);
  for (const tool of gb.init().tools) {
    assert.equal(gb.describe(tool.name).success, true, tool.name);
  }
  runEachTool(gb);
  assert.equal(gb.stats().instances.length, 2);
});

test('a build with threads among the families is refused, naming it', all, () => {
  assert.throws(
    () => createInlineHost({ families: { ...families, 'bowtie2-threads': family('bowtie2-threads') } }),
    /family bowtie2-threads: a build with threads/,
  );
});
