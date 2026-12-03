// The tools through the module, on the instance's own file system (MEMFS):
// run by scripts/check-wasm.sh with GB_MODULE, GB_VARIANT and
// GB_ABI_PAYLOADS set. The payloads are Arrow IPC streams the Rust tests
// write (module::tests::test_the_javascript_tests_payloads).

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { instantiate } from './module.mjs';

// Each variant's tools: what its module must register.
const TOOLS = {
  prodigal: ['prodigal', 'prodigal-train'],
  fasttree: ['fasttree'],
  bowtie2: ['bowtie2-align', 'bowtie2-build'],
  'bowtie2-threads': ['bowtie2-align', 'bowtie2-build'],
};

const variant = process.env.GB_VARIANT;
assert.ok(variant in TOOLS, `GB_VARIANT: one of ${Object.keys(TOOLS).join(' ')}`);
const without = (tool) => ({ skip: !TOOLS[variant].includes(tool) && `no ${tool} in ${variant}` });

// An Arrow IPC stream's first message starts with this continuation marker.
const CONTINUATION = [0xff, 0xff, 0xff, 0xff];

function payload(name) {
  const dir = process.env.GB_ABI_PAYLOADS;
  assert.ok(dir, 'GB_ABI_PAYLOADS: the directory the Rust tests write the payloads to');
  return new Uint8Array(readFileSync(join(dir, `${name}.arrows`)));
}

// A batch's outputs: their labels, each checked to hold an Arrow stream.
function labels(reply) {
  assert.equal(reply.success, true, reply.error);
  for (const output of reply.outputs) {
    assert.equal(output.bytes.length, output.size, output.label);
    assert.deepEqual([...output.bytes.slice(0, 4)], CONTINUATION, output.label);
  }
  return reply.outputs.map((output) => output.label);
}

// A result without the time it took.
function untimed(result) {
  const { elapsed_ms: _, ...rest } = result;
  return rest;
}

test('the module registers its variant\'s tools', async () => {
  const tools = (await instantiate()).call({ init: {} }).tools.map((tool) => tool.name);
  assert.deepEqual(tools, TOOLS[variant]);
});

test('bowtie2-build writes its index on the instance; after close, bowtie2-align reads it', without('bowtie2-build'), async () => {
  const gb = await instantiate();
  gb.module.FS.mkdirTree('/work');
  const built = gb.call(
    { batch: { tool: 'bowtie2-build', config: { index_path: '/work/ref' }, batch_id: 1 } },
    payload('reference'),
  );
  assert.deepEqual(labels(built), []);
  const files = gb.module.FS.readdir('/work').filter((name) => name.endsWith('.bt2')).sort();
  assert.equal(files.length, 6, files.join(' '));
  assert.deepEqual([...built.result.index_files].sort(), files.map((name) => `/work/${name}`));
  for (const name of files) {
    assert.ok(gb.module.FS.readFile(`/work/${name}`).length > 0, name);
  }

  const align = { tool: 'bowtie2-align', config: { index_path: '/work/ref', nthreads: 1 } };
  const refused = gb.call({ batch: { ...align, batch_id: 2 } }, payload('reads'));
  assert.equal(refused.success, false);
  assert.match(refused.error, /close it to serve another/);
  assert.deepEqual(gb.call({ close: {} }), { success: true });
  const aligned = gb.call({ batch: { ...align, batch_id: 3 } }, payload('reads'));
  assert.deepEqual(labels(aligned), ['alignments']);
  assert.equal(aligned.batch_id, 3);
  assert.ok(aligned.result.n_aligned > 0, JSON.stringify(aligned.result));
  // The same context, kept for the fingerprint, aligns the next batch.
  const again = gb.call({ batch: { ...align, batch_id: 4 } }, payload('reads'));
  assert.deepEqual(untimed(again.result), untimed(aligned.result));
  assert.equal(again.outputs[0].size, aligned.outputs[0].size);
});

test('bowtie2-align on two threads aligns as on one', { skip: variant !== 'bowtie2-threads' && 'a variant without threads' }, async () => {
  const replies = [];
  for (const nthreads of [1, 2]) {
    const gb = await instantiate();
    gb.module.FS.mkdirTree('/work');
    const build = { tool: 'bowtie2-build', config: { index_path: '/work/ref' } };
    assert.equal(gb.call({ batch: build }, payload('reference')).success, true);
    gb.call({ close: {} });
    const config = { index_path: '/work/ref', nthreads };
    const reply = gb.call({ batch: { tool: 'bowtie2-align', config } }, payload('reads'));
    assert.deepEqual(labels(reply), ['alignments']);
    replies.push(reply);
  }
  assert.deepEqual(untimed(replies[1].result), untimed(replies[0].result));
  assert.equal(replies[1].outputs[0].size, replies[0].outputs[0].size);
});

test('prodigal-train writes its model on the instance; after close, prodigal reads it', without('prodigal-train'), async () => {
  const gb = await instantiate();
  gb.module.FS.mkdirTree('/work');
  const trained = gb.call(
    { batch: { tool: 'prodigal-train', config: { training_path: '/work/model.bin' } } },
    payload('anthus'),
  );
  assert.deepEqual(labels(trained), []);
  assert.equal(trained.result.training_path, '/work/model.bin');
  const model = gb.module.FS.readFile('/work/model.bin');
  assert.equal(createHash('sha256').update(model).digest('hex'), trained.result.training_sha256);
  // The model was written beside it and renamed over it: nothing else is left.
  assert.deepEqual(gb.module.FS.readdir('/work').sort(), ['.', '..', 'model.bin']);

  assert.deepEqual(gb.call({ close: {} }), { success: true });
  const config = {
    meta_mode: false,
    training_path: '/work/model.bin',
    training_sha256: trained.result.training_sha256,
  };
  const predicted = gb.call({ batch: { tool: 'prodigal', config } }, payload('anthus'));
  assert.deepEqual(labels(predicted), ['genes', 'contigs']);
  assert.ok(predicted.result.n_genes > 0, JSON.stringify(predicted.result));
});

test('fasttree builds a tree', without('fasttree'), async () => {
  const gb = await instantiate();
  const config = { seq_type: 'nucleotide', bootstrap: 0 };
  const reply = gb.call({ batch: { tool: 'fasttree', config } }, payload('alignment'));
  assert.deepEqual(labels(reply), ['tree']);
  assert.equal(reply.result.n_leaves, 8);
});

// A batch of the variant's that writes a file, or to stderr: either goes
// through the instance's FS.write.
const WRITES = {
  prodigal: [{ tool: 'prodigal-train', config: { training_path: '/model.bin' } }, 'anthus'],
  fasttree: [{ tool: 'fasttree', config: { seq_type: 'nucleotide', verbose: true } }, 'alignment'],
  bowtie2: [{ tool: 'bowtie2-build', config: { index_path: '/ref' } }, 'reference'],
};

test('a call an exception ends leaves the instance held', async () => {
  const gb = await instantiate();
  const write = gb.module.FS.write;
  let throwing = true;
  gb.module.FS.write = (...args) => {
    if (throwing) {
      throwing = false;
      // As emscripten's abort does: an exception thrown inside the call.
      throw new Error('the host ends this call');
    }
    return write(...args);
  };
  const [batch, input] = WRITES[variant.replace('-threads', '')];
  // It reaches the host as thrown, or as a trap where it would unwind
  // through a frame that cannot (C calling a Rust callback).
  assert.throws(() => gb.call({ batch }, payload(input)), /the host ends this call|unreachable/);
  assert.equal(throwing, false);
  const reply = gb.call({ init: {} });
  assert.equal(reply.success, false);
  assert.match(reply.error, /discard this instance/);
});
