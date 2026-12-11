// Instance Workers (../instance-worker.js) driven as the Worker host drives
// them, in node and in a browser alike: `run(name, options)` runs one of
// the functions below and returns what it saw, as JSON, for
// instance.test.mjs to check.

import { asset, assetPath, bytes, comparable, node, payload, start } from './workers.mjs';

const SCRIPT = new URL('../instance-worker.js', import.meta.url);

// An instance Worker for `variant`'s module: the loader is named by the
// Worker's URL in a browser (a pthread it starts runs that URL too) and by
// its workerData under node.
function startInstance(variant) {
  const loader = `${variant}/gpl-boundary.js`;
  return node
    ? start(SCRIPT, { workerData: { loader: assetPath(loader) } })
    : start(`${SCRIPT.href}?loader=${encodeURIComponent(asset(loader))}`);
}

// Start an instance Worker and have it load `variant`'s module with a pool
// of `poolSize` thread Workers. Returns the Worker and its answer.
async function load(variant, poolSize) {
  const worker = startInstance(variant);
  try {
    const { loaded } = await worker.ask({
      load: { family: variant, wasm: await bytes(`${variant}/gpl_boundary.wasm`), poolSize },
    });
    return { worker, loaded };
  } catch (error) {
    await worker.terminate();
    throw error;
  }
}

function batch(tool, config, batchId) {
  return { batch: { tool, config, batch_id: batchId } };
}

const TESTS = {
  // What an instance Worker answers once it has loaded the module.
  async loaded({ variant, poolSize }) {
    const { worker, loaded } = await load(variant, poolSize);
    await worker.terminate();
    return loaded;
  },

  // What each of `poolSizes` gets as an instance Worker's pool: the error,
  // or null for none.
  async pools({ variant, poolSizes }) {
    const errors = [];
    for (const poolSize of poolSizes) {
      try {
        const { worker } = await load(variant, poolSize);
        await worker.terminate();
        errors.push(null);
      } catch (error) {
        errors.push(error.message);
      }
    }
    return errors;
  },

  // Build an index from the variant's reference, then align its reads
  // (reordered) against it with `nthreads` on a pool of `poolSize`, and
  // with one thread on none, each in a Worker posted its load, the index
  // and the batch at once: each reply, comparable.
  async align({ variant, poolSize, nthreads }) {
    const builder = await load(variant, 0);
    const index = [];
    try {
      const request = batch('bowtie2-build', { index_path: '/tmp/sim' }, 1);
      const { reply } = await builder.worker.ask({ call: { request, payload: await payload(variant, 'reference') } });
      if (!reply.success) {
        throw new Error(`bowtie2-build: ${reply.error}`);
      }
      for (const path of reply.result.index_files) {
        const { bytes: file } = await builder.worker.ask({ take: { path } });
        index.push({ path: path.replace('/tmp/', '/work/'), bytes: file });
      }
    } finally {
      await builder.worker.terminate();
    }
    const reads = await payload(variant, 'reads');
    const wasm = await bytes(`${variant}/gpl_boundary.wasm`);
    const replies = [];
    for (const [threads, pool] of [
      [nthreads, poolSize],
      [1, 0],
    ]) {
      // Posted together: the Worker runs the call right after the load
      // (without its event loop turning between), so the pool must be
      // ready by the time `load` is answered.
      const worker = startInstance(variant);
      try {
        const config = { index_path: '/work/sim', nthreads: threads, reorder: true };
        const messages = [
          { load: { family: variant, wasm, poolSize: pool } },
          ...index.map((file) => ({ put: file })),
          { call: { request: batch('bowtie2-align', config, 2), payload: reads } },
        ];
        for (const message of messages) {
          worker.post(message);
        }
        for (let i = 0; i < messages.length - 1; i++) {
          await worker.next();
        }
        const { reply, outputs } = await worker.next();
        replies.push(comparable(reply, outputs));
      } finally {
        await worker.terminate();
      }
    }
    return { threads: replies[0], one: replies[1] };
  },
};

// An instance Worker kept between calls of a test in the page: started by
// keep, ended by drop.
let kept = null;

export async function keep(variant, poolSize) {
  kept = await load(variant, poolSize);
  return kept.loaded;
}

export async function drop() {
  await kept?.worker.terminate();
  kept = null;
}

export async function run(name, options = {}) {
  const test = TESTS[name];
  if (test === undefined) {
    throw new Error(`no test ${JSON.stringify(name)}`);
  }
  return test(options);
}
