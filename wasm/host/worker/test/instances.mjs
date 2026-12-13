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
  // with one thread on none: each reply, comparable.
  async align({ variant, poolSize, nthreads }) {
    const index = await buildIndex(variant);
    const reads = await payload(variant, 'reads');
    const replies = [];
    for (const [threads, pool] of [
      [nthreads, poolSize],
      [1, 0],
    ]) {
      const config = { index_path: '/work/sim', nthreads: threads, reorder: true };
      replies.push(...(await posted(variant, pool, index, [{ request: batch('bowtie2-align', config, 2), payload: reads }])));
    }
    return { threads: replies[0], one: replies[1] };
  },

  // Run `tool` with `nthreads` on a pool of `poolSize`, `times` times in a
  // row, posted together: on the variant's reads against an index built
  // from its reference (bowtie2-align), or on its reference
  // (bowtie2-build). Each reply, comparable.
  async again({ variant, poolSize, tool, nthreads, times }) {
    const align = tool === 'bowtie2-align';
    const index = align ? await buildIndex(variant) : [];
    const config = align
      ? { index_path: '/work/sim', nthreads, reorder: true }
      : { index_path: '/tmp/again', nthreads };
    const call = { request: batch(tool, config, 2), payload: await payload(variant, align ? 'reads' : 'reference') };
    return posted(variant, poolSize, index, Array(times).fill(call));
  },
};

// Build an index from the variant's reference in a Worker of its own: its
// files, under /work/, as `put` takes them.
async function buildIndex(variant) {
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
  return index;
}

// Start an instance Worker for `variant` and post it, together, its load
// (a pool of `poolSize`), the files of `index` and `calls` ({request,
// payload}): it runs them back to back, its event loop not turning
// between, so the pool must be ready by the time `load` is answered, and a
// call's threads back in it before the next call starts its own. Each
// call's reply, comparable.
async function posted(variant, poolSize, index, calls) {
  const worker = startInstance(variant);
  try {
    const messages = [
      { load: { family: variant, wasm: await bytes(`${variant}/gpl_boundary.wasm`), poolSize } },
      ...index.map((file) => ({ put: file })),
      ...calls.map((call) => ({ call })),
    ];
    for (const message of messages) {
      worker.post(message);
    }
    for (let i = 0; i < 1 + index.length; i++) {
      await worker.next();
    }
    const replies = [];
    for (let i = 0; i < calls.length; i++) {
      const { reply, outputs } = await worker.next();
      replies.push(comparable(reply, outputs));
    }
    return replies;
  } finally {
    await worker.terminate();
  }
}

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
