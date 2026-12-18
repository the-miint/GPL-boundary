// Instance Workers (../instance-worker.js) driven as the Worker host drives
// them, in node and in a browser alike: `run(name, options)` runs one of
// the functions below and returns what it saw, as JSON, for
// instance.test.mjs to check.

import { asset, assetPath, bytes, comparable, node, payload, start } from './workers.mjs';

const SCRIPT = new URL('../instance-worker.js', import.meta.url);
// Room for each output of a call posted before its answer (see posted).
const SLOT = 1 << 20;

// A region as a host's: a shared memory, allocated in from the start.
class Region {
  constructor() {
    this.memory = new WebAssembly.Memory({ initial: 1, maximum: 65536, shared: true });
    this.top = 64;
  }

  alloc(size) {
    const at = Math.ceil(this.top / 64) * 64;
    const end = at + Math.max(size, 1);
    const have = this.memory.buffer.byteLength;
    if (end > have) {
      this.memory.grow(Math.ceil((end - have) / 65536));
    }
    this.top = end;
    return at;
  }

  // `bytes` (an ArrayBuffer) copied in, as a call's payload.
  payload(bytes) {
    const at = this.alloc(bytes.byteLength);
    new Uint8Array(this.memory.buffer).set(new Uint8Array(bytes), at);
    return { offset: at, length: bytes.byteLength };
  }

  read(offset, size) {
    return new Uint8Array(this.memory.buffer).slice(offset, offset + size);
  }
}

// An instance Worker for `variant`'s module: the loader is named by the
// Worker's URL in a browser (a pthread it starts runs that URL too) and by
// its workerData under node.
function startInstance(variant) {
  const loader = `${variant}/gpl-boundary.js`;
  return node
    ? start(SCRIPT, { workerData: { loader: assetPath(loader) } })
    : start(`${SCRIPT.href}?loader=${encodeURIComponent(asset(loader))}`);
}

async function loadMessage(variant, poolSize, region) {
  return { load: { family: variant, wasm: await bytes(`${variant}/gpl_boundary.wasm`), poolSize, region: region.memory } };
}

// Start an instance Worker and have it load `variant`'s module with a pool
// of `poolSize` thread Workers. Returns the Worker, its region and its
// answer.
async function load(variant, poolSize) {
  const worker = startInstance(variant);
  const region = new Region();
  try {
    const { loaded } = await worker.ask(await loadMessage(variant, poolSize, region));
    return { worker, region, loaded };
  } catch (error) {
    await worker.terminate();
    throw error;
  }
}

function batch(tool, config, batchId) {
  return { batch: { tool, config, batch_id: batchId } };
}

// Post a call, and give its outputs room in the region: its reply, and each
// output's bytes.
async function call(worker, region, request, input) {
  const answered = await worker.ask({ call: { request, payload: input ? region.payload(input) : null } });
  if (answered.reply === undefined) {
    throw new Error(`call: ${JSON.stringify(answered)}`);
  }
  const outputs = answered.held ? answered.reply.outputs : [];
  const offsets = outputs.map(({ size }) => region.alloc(size));
  if (answered.held) {
    await worker.ask({ give: { offsets } });
  }
  return { reply: answered.reply, outputs: outputs.map(({ size }, i) => region.read(offsets[i], size)) };
}

const TESTS = {
  // An instance Worker whose put fails (a put file's directory, holding
  // one, where the next would be a file): its answers to that put, a call
  // and a take after it, and to a give and a free (nothing held).
  async diverged({ variant }) {
    const { worker, region } = await load(variant, 0);
    try {
      const answers = [];
      for (const message of [
        { put: { path: '/a/b', bytes: new Uint8Array([1]) } },
        { put: { path: '/a', bytes: new Uint8Array([2]) } },
        { call: { request: { init: {} }, payload: null } },
        { take: { path: '/a/b' } },
        { give: { offsets: [] } },
        { free: {} },
      ]) {
        const { copies: _, ...answer } = await worker.ask(message);
        answers.push(answer);
      }
      return answers;
    } finally {
      await worker.terminate();
    }
  },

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
      const request = batch('bowtie2-align', config, 2);
      replies.push(...(await posted(variant, pool, index, [{ request, payload: reads, outputs: 1 }])));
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
    const request = batch(tool, config, 2);
    const run = { request, payload: await payload(variant, align ? 'reads' : 'reference'), outputs: align ? 1 : 0 };
    return posted(variant, poolSize, index, Array(times).fill(run));
  },
};

// Build an index from the variant's reference in a Worker of its own: its
// files, under /work/, as `put` takes them.
async function buildIndex(variant) {
  const builder = await load(variant, 0);
  const index = [];
  try {
    const request = batch('bowtie2-build', { index_path: '/tmp/sim' }, 1);
    const { reply } = await call(builder.worker, builder.region, request, await payload(variant, 'reference'));
    if (!reply.success) {
      throw new Error(`bowtie2-build: ${reply.error}`);
    }
    for (const path of reply.result.index_files) {
      // A take holds the file; a give copies it into the region.
      const taken = await builder.worker.ask({ take: { path } });
      if (taken.reply?.success !== true) {
        throw new Error(`take ${path}: ${JSON.stringify(taken)}`);
      }
      const at = builder.region.alloc(taken.reply.size);
      await builder.worker.ask({ give: { offsets: [at] } });
      index.push({ path: path.replace('/tmp/', '/work/'), bytes: builder.region.read(at, taken.reply.size) });
    }
  } finally {
    await builder.worker.terminate();
  }
  return index;
}

// Start an instance Worker for `variant` and post it, together, its load
// (a pool of `poolSize`), the files of `index` and `calls` ({request,
// payload, outputs}: the number of outputs its tool gives), each call with
// a give of room for its outputs: it runs them back to back, its event loop
// not turning between, so the pool must be ready by the time `load` is
// answered, and a call's threads back in it before the next call starts
// its own. Each call's reply, comparable.
async function posted(variant, poolSize, index, calls) {
  const worker = startInstance(variant);
  const region = new Region();
  try {
    const slots = calls.map(({ outputs }) => Array.from({ length: outputs }, () => region.alloc(SLOT)));
    const messages = [
      await loadMessage(variant, poolSize, region),
      ...index.map((file) => ({ put: file })),
      ...calls.flatMap(({ request, payload: input }, i) => [
        { call: { request, payload: region.payload(input) } },
        { give: { offsets: slots[i] } },
      ]),
    ];
    for (const message of messages) {
      worker.post(message);
    }
    for (let i = 0; i < 1 + index.length; i++) {
      await worker.next();
    }
    const replies = [];
    for (let i = 0; i < calls.length; i++) {
      const { reply, held } = await worker.next();
      await worker.next();
      const outputs = held ? reply.outputs : [];
      for (const { size } of outputs) {
        if (size > SLOT) {
          throw new Error(`an output of ${size} bytes: more than its room, ${SLOT}`);
        }
      }
      replies.push(comparable(reply, outputs.map(({ size }, k) => region.read(slots[i][k], size))));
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
