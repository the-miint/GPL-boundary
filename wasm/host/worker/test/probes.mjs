// Probes of what the Worker host rests on, run in node (worker_threads) and
// in a browser (a cross-origin isolated page): each starts Workers running
// probe-worker.js and returns what they saw, as plain data (JSON), for
// probes.test.mjs to check the same way in both. `run(name, options)` runs
// one.

import { asset, bytes, comparable, delay, now, payload, start as startWorker } from './workers.mjs';

const SCRIPT = new URL('./probe-worker.js', import.meta.url);
// How long a probe's thread stays blocked before it gives up: a failure
// rather than a hang.
const BLOCK_TIMEOUT_MS = 20_000;

const start = () => startWorker(SCRIPT);

// Post `message` to a new probe Worker and return its first reply; the
// Worker is then terminated.
async function once(message) {
  const worker = start();
  try {
    return await worker.ask(message);
  } finally {
    await worker.terminate();
  }
}

// What a probe Worker loads to instantiate the variant's module.
async function moduleOf(variant) {
  return { loader: asset(`${variant}/gpl-boundary.js`), wasm: await bytes(`${variant}/gpl_boundary.wasm`) };
}

// A family's tool that writes files and the tool that reads them: the
// batch that makes them, the paths it wrote, where each is put for the
// batch that uses them.
const FILES = {
  prodigal: {
    make: { tool: 'prodigal-train', config: { training_path: '/tmp/model.bin' }, batch_id: 1 },
    makes: 'anthus',
    wrote: () => ['/tmp/model.bin'],
    use: (made) => ({
      tool: 'prodigal',
      config: { meta_mode: false, training_path: '/work/model.bin', training_sha256: made.result.training_sha256 },
      batch_id: 2,
    }),
    uses: 'anthus',
  },
  bowtie2: {
    make: { tool: 'bowtie2-build', config: { index_path: '/tmp/sim' }, batch_id: 1 },
    makes: 'reference',
    wrote: (made) => made.result.index_files,
    use: () => ({ tool: 'bowtie2-align', config: { index_path: '/work/sim' }, batch_id: 2 }),
    uses: 'reads',
  },
};

const put = (file) => file.replace('/tmp/', '/work/');

const PROBES = {
  // Whether the page and a Worker it starts are cross-origin isolated.
  async isolated() {
    const { isolated } = await once({ role: 'isolated' });
    return { page: globalThis.crossOriginIsolated, worker: isolated };
  },

  // A Worker blocks in Atomics.wait right after starting another (or, with
  // `ready`, once that one has answered a message), which starts `leaves`
  // Workers; the last leaf to count wakes the blocked one. Returns the
  // wait's result and the count.
  async blockedParent({ ready, leaves, blockMs = BLOCK_TIMEOUT_MS }) {
    const sab = new SharedArrayBuffer(8);
    return once({ role: 'block', sab, ready, leaves, timeoutMs: blockMs, laterMs: BLOCK_TIMEOUT_MS });
  },

  async waitAsync() {
    const { waitAsync } = await once({ role: 'waitAsync' });
    return { here: typeof Atomics.waitAsync, worker: waitAsync };
  },

  // One Worker sets word 0 to 1, 2, ... `count`, a few ms apart, notifying
  // each (and writing when it set it, the float `index` after the first 8
  // bytes); another takes them as the coordinator would (`mode`: waitAsync, or the
  // fallback, a wait of at most `sliceMs` then a turn of its event loop),
  // while this thread posts it a message every `pingMs`. Returns the
  // latencies it saw, and how many messages were posted.
  async latency({ mode, count, sliceMs, pingMs }) {
    const sab = new SharedArrayBuffer(8 + 8 * (count + 1));
    const consumer = start();
    const notifier = start();
    let posted = 0;
    const pinger = setInterval(() => {
      consumer.post({ role: 'ping', sent: now() });
      posted += 1;
    }, pingMs);
    try {
      consumer.post({ role: 'consume', sab, count, sliceMs, mode });
      notifier.post({ role: 'notify', sab, count });
      const [consumed] = await Promise.all([consumer.next(), notifier.next()]);
      return { ...consumed, posted };
    } finally {
      clearInterval(pinger);
      await Promise.all([consumer.terminate(), notifier.terminate()]);
    }
  },

  // A Worker waits (`kind`: waitAsync, or wait) on word 0 of a view of a
  // shared memory of one page; this thread then grows it to 17 pages and
  // notifies through a view of the grown memory, until a waiter is woken.
  async grownWait({ kind }) {
    const memory = new WebAssembly.Memory({ initial: 1, maximum: 64, shared: true });
    const waiter = start();
    try {
      waiter.post({ role: 'waitOn', memory, kind, timeoutMs: BLOCK_TIMEOUT_MS });
      await waiter.next();
      memory.grow(16);
      const words = new Int32Array(memory.buffer);
      // A blocking wait starts after its message: notify until it is woken.
      let woken = 0;
      for (let tries = 0; woken === 0 && tries < 500; tries++) {
        woken = Atomics.notify(words, 0);
        if (woken === 0) {
          await delay(10);
        }
      }
      const { wait, viewed, byteLength } = await waiter.next();
      return { wait, woken, viewed, grown: byteLength };
    } finally {
      await waiter.terminate();
    }
  },

  // A Worker instantiates `variant`'s module and is posted a shared memory
  // (the region); this thread then grows the region and writes `length`
  // bytes past where it ended, which the Worker copies into a block of its
  // instance and from the block back to the region.
  async foreignMemory({ variant, length }) {
    const region = new WebAssembly.Memory({ initial: 1, maximum: 1024, shared: true });
    const instance = start();
    try {
      instance.post({ role: 'load', ...(await moduleOf(variant)), region });
      const { shared } = await instance.next();
      const from = 65536 + 64;
      const to = from + length + 64;
      region.grow(Math.ceil((to + length) / 65536));
      const written = new Uint8Array(region.buffer, from, length);
      for (let i = 0; i < length; i++) {
        written[i] = (i * 31 + 7) & 255;
      }
      instance.post({ role: 'copy', from, length, to });
      const { sets } = await instance.next();
      const back = new Uint8Array(region.buffer, to, length);
      return { shared, sets, same: back.every((byte, i) => byte === written[i]) };
    } finally {
      await instance.terminate();
    }
  },

  // Four Workers instantiate `variant`'s module (an instance serves one
  // fingerprint). The first makes a tool's files and gives them up; the
  // second, given its own copies where the reading tool looks, gives the
  // reply expected. Each file is then copied once into shared memory and
  // mounted in the other two, which run the reading tool.
  async sharedFiles({ variant }) {
    const files = FILES[variant];
    const module = await moduleOf(variant);
    const workers = [start(), start(), start(), start()];
    try {
      for (const worker of workers) {
        worker.post({ role: 'load', ...module });
      }
      await Promise.all(workers.map((worker) => worker.next()));
      const [maker, oracle, ...users] = workers;
      const { reply: made } = await maker.ask({
        role: 'batch',
        request: files.make,
        payload: await payload(variant, files.makes),
      });
      if (!made.success) {
        throw new Error(`${files.make.tool}: ${made.error}`);
      }
      const paths = files.wrote(made);
      const { taken } = await maker.ask({ role: 'take', paths });
      const use = { role: 'batch', request: files.use(made), payload: await payload(variant, files.uses) };
      for (const [i, file] of paths.entries()) {
        await oracle.ask({ role: 'put', path: put(file), bytes: taken[i], own: false });
      }
      const expected = comparable((await oracle.ask(use)).reply);
      const shared = taken.map((file) => {
        const view = new Uint8Array(new SharedArrayBuffer(file.length));
        view.set(file);
        return view;
      });
      const owned = [];
      const replies = [];
      for (const user of users) {
        for (const [i, file] of paths.entries()) {
          owned.push((await user.ask({ role: 'put', path: put(file), bytes: shared[i], own: true })).owned);
        }
        replies.push(comparable((await user.ask(use)).reply));
      }
      return { files: paths.length, owned, expected, replies };
    } finally {
      await Promise.all(workers.map((worker) => worker.terminate()));
    }
  },

  async nestedTermination() {
    await nestedStart();
    return nestedStop();
  },
};

// The Worker nestedStart started, for nestedStop to terminate.
let nested = null;

// Start a Worker that starts another, which counts up word 0 of shared
// memory every few ms; return once it counts.
export async function nestedStart() {
  const sab = new SharedArrayBuffer(4);
  const words = new Int32Array(sab);
  const parent = start();
  parent.post({ role: 'count', sab, nest: true });
  for (let tries = 0; Atomics.load(words, 0) === 0; tries++) {
    if (tries === 500) {
      await parent.terminate();
      throw new Error('the nested Worker did not count');
    }
    await delay(10);
  }
  nested = { parent, words };
  return { counting: true };
}

// Terminate the Worker nestedStart started; then whether the one it
// started still counts.
export async function nestedStop() {
  const { parent, words } = nested;
  nested = null;
  await parent.terminate();
  // A nested Worker may end a little after its parent.
  await delay(100);
  const before = Atomics.load(words, 0);
  await delay(300);
  return { counting: Atomics.load(words, 0) !== before };
}

export async function run(name, options = {}) {
  const probe = PROBES[name];
  if (probe === undefined) {
    throw new Error(`no probe ${JSON.stringify(name)}`);
  }
  return probe(options);
}
