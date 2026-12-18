// The Worker host (../host.js) driven by a test producer, in node and in a
// browser alike: `run(name, options)` runs one of the cases below in a
// producer Worker (producer-worker.js) and returns what its producer saw, as
// JSON, for host.test.mjs to check. `options.producer` is js or c (the C
// producer is built beside the module with threads, `options.threads`).

import { asset, assetPath, bytes, comparable, delay, node, now, payload, start } from './workers.mjs';

const { fileURLToPath } = node ? await import('node:url') : {};

const SCRIPT = new URL('./producer-worker.js', import.meta.url);
const FASTTREE_LOADER = new URL('./fasttree-loader.js', import.meta.url);
// The fasttree loader whose starts fail in instance Workers.
const UNSTARTABLE_LOADER = new URL('./unstartable-loader.js', import.meta.url);
const COORDINATOR = new URL('../coordinator.js', import.meta.url);
// A coordinator without Atomics.waitAsync, one whose second instance
// Worker cannot start, and one that throws as it answers a request of the
// kind POISON (node only).
const FALLBACK = new URL('./fallback-coordinator.js', import.meta.url);
const THROWING = new URL('./throwing-coordinator.js', import.meta.url);
const POISONED = new URL('./poisoned-coordinator.js', import.meta.url);
const POISON = 'gpl-boundary-test-poison';
// The batch_id, and the config seed, an instance started by the fasttree
// loader traps on (as a batch, as a fingerprint); the first batch_id it
// holds for a second before running the batch; the channel it posts each
// batch's run on.
export const TRAP = 0xdead;
const SLOW = 0x5100;
// A slow batch whose reply's free the fasttree loader holds two seconds.
const SLOW_FREE = SLOW + 255;
// Batches whose run the fasttree loader reports with whether SHARED_PATH
// is held without a copy.
const SHARED_FILE = 0x5f11e;
const SHARED_PATH = '/work/shared.bin';
const EVENTS = 'gpl-boundary-test-events';
// The batch_ids on which the fasttree loader's instance faults in its
// Worker, exits its Worker (node), answers dead, and cannot free its reply;
// the size of block it has no room for.
const FAULT = 0xfa17;
// The batch_id on which it faults in its Worker 100 ms after the call.
const FAULT_LATER = 0xfa18;
const EXIT = 0xe417;
const DEAD = 0xd1ed;
const FREE_FAILS = 0xf4ee;
export const NO_ROOM = 54321;
// The bowtie2 loader whose pthreads trap on the batch_id PTHREAD_TRAP.
const PTHREAD_TRAP_LOADER = new URL('./pthread-trap-loader.js', import.meta.url);
export const PTHREAD_TRAP = 0x7ead;
// The bowtie2 loader whose instances' pools are one short (a browser's).
const SMALL_POOL_LOADER = new URL('./small-pool-loader.js', import.meta.url);

const file = (url) => (node ? fileURLToPath(url) : url.href);

// A producer Worker for `producer`: the C producer's loader is named by
// the Worker's URL in a browser (its pthreads run that URL too) and by its
// workerData under node.
function startProducer(producer, threads) {
  if (producer !== 'c') {
    return start(SCRIPT);
  }
  const loader = `${threads}/producer/producer.js`;
  return node
    ? start(SCRIPT, { workerData: { loader: assetPath(loader) } })
    : start(`${SCRIPT.href}?loader=${encodeURIComponent(asset(loader))}`);
}

// The families a case's host serves: fasttree's loader is the test loader
// (fasttree-loader.js, or `fasttreeLoader`), its module named by URL (a path
// under node); prodigal's module is given as bytes.
async function families(names, fasttreeLoader = FASTTREE_LOADER) {
  const entries = {};
  for (const name of names) {
    entries[name] =
      name === 'fasttree'
        ? { loader: file(fasttreeLoader), wasm: node ? assetPath('fasttree/gpl_boundary.wasm') : asset('fasttree/gpl_boundary.wasm') }
        : { loader: node ? assetPath(`${name}/gpl-boundary.js`) : asset(`${name}/gpl-boundary.js`), wasm: await bytes(`${name}/gpl_boundary.wasm`) };
  }
  return entries;
}

// The bowtie2 family as the module built with threads (the variant
// `threads`), its loader the build's or `loader`.
async function threaded(threads, loader = null) {
  const real = `${threads}/gpl-boundary.js`;
  return {
    bowtie2: {
      loader: loader === null ? (node ? assetPath(real) : asset(real)) : file(loader),
      wasm: await bytes(`${threads}/gpl_boundary.wasm`),
    },
  };
}

// The module's reply to a request, as the oracle step asks for it.
function oracle(family, request, input) {
  const loader = `${family}/gpl-boundary.js`;
  return {
    oracle: {
      loader: node ? assetPath(loader) : asset(loader),
      wasm: node ? assetPath(`${family}/gpl_boundary.wasm`) : asset(`${family}/gpl_boundary.wasm`),
      request,
      payload: input,
    },
  };
}

// The runs of the batches `ids` the fasttree loader posts while `body` runs:
// [{batch_id, start, end}], in the order of `ids`, and what `body` returned.
async function timed(ids, body) {
  const channel = new BroadcastChannel(EVENTS);
  const events = new Map();
  channel.onmessage = ({ data }) => {
    if (ids.includes(data.batch_id)) {
      events.set(data.batch_id, data);
    }
  };
  try {
    const result = await body();
    // The last runs' posts may still be on their way.
    const deadline = now() + 5000;
    while (events.size < ids.length && now() < deadline) {
      await delay(10);
    }
    return { result, runs: ids.map((id) => events.get(id) ?? { batch_id: id, missing: true }) };
  } finally {
    channel.close();
  }
}

// A producer Worker whose host serves `names` (or the families `entries`),
// with `host` its further options, started and, unless `waitReady` is
// false, READY: `steps(list)` runs steps on it (each step's results), and
// `close()` ends the Worker, and the host with it.
export async function session(
  { producer, threads },
  names,
  { coordinator = COORDINATOR, entries = null, waitReady = true, host = {} } = {},
) {
  const worker = startProducer(producer, threads);
  try {
    const open = { producer, families: entries ?? (await families(names)), waitReady, host };
    if (!node || coordinator !== COORDINATOR) {
      open.coordinator = file(coordinator);
    }
    if (producer === 'c') {
      open.cWasm = await bytes(`${threads}/producer/producer.wasm`);
    }
    await worker.ask({ open });
  } catch (error) {
    await worker.terminate();
    throw error;
  }
  return {
    steps: async (steps) => (await worker.ask({ steps })).results,
    close: () => worker.terminate(),
  };
}

// Run `steps` in a session (its arguments `options`, `names` and `more`):
// each step's results.
async function drive(options, names, steps, more = {}) {
  const opened = await session(options, names, more);
  try {
    return await opened.steps(steps);
  } finally {
    await opened.close();
  }
}

// A job's result as JSON to check: a reply with outputs made comparable
// (each output as its size and digest), the mailbox's offset left out unless
// `keepMailbox`, and the state a cancel was made from only if one was.
function seen(result, keepMailbox = false) {
  const { outputs, mailbox, cancelledAt, ...rest } = result;
  const out = keepMailbox ? { ...rest, mailbox } : rest;
  if (cancelledAt) {
    out.cancelledAt = cancelledAt;
  }
  if (Array.isArray(out.reply?.outputs)) {
    out.reply = comparable(out.reply, outputs.map((buffer) => new Uint8Array(buffer)));
  }
  return out;
}

function fromOracle({ reply, outputs }) {
  return comparable(reply, outputs.map((buffer) => new Uint8Array(buffer)));
}

// The SHA-256 of `buffer`, as lowercase hex.
async function sha256(buffer) {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', buffer));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

// A model prodigal-train writes, and requests that put, remove and take
// files.
const TRAIN = { training_path: '/tmp/model.bin' };
const train = (batchId, session) => ({ batch: { tool: 'prodigal-train', config: TRAIN, batch_id: batchId, session } });
const put = (path, payload = new Uint8Array([1, 2, 3]).buffer) => ({ request: { put_file: { path } }, payload });
const remove = (path) => ({ request: { remove_file: { path } } });
const take = (path, { session = 0, tool = 'prodigal-train', config = TRAIN } = {}) => ({
  request: { take_file: { tool, config, session, path } },
});

const TREE = { seq_type: 'nucleotide', bootstrap: 0 };

function fasttreeBatch(batchId, config = TREE) {
  return { batch: { tool: 'fasttree', config, batch_id: batchId } };
}

// A fasttree batch the test loader holds for a second, `i` above SLOW, in
// `session`.
function slowBatch(i, config, session = 0) {
  return { batch: { tool: 'fasttree', config, batch_id: SLOW + i, session } };
}

const STATS = { request: { stats: {} } };

const CASES = {
  // The header as the host wrote it, READY, and its heartbeat counted up
  // while the host idles.
  async header(options) {
    const [header] = await drive(options, ['fasttree'], [{ header: { waitMs: 500 } }]);
    return header;
  },

  // init and describe, answered by the coordinator.
  async calls(options) {
    const [[init, fasttree, unknown]] = await drive(options, ['fasttree', 'prodigal'], [
      {
        jobs: [
          { request: { init: {} } },
          { request: { describe: { tool: 'fasttree' } } },
          { request: { describe: { tool: 'nope' } } },
        ],
      },
    ]);
    return { init: seen(init), fasttree: seen(fasttree), unknown: seen(unknown) };
  },

  // A batch through both phases, against the module's reply on an instance
  // of its own: fasttree's one output, or prodigal's two.
  async batch({ family, ...options }) {
    const input = await payload(family, family === 'fasttree' ? 'alignment' : 'anthus');
    const request =
      family === 'fasttree' ? fasttreeBatch(3) : { batch: { tool: 'prodigal', config: {}, batch_id: 3 } };
    const [[done], expected] = await drive(options, [family], [
      { jobs: [{ request, payload: input }] },
      oracle(family, request, input),
    ]);
    return { seen: seen(done), expected: fromOracle(expected) };
  },

  // Batches of four fingerprints (seeds), two each, and describes, posted at
  // once (the c producer from four pthreads): each reply in its own mailbox.
  async matched(options) {
    const input = await payload('fasttree', 'alignment');
    const seeds = [1, 2, 3, 4];
    const jobs = [];
    for (const seed of seeds) {
      for (const k of [0, 1]) {
        jobs.push({ request: fasttreeBatch(seed * 10 + k, { ...TREE, seed }), payload: input });
      }
      jobs.push({ request: { describe: { tool: seed % 2 ? 'fasttree' : 'prodigal' } } });
    }
    const steps = [{ jobs, threads: 4 }];
    for (const seed of seeds) {
      steps.push(oracle('fasttree', fasttreeBatch(0, { ...TREE, seed }), input));
    }
    const [ended, ...expected] = await drive(options, ['fasttree', 'prodigal'], steps);
    return {
      jobs: jobs.map((job) => job.request),
      seen: ended.map((result) => seen(result)),
      expected: expected.map(fromOracle),
    };
  },

  // Batches of one fingerprint, each posted as soon as the one before it is
  // (the js producer posts them back to back, so several are on the list the
  // coordinator takes at once; the c producer from four pthreads): the
  // order they are done in.
  async order(options) {
    const input = await payload('fasttree', 'alignment');
    const jobs = Array.from({ length: 12 }, (_, i) => ({
      request: fasttreeBatch(i),
      payload: input,
      ...(i > 0 && { after: i - 1 }),
    }));
    const [ended] = await drive(options, ['fasttree'], [{ jobs, threads: 4, chain: true }]);
    return ended.map(({ outcome, order }) => ({ outcome, order }));
  },

  // The coordinator's Worker terminated by the producer: the header after.
  async ended(options) {
    const [header] = await drive(options, ['fasttree'], [{ terminate: {} }]);
    return header;
  },

  // A family whose module does not compile: the header once it has left
  // STARTING.
  async start(options) {
    const loader = 'fasttree/gpl-boundary.js';
    const entries = {
      fasttree: { loader: node ? assetPath(loader) : asset(loader), wasm: new Uint8Array([0, 0x61, 0x73, 0x6d, 1]).buffer },
    };
    const [header] = await drive(options, [], [{ settled: {} }], { entries, waitReady: false });
    return header;
  },

  // A batch whose fingerprint the family's own instance traps on, and so
  // does the new one asked; then a batch of another fingerprint.
  async control(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, expected] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(1, { ...TREE, seed: TRAP }), payload: input },
          { request: fasttreeBatch(2), payload: input, after: 0 },
        ],
      },
      oracle('fasttree', fasttreeBatch(2), input),
    ]);
    return { seen: ended.map((result) => seen(result)), expected: fromOracle(expected) };
  },

  // Three mailboxes pushed as one list to a coordinator whose second
  // instance Worker cannot start: the second's handling throws, with the
  // third after it on the list; the header after.
  async midlist(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, header] = await drive(
      options,
      ['fasttree'],
      [
        {
          jobs: [
            { request: fasttreeBatch(1, { ...TREE, seed: 1 }), payload: input },
            { request: fasttreeBatch(2, { ...TREE, seed: 2 }), payload: input },
            { request: { describe: { tool: 'fasttree' } } },
          ],
          chain: true,
        },
        { header: { waitMs: 0 } },
      ],
      { coordinator: THROWING },
    );
    return { seen: ended.map((result) => seen(result)), header };
  },

  // A request, a reply and an output named outside the region, then a batch
  // of the same fingerprint, one after another.
  async outside(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, expected] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(1), payload: input, mode: 'request-outside' },
          { request: fasttreeBatch(2), payload: input, mode: 'reply-outside', after: 0 },
          { request: fasttreeBatch(3), payload: input, mode: 'output-outside', after: 1 },
          { request: fasttreeBatch(4), payload: input, after: 2 },
        ],
      },
      oracle('fasttree', fasttreeBatch(4), input),
    ]);
    return { seen: ended.map((result) => seen(result)), expected: fromOracle(expected) };
  },

  // Requests the host cannot read, and a batch of an unknown tool.
  async refused(options) {
    const [ended] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: '{not json' },
          { request: new Uint8Array([0x7b, 0xff, 0x7d]).buffer },
          { request: { init: {}, describe: { tool: 'fasttree' } } },
          { request: { stop: {} } },
          { request: { init: { verbose: true } } },
          { request: { describe: {} } },
          { request: { batch: { tool: 'fasttree', batch_id: -1 } } },
          { request: { init: {} }, payload: new Uint8Array([1, 2, 3]).buffer },
          { request: { batch: { tool: 'nope', batch_id: 7 } } },
          { request: { remove_file: { path: '/a' } }, payload: new Uint8Array([1]).buffer },
          { request: { take_file: { tool: 'fasttree' } } },
        ],
      },
    ]);
    return ended.map((result) => seen(result));
  },

  // A batch whose instance traps, a batch of its key queued behind it (so
  // requeued on a new Worker) and cancelled as the first is answered, and a
  // close after them.
  async requeued(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(TRAP), payload: input },
          { request: fasttreeBatch(2), payload: input, mode: 'cancel-queued', after: 0 },
          { request: { close: {} }, after: 1 },
        ],
        threads: 3,
      },
    ]);
    return ended.map((result) => seen(result));
  },

  // Files through mailboxes, in two hosts. In the first, a model
  // prodigal-train writes, taken (posted behind the batch that writes it);
  // two other sessions' instances write one too, and a file put where it
  // is a directory leaves them without the host's files: a take from one
  // after the put finds no instance; stats; the file removed, the other's
  // next batch; takes refused. In the second, the
  // model taken, put: a batch of the fingerprint that reads it, before the
  // put, in sessions 0 and 3; after it, again in session 0, and in session
  // 1; stats; removed, then a batch in session 2 and one in session 3 (whose
  // Worker was alive at the put and the remove), and a second remove; puts
  // refused.
  async files(options) {
    const input = await payload('prodigal', 'anthus');
    const [[trained, taken], [other], [overPut, takeOver], [stats], [removeOver, retried, kept], refusedTakes] = await drive(options, ['prodigal'], [
      { jobs: [{ request: train(1, 0), payload: input }, { ...take('/tmp/model.bin'), after: 0 }], threads: 2 },
      { jobs: [{ request: train(2, 1), payload: input }, { request: train(4, 2), payload: input }], threads: 2 },
      { jobs: [put('/tmp/model.bin/x'), { ...take('/tmp/model.bin', { session: 1 }), after: 0 }], threads: 2 },
      { jobs: [STATS] },
      {
        jobs: [remove('/tmp/model.bin/x'), { request: train(5, 2), payload: input, after: 0 }, { ...put('/tmp/kept'), after: 1 }],
        threads: 3,
      },
      {
        jobs: [
          take('/tmp/model.bin'),
          take('model.bin'),
          take('/tmp/model.bin', { session: 9 }),
          take('/tmp/kept'),
          take('/tmp/model.bin', { tool: 'nope' }),
        ],
      },
    ]);
    const model = taken.outputs?.[0];
    const first = {
      trained: seen(trained),
      taken: { ...seen(taken), sha256: model && (await sha256(model)) },
      other: seen(other),
      overPut: seen(overPut),
      takeOver: seen(takeOver),
      removeOver: seen(removeOver),
      retried: seen(retried),
      kept: seen(kept),
      stats: seen(stats),
      refusedTakes: refusedTakes.map((result) => seen(result)),
    };
    if (model === undefined) {
      return { first };
    }
    const sha = first.taken.sha256;
    const use = (batchId, session) => ({
      request: {
        batch: {
          tool: 'prodigal',
          config: { meta_mode: false, training_path: '/work/model.bin', training_sha256: sha },
          batch_id: batchId,
          session,
        },
      },
      payload: input,
    });
    const [before, [putModel], after, [afterStats], removal, refusedPuts] = await drive(options, ['prodigal'], [
      { jobs: [use(3, 0), use(30, 3)], threads: 2 },
      { jobs: [put('/work/model.bin', model)] },
      { jobs: [use(4, 0), use(5, 1)], threads: 2 },
      { jobs: [STATS] },
      {
        jobs: [remove('/work/model.bin'), { ...use(6, 2), after: 0 }, { ...use(31, 3), after: 1 }, { ...remove('/work/model.bin'), after: 2 }],
        threads: 4,
      },
      {
        jobs: [
          put('model.bin'),
          put('/tmp'),
          put('/proc/x'),
          put('/a/b'),
          { ...put('/a'), after: 3 },
          { ...put('/a/b/c'), after: 4 },
          { request: { put_file: {} }, payload: new Uint8Array([1]).buffer },
        ],
      },
    ]);
    return {
      first,
      second: {
        before: before.map((result) => seen(result)),
        putModel: seen(putModel),
        after: after.map((result) => seen(result)),
        stats: seen(afterStats),
        removal: removal.map((result) => seen(result)),
        refusedPuts: refusedPuts.map((result) => seen(result)),
      },
      inputBytes: input.byteLength,
      modelBytes: model.byteLength,
    };
  },

  // Batches of one key, each posted after the one before: a batch, one whose
  // input the instance has no room for, a batch, one on which its Worker
  // faults, a batch, one answered dead, a batch, one whose reply cannot be
  // freed, a batch; then stats. Each batch's run, and the instance it ran
  // in.
  async faults(options) {
    const input = await payload('fasttree', 'alignment');
    const ids = [10, 11, 12, FAULT, 13, DEAD, 14, FREE_FAILS, 15];
    const jobs = ids.map((id, i) => ({
      request: fasttreeBatch(id),
      payload: id === 11 ? new Uint8Array(NO_ROOM).buffer : input,
      ...(i > 0 && { after: i - 1 }),
    }));
    const { result, runs } = await timed(
      ids.filter((id) => id !== 11),
      () => drive(options, ['fasttree'], [{ jobs, threads: 4 }, { jobs: [STATS] }, oracle('fasttree', fasttreeBatch(15), input)]),
    );
    const [ended, [stats], expected] = result;
    return { ids, seen: ended.map((r) => seen(r)), stats: seen(stats), runs, expected: fromOracle(expected) };
  },

  // A batch whose instance's Worker faults while the producer holds the
  // batch sized (the js producer buffers it half a second late), and the
  // key's next batch, posted after it; then a batch whose Worker faults once
  // it is done, half a second, and the key's next batch.
  async lateFault(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, [idle], , [after]] = await drive(options, ['fasttree'], [
      { jobs: [{ request: fasttreeBatch(FAULT_LATER), payload: input, mode: 'late' }, { request: fasttreeBatch(17), payload: input }] },
      { jobs: [{ request: fasttreeBatch(FAULT_LATER), payload: input }] },
      { wait: { ms: 500 } },
      { jobs: [{ request: fasttreeBatch(18), payload: input }] },
    ]);
    return [...ended, idle, after].map((r) => seen(r));
  },

  // A batch whose instance's Worker faults while the producer has moved it
  // to BUFFERED but not yet pushed it (push-late); a batch posted in its
  // mailbox as soon as it fails; and stats pushed in one list with the
  // batch, so taken in the same pass, after it: the instances then.
  async lostBuffered(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(FAULT_LATER), payload: input, mode: 'push-late' },
          { request: fasttreeBatch(19), payload: input, reuse: 0 },
          { ...STATS, rides: 0 },
        ],
      },
    ]);
    return ended.map((r) => seen(r, true));
  },

  // Steps asking for what only the js producer has (a mode, a job field):
  // each one's error, or 'ran'.
  async jsOnly(options) {
    const opened = await session(options, ['fasttree']);
    try {
      const outcomes = [];
      for (const step of [
        { jobs: [{ ...STATS, mode: 'late' }] },
        { jobs: [STATS, { ...STATS, reuse: 0 }] },
      ]) {
        outcomes.push(await opened.steps([step]).then(() => 'ran', (error) => error.message));
      }
      return outcomes;
    } finally {
      await opened.close();
    }
  },

  // A batch on which the instance's Worker exits (node), and the key's next
  // batch, posted after it.
  async exit(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, expected] = await drive(options, ['fasttree'], [
      { jobs: [{ request: fasttreeBatch(EXIT), payload: input }, { request: fasttreeBatch(16), payload: input, after: 0 }] },
      oracle('fasttree', fasttreeBatch(16), input),
    ]);
    return { seen: ended.map((r) => seen(r)), expected: fromOracle(expected) };
  },

  // A host whose instance Workers do not start: two batches of one key
  // posted at once, then a third, then stats.
  async unstartable(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, [third], [stats]] = await drive(
      options,
      [],
      [
        { jobs: [{ request: fasttreeBatch(1), payload: input }, { request: fasttreeBatch(2), payload: input, after: 0 }] },
        { jobs: [{ request: fasttreeBatch(3), payload: input }] },
        { jobs: [STATS] },
      ],
      { entries: await families(['fasttree'], UNSTARTABLE_LOADER) },
    );
    return { seen: [...ended, third].map((r) => seen(r)), stats: seen(stats) };
  },

  // A batch whose instance traps, then the fingerprint's next batch.
  async trap(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, expected] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(TRAP), payload: input },
          { request: fasttreeBatch(5), payload: input, after: 0 },
        ],
      },
      oracle('fasttree', fasttreeBatch(5), input),
    ]);
    return { seen: ended.map((result) => seen(result)), expected: fromOracle(expected) };
  },

  // With the bowtie2 module built with threads: an index built at three
  // threads (a pool of two of its own), then stats; then an alignment asking
  // for one thread more than the cores the host reports.
  async threads(options) {
    // The module's cap: the cores the host reports, or one if it reports none.
    const cores = Math.max(1, (node ? (await import('node:os')).cpus().length : navigator.hardwareConcurrency) || 0);
    const build = { batch: { tool: 'bowtie2-build', config: { index_path: '/tmp/sim', nthreads: 3 }, batch_id: 1 } };
    const align = { batch: { tool: 'bowtie2-align', config: { index_path: '/tmp/sim', nthreads: cores + 1 }, batch_id: 2 } };
    const reads = await payload(options.threads, 'reads');
    const [[built], [stats], [capped]] = await drive(
      options,
      [],
      [{ jobs: [{ request: build, payload: await payload(options.threads, 'reference') }] }, { jobs: [STATS] }, { jobs: [{ request: align, payload: reads }] }],
      { entries: await threaded(options.threads) },
    );
    return { cores, built: seen(built), stats: seen(stats), capped: seen(capped) };
  },

  // With the bowtie2 module built with threads, its loader the test loader
  // (pthread-trap-loader.js): an index built at two threads whose pool's
  // thread traps, then the same build, posted after it; the index's files
  // taken from that build's Worker and put; an alignment at two threads one
  // of whose threads traps, then the same alignment, posted after it; then
  // stats.
  async pthreadTrap(options) {
    const config = { index_path: '/tmp/sim', nthreads: 2 };
    const build = (id) => ({ batch: { tool: 'bowtie2-build', config, batch_id: id } });
    const align = (id) => ({ batch: { tool: 'bowtie2-align', config, batch_id: id } });
    const reference = await payload(options.threads, 'reference');
    const reads = await payload(options.threads, 'reads');
    const host = await session(options, [], { entries: await threaded(options.threads, PTHREAD_TRAP_LOADER) });
    const twice = (request, input) => ({
      jobs: [
        { request: request(PTHREAD_TRAP), payload: input },
        { request: request(3), payload: input, after: 0 },
      ],
      threads: 2,
    });
    try {
      const [built] = await host.steps([twice(build, reference)]);
      const files = built[1].reply?.result?.index_files ?? [];
      const [taken] = await host.steps([{ jobs: files.map((path) => take(path, { tool: 'bowtie2-build', config })) }]);
      const puts = files.map((path, i) => put(path, taken[i].outputs[0]));
      const [, aligned] = await host.steps([{ jobs: puts }, twice(align, reads)]);
      const [[stats]] = await host.steps([{ jobs: [STATS] }]);
      return {
        built: built.map((result) => seen(result)),
        files: files.length,
        aligned: aligned.map((result) => seen(result)),
        stats: seen(stats),
      };
    } finally {
      await host.close();
    }
  },

  // With the bowtie2 module built with threads, its loader the test loader
  // (small-pool-loader.js: each instance's pool one short): an index built
  // at three threads; the same at one thread, its files taken and put; an
  // alignment at two threads, then the same at one. A browser's only.
  async smallPool(options) {
    const build = (id, nthreads) => ({ batch: { tool: 'bowtie2-build', config: { index_path: '/tmp/sim', nthreads }, batch_id: id } });
    const align = (id, nthreads) => ({ batch: { tool: 'bowtie2-align', config: { index_path: '/tmp/sim', nthreads }, batch_id: id } });
    const reference = await payload(options.threads, 'reference');
    const reads = await payload(options.threads, 'reads');
    const host = await session(options, [], { entries: await threaded(options.threads, SMALL_POOL_LOADER) });
    try {
      const [[short], [built]] = await host.steps([
        { jobs: [{ request: build(1, 3), payload: reference }] },
        { jobs: [{ request: build(2, 1), payload: reference }] },
      ]);
      const files = built.reply?.result?.index_files ?? [];
      const config = { index_path: '/tmp/sim', nthreads: 1 };
      const [taken] = await host.steps([{ jobs: files.map((path) => take(path, { tool: 'bowtie2-build', config })) }]);
      const puts = files.map((path, i) => put(path, taken[i].outputs[0]));
      const [, [shortAlign], [aligned]] = await host.steps([
        { jobs: puts },
        { jobs: [{ request: align(3, 2), payload: reads }] },
        { jobs: [{ request: align(4, 1), payload: reads }] },
      ]);
      return { short: seen(short), built: seen(built), shortAlign: seen(shortAlign), aligned: seen(aligned) };
    } finally {
      await host.close();
    }
  },

  // Cancelled as posted, as sized, and while queued behind a batch of its
  // key, then a batch of the same fingerprint; then stats.
  async cancel(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, expected, [stats]] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(1), payload: input, mode: 'cancel-posted' },
          { request: fasttreeBatch(2), payload: input, mode: 'cancel-sized', after: 0 },
          { request: fasttreeBatch(3), payload: input, after: 1 },
          { request: fasttreeBatch(4), payload: input, mode: 'cancel-queued', after: 2 },
          { request: fasttreeBatch(5), payload: input, after: 3 },
        ],
        threads: 3,
      },
      oracle('fasttree', fasttreeBatch(5), input),
      { jobs: [STATS] },
    ]);
    return {
      seen: ended.map((result) => seen(result)),
      expected: fromOracle(expected),
      stats: seen(stats),
      inputBytes: input.byteLength,
    };
  },

  // Batches of three keys, each held a second in its instance: one
  // fingerprint (A) in sessions 0 and 1, another (B) in session 0, and A's
  // second batch in session 0, posted after its first; then stats. Each
  // batch's run, as its instance reported it.
  async routing(options) {
    const input = await payload('fasttree', 'alignment');
    const A = { ...TREE, seed: 1 };
    const B = { ...TREE, seed: 2 };
    const jobs = [
      { request: slowBatch(0, A, 0), payload: input },
      { request: slowBatch(1, A, 0), payload: input, after: 0 },
      { request: slowBatch(2, A, 1), payload: input },
      { request: slowBatch(3, B, 0), payload: input },
    ];
    const ids = jobs.map((job) => job.request.batch.batch_id);
    const { result, runs } = await timed(ids, () =>
      drive(options, ['fasttree'], [{ jobs, threads: 4 }, { jobs: [STATS] }]),
    );
    const [ended, [stats]] = result;
    return { seen: ended.map((r) => seen(r)), stats: seen(stats), runs, inputBytes: input.byteLength };
  },

  // A host of one instance Worker: a batch of key A, so its Worker is
  // loaded; then, as one list, a batch of A's held a second, another of A's,
  // one of key B and stats; then stats once they have ended. Each held
  // batch's run.
  async waiting(options) {
    const input = await payload('fasttree', 'alignment');
    const A = { ...TREE, seed: 1 };
    const jobs = [
      { request: slowBatch(0, A), payload: input },
      { request: fasttreeBatch(1, A), payload: input, after: 0 },
      { request: slowBatch(1, { ...TREE, seed: 2 }), payload: input, after: 1 },
      { ...STATS, after: 2 },
    ];
    const { result, runs } = await timed([SLOW, SLOW + 1], () =>
      drive(
        options,
        ['fasttree'],
        [{ jobs: [{ request: fasttreeBatch(0, A), payload: input }] }, { jobs, threads: 4, chain: true }, { jobs: [STATS] }],
        { host: { maxInstances: 1 } },
      ),
    );
    const [[warm], ended, [after]] = result;
    return {
      warm: seen(warm),
      seen: ended.map((r) => seen(r)),
      after: seen(after),
      runs,
      inputBytes: input.byteLength,
    };
  },

  // A host whose instance Workers are ended 300 ms unused: a batch, stats,
  // a second passes, stats.
  async idle(options) {
    const input = await payload('fasttree', 'alignment');
    const [[done], [first], , [later]] = await drive(
      options,
      ['fasttree'],
      [{ jobs: [{ request: fasttreeBatch(1), payload: input }] }, { jobs: [STATS] }, { wait: { ms: 1000 } }, { jobs: [STATS] }],
      { host: { idleMs: 300 } },
    );
    return { done: seen(done), first: seen(first), later: seen(later) };
  },

  // A mailbox pushed with a `next` that names no mailbox (`next`: outside,
  // unaligned or self); the header after; a request after.
  async list({ next, ...options }) {
    const input = await payload('fasttree', 'alignment');
    const [[pushed], header, [after]] = await drive(options, ['fasttree'], [
      { jobs: [{ request: fasttreeBatch(1), payload: input, mode: `next-${next}` }] },
      { header: { waitMs: 0 } },
      { jobs: [{ request: { init: {} } }] },
    ]);
    return { pushed: seen(pushed), header, after: seen(after) };
  },

  // A batch held once sized while the coordinator fails (it is sent a
  // message it does not know); the header after; a request after.
  async failure(options) {
    const input = await payload('fasttree', 'alignment');
    const [[held], header, [after]] = await drive(options, ['fasttree'], [
      { jobs: [{ request: fasttreeBatch(1), payload: input, mode: 'hold', then: 'fail' }] },
      { header: { waitMs: 0 } },
      { jobs: [{ request: { init: {} } }] },
    ]);
    return { held: seen(held), header, after: seen(after) };
  },

  // On two keys whose Workers a first step loads, in one list (chained): a
  // batch on the second key; on the first, a batch cancelled while it runs
  // (once the first batch is sized) whose reply's free the test loader holds
  // (SLOW_FREE: runs 0-1 s, frees 1-3 s); on the second, a slow batch and
  // one held once sized, queued behind it (sized at about 2 s), which has
  // the producer send the coordinator a message it does not know: the host
  // fails while the cancelled batch's reply is being freed. Then the header,
  // and the two batches' runs (the cancelled one's, the held one's).
  async freeing(options) {
    const input = await payload('fasttree', 'alignment');
    const other = { ...TREE, seed: 2 };
    const { result, runs } = await timed([SLOW_FREE, SLOW + 2], () => drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(1), payload: input },
          { request: fasttreeBatch(2, other), payload: input },
        ],
      },
      {
        jobs: [
          { request: fasttreeBatch(3, other), payload: input },
          { request: fasttreeBatch(SLOW_FREE), payload: input, mode: 'cancel-queued', after: 0 },
          { request: slowBatch(1, other), payload: input },
          { request: slowBatch(2, other), payload: input, mode: 'hold', then: 'fail' },
          // Posted in the cancelled batch's mailbox once it fails; watched
          // past the free's end.
          { request: { init: {} }, reuse: 1, watchMs: 2000 },
        ],
        chain: true,
      },
      { header: { waitMs: 0 } },
    ]));
    const [, ended, header] = result;
    return { seen: ended.map((one) => seen(one, true)), header, runs };
  },

  // A stats request cancelled once sized, pushed in one list with a request
  // the coordinator throws on as it answers it (the poisoned coordinator):
  // the host fails in the pass that is discarding the stats reply, which no
  // instance holds. Then a request posted in the stats request's mailbox
  // once it fails, watched for 300 ms; and the header.
  async slotlessFreeing(options) {
    const [ended, header] = await drive(
      options,
      ['fasttree'],
      [
        {
          jobs: [
            { ...STATS, mode: 'cancel-sized' },
            { request: { [POISON]: {} }, rides: 0 },
            { ...STATS, reuse: 0, watchMs: 300 },
          ],
        },
        { header: { waitMs: 0 } },
      ],
      { coordinator: POISONED },
    );
    return { seen: ended.map((one) => seen(one, true)), header };
  },

  // A batch, a close posted after it, and a batch posted while the close
  // waits for the first; the header after; a request after.
  async close(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, header, [after]] = await drive(options, ['fasttree'], [
      {
        jobs: [
          { request: fasttreeBatch(1), payload: input },
          { request: { close: {} }, after: 0 },
          { request: fasttreeBatch(2), payload: input, after: 1 },
        ],
        threads: 3,
      },
      { header: { waitMs: 0 } },
      { jobs: [{ request: { init: {} } }] },
    ]);
    return { seen: ended.map((result) => seen(result)), header, after: seen(after) };
  },

  // A slow batch; a batch of another key held once sized, which has the
  // producer send the coordinator a message it does not know; and a close
  // posted after them, which waits for the slow batch: the host fails as the
  // close waits. Then the header, 200 ms after the slow batch has run.
  async closeFailed(options) {
    const input = await payload('fasttree', 'alignment');
    const { result, runs } = await timed([SLOW + 1], () => drive(options, ['fasttree'], [
      {
        jobs: [
          { request: slowBatch(1, TREE), payload: input },
          { request: fasttreeBatch(2, { ...TREE, seed: 2 }), payload: input, mode: 'hold', then: 'fail', after: 0 },
          { request: { close: {} }, after: 1 },
        ],
        threads: 3,
      },
      // A close answered again would have the header CLOSED by now.
      { wait: { ms: 200 } },
      { header: { waitMs: 0 } },
    ]));
    const [ended, , header] = result;
    return { seen: ended.map((one) => seen(one)), header, ran: !runs[0].missing };
  },

  // A batch on one key (its Worker started), a file put, then a batch on
  // that key and one on another (its Worker started after the put), each
  // reporting whether its instance holds the file without a copy.
  async sharedPut(options) {
    const input = await payload('fasttree', 'alignment');
    const other = { ...TREE, seed: 2 };
    const { result, runs } = await timed([1, SHARED_FILE, SHARED_FILE + 1], () =>
      drive(options, ['fasttree'], [
        { jobs: [{ request: fasttreeBatch(1), payload: input }] },
        { jobs: [put(SHARED_PATH, new Uint8Array(4096).fill(7).buffer)] },
        {
          jobs: [
            { request: fasttreeBatch(SHARED_FILE), payload: input },
            { request: fasttreeBatch(SHARED_FILE + 1, other), payload: input },
          ],
        },
      ]),
    );
    return { seen: result.map((step) => step.map((ended) => seen(ended))), runs };
  },

  // A batch whose instance Worker faults as it answers (the test loader
  // writes /tmp/fault.txt first), and a take of that file on the same key,
  // queued behind it.
  async takeAfterFault(options) {
    const input = await payload('fasttree', 'alignment');
    const { result, runs } = await timed([FAULT], () =>
      drive(options, ['fasttree'], [
        {
          jobs: [
            { request: fasttreeBatch(FAULT), payload: input },
            { ...take('/tmp/fault.txt', { tool: 'fasttree', config: TREE }), after: 0 },
          ],
          threads: 2,
        },
      ]),
    );
    const [[lost, taken]] = result;
    // The loader posts the run after writing the file.
    return { lost: seen(lost), taken: seen(taken), wrote: !runs[0].missing };
  },

  // With the coordinator that starts one Worker only (node): a batch whose
  // instance Worker faults as it answers, and a batch of its key queued
  // behind it, so that ending the Worker starts another, which throws. Then
  // the header.
  async spawnThrows(options) {
    const input = await payload('fasttree', 'alignment');
    const [ended, header] = await drive(
      options,
      ['fasttree'],
      [
        {
          jobs: [
            { request: fasttreeBatch(FAULT), payload: input },
            { request: fasttreeBatch(3), payload: input, after: 0 },
          ],
          threads: 2,
        },
        { header: { waitMs: 0 } },
      ],
      { coordinator: THROWING },
    );
    return { seen: ended.map((result) => seen(result)), header };
  },

  // The region grown after the host started, and a batch whose mailbox lies
  // past its size before.
  async grown(options) {
    const input = await payload('fasttree', 'alignment');
    const [growth, [done], expected] = await drive(options, ['fasttree'], [
      { grow: { bytes: 32 * 1024 * 1024 } },
      { jobs: [{ request: fasttreeBatch(6), payload: input }] },
      oracle('fasttree', fasttreeBatch(6), input),
    ]);
    return { growth, seen: seen(done, true), expected: fromOracle(expected) };
  },

  // A coordinator without Atomics.waitAsync (it waits in a timed
  // Atomics.wait, and yields): its heartbeat, and a batch.
  async fallback(options) {
    const input = await payload('fasttree', 'alignment');
    const [header, [done], expected] = await drive(
      options,
      ['fasttree'],
      [{ header: { waitMs: 500 } }, { jobs: [{ request: fasttreeBatch(8), payload: input }] }, oracle('fasttree', fasttreeBatch(8), input)],
      { coordinator: FALLBACK },
    );
    return { header, seen: seen(done), expected: fromOracle(expected) };
  },
};

// What startWorkerHost throws, in a producer Worker, for options it
// refuses.
export async function refusals() {
  const worker = startProducer('js');
  try {
    const message = { families: await families(['fasttree']) };
    if (!node) {
      message.coordinator = COORDINATOR.href;
    }
    const { results } = await worker.ask({ refusals: message });
    return results;
  } finally {
    await worker.terminate();
  }
}

export async function run(name, options = {}) {
  if (name === 'refusals') {
    return refusals();
  }
  const test = CASES[name];
  if (test === undefined) {
    throw new Error(`no case ${JSON.stringify(name)}`);
  }
  return test(options);
}
