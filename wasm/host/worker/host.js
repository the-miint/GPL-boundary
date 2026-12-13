// The Worker host: runs gpl-boundary's tools in Workers of its own, for
// producers that post requests through mailboxes in shared memory and block
// until they are answered. `startWorkerHost` writes the header and starts
// the coordinator (coordinator.js), which starts an instance Worker
// (instance-worker.js) for each routing key. PROTOCOL.md specifies it.
//
// A plain script: under CommonJS it is the module's exports, and it requires
// ../instance.js; otherwise it sets globalThis.GplBoundaryWorkerHost, and
// ../instance.js must have been loaded before it. The coordinator loads it
// for the layout.

(function (root, define) {
  const commonjs = typeof module === 'object' && module !== null && module.exports;
  const shared = commonjs ? require('../instance.js') : root.GplBoundaryInstance;
  if (shared === undefined) {
    throw new Error('gpl-boundary Worker host: load wasm/host/instance.js first (it sets GplBoundaryInstance)');
  }
  const api = define(shared, commonjs);
  if (commonjs) {
    module.exports = api;
  } else {
    root.GplBoundaryWorkerHost = api;
  }
})(globalThis, (shared, commonjs) => {
  'use strict';

  const { onlyKeys, wasmBuffer } = shared;

  // PROTOCOL.md, "Versions".
  const HOST_VERSION = 1;

  // PROTOCOL.md's tables: byte offsets of the header's and a mailbox's
  // fields, the states, and the failure codes.
  const LAYOUT = Object.freeze({
    HEADER_SIZE: 64,
    MAGIC: 0x48574247,
    HEADER: Object.freeze({ magic: 0, version: 4, state: 8, heartbeat: 12, head: 16, failure: 20 }),
    HOST: Object.freeze({ STARTING: 0, READY: 1, FAILED: 2, CLOSED: 3 }),
    // The header's `failure`.
    HOST_FAILURE: Object.freeze({ START: 1, EXCEPTION: 2, LIST: 3, ENDED: 4 }),
    // `head` once the host has failed or closed.
    HEAD_CLOSED: 1,
    MAILBOX_SIZE: 128,
    MAILBOX_ALIGN: 64,
    MAILBOX: Object.freeze({
      state: 0,
      next: 4,
      request: 8,
      requestLength: 12,
      payload: 16,
      payloadLength: 20,
      replyLength: 24,
      outputCount: 28,
      failure: 32,
      reply: 36,
      outputs: 40,
    }),
    MAX_OUTPUTS: 8,
    STATE: Object.freeze({ FREE: 0, POSTED: 1, SIZED: 2, BUFFERED: 3, DONE: 4, FAILED: 5, CANCELLED: 6 }),
    // A mailbox's `failure`.
    FAILURE: Object.freeze({ REGION: 1, HOST: 2, CLOSED: 3, CANCELLED: 4, OUTPUTS: 5, INSTANCE: 6 }),
    // How often the coordinator counts the heartbeat up, at least.
    HEARTBEAT_MS: 100,
  });

  // A memory the host creates when the producer names none: one page, which
  // can grow to 4 GiB.
  const PAGES = { initial: 1, maximum: 65536 };

  const node = commonjs && typeof process === 'object' && typeof process.versions?.node === 'string';

  // `location` resolved as a script's or a file's: against the caller's
  // location in a browser, the working directory under node.
  function resolve(what, location) {
    if (typeof location !== 'string' || location === '') {
      throw new TypeError(`${what}: a URL (a path under node)`);
    }
    if (node) {
      return require('node:path').resolve(location);
    }
    return new URL(location, globalThis.location?.href).href;
  }

  function isSharedMemory(memory) {
    return (
      memory instanceof WebAssembly.Memory &&
      typeof SharedArrayBuffer === 'function' &&
      memory.buffer instanceof SharedArrayBuffer
    );
  }

  // The families, as the coordinator gets them: each loader resolved, and
  // each module's bytes (an ArrayBuffer) or its URL resolved.
  function familyEntries(families) {
    if (typeof families !== 'object' || families === null || Object.keys(families).length === 0) {
      throw new TypeError('families: an object naming each family module, {<name>: {loader, wasm}}');
    }
    const entries = {};
    for (const [family, entry] of Object.entries(families)) {
      if (typeof entry !== 'object' || entry === null) {
        throw new TypeError(`family ${family}: {loader, wasm}`);
      }
      onlyKeys(`family ${family}`, entry, ['loader', 'wasm']);
      const loader = resolve(`family ${family}: loader`, entry.loader);
      const wasm = typeof entry.wasm === 'string' ? resolve(`family ${family}: wasm`, entry.wasm) : wasmBuffer(family, entry.wasm);
      entries[family] = { loader, wasm };
    }
    return entries;
  }

  // The region: the producer's {memory, base}, or a new memory with the
  // header at 0.
  function regionOf(region) {
    if (region === undefined) {
      return { memory: new WebAssembly.Memory({ ...PAGES, shared: true }), base: 0 };
    }
    if (typeof region !== 'object' || region === null) {
      throw new TypeError('region: {memory, base}');
    }
    onlyKeys('region', region, ['memory', 'base']);
    const { memory, base } = region;
    if (!isSharedMemory(memory)) {
      throw new TypeError('region: memory: a shared WebAssembly.Memory');
    }
    if (!Number.isSafeInteger(base) || base < 0 || base % LAYOUT.MAILBOX_ALIGN !== 0) {
      throw new TypeError(`region: base: a multiple of ${LAYOUT.MAILBOX_ALIGN}, at least 0 (got ${base})`);
    }
    if (base + LAYOUT.HEADER_SIZE > memory.buffer.byteLength) {
      throw new TypeError(`region: base: the header's ${LAYOUT.HEADER_SIZE} bytes at ${base} are past the memory's end`);
    }
    return { memory, base };
  }

  // Write the header: STARTING, and no mailbox posted.
  function writeHeader(memory, base) {
    const words = new Int32Array(memory.buffer, base, LAYOUT.HEADER_SIZE / 4);
    for (let i = 0; i < words.length; i++) {
      Atomics.store(words, i, 0);
    }
    Atomics.store(words, LAYOUT.HEADER.magic / 4, LAYOUT.MAGIC);
    Atomics.store(words, LAYOUT.HEADER.version / 4, HOST_VERSION);
    Atomics.store(words, LAYOUT.HEADER.state / 4, LAYOUT.HOST.STARTING);
  }

  // Fail the host from outside the coordinator once nothing of it runs (it
  // did not start, or it ended, its instance Workers with it): `failure` 4,
  // and every mailbox posted is the producer's again. A coordinator that
  // fails while it runs sets its own failure.
  function failFromOutside(memory, base) {
    const words = new Int32Array(memory.buffer, base, LAYOUT.HEADER_SIZE / 4);
    const state = LAYOUT.HEADER.state / 4;
    for (const from of [LAYOUT.HOST.STARTING, LAYOUT.HOST.READY]) {
      if (Atomics.load(words, state) !== from) {
        continue;
      }
      Atomics.store(words, LAYOUT.HEADER.failure / 4, LAYOUT.HOST_FAILURE.ENDED);
      if (Atomics.compareExchange(words, state, from, LAYOUT.HOST.FAILED) === from) {
        Atomics.exchange(words, LAYOUT.HEADER.head / 4, LAYOUT.HEAD_CLOSED);
        Atomics.notify(words, state);
        return;
      }
    }
  }

  // Start the coordinator, and fail the host once it has ended: under node
  // at its `exit` (its nested Workers are stopped by then), in a browser at
  // its `error`, which a coordinator that handles its own exceptions fires
  // only when its script did not load (before it was READY).
  function startCoordinator(script, fail) {
    if (node) {
      const { Worker } = require('node:worker_threads');
      const worker = new Worker(script);
      worker.on('error', (error) => globalThis.console?.error(`gpl-boundary Worker host: the coordinator: ${error}`));
      worker.on('exit', fail);
      return worker;
    }
    const worker = new Worker(script);
    worker.addEventListener('error', fail);
    return worker;
  }

  // The pool's options (PROTOCOL.md, "The pool"), their defaults filled in.
  function poolOptions({ maxInstances = 4, idleMs = 300000 }) {
    if (!Number.isInteger(maxInstances) || maxInstances < 1) {
      throw new TypeError(`maxInstances: an integer of at least 1 (got ${maxInstances})`);
    }
    if (typeof idleMs !== 'number' || Number.isNaN(idleMs) || idleMs < 0) {
      throw new TypeError(`idleMs: a number of milliseconds, at least 0, or Infinity (got ${idleMs})`);
    }
    return { maxInstances, idleMs };
  }

  // Start a Worker host (PROTOCOL.md, "Starting"): {memory, base, worker}.
  function startWorkerHost(options) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('options: {families, coordinator, region, maxInstances, idleMs}');
    }
    onlyKeys('options', options, ['families', 'coordinator', 'region', 'maxInstances', 'idleMs']);
    const families = familyEntries(options.families);
    let { coordinator } = options;
    if (coordinator === undefined && node) {
      coordinator = require('node:path').join(__dirname, 'coordinator.js');
    }
    const script = resolve('coordinator', coordinator);
    const { memory, base } = regionOf(options.region);
    const { maxInstances, idleMs } = poolOptions(options);
    writeHeader(memory, base);
    const fail = () => failFromOutside(memory, base);
    let worker;
    try {
      worker = startCoordinator(script, fail);
    } catch (error) {
      fail();
      throw error;
    }
    worker.postMessage({ start: { families, memory, base, maxInstances, idleMs } });
    return { memory, base, worker };
  }

  return { HOST_VERSION, LAYOUT, startWorkerHost };
});
