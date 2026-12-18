// A probe Worker (probes.mjs starts it, and it starts more of itself): a
// classic script, run as a browser Worker or a node worker_threads Worker.
// Each message names a role, which runs and posts its result (or
// {error}); a role that answers nothing returns undefined.

'use strict';

const node = typeof importScripts !== 'function';
const threads = node ? require('node:worker_threads') : null;

function post(message) {
  if (node) {
    threads.parentPort.postMessage(message);
  } else {
    self.postMessage(message);
  }
}

// Another probe Worker, started from this one, and referenced until this
// one ends.
const started = [];
function start() {
  const worker = node ? new threads.Worker(__filename) : new Worker(self.location.href);
  started.push(worker);
  return worker;
}

// The next message `worker` posts.
function reply(worker) {
  return new Promise((resolve) => {
    if (node) {
      worker.once('message', resolve);
    } else {
      worker.addEventListener('message', (event) => resolve(event.data), { once: true });
    }
  });
}

const now = () => performance.timeOrigin + performance.now();

// A turn of the event loop, in which messages posted to this Worker are
// handled. A message to itself is not one under node: a port's queue is
// drained in one go, and the loop's next message joins the queue being
// drained, so the parent's messages wait.
function turn() {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

// Block this thread for `ms`.
function sleep(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function summary(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (q) => Math.round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] * 100) / 100;
  return sorted.length === 0
    ? { count: 0 }
    : { count: sorted.length, median: at(0.5), p95: at(0.95), max: at(1) };
}

// The latencies of the messages `ping` took (consume clears them).
const pings = [];

// The module instance `load` made, and the shared memory it was posted.
const loaded = { module: null, region: null };

function instance() {
  if (loaded.module === null) {
    throw new Error('no module loaded');
  }
  return loaded.module;
}

// Run `body`, counting the typed-array copies (set, slice) it makes.
function copiesDuring(body) {
  const proto = Object.getPrototypeOf(Uint8Array.prototype);
  const { set, slice } = proto;
  let copies = 0;
  proto.set = function (...args) {
    copies += 1;
    return set.apply(this, args);
  };
  proto.slice = function (...args) {
    copies += 1;
    return slice.apply(this, args);
  };
  try {
    body();
  } finally {
    proto.set = set;
    proto.slice = slice;
  }
  return copies;
}

// The probes call the module's exports directly (write, and the calls
// below), not through wasm/host/instance.js: they probe what a host rests
// on, and assert nothing about how the hosts call a module.

// A new block of the instance holding `bytes`, or 0 for none.
function write(module, bytes) {
  if (bytes.length === 0) {
    return 0;
  }
  const block = module._gb_alloc(bytes.length) >>> 0;
  if (block === 0) {
    throw new Error(`gb_alloc(${bytes.length}) returned null`);
  }
  new Uint8Array(module.wasmMemory.buffer).set(bytes, block);
  return block;
}

// Send `request` with `payload` and return the reply, its outputs' bytes
// copied out (wasm/ABI.md).
function call(module, request, payload) {
  const json = new TextEncoder().encode(JSON.stringify(request));
  const requestBlock = write(module, json);
  const payloadBlock = write(module, payload);
  const reply = module._gb_call(requestBlock, json.length, payloadBlock, payload.length) >>> 0;
  module._gb_dealloc(requestBlock, json.length);
  const at = module._gb_reply_json(reply) >>> 0;
  const length = module._gb_reply_json_len(reply) >>> 0;
  const memory = new Uint8Array(module.wasmMemory.buffer);
  const parsed = JSON.parse(new TextDecoder().decode(memory.slice(at, at + length)));
  for (const output of parsed.outputs ?? []) {
    output.bytes = memory.slice(output.ptr, output.ptr + output.size);
  }
  module._gb_reply_free(reply);
  return parsed;
}

const ROLES = {
  isolated() {
    return { isolated: self.crossOriginIsolated };
  },

  ready() {
    return { ready: true };
  },

  // Start a Worker (after its answer to a message, with `ready`), have it
  // start `leaves` more, and block until they have all counted: word 0 is
  // the flag the last sets, word 1 the count.
  async block({ sab, ready, leaves, timeoutMs, laterMs }) {
    const words = new Int32Array(sab);
    const child = start();
    if (ready) {
      child.postMessage({ role: 'ready' });
      await reply(child);
    }
    child.postMessage({ role: 'leaves', sab, leaves });
    const wait = Atomics.wait(words, 0, 0, timeoutMs);
    const blocked = { wait, leaves: Atomics.load(words, 1) };
    if (wait === 'ok') {
      return { blocked };
    }
    // Then with the event loop turning.
    const later = await Atomics.waitAsync(words, 0, 0, laterMs).value;
    return { blocked, later: { wait: later, leaves: Atomics.load(words, 1) } };
  },

  leaves({ sab, leaves }) {
    for (let i = 0; i < leaves; i++) {
      start().postMessage({ role: 'leaf', sab, leaves });
    }
  },

  waitAsync() {
    return { waitAsync: typeof Atomics.waitAsync };
  },

  ping({ sent }) {
    pings.push(now() - sent);
  },

  // Take the notifications of word 0 (the newest index; its time is the
  // float at that index after the first 8 bytes) until the last, as the
  // coordinator would: `waitAsync`, or a wait of at most `sliceMs` and then
  // a turn of the event loop. Word 1 tells the notifier it has started.
  async consume({ sab, count, sliceMs, mode }) {
    const words = new Int32Array(sab, 0, 2);
    const times = new Float64Array(sab, 8, count + 1);
    const notifications = [];
    pings.length = 0;
    let seen = 0;
    let rounds = 0;
    Atomics.store(words, 1, 1);
    Atomics.notify(words, 1);
    while (seen < count) {
      if (mode === 'waitAsync') {
        const { async, value } = Atomics.waitAsync(words, 0, seen, sliceMs);
        if (async) {
          await value;
        }
      } else {
        Atomics.wait(words, 0, seen, sliceMs);
        await turn();
      }
      const head = Atomics.load(words, 0);
      if (head !== seen) {
        notifications.push(now() - times[head]);
        seen = head;
      }
      rounds += 1;
    }
    return { last: seen, notifications: summary(notifications), messages: summary(pings), turns: rounds };
  },

  // Set word 0 to 1, 2, ... `count`, 2 to 14 ms apart, once the consumer
  // has started.
  notify({ sab, count }) {
    const words = new Int32Array(sab, 0, 2);
    const times = new Float64Array(sab, 8, count + 1);
    Atomics.wait(words, 1, 0, 10_000);
    for (let i = 1; i <= count; i++) {
      sleep(2 + ((i * 7) % 13));
      times[i] = now();
      Atomics.store(words, 0, i);
      Atomics.notify(words, 0);
    }
    return { sent: count };
  },

  // Wait (`kind`: waitAsync, or wait) on word 0 of a view of `memory` as
  // it is now; it answers once armed (a blocking wait, just before), then
  // with the wait's result, the view's size and the memory's.
  async waitOn({ memory, kind, timeoutMs }) {
    const words = new Int32Array(memory.buffer);
    let wait;
    if (kind === 'waitAsync') {
      const { async, value } = Atomics.waitAsync(words, 0, 0, timeoutMs);
      post({ armed: async });
      wait = async ? await value : value;
    } else {
      post({ armed: true });
      wait = Atomics.wait(words, 0, 0, timeoutMs);
    }
    return { wait, viewed: words.byteLength, byteLength: memory.buffer.byteLength };
  },

  // Instantiate the module (its loader at `loader`, its bytes `wasm`): it
  // starts within the factory call (a build with synchronous compilation).
  load({ loader, wasm, region }) {
    const factory = node
      ? require(require('node:url').fileURLToPath(loader))
      : (importScripts(loader), self.createGplBoundary);
    const module = { wasmBinary: wasm };
    Promise.resolve(factory(module)).catch(() => {});
    if (typeof module._gb_call !== 'function') {
      throw new Error('the module did not start');
    }
    loaded.module = module;
    loaded.region = region ?? null;
    return { shared: !(module.wasmMemory.buffer instanceof ArrayBuffer) };
  },

  // Copy `length` bytes at `from` in the region into a new block of the
  // instance, then from the block to `to` in the region.
  copy({ from, length, to }) {
    const module = instance();
    const block = module._gb_alloc(length) >>> 0;
    if (block === 0) {
      throw new Error(`gb_alloc(${length}) returned null`);
    }
    const { region } = loaded;
    const sets = copiesDuring(() => {
      new Uint8Array(module.wasmMemory.buffer).set(new Uint8Array(region.buffer, from, length), block);
      new Uint8Array(region.buffer, to, length).set(new Uint8Array(module.wasmMemory.buffer, block, length));
    });
    module._gb_dealloc(block, length);
    return { sets };
  },

  // A batch: `request` is its {tool, config, batch_id}.
  batch({ request, payload }) {
    return { reply: call(instance(), { batch: request }, new Uint8Array(payload)) };
  },

  // The files at `paths`, copied out of the instance.
  take({ paths }) {
    const { FS } = instance();
    return { taken: paths.map((file) => FS.readFile(file)) };
  },

  // Put `bytes` at `path`: copied into the instance's file system, or, with
  // `own`, kept as they are (canOwn) and read-only. Answers whether the
  // file's contents are `bytes` themselves.
  put({ path, bytes, own }) {
    const { FS } = instance();
    FS.mkdirTree(path.slice(0, path.lastIndexOf('/')));
    FS.writeFile(path, bytes, own ? { canOwn: true, mode: 0o444 } : {});
    return { owned: FS.lookupPath(path).node.contents?.buffer === bytes.buffer };
  },

  // Count up word 0 every few ms; with `nest`, have a Worker this one
  // starts do it.
  count({ sab, nest }) {
    if (nest) {
      start().postMessage({ role: 'count', sab, nest: false });
    } else {
      const words = new Int32Array(sab);
      setInterval(() => Atomics.add(words, 0, 1), 5);
    }
  },

  leaf({ sab, leaves }) {
    const words = new Int32Array(sab);
    if (Atomics.add(words, 1, 1) + 1 === leaves) {
      Atomics.store(words, 0, 1);
      Atomics.notify(words, 0);
    }
  },
};

async function handle(message) {
  try {
    const role = ROLES[message.role];
    if (role === undefined) {
      throw new Error(`no role ${JSON.stringify(message.role)}`);
    }
    const result = await role(message);
    if (result !== undefined) {
      post(result);
    }
  } catch (error) {
    post({ error: error?.stack ?? String(error) });
  }
}

if (node) {
  threads.parentPort.on('message', handle);
} else {
  self.onmessage = (event) => handle(event.data);
}
