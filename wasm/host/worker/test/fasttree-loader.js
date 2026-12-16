// The fasttree module's loader, wrapped for the Worker-host tests. An
// instance it starts answers every request as the module does, except:
//   - it traps (its gb_call throws a WebAssembly.RuntimeError, as an
//     `unreachable` does) on a batch whose batch_id is TRAP, and on the
//     fingerprint of a config whose seed is TRAP, and on every call after,
//     as an instance that trapped is unusable;
//   - it holds a batch whose batch_id is SLOW or up to 255 above it for
//     SLOW_MS before the module runs it;
//   - on a batch whose batch_id is FAULT, it writes FAULT_FILE, then throws
//     in a microtask as the call returns: an uncaught exception in its
//     Worker, before the Worker answers the call;
//   - on a batch whose batch_id is FAULT_LATER, it throws 100 ms after the
//     call returns, in a timer: an uncaught exception in its Worker once the
//     call is answered;
//   - on a batch whose batch_id is EXIT, under node, its Worker exits (code
//     7) within the call;
//   - on a batch whose batch_id is DEAD, its reply is replaced by one saying
//     the instance is dead, as the module's is after a panic in a tool's
//     streaming context;
//   - freeing the reply of a batch whose batch_id is FREE_FAILS traps;
//   - freeing the reply of a batch whose batch_id is SLOW_FREE (SLOW + 255,
//     so it also runs as SLOW does) holds 2 * SLOW_MS first;
//   - it has no room for a block of NO_ROOM bytes (gb_alloc gives 0);
//   - on a batch whose batch_id is SHARED_FILE or one above it, its report
//     (below) says whether the file at SHARED_PATH is held without a copy:
//     MEMFS's contents a view of all of a shared buffer of the file's size
//     (the host's copy: not the instance's memory, nor the region);
//   - it posts each batch it runs, {batch_id, instance, start, end} (a name
//     for the instance; ms since the epoch), on the BroadcastChannel EVENTS,
//     for a test to see when and where it ran.
// A host given it as the fasttree family's loader then has an instance that
// fails as a module and a Worker fail, and batches whose runs can be timed.
// It loads the real loader from the build's directory: GB_DIST under node,
// /dist/ in a browser (test/both.mjs serves it there).

'use strict';

(() => {
  const TRAP = 0xdead;
  const SLOW = 0x5100;
  const SLOW_MS = 1000;
  const FAULT = 0xfa17;
  const FAULT_LATER = 0xfa18;
  const FAULT_FILE = '/tmp/fault.txt';
  const EXIT = 0xe417;
  const DEAD = 0xd1ed;
  const FREE_FAILS = 0xf4ee;
  const SLOW_FREE = SLOW + 255;
  const SHARED_FILE = 0x5f11e;
  const SHARED_PATH = '/work/shared.bin';
  const NO_ROOM = 54321;
  const EVENTS = 'gpl-boundary-test-events';
  const node = typeof importScripts !== 'function';
  const real = node
    ? require(require('node:path').join(process.env.GB_DIST, 'fasttree', 'gpl-boundary.js'))
    : (importScripts('/dist/fasttree/gpl-boundary.js'), self.createGplBoundary);
  const now = () => performance.timeOrigin + performance.now();
  const encoder = new TextEncoder();

  let events = null;
  function report(event) {
    if (events === null) {
      events = new BroadcastChannel(EVENTS);
      // Under node, an open channel would keep the thread alive.
      events.unref?.();
    }
    events.postMessage(event);
  }

  function hold(ms) {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
  }

  function createGplBoundary(moduleArg = {}) {
    const started = real(moduleArg);
    // The module starts within the call: its exports are on moduleArg.
    const call = moduleArg._gb_call;
    if (typeof call !== 'function') {
      return started;
    }
    const instance = Math.random().toString(36).slice(2, 10);
    const { _gb_alloc: alloc, _gb_reply_json: json, _gb_reply_json_len: jsonLength, _gb_reply_free: free } = moduleArg;
    // Replies replaced (handle → the replacement's block and length), and
    // replies whose free traps.
    const replaced = new Map();
    const unfreeable = new Set();
    const slowFrees = new Set();
    let trapped = false;
    moduleArg._gb_alloc = (size) => (size === NO_ROOM ? 0 : alloc(size));
    moduleArg._gb_reply_json = (handle) => replaced.get(handle)?.at ?? json(handle);
    moduleArg._gb_reply_json_len = (handle) => replaced.get(handle)?.length ?? jsonLength(handle);
    moduleArg._gb_reply_free = (handle) => {
      if (unfreeable.has(handle)) {
        throw new WebAssembly.RuntimeError('unreachable (the reply cannot be freed)');
      }
      if (slowFrees.delete(handle)) {
        hold(2 * SLOW_MS);
      }
      return free(handle);
    };
    moduleArg._gb_call = (request, length, ...rest) => {
      if (trapped) {
        throw new WebAssembly.RuntimeError('unreachable (the instance trapped before)');
      }
      const text = new TextDecoder().decode(new Uint8Array(moduleArg.wasmMemory.buffer, request, length));
      let asked = null;
      try {
        asked = JSON.parse(text);
      } catch {
        // Not JSON: the module answers it.
      }
      if (asked?.batch?.batch_id === TRAP || asked?.fingerprint?.config?.seed === TRAP) {
        trapped = true;
        throw new WebAssembly.RuntimeError('unreachable');
      }
      if (asked?.batch === undefined) {
        return call(request, length, ...rest);
      }
      const id = asked.batch.batch_id;
      const start = now();
      if (Number.isInteger(id) && id >= SLOW && id < SLOW + 256) {
        hold(SLOW_MS);
      }
      if (id === EXIT && node) {
        process.exit(7);
      }
      const reply = call(request, length, ...rest);
      if (id === FAULT) {
        moduleArg.FS.writeFile(FAULT_FILE, 'written before the fault');
        queueMicrotask(() => {
          throw new Error('a fault in the instance Worker');
        });
      } else if (id === FAULT_LATER) {
        setTimeout(() => {
          throw new Error('a later fault in the instance Worker');
        }, 100);
      } else if (id === DEAD) {
        const bytes = encoder.encode(JSON.stringify({ success: false, error: 'a panic in the streaming context', dead: true }));
        const at = alloc(bytes.length);
        new Uint8Array(moduleArg.wasmMemory.buffer, at, bytes.length).set(bytes);
        replaced.set(reply, { at, length: bytes.length });
      } else if (id === FREE_FAILS) {
        unfreeable.add(reply);
      } else if (id === SLOW_FREE) {
        slowFrees.add(reply);
      }
      const event = { batch_id: id ?? null, instance, start, end: now() };
      if (id === SHARED_FILE || id === SHARED_FILE + 1) {
        const found = moduleArg.FS.analyzePath(SHARED_PATH);
        const buffer = found.exists ? found.object.contents?.buffer : undefined;
        const contents = found.exists ? found.object.contents : null;
        event.shared =
          buffer instanceof SharedArrayBuffer &&
          buffer !== moduleArg.wasmMemory.buffer &&
          buffer.byteLength === contents.length &&
          contents.byteOffset === 0;
      }
      report(event);
      return reply;
    };
    return started;
  }

  if (node) {
    module.exports = createGplBoundary;
  } else {
    self.createGplBoundary = createGplBoundary;
  }
})();
