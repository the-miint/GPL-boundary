// The fasttree module's loader, wrapped for the Worker-host tests. An
// instance it starts:
//   - traps (its gb_call throws a WebAssembly.RuntimeError, as an
//     `unreachable` does) on a batch whose batch_id is TRAP, and on the
//     fingerprint of a config whose seed is TRAP, and on every call after,
//     as an instance that trapped is unusable;
//   - holds a batch whose batch_id is SLOW or up to 255 above it for SLOW_MS
//     before the module runs it;
//   - posts each batch it runs, {batch_id, start, end} (ms since the epoch),
//     on the BroadcastChannel EVENTS, for a test to see when it ran;
// and answers every request as the module does. A host given it as the
// fasttree family's loader then has an instance that fails as a module
// fails, and batches whose runs can be timed. It loads the real loader from
// the build's directory: GB_DIST under node, /dist/ in a browser
// (test/both.mjs serves it there).

'use strict';

(() => {
  const TRAP = 0xdead;
  const SLOW = 0x5100;
  const SLOW_MS = 1000;
  const EVENTS = 'gpl-boundary-test-events';
  const node = typeof importScripts !== 'function';
  const real = node
    ? require(require('node:path').join(process.env.GB_DIST, 'fasttree', 'gpl-boundary.js'))
    : (importScripts('/dist/fasttree/gpl-boundary.js'), self.createGplBoundary);
  const now = () => performance.timeOrigin + performance.now();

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
    let trapped = false;
    if (typeof call === 'function') {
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
        const reply = call(request, length, ...rest);
        report({ batch_id: id ?? null, start, end: now() });
        return reply;
      };
    }
    return started;
  }

  if (node) {
    module.exports = createGplBoundary;
  } else {
    self.createGplBoundary = createGplBoundary;
  }
})();
