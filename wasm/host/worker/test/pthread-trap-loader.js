// The loader of the bowtie2 module built with threads, wrapped for the
// Worker-host tests: on a batch whose batch_id is PTHREAD_TRAP, each thread
// the batch starts traps as it starts (its entry point throws a
// WebAssembly.RuntimeError, as an `unreachable` does), and emscripten
// handles it as a pthread's trap: the instance's call throws, and the
// pthread's error reaches the instance Worker after. Every other request is
// the module's.
//
// Before such a call the instance posts each of its pool's Workers a
// message that arms it; a Worker takes its messages in order, so a pthread
// the call starts is armed when it starts. Each pthread runs this script: in
// a browser by the instance Worker's URL, which names it; under node the
// instance's pthread Workers are started with it in place of the build's
// loader. It loads the build's loader from the build's directory: GB_DIST
// under node, /dist/ in a browser (test/both.mjs serves it there).

'use strict';

(() => {
  const PTHREAD_TRAP = 0x7ead;
  const ARM = 'gplBoundaryTestArm';
  const VARIANT = 'bowtie2-threads';
  const node = typeof importScripts !== 'function';
  const threads = node ? require('node:worker_threads') : null;
  const pthread = node ? threads.workerData === 'em-pthread' : self.name === 'em-pthread';

  if (pthread) {
    // Once armed, the next function the runtime looks up in the table, the
    // thread's entry point, traps.
    let armed = false;
    const arm = (data) => {
      if (data?.[ARM] === true) {
        armed = true;
      }
    };
    if (node) {
      threads.parentPort.on('message', arm);
    } else {
      self.addEventListener('message', (event) => arm(event.data));
    }
    const get = WebAssembly.Table.prototype.get;
    WebAssembly.Table.prototype.get = function lookUp(index) {
      if (armed) {
        return () => {
          throw new WebAssembly.RuntimeError('unreachable (a trap on a pthread)');
        };
      }
      return get.call(this, index);
    };
  }

  // The build's loader starts a pthread itself.
  const real = node
    ? require(require('node:path').join(process.env.GB_DIST, VARIANT, 'gpl-boundary.js'))
    : (importScripts(`/dist/${VARIANT}/gpl-boundary.js`), self.createGplBoundary);
  if (pthread) {
    return;
  }

  // The pool's Workers, as the loader starts them. Under node the factory
  // sets the global Worker to worker_threads' as it starts: that assignment
  // is ignored, so the loader starts them with this one.
  const pool = [];
  const Base = node ? threads.Worker : globalThis.Worker;
  const Tracked = class extends Base {
    constructor(script, options) {
      const forPthread = options?.name === 'em-pthread';
      super(forPthread && node ? __filename : script, options);
      if (forPthread) {
        pool.push(this);
      }
    }
  };
  Object.defineProperty(globalThis, 'Worker', { get: () => Tracked, set: () => {}, configurable: true });

  function createGplBoundary(moduleArg = {}) {
    const started = real(moduleArg);
    // The module starts within the call: its exports are on moduleArg.
    const call = moduleArg._gb_call;
    if (typeof call !== 'function') {
      return started;
    }
    moduleArg._gb_call = (request, length, ...rest) => {
      // Copied out first: a browser decodes no view of shared memory.
      const bytes = new Uint8Array(moduleArg.wasmMemory.buffer, request, length).slice();
      let asked = null;
      try {
        asked = JSON.parse(new TextDecoder().decode(bytes));
      } catch {
        // Not JSON: the module answers it.
      }
      if (asked?.batch?.batch_id === PTHREAD_TRAP) {
        for (const worker of pool) {
          worker.postMessage({ [ARM]: true });
        }
      }
      return call(request, length, ...rest);
    };
    return started;
  }

  if (node) {
    module.exports = createGplBoundary;
  } else {
    self.createGplBoundary = createGplBoundary;
  }
})();
