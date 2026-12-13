// The fasttree module's loader, wrapped for the Worker-host tests: an
// instance it starts traps (its gb_call throws a WebAssembly.RuntimeError, as
// an `unreachable` does) on a batch whose batch_id is TRAP_BATCH_ID, and
// answers every other request as the module does. A host given it as the
// fasttree family's loader then has an instance that fails as a module
// fails. It loads the real loader from the build's directory: GB_DIST under
// node, /dist/ in a browser (test/both.mjs serves it there).

'use strict';

(() => {
  const TRAP_BATCH_ID = 0xdead;
  const node = typeof importScripts !== 'function';
  const real = node
    ? require(require('node:path').join(process.env.GB_DIST, 'fasttree', 'gpl-boundary.js'))
    : (importScripts('/dist/fasttree/gpl-boundary.js'), self.createGplBoundary);

  function createGplBoundary(moduleArg = {}) {
    const started = real(moduleArg);
    // The module starts within the call: its exports are on moduleArg.
    const call = moduleArg._gb_call;
    if (typeof call === 'function') {
      moduleArg._gb_call = (request, length, ...rest) => {
        const text = new TextDecoder().decode(new Uint8Array(moduleArg.wasmMemory.buffer, request, length));
        let batchId;
        try {
          batchId = JSON.parse(text).batch?.batch_id;
        } catch {
          batchId = undefined;
        }
        if (batchId === TRAP_BATCH_ID) {
          throw new WebAssembly.RuntimeError('unreachable');
        }
        return call(request, length, ...rest);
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
