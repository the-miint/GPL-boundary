// The fasttree module's loader, wrapped for the Worker-host tests: an
// instance it starts traps (its gb_call throws a WebAssembly.RuntimeError, as
// an `unreachable` does) on a batch whose batch_id is TRAP, and on the
// fingerprint of a config whose seed is TRAP, and on every call after, as an
// instance that trapped is unusable; it answers every other request as the
// module does. A host given it as the fasttree family's loader then has an
// instance that fails as a module fails. It loads the real loader from the build's directory: GB_DIST under
// node, /dist/ in a browser (test/both.mjs serves it there).

'use strict';

(() => {
  const TRAP = 0xdead;
  const node = typeof importScripts !== 'function';
  const real = node
    ? require(require('node:path').join(process.env.GB_DIST, 'fasttree', 'gpl-boundary.js'))
    : (importScripts('/dist/fasttree/gpl-boundary.js'), self.createGplBoundary);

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
