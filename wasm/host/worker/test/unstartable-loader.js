// The fasttree test loader (fasttree-loader.js) whose every start in an
// instance Worker fails (a pre-run step throws, after the module compiled);
// in any other thread it starts as that loader's do. A host given it as the
// fasttree family's loader starts (its coordinator's instances start), and
// every instance Worker it starts does not.

'use strict';

(() => {
  const node = typeof importScripts !== 'function';
  const loader = node
    ? require('./fasttree-loader.js')
    : (importScripts('/wasm/host/worker/test/fasttree-loader.js'), self.createGplBoundary);
  // An instance Worker is named its loader where it is started: by its
  // workerData under node, and it runs instance-worker.js in a browser.
  const inInstanceWorker = node
    ? require('node:worker_threads').workerData?.loader !== undefined
    : self.location.pathname.endsWith('/instance-worker.js');

  function createGplBoundary(moduleArg = {}) {
    if (inInstanceWorker) {
      moduleArg.preRun = [
        () => {
          throw new Error('this test loader fails every start in an instance Worker');
        },
      ];
    }
    return loader(moduleArg);
  }

  if (node) {
    module.exports = createGplBoundary;
  } else {
    self.createGplBoundary = createGplBoundary;
  }
})();
