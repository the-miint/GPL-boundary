// The loader of the bowtie2 module built with threads, wrapped for the
// Worker-host tests: the pool of Workers its instance loads for pthreads is
// one short of the size the host asks for, so a run that starts as many
// threads as its fingerprint says finds the pool too small. The build
// refuses a thread past its pool (PTHREAD_POOL_SIZE_STRICT=2), which the run
// must answer rather than hang on. A browser's only: under node emscripten
// starts a Worker for each new thread and ignores the pool's limits. Each
// pthread runs this script (the instance Worker's URL names it) and only
// loads the build's loader, from /dist/ (test/both.mjs serves it there).

'use strict';

(() => {
  const VARIANT = 'bowtie2-threads';
  importScripts(`/dist/${VARIANT}/gpl-boundary.js`);
  if (self.name === 'em-pthread') {
    return;
  }
  const real = self.createGplBoundary;
  self.createGplBoundary = (moduleArg = {}) => {
    moduleArg.gbPoolSize = Math.max(0, (moduleArg.gbPoolSize ?? 0) - 1);
    return real(moduleArg);
  };
})();
