// The instance Worker (instance-worker.js), in node and in Chrome: the
// module built with threads, loaded in a Worker with a pool of thread
// Workers sized by its host. Run by scripts/check-wasm-hosts.sh with
// GB_DIST, GB_FAMILIES, GB_THREADS_VARIANT and CHROME set (test/both.mjs).

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { families, inNodeAndChrome, modules, threadsVariant } from './test/both.mjs';
import * as instances from './test/instances.mjs';

const BOTH = ['node', 'chrome'];

const CHECKS = [
  // An instance that no longer holds the host's files runs nothing more
  // (the host runs its key's requests on a new one), but gives up what it
  // holds.
  {
    name: 'diverged',
    title: 'an instance Worker whose put fails refuses every call and take after it',
    where: BOTH,
    skip: modules || (!families.includes('fasttree') && 'no fasttree module'),
    options: { variant: 'fasttree' },
    check([first, failed, call, take, give, free]) {
      assert.deepEqual(first, { put: '/a/b' });
      assert.match(failed.diverged, /^it cannot hold \/a: /);
      assert.deepEqual(call, { diverged: failed.diverged });
      assert.deepEqual(take, { diverged: failed.diverged });
      assert.deepEqual(give, { given: 0 });
      assert.deepEqual(free, { freed: 0 });
    },
  },
  // The module starts within its factory call (as the inline host's do),
  // and the Worker answers once the pool's Workers have loaded it.
  {
    name: 'loaded',
    title: 'the module built with threads starts in an instance Worker, its memory shared',
    where: BOTH,
    skip: modules,
    options: { variant: threadsVariant, poolSize: 4 },
    check(seen) {
      assert.deepEqual(seen, { shared: true });
    },
  },
  // Every family runs in an instance Worker; a module without threads
  // takes no pool.
  ...['prodigal', 'fasttree', 'bowtie2'].map((variant) => ({
    name: 'loaded',
    title: `the ${variant} module starts in an instance Worker, its memory its own`,
    where: BOTH,
    skip: modules || (!families.includes(variant) && `no ${variant} module`),
    options: { variant, poolSize: 0 },
    check(seen) {
      assert.deepEqual(seen, { shared: false });
    },
  })),
  // The pool size is read by the module as a JavaScript expression and
  // counted down to 0: anything but a non-negative integer would start no
  // Workers or never stop starting them.
  {
    name: 'pools',
    title: 'a pool size that is not a non-negative integer is refused, naming it',
    where: BOTH,
    skip: modules,
    options: { variant: threadsVariant, poolSizes: [-1, 2.5, '4', null, 0] },
    check(seen) {
      const refused = /poolSize: a non-negative integer/;
      assert.equal(seen.length, 5);
      for (const error of seen.slice(0, 4)) {
        assert.match(error ?? 'accepted', refused);
      }
      assert.equal(seen[4], null, 'a pool of none is a pool');
    },
  },
  // bowtie2-align at nthreads=2 starts four threads (two aligning, a reader
  // and a writer): on a pool of four, its alignments (in input order) are
  // those of one thread.
  {
    name: 'align',
    title: 'bowtie2-align with two threads on a pool of four aligns as with one',
    where: BOTH,
    skip: modules,
    options: { variant: threadsVariant, poolSize: 4, nthreads: 2 },
    check({ threads, one }) {
      assert.equal(threads.success, true, threads.error);
      assert.ok(threads.outputs.length > 0);
      assert.deepEqual(threads, one);
    },
  },
  // A run joins its threads, so they are back in the pool when it returns:
  // the next run, posted with it (the Worker's event loop not turning
  // between), finds the pool full again.
  {
    name: 'again',
    title: 'bowtie2-align with two threads, twice in a row on a pool of four, aligns the same both times',
    where: BOTH,
    skip: modules,
    options: { variant: threadsVariant, poolSize: 4, tool: 'bowtie2-align', nthreads: 2, times: 2 },
    check([first, second]) {
      assert.equal(first.success, true, first.error);
      assert.ok(first.outputs.length > 0);
      assert.deepEqual(second, first);
    },
  },
  // A run that needs more threads than the pool has fails, naming the
  // thread it could not start, with none of its threads left running: the
  // same run, posted again, fails the same way. Only Chrome holds a pool to
  // its size; node starts a Worker past it.
  {
    name: 'again',
    title: 'bowtie2-align with two threads on a pool of three fails twice in a row, naming its second aligning thread',
    where: ['chrome'],
    skip: modules,
    options: { variant: threadsVariant, poolSize: 3, tool: 'bowtie2-align', nthreads: 2, times: 2 },
    check(seen) {
      assert.equal(seen.length, 2);
      for (const reply of seen) {
        assert.equal(reply.success, false);
        assert.match(reply.error, /could not start alignment thread 2 of 2/);
      }
    },
  },
  // bowtie2-build at nthreads=3 starts a pool of two threads of its own.
  {
    name: 'again',
    title: 'bowtie2-build with three threads on a pool of one fails twice in a row, naming its second pool thread',
    where: ['chrome'],
    skip: modules,
    options: { variant: threadsVariant, poolSize: 1, tool: 'bowtie2-build', nthreads: 3, times: 2 },
    check(seen) {
      assert.equal(seen.length, 2);
      for (const reply of seen) {
        assert.equal(reply.success, false);
        assert.match(reply.error, /could not start index-building pool thread 2 of 2/);
      }
    },
  },
];

inNodeAndChrome({
  module: instances,
  path: '/wasm/host/worker/test/instances.mjs',
  checks: CHECKS,
  // In Chrome the module starts each pthread as a Worker running the
  // instance Worker's own script (its URL, which names the loader), and
  // the pool is started before the instance Worker answers.
  more({ open, call, timeout }) {
    const title = 'the pool is a Worker per thread, each running the instance Worker script';
    test(title, { skip: modules, timeout }, async () => {
      const page = await open();
      const script = '/wasm/host/worker/instance-worker.js?loader=';
      const instanceWorkers = async () => (await page.targets('worker')).filter(({ url }) => url.includes(script));
      try {
        assert.deepEqual(await call(page, 'keep', threadsVariant, 3), { shared: true });
        const workers = await instanceWorkers();
        assert.equal(workers.length, 4, `the instance Worker and 3 pthreads: ${JSON.stringify(workers)}`);
        await call(page, 'drop');
        assert.deepEqual(page.errors, [], 'no uncaught exception in the page or a Worker');
      } finally {
        await page.close();
      }
    });
  },
});
