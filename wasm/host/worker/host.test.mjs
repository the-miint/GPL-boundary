// The Worker host (host.js, coordinator.js, instance-worker.js) as
// PROTOCOL.md specifies it, driven by two test producers written from that
// document: a JavaScript producer in a Worker whose own memory is not
// shared, and a C producer whose pthreads post mailboxes in the program's
// memory (test/producer.c). A case runs with each producer, in node and in
// Chrome, unless it says why not (a mode only the js producer has, what
// only node or only a browser shows, a test coordinator only node can
// start). Run by scripts/check-wasm-hosts.sh with GB_DIST, GB_FAMILIES,
// GB_THREADS_VARIANT and CHROME set (test/both.mjs).

import assert from 'node:assert/strict';
import { families, inNodeAndChrome, modules, threadsVariant } from './test/both.mjs';
import * as hosts from './test/hosts.mjs';

const BOTH = ['node', 'chrome'];
const PRODUCERS = ['js', 'c'];
// PROTOCOL.md: the header's states, and a mailbox's failure codes.
const READY = 1;
const FAILED = 2;
const CLOSED = 3;
const OUTSIDE_REGION = 1;
const HOST_FAILED = 2;
const HOST_CLOSED = 3;
const CANCELLED = 4;
const INSTANCE_FAILED = 6;
// The header's `failure` for a host that did not start, an exception in the
// coordinator, a list it could not follow and a coordinator that ended, and
// its `head` once the host has failed or closed.
const NOT_STARTED = 1;
const COORDINATOR_EXCEPTION = 2;
const BROKEN_LIST = 3;
const ENDED = 4;
const HEAD_CLOSED = 1;

function skipFor(names) {
  const missing = names.find((name) => !families.includes(name));
  return modules || (missing !== undefined && `no ${missing} module`);
}

// A case as a check for each producer.
function each(name, title, check, { where = BOTH, needs = ['fasttree'], options = {}, pageErrors } = {}) {
  return PRODUCERS.map((producer) => ({
    name,
    title: `${producer} producer: ${title}`,
    where,
    skip: skipFor(needs),
    options: { producer, threads: threadsVariant, ...options },
    check,
    pageErrors,
  }));
}

function done(result, what) {
  assert.equal(result.outcome, 'done', `${what}: ${JSON.stringify(result)}`);
  return result.reply;
}

function failed(result, failure, what) {
  assert.equal(result.outcome, 'failed', `${what}: ${JSON.stringify(result)}`);
  assert.equal(result.failure, failure, `${what}: failure code`);
}

function matchesOracle(result, expected, what) {
  const reply = done(result, what);
  assert.equal(reply.success, true, `${what}: ${reply.error}`);
  assert.ok(reply.outputs.length > 0, `${what}: no outputs`);
  assert.deepEqual(reply, expected, what);
}

// A stats reply, its fields checked: each instance's unusedMs left out.
function statsOf(result, what) {
  const reply = done(result, what);
  assert.deepEqual(Object.keys(reply).sort(), ['copies', 'instances', 'success', 'waiting'], what);
  assert.equal(reply.success, true, what);
  for (const instance of reply.instances) {
    assert.deepEqual(Object.keys(instance).sort(), ['family', 'fingerprint', 'queued', 'running', 'session', 'threads', 'unusedMs'], what);
    assert.ok(Number.isSafeInteger(instance.threads) && instance.threads >= 0, `${what}: threads ${instance.threads}`);
    assert.ok(Number.isFinite(instance.unusedMs) && instance.unusedMs >= 0, `${what}: unusedMs ${instance.unusedMs}`);
    assert.equal(typeof instance.fingerprint, 'string', what);
  }
  for (const key of reply.waiting) {
    assert.deepEqual(Object.keys(key).sort(), ['family', 'fingerprint', 'queued', 'session'], what);
  }
  return { ...reply, instances: reply.instances.map(({ unusedMs: _, ...instance }) => instance) };
}

// The bytes of every output of the batches `results`.
const outputBytes = (results) =>
  results.reduce((sum, result) => sum + result.reply.outputs.reduce((total, output) => total + output.size, 0), 0);

const overlap = (a, b) => a.start < b.end && b.start < a.end;

const CHECKS = [
  // The header is written before startWorkerHost returns, and the
  // coordinator counts its heartbeat up while it idles (every 100 ms; the
  // check allows a busy machine 3 in 500 ms).
  ...each('header', 'the header is READY, and its heartbeat counts up while the host idles', (header) => {
    assert.equal(header.magic, 0x48574247, 'magic');
    assert.equal(header.version, 1, 'version');
    assert.equal(header.state, READY);
    assert.equal(header.failure, 0);
    assert.equal(header.head, 0);
    assert.equal(header.later.state, READY);
    const beats = header.later.heartbeat - header.heartbeat;
    assert.ok(beats >= 3, `the heartbeat counted ${beats} in 500 ms`);
  }),

  ...each(
    'calls',
    'init and describe are answered, an unknown tool refused',
    ({ init, fasttree, unknown }) => {
      const reply = done(init, 'init');
      assert.deepEqual(Object.keys(reply).sort(), [
        'abi_version',
        'gpl_boundary_version',
        'host_version',
        'success',
        'tools',
      ]);
      assert.equal(reply.success, true);
      assert.equal(reply.host_version, 1);
      assert.equal(reply.abi_version, 2);
      assert.equal(typeof reply.gpl_boundary_version, 'string');
      assert.deepEqual(
        reply.tools.map((tool) => tool.name),
        ['fasttree', 'prodigal', 'prodigal-train'],
      );
      const description = done(fasttree, 'describe');
      assert.equal(description.success, true);
      assert.equal(description.description.name, 'fasttree');
      assert.deepEqual(done(unknown, 'describe nope'), { success: false, error: 'Unknown tool: nope' });
    },
    { needs: ['fasttree', 'prodigal'] },
  ),

  // Both phases: the host sizes the reply and the outputs, the producer
  // allocates them, the host writes them.
  ...each(
    'batch',
    "a fasttree batch through both phases gives the module's reply and its output",
    ({ seen, expected }) => {
      matchesOracle(seen, expected, 'fasttree');
      assert.deepEqual(
        seen.reply.outputs.map((output) => output.label),
        ['tree'],
      );
    },
    { options: { family: 'fasttree' } },
  ),
  ...each(
    'batch',
    "a prodigal batch through both phases gives the module's reply and its two outputs",
    ({ seen, expected }) => {
      matchesOracle(seen, expected, 'prodigal');
      assert.deepEqual(
        seen.reply.outputs.map((output) => output.label),
        ['genes', 'contigs'],
      );
    },
    { needs: ['prodigal'], options: { family: 'prodigal' } },
  ),

  // Requests posted at once, batches of several fingerprints among them, are
  // each answered in the mailbox that posted it.
  ...each(
    'matched',
    'batches of four fingerprints and describes posted at once are each answered in their own mailbox',
    ({ jobs, seen, expected }) => {
      const seeds = [1, 2, 3, 4];
      assert.equal(seen.length, jobs.length);
      jobs.forEach((request, i) => {
        const what = `job ${i}: ${JSON.stringify(request)}`;
        if (request.batch) {
          const oracle = expected[seeds.indexOf(request.batch.config.seed)];
          matchesOracle(seen[i], { ...oracle, batch_id: request.batch.batch_id }, what);
        } else {
          assert.equal(done(seen[i], what).description.name, request.describe.tool, what);
        }
      });
    },
    { needs: ['fasttree', 'prodigal'] },
  ),

  // The coordinator takes the whole list at once and handles it in the
  // order it was pushed; one fingerprint's batches run in that order.
  ...each('order', 'batches of one fingerprint posted back to back are done in the order they were posted', (seen) => {
    assert.deepEqual(
      seen,
      seen.map((_, i) => ({ outcome: 'done', order: i + 1 })),
    );
  }),

  // The host checks every buffer a mailbox names against the region's size,
  // without wrapping at 4 GiB; the fingerprint's next batch runs.
  ...each(
    'outside',
    'a request, a reply or an output outside the region fails its mailbox, and the next batch runs',
    ({ seen, expected }) => {
      const [request, reply, output, next] = seen;
      failed(request, OUTSIDE_REGION, 'request outside');
      failed(reply, OUTSIDE_REGION, 'reply outside');
      failed(output, OUTSIDE_REGION, 'output outside');
      matchesOracle(next, expected, 'the next batch');
    },
  ),

  ...each('refused', 'requests the host cannot read are refused, and a batch of an unknown tool', (seen) => {
    const replies = seen.map((result, i) => done(result, `request ${i}`));
    const patterns = [
      /^request: not JSON/,
      /^request: not UTF-8/,
      /^request: an object with one key/,
      /^request: unknown kind "stop"/,
      /^request: init: unknown field "verbose"/,
      /^request: describe: missing field "tool"/,
      /^request: batch\.batch_id: an unsigned integer/,
      /^request: init takes no payload/,
    ];
    patterns.forEach((pattern, i) => {
      assert.deepEqual(Object.keys(replies[i]).sort(), ['error', 'success'], `request ${i}`);
      assert.equal(replies[i].success, false);
      assert.match(replies[i].error, pattern);
    });
    assert.deepEqual(replies[8], { success: false, error: 'Unknown tool: nope', batch_id: 7 });
    assert.match(replies[9].error, /^request: remove_file takes no payload/);
    assert.match(replies[10].error, /^request: take_file: missing field "path"/);
  }),

  // A trap ends the instance Worker: the batch is answered dead, and the
  // fingerprint's next batch runs on a new one.
  ...each('trap', 'a batch whose instance traps is answered dead, and the next runs on a new instance', ({ seen, expected }) => {
    const [trapped, next] = seen;
    const reply = done(trapped, 'trapped');
    assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'dead', 'error', 'success']);
    assert.equal(reply.success, false);
    assert.equal(reply.dead, true);
    assert.equal(reply.batch_id, hosts.TRAP);
    assert.match(reply.error, /the module failed, and its instance is discarded: .*unreachable/);
    matchesOracle(next, expected, 'the next batch');
  }),

  // An instance Worker's pool of threads is the fingerprint's: bowtie2-build
  // at three threads starts a pool of two of its own, which runs only with
  // two Workers for them (in Chrome a thread past the pool is refused). An
  // nthreads past the cores the host reports is refused, naming the knob.
  ...each(
    'threads',
    "an instance Worker's pool is as many threads as its fingerprint's runs start, and nthreads past the cores is refused",
    ({ cores, built, stats, capped }) => {
      const reply = done(built, 'the build at three threads');
      assert.equal(reply.success, true, reply.error);
      assert.ok(reply.result.index_files.length > 0, JSON.stringify(reply.result));
      const after = statsOf(stats, 'stats');
      assert.deepEqual(
        after.instances.map(({ family, threads }) => ({ family, threads })),
        [{ family: 'bowtie2', threads: 2 }],
      );
      const refused = done(capped, `nthreads=${cores + 1}`);
      assert.equal(refused.success, false);
      assert.ok(refused.error.includes(`nthreads must be at most ${cores},`), refused.error);
      assert.ok(refused.error.endsWith(`(got ${cores + 1})`), refused.error);
    },
    { needs: [] },
  ),

  // A trap on one of a batch's pthreads (the test loader's) answers the
  // batch dead, once, for bowtie2-build and for bowtie2-align; the key's
  // next batch, queued behind it, runs on a new Worker with a pool of its
  // own. In Chrome the pthread's uncaught exception is reported where it was
  // thrown.
  ...each(
    'pthreadTrap',
    "a batch one of whose pthreads traps is answered dead, once, and the key's next batch runs on a new Worker",
    ({ built, files, aligned, stats }) => {
      for (const [what, [trapped, next]] of [
        ['bowtie2-build', built],
        ['bowtie2-align', aligned],
      ]) {
        const reply = done(trapped, `${what}: trapped on a pthread (stats after: ${JSON.stringify(stats.reply)})`);
        assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'dead', 'error', 'success'], what);
        assert.equal(reply.dead, true, what);
        assert.equal(reply.batch_id, hosts.PTHREAD_TRAP, what);
        assert.match(reply.error, /^the module failed, and its instance is discarded: /, what);
        const after = done(next, `${what}: the next batch`);
        assert.equal(after.success, true, `${what}: ${after.error}`);
      }
      assert.ok(files > 0, 'the index has files');
      const after = statsOf(stats, 'stats');
      assert.deepEqual(
        after.instances.map(({ fingerprint, threads }) => [JSON.parse(fingerprint)[0], threads]).sort(),
        [
          ['bowtie2-align', 4],
          ['bowtie2-build', 1],
        ],
      );
    },
    { needs: [], pageErrors: /a trap on a pthread/ },
  ),

  // A run that finds its instance's pool too small (the test loader's, one
  // short) is answered with an error naming the thread it could not start,
  // not left to hang, for bowtie2-build and for bowtie2-align, and its
  // instance is kept: a run at one thread, which starts none, runs. A
  // browser's only (node ignores the pool's limits).
  ...each(
    'smallPool',
    'a run whose pool is too small for its threads is answered with an error, and one at one thread runs',
    ({ short, built, shortAlign, aligned }) => {
      for (const [what, result, error] of [
        ['bowtie2-build at three threads', short, 'could not start index-building pool thread 2 of 2: '],
        ['bowtie2-align at two threads', shortAlign, 'could not start alignment thread 2 of 2: '],
      ]) {
        const reply = done(result, what);
        assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'error', 'success'], `${what}: ${JSON.stringify(reply)}`);
        assert.equal(reply.success, false, what);
        assert.ok(reply.error.includes(error), `${what}: ${reply.error}`);
      }
      for (const [what, result] of [
        ['bowtie2-build at one thread', built],
        ['bowtie2-align at one thread', aligned],
      ]) {
        const reply = done(result, what);
        assert.equal(reply.success, true, `${what}: ${reply.error}`);
      }
      assert.ok(built.reply.result.index_files.length > 0, JSON.stringify(built.reply.result));
    },
    { where: ['chrome'], needs: [] },
  ),

  // Files: a take waits behind the batch posted before it; a file put
  // where an instance has a file of its own ends that instance; a put is
  // copied once, into the host, and seen by later batches on every Worker,
  // one alive before the put and one started after; a removed file is gone
  // from the Workers started after.
  ...each(
    'files',
    'files are put, removed and taken through mailboxes, as the inline host does',
    ({ first, second, inputBytes, modelBytes }) => {
      const trained = done(first.trained, 'train');
      assert.equal(trained.success, true, trained.error);
      const taken = done(first.taken, 'take');
      assert.deepEqual(taken, { success: true, size: modelBytes });
      assert.equal(first.taken.sha256, trained.result.training_sha256, 'the taken file is the model written');
      assert.equal(done(first.other, 'train in session 1').success, true);
      assert.deepEqual(done(first.overPut, 'put over a file of an instance'), { success: true });
      assert.match(
        done(first.takeOver, 'a take from that instance after the put').error,
        /^take_file \/tmp\/model\.bin: no instance serves prodigal-train with this config in session 1: /,
      );
      const one = statsOf(first.stats, 'stats after the put');
      // In: the three batches' inputs and the put; out: the model taken.
      assert.deepEqual(one.copies, { in: 4, bytesIn: 3 * inputBytes + 3, out: 1, bytesOut: modelBytes });
      assert.deepEqual(
        one.instances.map((instance) => instance.session),
        [0, 2],
        "session 1's instance, which could not hold the put file, was ended as the take found it so",
      );
      assert.deepEqual(done(first.removeOver, 'remove'), { success: true });
      const retried = done(first.retried, "session 2's next batch, on a new instance");
      assert.equal(retried.success, true, retried.error);
      assert.deepEqual(done(first.kept, 'put'), { success: true });
      const takes = first.refusedTakes.map((result, i) => done(result, `take ${i}`));
      const patterns = [
        /^take_file: no file \/tmp\/model\.bin in /,
        /^take_file: "model\.bin" is not an absolute path/,
        /^take_file \/tmp\/model\.bin: no instance serves prodigal-train with this config in session 9/,
        /^take_file \/tmp\/kept: a file the host put/,
        /^Unknown tool: nope$/,
      ];
      takes.forEach((reply, i) => {
        assert.deepEqual(Object.keys(reply).sort(), ['error', 'success'], `take ${i}`);
        assert.match(reply.error, patterns[i], `take ${i}`);
      });

      second.before.forEach((result, i) => {
        const before = done(result, `a batch before the put ${i}`);
        assert.equal(before.success, false);
        assert.equal(before.batch_id, [3, 30][i]);
      });
      assert.deepEqual(done(second.putModel, 'put'), { success: true });
      const [own, other] = second.after.map((result, i) => done(result, `a batch after the put ${i}`));
      assert.equal(own.success, true, `on the Worker alive before the put: ${own.error}`);
      assert.equal(other.success, true, `on a Worker started after it: ${other.error}`);
      assert.deepEqual({ ...own, batch_id: 0 }, { ...other, batch_id: 0 });
      const two = statsOf(second.stats, 'stats');
      assert.equal(two.instances.length, 3);
      // In: the put, once (three Workers hold it), and the four batches'
      // inputs.
      assert.deepEqual(two.copies, {
        in: 5,
        bytesIn: modelBytes + 4 * inputBytes,
        out: 4,
        bytesOut: outputBytes([second.after[0], second.after[1]]),
      });
      const [removed, after, alive, again] = second.removal.map((result, i) => done(result, `removal ${i}`));
      assert.deepEqual(removed, { success: true });
      assert.equal(after.success, false, 'a batch after the remove, on a new Worker, has no model');
      assert.equal(after.batch_id, 6);
      assert.equal(alive.success, false, 'a batch after the remove, on a Worker alive at the put, has no model');
      assert.equal(alive.batch_id, 31);
      assert.match(again.error, /^remove_file \/work\/model\.bin: not a file the host put/);
      const puts = second.refusedPuts.map((result, i) => done(result, `put ${i}`));
      const putPatterns = [
        /^put_file: "model\.bin" is not an absolute path/,
        /^put_file \/tmp: \/tmp is a directory in every instance/,
        /^put_file: \/proc\/x: a path under/,
        null,
        /^put_file \/a: \/a is a directory of files the host put/,
        /^put_file \/a\/b\/c: \/a\/b is a file the host put/,
        /^request: put_file: missing field "path"/,
      ];
      puts.forEach((reply, i) => {
        if (putPatterns[i] === null) {
          assert.deepEqual(reply, { success: true }, `put ${i}`);
        } else {
          assert.equal(reply.success, false, `put ${i}`);
          assert.match(reply.error, putPatterns[i], `put ${i}`);
        }
      });
    },
    { needs: ['prodigal'] },
  ),

  // Failures of the instance and of its Worker, one after another on one
  // key: a module with no room for the input refuses the batch and serves
  // on; a Worker that faults (an uncaught exception), a reply saying the
  // instance is dead and a reply that cannot be freed each end the Worker,
  // answered once, and the key's next batch runs on a new one.
  ...each(
    'faults',
    "a refused input, a Worker's fault, a dead reply and an unfreeable reply, each answered once, and the next batch where it should run",
    ({ ids, seen, stats, runs, expected }) => {
      const reply = (id) => done(seen[ids.indexOf(id)], `batch ${id}`);
      assert.deepEqual(reply(11), {
        success: false,
        error: `module memory is full: no room for an input of ${hosts.NO_ROOM} bytes`,
        batch_id: 11,
      });
      const fault = reply(0xfa17);
      assert.deepEqual(Object.keys(fault).sort(), ['batch_id', 'dead', 'error', 'success']);
      assert.equal(fault.dead, true);
      // As the Worker reported it, in the order of its answers.
      assert.equal(fault.error, 'the module failed, and its instance is discarded: the instance Worker failed: a fault in the instance Worker');
      const dead = reply(0xd1ed);
      assert.deepEqual(dead, { success: false, error: 'a panic in the streaming context', dead: true, batch_id: 0xd1ed });
      failed(seen[ids.indexOf(0xf4ee)], INSTANCE_FAILED, 'a reply that cannot be freed');
      for (const id of [10, 12, 13, 14]) {
        assert.equal(reply(id).success, true, `batch ${id}`);
      }
      matchesOracle(seen[ids.indexOf(15)], { ...expected, batch_id: 15 }, 'the last batch');
      const where = Object.fromEntries(runs.map((run) => [run.batch_id, run.instance]));
      assert.ok(runs.every((run) => !run.missing), JSON.stringify(runs));
      assert.equal(where[12], where[10], 'a refused input: the instance serves on');
      assert.equal(where[0xfa17], where[12]);
      assert.notEqual(where[13], where[0xfa17], 'after a fault, a new Worker');
      assert.equal(where[0xd1ed], where[13]);
      assert.notEqual(where[14], where[0xd1ed], 'after a dead reply, a new Worker');
      assert.equal(where[0xf4ee], where[14]);
      assert.notEqual(where[15], where[0xf4ee], 'after an unfreeable reply, a new Worker');
      const after = statsOf(stats, 'stats');
      assert.equal(after.instances.length, 1, JSON.stringify(after));
    },
  ),

  // The outputs of a batch held sized are lost with its Worker: the batch
  // fails 6 (once), and the key's next batch runs on a new Worker. A Worker
  // that faults while it runs nothing is ended then: the key's next batch
  // runs on a new one. The js producer's only: holding a sized mailbox
  // before buffering it (`late`) is its mode.
  {
    name: 'lateFault',
    title: "js producer: a Worker that faults while its batch is sized, or while idle, is ended, and the key's next runs on a new one",
    where: BOTH,
    skip: skipFor(['fasttree']),
    options: { producer: 'js', threads: threadsVariant },
    check([held, next, idle, after]) {
      failed(held, INSTANCE_FAILED, 'sized when its Worker faulted');
      assert.equal(done(next, 'the next batch').success, true);
      assert.equal(done(idle, 'a batch whose Worker faults after it').success, true);
      const reply = done(after, 'the batch after an idle fault');
      assert.equal(reply.success, true, reply.error);
    },
  },

  // A Worker lost while its batch's mailbox is BUFFERED but not yet pushed
  // fails the batch 6 as the host takes the mailbox, not under the producer
  // (it is still BUFFERED as the producer pushes it), and once: a batch
  // posted in that mailbox at once runs on the key's new Worker. The stats
  // taken with the buffered mailbox show the key's Worker already ended: the
  // Worker was lost before the host took the mailbox. The js producer's only
  // (push-late, reuse and rides are its modes).
  {
    name: 'lostBuffered',
    title: "js producer: a Worker lost while its batch is buffered, not yet pushed, fails it 6 once taken; the mailbox's next batch runs",
    where: BOTH,
    skip: skipFor(['fasttree']),
    options: { producer: 'js', threads: threadsVariant },
    check([lost, reused, stats]) {
      assert.deepEqual(done(stats, 'stats taken with the buffered mailbox').instances, [], 'the lost Worker ended');
      failed(lost, INSTANCE_FAILED, 'buffered when its Worker faulted');
      assert.equal(lost.pushedAt, 'BUFFERED', 'the mailbox as the producer pushed it');
      assert.equal(reused.mailbox, lost.mailbox);
      const reply = done(reused, 'the batch posted in its mailbox');
      assert.equal(reply.success, true, reply.error);
    },
  },

  // The c producer refuses what only the js producer has, so a case gated
  // to the js producer cannot pass on the c producer's other path.
  {
    name: 'jsOnly',
    title: 'c producer: a step asking for a js-only mode or job field is refused',
    where: BOTH,
    skip: skipFor(['fasttree']),
    options: { producer: 'c', threads: threadsVariant },
    check([mode, field]) {
      assert.match(mode, /the c producer has no mode late\n/);
      assert.match(field, /the c producer has no job field reuse\n/);
    },
  },

  // A Worker that exits within a call is answered as a trap is. Node only:
  // a browser Worker cannot end itself within a call.
  ...each(
    'exit',
    "a Worker that exits within a call answers it dead, and the key's next batch runs on a new one",
    ({ seen, expected }) => {
      const [exited, next] = seen;
      const reply = done(exited, 'exited');
      assert.equal(reply.dead, true);
      assert.match(reply.error, /exited \(code 7\)/);
      matchesOracle(next, { ...expected, batch_id: 16 }, 'the next batch');
    },
    { where: ['node'] },
  ),

  ...each('unstartable', "every batch queued for an instance Worker that does not start is refused, and the key's next tries again", ({ seen, stats }) => {
    seen.forEach((result, i) => {
      const reply = done(result, `batch ${i + 1}`);
      assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'error', 'success'], `batch ${i + 1}`);
      assert.equal(reply.batch_id, i + 1);
      assert.match(reply.error, /^family fasttree: an instance did not start: .*the module did not start/);
    });
    assert.deepEqual(statsOf(stats, 'stats').instances, []);
  }),

  // A batch requeued on a new Worker after its key's instance trapped, and
  // cancelled before that Worker has loaded, is dropped as it loads; a close
  // waiting on it is then answered.
  ...each('requeued', 'a batch requeued on a new Worker and cancelled there is dropped, and a close waiting on it answered', (seen) => {
    const [trapped, cancelled, close] = seen;
    assert.equal(done(trapped, 'trapped').dead, true);
    failed(cancelled, CANCELLED, 'requeued, then cancelled');
    assert.equal(cancelled.cancelledAt, 'POSTED');
    assert.deepEqual(done(close, 'close'), { success: true });
  }),

  // A cancel releases the mailbox: the host frees what it holds (a reply
  // held in the instance, a place in its key's queue), and the
  // fingerprint's next batch runs. A batch cancelled before it runs is not
  // run: its input is not copied. Each batch run copies its input in once,
  // and each output given out once.
  ...each(
    'cancel',
    'a batch cancelled as posted, as sized or while queued fails cancelled, is copied only if it ran, and the next batch runs',
    ({ seen, expected, stats, inputBytes }) => {
      const [posted, sized, between, queued, next] = seen;
      failed(posted, CANCELLED, 'cancelled as posted');
      assert.equal(posted.cancelledAt, 'POSTED');
      failed(sized, CANCELLED, 'cancelled as sized');
      assert.equal(sized.cancelledAt, 'SIZED');
      assert.equal(done(between, 'the batch between').success, true);
      failed(queued, CANCELLED, 'cancelled while queued');
      assert.equal(queued.cancelledAt, 'POSTED');
      matchesOracle(next, expected, 'the next batch');
      const reply = statsOf(stats, 'stats');
      // In: the batch cancelled as sized, the one between, the next.
      assert.deepEqual(reply.copies, { in: 3, bytesIn: 3 * inputBytes, out: 2, bytesOut: outputBytes([between, next]) });
      assert.deepEqual(reply.instances, [
        { family: 'fasttree', session: 0, fingerprint: reply.instances[0]?.fingerprint, threads: 0, running: false, queued: 0 },
      ]);
      assert.deepEqual(reply.waiting, []);
    },
  ),

  // A key is a session and a fingerprint: each key's batches run one at a
  // time, in order, on its own Worker; distinct keys' run at once, the same
  // fingerprint in two sessions included.
  ...each(
    'routing',
    "one key's batches run in turn; distinct keys' (another session, another fingerprint) at once, each on its own Worker",
    ({ seen, stats, runs, inputBytes }) => {
      seen.forEach((result, i) => assert.equal(done(result, `batch ${i}`).success, true, `batch ${i}`));
      for (const run of runs) {
        assert.ok(!run.missing, `no run reported for batch ${run.batch_id}`);
      }
      const [first, second, otherSession, otherFingerprint] = runs;
      assert.ok(second.start >= first.end, `one key's batches ran at once: ${JSON.stringify([first, second])}`);
      for (const [a, b] of [
        [first, otherSession],
        [first, otherFingerprint],
        [otherSession, otherFingerprint],
      ]) {
        assert.ok(overlap(a, b), `distinct keys' batches ran in turn: ${JSON.stringify([a, b])}`);
      }
      const reply = statsOf(stats, 'stats');
      assert.equal(reply.instances.length, 3, JSON.stringify(reply.instances));
      for (const instance of reply.instances) {
        assert.deepEqual({ ...instance, session: 0, fingerprint: '' }, { family: 'fasttree', session: 0, fingerprint: '', threads: 0, running: false, queued: 0 });
      }
      const inSession = (session) => reply.instances.filter((instance) => instance.session === session).map((instance) => instance.fingerprint);
      const [one, two] = inSession(0);
      assert.notEqual(one, two, 'two fingerprints in session 0');
      assert.equal(inSession(1).length, 1);
      assert.ok([one, two].includes(inSession(1)[0]), "session 1's fingerprint is one of session 0's");
      assert.deepEqual(reply.waiting, []);
      assert.deepEqual(reply.copies, { in: 4, bytesIn: 4 * inputBytes, out: 4, bytesOut: outputBytes(seen) });
    },
  ),

  // At maxInstances, a new key waits until a Worker goes idle; that Worker
  // is ended for it.
  ...each(
    'waiting',
    "with one instance Worker, a second key waits while the first's batches run, then runs on a Worker of its own",
    ({ warm, seen, after, runs, inputBytes }) => {
      const [held, next, b, stats] = seen;
      for (const [result, what] of [
        [warm, 'A to load'],
        [held, 'A held'],
        [next, "A's next"],
        [b, 'B'],
      ]) {
        assert.equal(done(result, what).success, true, what);
      }
      const during = statsOf(stats, "stats while A's first runs");
      assert.equal(during.instances.length, 1, JSON.stringify(during));
      assert.equal(during.waiting.length, 1, JSON.stringify(during));
      const [ofA] = during.instances;
      const [ofB] = during.waiting;
      assert.deepEqual(ofA, { family: 'fasttree', session: 0, fingerprint: ofA.fingerprint, threads: 0, running: true, queued: 1 });
      assert.deepEqual(ofB, { family: 'fasttree', session: 0, fingerprint: ofB.fingerprint, queued: 1 });
      assert.notEqual(ofA.fingerprint, ofB.fingerprint);
      const unused = done(after, 'stats after').instances?.[0]?.unusedMs;
      assert.ok(unused < 1000, `B's Worker, just used, unused for ${unused} ms`);
      const later = statsOf(after, 'stats after');
      assert.deepEqual(later.instances, [{ ...ofB, threads: 0, running: false, queued: 0 }]);
      assert.deepEqual(later.waiting, []);
      // The copies of A's Worker, ended, still count.
      assert.deepEqual(later.copies, { in: 4, bytesIn: 4 * inputBytes, out: 4, bytesOut: outputBytes([warm, held, next, b]) });
      const [ranA, ranB] = runs;
      assert.ok(!ranA.missing && !ranB.missing, JSON.stringify(runs));
      assert.ok(ranB.start >= ranA.end, `B ran while A did: ${JSON.stringify(runs)}`);
    },
  ),

  // idleMs, in real time, across Workers.
  ...each('idle', 'an instance Worker unused for idleMs is ended', ({ done: batch, first, later }) => {
    assert.equal(done(batch, 'the batch').success, true);
    const before = done(first, 'stats after the batch');
    assert.equal(before.instances?.length, 1, JSON.stringify(before));
    assert.ok(before.instances[0].unusedMs < 300, JSON.stringify(before));
    assert.deepEqual(statsOf(later, 'stats a second later').instances, []);
  }),

  // A `next` the coordinator cannot follow fails the host rather than lose
  // the mailboxes after it, or loop.
  ...[
    ['outside', 'outside the region'],
    ['unaligned', 'not a multiple of 64'],
    ['self', 'the mailbox itself'],
  ].flatMap(([next, what]) =>
    each(
      'list',
      `a mailbox whose next is ${what} fails the host and the mailbox, and refuses later posts`,
      ({ pushed, header, after }) => {
        failed(pushed, HOST_FAILED, `pushed with a next ${what}`);
        assert.equal(header.state, FAILED);
        assert.equal(header.failure, BROKEN_LIST);
        assert.equal(header.head, HEAD_CLOSED);
        assert.equal(after.outcome, 'refused', JSON.stringify(after));
      },
      { options: { next } },
    ),
  ),

  ...each('failure', 'a coordinator exception fails the header and the mailboxes it holds, and refuses later posts', ({ held, header, after }) => {
    failed(held, HOST_FAILED, 'held');
    assert.equal(header.state, FAILED);
    assert.equal(header.failure, COORDINATOR_EXCEPTION);
    assert.equal(header.head, HEAD_CLOSED);
    assert.equal(after.outcome, 'refused', JSON.stringify(after));
  }),

  // close answers what was posted before it first; what is posted while it
  // waits is failed closed, and what is posted after it refused.
  ...each('close', 'close answers the batch posted before it, fails one posted while it waits, and refuses later posts', ({ seen, header, after }) => {
    const [batch, close, during] = seen;
    assert.equal(done(batch, 'batch').success, true);
    assert.deepEqual(done(close, 'close'), { success: true });
    failed(during, HOST_CLOSED, 'posted while the close waited');
    assert.equal(header.state, CLOSED);
    assert.equal(header.head, HEAD_CLOSED);
    assert.equal(after.outcome, 'refused', JSON.stringify(after));
  }),

  // A host that fails while a close waits for a running batch fails the
  // close with the mailboxes it holds, once: the batch, failed when its run
  // ends, does not then answer the close, and the header stays FAILED.
  ...each('closeFailed', 'a host that fails while a close waits fails the close once, and stays FAILED', ({ seen: [batch, held, close], header, ran }) => {
    // It ran: failed as its run ended, which is what drains the close.
    assert.equal(ran, true, 'the slow batch ran');
    failed(batch, HOST_FAILED, 'the batch the close waited for');
    failed(held, HOST_FAILED, 'held');
    failed(close, HOST_FAILED, 'the close');
    assert.equal(header.state, FAILED);
    assert.equal(header.failure, COORDINATOR_EXCEPTION);
  }),

  // A put file is held in each instance Worker without a copy: MEMFS's
  // contents are a view of all of a shared buffer of the file's size, in a
  // Worker alive at the put and in one started after it (the test loader
  // looks).
  ...each('sharedPut', 'a put file is held without a copy in a Worker alive at the put and in one started after', ({ seen, runs }) => {
    for (const step of seen) {
      for (const [i, ended] of step.entries()) {
        assert.equal(done(ended, `job ${i}`).success, true);
      }
    }
    const [first, alive, started] = runs;
    assert.deepEqual([alive.shared, started.shared], [true, true], JSON.stringify(runs));
    assert.equal(alive.instance, first.instance, 'the batch after the put ran on the Worker alive at the put');
    assert.notEqual(started.instance, first.instance, "the other key's Worker started after the put");
  }),

  // A take queued behind a batch whose Worker is ended for a fault runs on
  // the key's new Worker, which holds none of the old one's files (the file
  // the faulted Worker wrote is gone): it is refused for the path, not as
  // unserved.
  ...each('takeAfterFault', "a take queued behind a batch whose Worker faulted is refused on the key's new Worker", ({ lost, taken, wrote }) => {
    assert.equal(wrote, true, 'the faulted Worker wrote the file');
    assert.equal(done(lost, 'the batch whose Worker faulted').dead, true);
    const reply = done(taken, 'the take');
    assert.equal(reply.success, false, JSON.stringify(reply));
    assert.match(reply.error, /^take_file: no file \/tmp\/fault\.txt in the instance serving /);
  }),

  // A host that fails as it starts a Worker for a batch's key (the Worker
  // its last ended for a fault) fails the batch whose Worker was lost, not
  // only those queued: no mailbox is left waiting for a Worker that has
  // gone. Node only (the coordinator that throws is node's).
  ...each(
    'spawnThrows',
    'a Worker that cannot be started after a fault fails the host and every mailbox it holds, the lost one included',
    ({ seen: [lost, queued], header }) => {
      failed(lost, HOST_FAILED, 'the batch whose Worker faulted');
      failed(queued, HOST_FAILED, 'the batch queued behind it');
      assert.equal(header.state, FAILED);
      assert.equal(header.failure, COORDINATOR_EXCEPTION);
    },
    { where: ['node'] },
  ),

  ...each('start', 'a family whose module does not compile fails the host as it starts, and refuses posts', (header) => {
    assert.equal(header.magic, 0x48574247);
    assert.equal(header.state, FAILED);
    assert.equal(header.failure, NOT_STARTED);
    assert.equal(header.head, HEAD_CLOSED);
  }),

  // A coordinator that ended: under node its exit sets the header FAILED
  // with failure 4 (nothing of the host runs, so every mailbox is the
  // producer's again); a browser tells its host nothing, and the header stays
  // as it was.
  ...each('ended', 'a coordinator whose Worker is terminated: FAILED 4 under node, the header as it was in a browser', (header, where) => {
    if (where === 'node') {
      assert.equal(header.state, FAILED);
      assert.equal(header.failure, ENDED);
      assert.equal(header.head, HEAD_CLOSED);
    } else {
      assert.equal(header.state, READY);
      assert.equal(header.failure, 0);
    }
  }),

  // As the inline host: an instance that fails as it is asked a fingerprint
  // is replaced and the new one asked, whose failure is the batch's; the
  // family's next batch runs on yet another.
  ...each('control', 'a fingerprint two instances trap on answers its batch dead, and the next batch runs', ({ seen, expected }) => {
    const [trapped, next] = seen;
    const reply = done(trapped, 'trapped');
    assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'dead', 'error', 'success']);
    assert.equal(reply.batch_id, 1);
    assert.equal(reply.dead, true);
    assert.match(reply.error, /the module failed, and its instance is discarded: .*unreachable/);
    matchesOracle(next, expected, 'the next batch');
  }),

  // An exception while the coordinator handles a list fails the host, and
  // with it the mailboxes after it on the list, which it had not reached.
  // The js producer's only (chained posting is its mode), and node only (the
  // coordinator whose second Worker throws is node's).
  {
    name: 'midlist',
    title: 'js producer: an exception in the middle of a list fails the host and every mailbox on it',
    where: ['node'],
    skip: skipFor(['fasttree']),
    options: { producer: 'js', threads: threadsVariant },
    check({ seen, header }) {
      for (const [i, result] of seen.entries()) {
        failed(result, HOST_FAILED, `mailbox ${i}`);
      }
      assert.equal(header.state, FAILED);
      assert.equal(header.failure, COORDINATOR_EXCEPTION);
    },
  },

  // A host that fails while a cancelled batch's reply is being freed fails
  // that mailbox as it fails the others it holds (2), once the free is
  // answered, and once: a request posted in it then is refused, and nothing
  // answers it after the free. Chained posting and reuse are the js
  // producer's only.
  {
    name: 'freeing',
    title: "js producer: a host that fails while a cancelled batch's reply is freed fails that mailbox 2",
    where: BOTH,
    skip: skipFor(['fasttree']),
    options: { producer: 'js', threads: threadsVariant },
    check({ seen: [first, cancelled, slow, held, reused], header, runs: [freed, failing] }) {
      // The host failed as the held batch was sized, just after its run's end
      // (so `failing.end` bounds the failure from below), inside the 2 s
      // (2 * the loader's SLOW_MS) the cancelled batch's free is held from
      // its run's end; 100 ms kept clear at each side.
      assert.ok(freed.end + 100 < failing.end && failing.end < freed.end + 1900, JSON.stringify({ freed, failing }));
      assert.equal(done(first, 'the first batch').success, true);
      failed(cancelled, HOST_FAILED, 'cancelled as it ran, its reply being freed as the host failed');
      assert.equal(done(slow, 'the slow batch').success, true);
      failed(held, HOST_FAILED, 'held');
      assert.deepEqual(reused, { outcome: 'refused', later: 'POSTED', mailbox: cancelled.mailbox });
      assert.equal(header.state, FAILED);
      assert.equal(header.failure, COORDINATOR_EXCEPTION);
    },
  },

  // A host that fails in the pass that discards a cancelled reply no
  // instance holds (a request after it in the list throws in the
  // coordinator) fails that mailbox 2, once: a request posted in it then is
  // refused and stays POSTED. Node only (the poisoned coordinator is
  // node's); the js producer's only (rides and reuse are its modes).
  {
    name: 'slotlessFreeing',
    title: 'js producer: a host that fails as it discards a cancelled stats reply fails that mailbox 2, once',
    where: ['node'],
    skip: skipFor(['fasttree']),
    options: { producer: 'js', threads: threadsVariant },
    check({ seen: [cancelled, poison, reused], header }) {
      failed(cancelled, HOST_FAILED, 'cancelled once sized');
      assert.equal(cancelled.cancelledAt, 'SIZED');
      failed(poison, HOST_FAILED, 'the request the coordinator threw on');
      assert.deepEqual(reused, { outcome: 'refused', later: 'POSTED', mailbox: cancelled.mailbox });
      assert.equal(header.state, FAILED);
      assert.equal(header.failure, COORDINATOR_EXCEPTION);
    },
  },

  // startWorkerHost checks its options before it writes anything.
  {
    name: 'refusals',
    title: 'startWorkerHost refuses options of the wrong type, naming them',
    where: BOTH,
    skip: skipFor(['fasttree']),
    check(seen, where) {
      const expected = [
        /^TypeError: options: \{families, coordinator, region, maxInstances, idleMs\}/,
        /^TypeError: options: unknown key "extra"/,
        /^TypeError: families: an object naming each family module/,
        /^TypeError: family fasttree: unknown key "factory"/,
        /^TypeError: family fasttree: loader: a URL/,
        /^TypeError: family fasttree: wasm must be the module's bytes/,
        /^TypeError: region: unknown key "size"/,
        /^TypeError: region: memory: a shared WebAssembly.Memory/,
        /^TypeError: region: base: a multiple of 64/,
        /^TypeError: region: base: the header's 64 bytes at 65536 are past the memory's end/,
        /^TypeError: maxInstances: an integer of at least 1 \(got 0\)/,
        /^TypeError: maxInstances: an integer of at least 1 \(got 1.5\)/,
        /^TypeError: idleMs: a number of milliseconds, at least 0, or Infinity \(got -1\)/,
        /^TypeError: idleMs: a number of milliseconds, at least 0, or Infinity \(got 300\)/,
        ...(where === 'chrome' ? [/^TypeError: coordinator: a URL/] : []),
      ];
      assert.equal(seen.length, expected.length, JSON.stringify(seen));
      seen.forEach(({ what, threw }, i) => assert.match(threw ?? 'accepted', expected[i], what));
    },
  },

  ...each('grown', 'a mailbox past the size the region had when the host started is served', ({ growth, seen, expected }) => {
    assert.ok(growth.after > growth.before, JSON.stringify(growth));
    assert.ok(seen.mailbox >= growth.before, `mailbox ${seen.mailbox}, region ${growth.before} before`);
    const { mailbox: _, ...result } = seen;
    matchesOracle(result, expected, 'the batch');
  }),

  // Node only: the coordinator without Atomics.waitAsync wraps the real one,
  // and a browser Worker would resolve the coordinator's own files against
  // the wrapper's URL.
  ...each(
    'fallback',
    'a coordinator without Atomics.waitAsync counts its heartbeat up and answers a batch',
    ({ header, seen, expected }) => {
      assert.equal(header.state, READY);
      const beats = header.later.heartbeat - header.heartbeat;
      assert.ok(beats >= 3, `the heartbeat counted ${beats} in 500 ms`);
      matchesOracle(seen, expected, 'the batch');
    },
    { where: ['node'] },
  ),
];

inNodeAndChrome({ module: hosts, path: '/wasm/host/worker/test/hosts.mjs', checks: CHECKS });
