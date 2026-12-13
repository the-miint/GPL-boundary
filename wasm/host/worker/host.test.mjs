// The Worker host (host.js, coordinator.js, instance-worker.js) as
// PROTOCOL.md specifies it, driven by two test producers written from that
// document: a JavaScript producer in a Worker whose own memory is not
// shared, and a C producer whose pthreads post mailboxes in the program's
// memory (test/producer.c). Each case runs with each, in node and in
// Chrome. Run by scripts/check-wasm-hosts.sh with GB_DIST, GB_FAMILIES,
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
const CANCELLED = 4;
// The header's `failure` for an exception in the coordinator and for a list
// it could not follow, and its `head` once the host has failed or closed.
const COORDINATOR_EXCEPTION = 2;
const BROKEN_LIST = 3;
const HEAD_CLOSED = 1;

function skipFor(names) {
  const missing = names.find((name) => !families.includes(name));
  return modules || (missing !== undefined && `no ${missing} module`);
}

// A case as a check for each producer.
function each(name, title, check, { where = BOTH, needs = ['fasttree'], options = {} } = {}) {
  return PRODUCERS.map((producer) => ({
    name,
    title: `${producer} producer: ${title}`,
    where,
    skip: skipFor(needs),
    options: { producer, threads: threadsVariant, ...options },
    check,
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

const CHECKS = [
  // The header is written before startWorkerHost returns, and the
  // coordinator counts its heartbeat up at least every 100 ms.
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
        'protocol_version',
        'success',
        'tools',
      ]);
      assert.equal(reply.success, true);
      assert.equal(reply.protocol_version, 1);
      assert.equal(reply.abi_version, 1);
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

  // Distinct fingerprints run on their own instance Workers, at once: every
  // reply lands in its request's mailbox.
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
  // without wrapping at 4 GiB, and writes nothing to a mailbox that fails;
  // the fingerprint's next batch runs.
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
  }),

  // A trap ends the instance Worker: the batch is answered dead, and the
  // fingerprint's next batch runs on a new one.
  ...each('trap', 'a batch whose instance traps is answered dead, and the next runs on a new instance', ({ seen, expected }) => {
    const [trapped, next] = seen;
    const reply = done(trapped, 'trapped');
    assert.deepEqual(Object.keys(reply).sort(), ['batch_id', 'dead', 'error', 'success']);
    assert.equal(reply.success, false);
    assert.equal(reply.dead, true);
    assert.equal(reply.batch_id, hosts.TRAP_BATCH_ID);
    assert.match(reply.error, /the module failed, and its instance is discarded: .*unreachable/);
    matchesOracle(next, expected, 'the next batch');
  }),

  // A cancel releases the mailbox: the host frees what it holds (a reply
  // held in the instance, a place in its key's queue), and the
  // fingerprint's next batch runs.
  ...each(
    'cancel',
    'a batch cancelled as posted, as sized or while queued fails cancelled, and the next batch runs',
    ({ seen, expected }) => {
      const [posted, sized, between, queued, next] = seen;
      failed(posted, CANCELLED, 'cancelled as posted');
      assert.equal(posted.cancelledAt, 'POSTED');
      failed(sized, CANCELLED, 'cancelled as sized');
      assert.equal(sized.cancelledAt, 'SIZED');
      assert.equal(done(between, 'the batch between').success, true);
      failed(queued, CANCELLED, 'cancelled while queued');
      assert.equal(queued.cancelledAt, 'POSTED');
      matchesOracle(next, expected, 'the next batch');
    },
  ),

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

  // close answers what was posted before it first.
  ...each('close', 'close answers the batch posted before it, closes the header, and refuses later posts', ({ seen, header, after }) => {
    const [batch, close] = seen;
    assert.equal(done(batch, 'batch').success, true);
    assert.deepEqual(done(close, 'close'), { success: true });
    assert.equal(header.state, CLOSED);
    assert.equal(header.head, HEAD_CLOSED);
    assert.equal(after.outcome, 'refused', JSON.stringify(after));
  }),

  ...each('grown', 'a mailbox past the size the region had when the host started is served', ({ growth, seen, expected }) => {
    assert.ok(growth.after > growth.before, JSON.stringify(growth));
    assert.ok(seen.mailbox >= growth.before, `mailbox ${seen.mailbox}, region ${growth.before} before`);
    const { mailbox: _, ...result } = seen;
    matchesOracle(result, expected, 'the batch');
  }),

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
