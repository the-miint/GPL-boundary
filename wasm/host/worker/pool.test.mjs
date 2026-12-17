// The Worker host's routing and pool policy (pool.js), in one thread with a
// clock the test moves: what it starts, runs and ends, and when. The
// coordinator's instance Workers are the slots; here each effect is a line
// of a log.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import pool from './pool.js';

const { Pool } = pool;

// A clock whose time moves only when the test moves it, firing the timers
// that fall due on the way, in time order.
function testClock() {
  let time = 0;
  let id = 0;
  const timers = new Map();
  return {
    now: () => time,
    setTimeout(fn, ms) {
      id += 1;
      timers.set(id, { at: time + ms, fn });
      return id;
    },
    clearTimeout(handle) {
      timers.delete(handle);
    },
    advance(ms) {
      const until = time + ms;
      for (let fired = 0; ; fired++) {
        assert.ok(fired < 1000, `timers kept firing at ${time} ms`);
        let next = null;
        for (const [handle, timer] of timers) {
          if (timer.at <= until && (next === null || timer.at < timers.get(next).at)) {
            next = handle;
          }
        }
        if (next === null) {
          break;
        }
        const { at, fn } = timers.get(next);
        timers.delete(next);
        time = at;
        fn();
      }
      time = until;
    },
    get armed() {
      return timers.size;
    },
  };
}

// A pool whose effects are logged: `start A`, `run A a1`, `end A`. A request
// is its name; one named with a `!` is dropped when it would run (as a
// cancelled one is). `slot(key)` is a key's live slot.
function setUp({ maxInstances = 4, idleMs = Infinity } = {}) {
  const clock = testClock();
  const log = [];
  const live = new Map();
  const p = new Pool({
    maxInstances,
    idleMs,
    clock,
    spawn(slot) {
      log.push(`start ${slot.key}`);
      live.set(slot.key, slot);
    },
    dispatch(slot, request) {
      if (request.endsWith('!')) {
        log.push(`drop ${slot.key} ${request}`);
        return false;
      }
      log.push(`run ${slot.key} ${request}`);
      return true;
    },
    terminate(slot) {
      log.push(`end ${slot.key}`);
    },
  });
  const slot = (key) => {
    const found = live.get(key);
    assert.ok(found !== undefined, `no slot for ${key}`);
    return found;
  };
  // Submit `request` on `key` (its meta the key's family).
  const submit = (key, request) => p.submit(key, { family: key }, request);
  // The log since the last call.
  const taken = () => log.splice(0);
  return { pool: p, clock, slot, submit, taken };
}

test('a key starts one Worker, and runs nothing until it has loaded', () => {
  const { pool: p, slot, submit, taken } = setUp();
  submit('A', 'a1');
  submit('A', 'a2');
  assert.deepEqual(taken(), ['start A']);
  p.loaded(slot('A'));
  assert.deepEqual(taken(), ['run A a1']);
});

test("a key's requests run one at a time, in the order submitted; a take waits behind a queued batch", () => {
  const { pool: p, slot, submit, taken } = setUp();
  submit('A', 'batch1');
  p.loaded(slot('A'));
  submit('A', 'batch2');
  submit('A', 'take');
  assert.deepEqual(taken(), ['start A', 'run A batch1']);
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['run A batch2']);
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['run A take']);
  p.finished(slot('A'));
  assert.deepEqual(taken(), []);
});

test("distinct keys run at once, each on its own Worker", () => {
  const { pool: p, slot, submit, taken } = setUp();
  submit('A', 'a1');
  submit('B', 'b1');
  submit('C', 'c1');
  p.loaded(slot('B'));
  p.loaded(slot('A'));
  p.loaded(slot('C'));
  assert.deepEqual(taken(), ['start A', 'start B', 'start C', 'run B b1', 'run A a1', 'run C c1']);
  assert.deepEqual(
    p.instances().map((s) => [s.key, s.running]),
    [
      ['A', 'a1'],
      ['B', 'b1'],
      ['C', 'c1'],
    ],
  );
});

test('a request dropped as it would run is skipped, and the next runs', () => {
  const { pool: p, slot, submit, taken } = setUp();
  submit('A', 'a1!');
  submit('A', 'a2');
  submit('A', 'a3!');
  p.loaded(slot('A'));
  assert.deepEqual(taken(), ['start A', 'drop A a1!', 'run A a2']);
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['drop A a3!']);
  assert.equal(slot('A').running, null);
});

test('at maxInstances, a new key ends the idle Worker used least recently', () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 2 });
  submit('A', 'a1');
  submit('B', 'b1');
  p.loaded(slot('A'));
  p.loaded(slot('B'));
  p.finished(slot('A'));
  p.finished(slot('B'));
  // A used again: B is now the least recently used.
  submit('A', 'a2');
  p.finished(slot('A'));
  taken();
  submit('C', 'c1');
  assert.deepEqual(taken(), ['end B', 'start C']);
  assert.deepEqual(
    p.instances().map((s) => s.key),
    ['A', 'C'],
  );
});

test('a Worker running or with requests queued is not ended for room: the new key waits', () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 2 });
  submit('A', 'a1');
  p.loaded(slot('A'));
  // B has a request queued while it loads.
  submit('B', 'b1');
  taken();
  submit('C', 'c1');
  submit('D', 'd1');
  submit('C', 'c2');
  assert.deepEqual(taken(), []);
  assert.deepEqual(
    p.waiters().map((w) => [w.key, w.queue.length]),
    [
      ['C', 2],
      ['D', 1],
    ],
  );
  assert.deepEqual(
    p.instances().map((s) => s.key),
    ['A', 'B'],
  );
});

test('waiting keys get a Worker in the order they came, as Workers go idle, with their requests in order', () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 2 });
  submit('A', 'a1');
  submit('B', 'b1');
  p.loaded(slot('A'));
  p.loaded(slot('B'));
  submit('C', 'c1');
  submit('D', 'd1');
  submit('C', 'c2');
  // A has another request: it runs it rather than give up its Worker.
  submit('A', 'a2');
  taken();
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['run A a2']);
  p.finished(slot('B'));
  assert.deepEqual(taken(), ['end B', 'start C']);
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['end A', 'start D']);
  p.loaded(slot('C'));
  p.loaded(slot('D'));
  assert.deepEqual(taken(), ['run C c1', 'run D d1']);
  p.finished(slot('C'));
  assert.deepEqual(taken(), ['run C c2']);
  assert.deepEqual(p.waiters(), []);
});

test('a key that comes while a Worker loads for a waiting key waits its turn', () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 1 });
  submit('A', 'a1');
  p.loaded(slot('A'));
  submit('B', 'b1');
  taken();
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['end A', 'start B']);
  // B loads; C comes while B's Worker is busy, then D.
  submit('C', 'c1');
  submit('D', 'd1');
  p.loaded(slot('B'));
  p.finished(slot('B'));
  assert.deepEqual(taken(), ['run B b1', 'end B', 'start C']);
});

test('an idle Worker is ended idleMs after its last request ended; one running or with requests queued is not', () => {
  const { pool: p, clock, slot, submit, taken } = setUp({ idleMs: 1000 });
  submit('A', 'a1');
  submit('B', 'b1');
  submit('B', 'b2');
  p.loaded(slot('A'));
  p.loaded(slot('B'));
  clock.advance(100);
  p.finished(slot('B'));
  taken();
  // B runs b2 until 2500; A runs a1 throughout.
  clock.advance(2400);
  assert.deepEqual(taken(), []);
  p.finished(slot('B'));
  clock.advance(999);
  assert.deepEqual(taken(), []);
  clock.advance(1);
  assert.deepEqual(taken(), ['end B']);
  clock.advance(10_000);
  assert.deepEqual(taken(), []);
  p.finished(slot('A'));
  clock.advance(1000);
  assert.deepEqual(taken(), ['end A']);
  assert.deepEqual(p.instances(), []);
  assert.equal(clock.armed, 0, 'no timer once no Worker is left');
});

test('a Worker is used as it loads: ended idleMs after, if every request it had was dropped', () => {
  const { pool: p, clock, slot, submit, taken } = setUp({ idleMs: 500 });
  submit('A', 'a1!');
  clock.advance(200);
  p.loaded(slot('A'));
  clock.advance(499);
  assert.deepEqual(taken(), ['start A', 'drop A a1!']);
  clock.advance(1);
  assert.deepEqual(taken(), ['end A']);
});

test('idleMs 0 ends a Worker at the next tick after its use; Infinity arms no timer', () => {
  const zero = setUp({ idleMs: 0 });
  zero.submit('A', 'a1');
  zero.pool.loaded(zero.slot('A'));
  zero.pool.finished(zero.slot('A'));
  assert.deepEqual(zero.taken(), ['start A', 'run A a1']);
  zero.clock.advance(0);
  assert.deepEqual(zero.taken(), ['end A']);

  const never = setUp({ idleMs: Infinity });
  never.submit('A', 'a1');
  never.pool.loaded(never.slot('A'));
  never.pool.finished(never.slot('A'));
  assert.equal(never.clock.armed, 0);
});

test("a Worker lost with requests queued: they go on, in order, on a new Worker of the key", () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 1 });
  submit('A', 'a1');
  submit('A', 'a2');
  submit('A', 'a3');
  p.loaded(slot('A'));
  submit('B', 'b1');
  const lost = slot('A');
  taken();
  assert.deepEqual(p.end(lost, true), []);
  assert.deepEqual(taken(), ['end A', 'start A']);
  assert.notEqual(slot('A'), lost);
  p.loaded(slot('A'));
  assert.deepEqual(taken(), ['run A a2']);
  // The old slot's work is over: nothing it reports moves the pool.
  p.finished(lost);
  assert.deepEqual(taken(), []);
  p.finished(slot('A'));
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['run A a3', 'end A', 'start B']);
});

test("a Worker ended without requeue gives back its queued requests, and its room goes to the first waiting key", () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 1 });
  submit('A', 'a1');
  submit('A', 'a2');
  submit('B', 'b1');
  taken();
  assert.deepEqual(p.end(slot('A'), false), ['a1', 'a2']);
  assert.deepEqual(taken(), ['end A', 'start B']);
  const b = slot('B');
  assert.deepEqual(p.end(b, false), ['b1']);
  assert.deepEqual(p.end(b, false), [], 'ending it again does nothing');
  assert.deepEqual(taken(), ['end B']);
  assert.deepEqual(p.instances(), []);
});

test('a key is known while it has a Worker or waits for one, and not once its Worker is ended', () => {
  const { pool: p, slot, submit } = setUp({ maxInstances: 1 });
  assert.equal(p.has('A'), false);
  submit('A', 'a1');
  submit('B', 'b1');
  assert.equal(p.has('A'), true, 'A has a Worker');
  assert.equal(p.has('B'), true, 'B waits');
  p.loaded(slot('A'));
  p.finished(slot('A'));
  assert.equal(p.has('A'), false, "A's Worker was ended for B");
  assert.equal(p.has('B'), true);
});

test("a request a Worker did not run goes back to the head of its key's queue, on a new Worker", () => {
  const { pool: p, slot, submit, taken } = setUp({ maxInstances: 1 });
  submit('A', 'a1');
  submit('A', 'a2');
  p.loaded(slot('A'));
  submit('B', 'b1');
  const first = slot('A');
  taken();
  p.retry(first);
  assert.deepEqual(taken(), ['end A', 'start A']);
  p.loaded(slot('A'));
  assert.deepEqual(taken(), ['run A a1']);
  p.finished(slot('A'));
  p.finished(slot('A'));
  assert.deepEqual(taken(), ['run A a2', 'end A', 'start B']);
});

test('a halted pool starts and runs nothing more, and arms no timer', () => {
  const { pool: p, clock, slot, submit, taken } = setUp({ maxInstances: 1, idleMs: 100 });
  submit('A', 'a1');
  submit('A', 'a2');
  submit('B', 'b1');
  p.loaded(slot('A'));
  taken();
  p.halt();
  assert.deepEqual(p.waiters(), []);
  p.finished(slot('A'));
  assert.deepEqual(taken(), []);
  assert.deepEqual(p.end(slot('A'), true), ['a2']);
  assert.deepEqual(taken(), ['end A']);
  clock.advance(1000);
  assert.equal(clock.armed, 0);
  assert.throws(() => submit('C', 'c1'), /^Error: the pool is halted/);
  assert.deepEqual(taken(), []);
});

test('the Pool refuses options it cannot use, naming them', () => {
  const clock = testClock();
  const effects = { spawn() {}, dispatch() {}, terminate() {} };
  for (const [options, message] of [
    [{ maxInstances: 0, idleMs: 1 }, /^TypeError: maxInstances: an integer of at least 1 \(got 0\)/],
    [{ maxInstances: 1.5, idleMs: 1 }, /^TypeError: maxInstances: an integer of at least 1 \(got 1.5\)/],
    [{ maxInstances: 1, idleMs: -1 }, /^TypeError: idleMs: a number of milliseconds, at least 0, or Infinity \(got -1\)/],
    [{ maxInstances: 1, idleMs: NaN }, /^TypeError: idleMs: .* \(got NaN\)/],
    // The hosts fill in the defaults; the Pool takes none.
    [{ idleMs: 1 }, /^TypeError: maxInstances: an integer of at least 1 \(got undefined\)/],
    [{ maxInstances: 1 }, /^TypeError: idleMs: .* \(got undefined\)/],
  ]) {
    assert.throws(() => new Pool({ ...options, clock, ...effects }), (error) => message.test(`${error.name}: ${error.message}`));
  }
});
