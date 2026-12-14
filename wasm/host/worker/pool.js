// The Worker host's routing and pool policy (PROTOCOL.md, "Routing" and
// "The pool"): which key's request runs where and when, which instance
// Worker to start and which to end. No Worker, message or memory is touched
// here: the coordinator (coordinator.js) passes in the effects, and a clock,
// so the policy is tested in one thread with a clock the test moves
// (pool.test.mjs).
//
// A slot is a key's instance Worker: {key, meta, queue, running, loading,
// ended, lastUsed}. Its requests run one at a time, in the order submitted;
// distinct keys' at once. At most `maxInstances` slots are alive. A new key
// takes the room of the idle slot used least recently (an idle slot is
// loaded and runs nothing, so has nothing queued); when none is idle,
// the key waits, in the order keys came, until a slot goes idle, which is
// then ended for it. A slot idle for `idleMs` since its last use is ended. A
// slot is used when it loads and when a request of its ends.
//
// A plain script: under CommonJS it is the module's exports; otherwise it
// sets globalThis.GplBoundaryWorkerPool.

(function (root, define) {
  const api = define();
  if (typeof module === 'object' && module !== null && module.exports) {
    module.exports = api;
  } else {
    root.GplBoundaryWorkerPool = api;
  }
})(globalThis, () => {
  'use strict';

  // The longest delay a timer takes (a longer one fires at once).
  const MAX_DELAY = 2 ** 31 - 1;

  class Pool {
    // `clock`: {now() (ms), setTimeout(fn, ms), clearTimeout(handle)}.
    // The effects, each called with a slot:
    //   spawn(slot): start the slot's Worker (it may throw: the slot is then
    //     not added); call loaded(slot) once it can run requests.
    //   dispatch(slot, request): run `request` on the slot, and call
    //     finished(slot) once it is done; return false to drop it instead
    //     (the slot's next runs).
    //   terminate(slot): end the slot's Worker.
    constructor({ maxInstances, idleMs, clock, spawn, dispatch, terminate }) {
      if (!Number.isInteger(maxInstances) || maxInstances < 1) {
        throw new TypeError(`maxInstances: an integer of at least 1 (got ${maxInstances})`);
      }
      if (typeof idleMs !== 'number' || Number.isNaN(idleMs) || idleMs < 0) {
        throw new TypeError(`idleMs: a number of milliseconds, at least 0, or Infinity (got ${idleMs})`);
      }
      this.maxInstances = maxInstances;
      this.idleMs = idleMs;
      this.clock = clock;
      this.effects = { spawn, dispatch, terminate };
      // The live slots, and the keys waiting for one, each in the order
      // they came.
      this.slots = new Map();
      this.waiting = new Map();
      this.uses = 0;
      this.timer = null;
      this.halted = false;
    }

    // Queue `request` on `key` (`meta` describes the key, kept on its slot).
    submit(key, meta, request) {
      if (this.halted) {
        throw new Error('the pool is halted');
      }
      const slot = this.slots.get(key);
      if (slot !== undefined) {
        slot.queue.push(request);
        this.pump(slot);
        return;
      }
      const waiter = this.waiting.get(key);
      if (waiter !== undefined) {
        waiter.queue.push(request);
        return;
      }
      // Keys wait only while no slot has room (each end and each idle slot
      // admits them), so a new key cannot pass one that waits.
      if (this.room()) {
        this.open(key, meta, [request]);
        return;
      }
      this.waiting.set(key, { key, meta, queue: [request] });
    }

    // The slot's Worker can run requests.
    loaded(slot) {
      slot.loading = false;
      this.touch(slot);
      this.pump(slot);
    }

    // The slot's running request is done.
    finished(slot) {
      slot.running = null;
      this.touch(slot);
      this.pump(slot);
    }

    // End the slot's Worker. With `requeue` (and the pool not halted) its
    // queued requests go on, in order, on a new slot of its key; otherwise
    // they are returned, for the caller to answer. Its room goes to the
    // first waiting key.
    end(slot, requeue) {
      if (slot.ended) {
        return [];
      }
      this.remove(slot);
      let left = slot.queue.splice(0);
      if (requeue && !this.halted && left.length > 0) {
        this.open(slot.key, slot.meta, left);
        left = [];
      }
      this.admit();
      this.arm();
      return left;
    }

    // The slot's running request did not run (its Worker refused it): it
    // goes back to the head of its key's queue, and the slot is ended, its
    // requests going on, in order, on a new slot.
    retry(slot) {
      slot.queue.unshift(slot.running);
      slot.running = null;
      return this.end(slot, true);
    }

    // Whether `key` has a slot, or waits for one.
    has(key) {
      return this.slots.has(key) || this.waiting.has(key);
    }

    // Start nothing more: the waiting keys are dropped (their requests are
    // the caller's to answer), and no timer is armed. Slots are ended only
    // by end().
    halt() {
      this.halted = true;
      this.waiting.clear();
      this.disarm();
    }

    // The live slots, and the waiting keys ({key, meta, queue}), in the
    // order they came.
    instances() {
      return [...this.slots.values()];
    }

    waiters() {
      return [...this.waiting.values()];
    }

    // End every slot idle for idleMs.
    sweep() {
      const now = this.clock.now();
      for (const slot of this.instances()) {
        if (this.idle(slot) && now - slot.lastUsed >= this.idleMs) {
          this.remove(slot);
        }
      }
      this.arm();
    }

    // Run the slot's next request, if it is free; once it has none, it is
    // idle: ended for the first waiting key, or left to the idle timer. An
    // ended slot has nothing queued (end takes its queue; a slot is removed
    // otherwise only when idle), so it runs nothing more.
    pump(slot) {
      if (slot.loading || slot.running !== null || this.halted) {
        return;
      }
      while (slot.queue.length > 0) {
        const request = slot.queue.shift();
        slot.running = request;
        if (this.effects.dispatch(slot, request) !== false) {
          return;
        }
        slot.running = null;
      }
      if (this.waiting.size > 0) {
        this.end(slot, false);
      } else {
        this.arm();
      }
    }

    // Not loading, and running nothing: a slot that is not halted has
    // nothing queued then (pump runs its next).
    idle(slot) {
      return !slot.ended && !slot.loading && slot.running === null;
    }

    // Whether a new slot fits: below maxInstances, or once the idle slot
    // used least recently is ended.
    room() {
      if (this.slots.size < this.maxInstances) {
        return true;
      }
      let oldest = null;
      for (const slot of this.slots.values()) {
        if (this.idle(slot) && (oldest === null || slot.recency < oldest.recency)) {
          oldest = slot;
        }
      }
      if (oldest === null) {
        return false;
      }
      this.remove(oldest);
      return true;
    }

    // Give the room there is to the waiting keys, in the order they came.
    admit() {
      while (!this.halted && this.waiting.size > 0 && this.room()) {
        const [key, waiter] = this.waiting.entries().next().value;
        this.waiting.delete(key);
        this.open(key, waiter.meta, waiter.queue);
      }
    }

    open(key, meta, queue) {
      const slot = { key, meta, queue, running: null, loading: true, ended: false, lastUsed: 0, recency: 0 };
      this.touch(slot);
      this.effects.spawn(slot);
      this.slots.set(key, slot);
    }

    remove(slot) {
      slot.ended = true;
      if (this.slots.get(slot.key) === slot) {
        this.slots.delete(slot.key);
      }
      this.effects.terminate(slot);
    }

    touch(slot) {
      this.uses += 1;
      slot.lastUsed = this.clock.now();
      slot.recency = this.uses;
    }

    disarm() {
      if (this.timer !== null) {
        this.clock.clearTimeout(this.timer);
        this.timer = null;
      }
    }

    // Set the one timer for the first idle slot to reach idleMs unused.
    arm() {
      this.disarm();
      if (this.halted || !Number.isFinite(this.idleMs)) {
        return;
      }
      let due = Infinity;
      for (const slot of this.slots.values()) {
        if (this.idle(slot)) {
          due = Math.min(due, slot.lastUsed + this.idleMs);
        }
      }
      if (due === Infinity) {
        return;
      }
      const delay = Math.min(Math.max(due - this.clock.now(), 0), MAX_DELAY);
      this.timer = this.clock.setTimeout(() => {
        this.timer = null;
        this.sweep();
      }, delay);
    }
  }

  return { Pool };
});
