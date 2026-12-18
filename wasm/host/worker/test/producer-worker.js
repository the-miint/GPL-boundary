// A producer Worker for the Worker-host tests (hosts.mjs starts it): it
// stands in for the Worker that runs DuckDB. It starts a Worker host
// (../host.js), waits for it to be READY, and runs the steps it is posted
// through one of two producers, each written from ../PROTOCOL.md alone:
//   - js: this Worker's own code, blocking in Atomics.wait. Its memory is not
//     shared: the region is the memory the host creates, and it copies each
//     request and payload into it and each reply and output out of it, as
//     a JavaScript bridge in DuckDB's Worker would.
//   - c: producer.c, whose pthreads post mailboxes in the program's own
//     memory, the region (a C or C++ client in DuckDB's memory). Its loader
//     is named where this Worker is started: in a browser by the `loader`
//     parameter of the Worker's URL (each pthread runs this script at that
//     URL, named `em-pthread`, and only loads the loader), under node by its
//     workerData's `loader`.
// A classic script, run as a browser Worker or a node worker_threads Worker.
//
// Messages, each answered by {results} or {error}:
//   {open: {producer, families, coordinator, host, cWasm, waitReady}}:
//     start a host (`host`: more of its options, maxInstances and idleMs)
//     and wait for READY (unless `waitReady` is false): results null
//   {steps}: run the steps on the host opened: one result each
//   {refusals: {families, coordinator}}: what startWorkerHost throws for each
//     of a list of options it refuses
// Steps:
//   {jobs, threads, chain}: post the jobs (the c producer on `threads`
//     pthreads, the js one all at once: with `chain`, linked and pushed in
//     one compare-exchange, so the coordinator takes them as one list) and
//     report how each ended
//   {settled: {}}: the header, once it is no longer STARTING
//   {terminate: {}}: terminate the coordinator's Worker: the header after
//   {header: {waitMs}}: the header, then its state and heartbeat waitMs later
//   {grow: {bytes}}: grow the region; later jobs' mailboxes lie past its
//     size before
//   {wait: {ms}}: let ms pass
//   {oracle: {loader, wasm, request, payload}}: the module's reply to the
//     request, on an instance in this Worker
// A job: {request (an object; text, or an ArrayBuffer of bytes, sent as it
// is), payload (an ArrayBuffer), mode, then, after}. `mode` is normal,
// cancel-posted, cancel-sized, hold, request-outside, reply-outside,
// output-outside, next-outside, next-unaligned, next-self (pushed with a
// `next` that names no mailbox), cancel-queued (cancelled, still posted,
// once the job it is posted after is sized), late (buffered LATE_MS after
// it is seen sized) or push-late (buffered once seen sized, pushed LATE_MS
// later; its result's `pushedAt` is the state the mailbox was in then);
// late and push-late are the js producer's only. `then: 'fail'` sends the
// coordinator a message it does not know once a held job is sized; `after`
// names a job to post this one after (the js producer posts every job in
// order). The js producer's only: `reuse` names a job in whose mailbox this
// one is posted as soon as that job ends (DONE or FAILED; a refused push
// leaves it POSTED, the producer's, and it ends `watchMs` later, refused,
// with `later` the state its mailbox is in then); `rides` names a job this
// one is posted with, linked after it in the push that moves that job out
// of SIZED (one list). A job ends {outcome, failure, cancelledAt, reply,
// outputs, mailbox, order}: outcome done, failed, refused or timeout;
// order, 1 + how many of the step's jobs had ended before it.

'use strict';

(() => {
  const node = typeof importScripts !== 'function';

  if (!node && self.name === 'em-pthread') {
    importScripts(new URL(self.location.href).searchParams.get('loader'));
    return;
  }

  const threads = node ? require('node:worker_threads') : null;
  const here = (name) => new URL(name, self.location.href).href;
  if (!node) {
    importScripts(here('../../instance.js'), here('../host.js'));
  }
  const { Instance, loadFactory, moduleBytes, noCopies } = node ? require('../../instance.js') : self.GplBoundaryInstance;
  const { startWorkerHost } = node ? require('../host.js') : self.GplBoundaryWorkerHost;
  const cLoader = node ? threads.workerData?.loader : new URL(self.location.href).searchParams.get('loader');

  const post = (message) => (node ? threads.parentPort.postMessage(message) : self.postMessage(message));
  const now = () => performance.now();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  // ../PROTOCOL.md: the header's and a mailbox's fields (byte offsets), the
  // states and values.
  const HEADER = { magic: 0, version: 4, state: 8, heartbeat: 12, head: 16, failure: 20 };
  const MAILBOX = {
    state: 0,
    next: 4,
    request: 8,
    requestLength: 12,
    payload: 16,
    payloadLength: 20,
    replyLength: 24,
    outputCount: 28,
    failure: 32,
    reply: 36,
    outputs: 40,
  };
  const MAILBOX_SIZE = 128;
  const FREE = 0;
  const POSTED = 1;
  const SIZED = 2;
  const BUFFERED = 3;
  const DONE = 4;
  const FAILED = 5;
  const CANCELLED = 6;
  const READY = 1;
  const STARTING = 0;
  // The header's magic and the protocol's version this producer speaks.
  const MAGIC = 0x48574247;
  const HOST_VERSION = 1;
  const HEAD_CLOSED = 1;
  const OUTSIDE = 0xffffffc0;
  const STATE_NAMES = ['FREE', 'POSTED', 'SIZED', 'BUFFERED', 'DONE', 'FAILED', 'CANCELLED'];
  const MODES = [
    'normal',
    'cancel-posted',
    'cancel-sized',
    'hold',
    'request-outside',
    'reply-outside',
    'output-outside',
    'next-outside',
    'next-unaligned',
    'next-self',
    'cancel-queued',
  ];
  const OUTCOMES = [null, 'done', 'failed', 'refused', 'timeout'];
  // How long a `late` job stays sized before it is buffered, and a
  // `push-late` job buffered before it is pushed.
  const LATE_MS = 500;
  // How long a job may take before it is reported timed out.
  const JOB_TIMEOUT_MS = 30_000;
  // How long the host may take to become READY.
  const READY_TIMEOUT_MS = 60_000;

  function requestBytes(request) {
    if (request instanceof ArrayBuffer) {
      return new Uint8Array(request);
    }
    return encoder.encode(typeof request === 'string' ? request : JSON.stringify(request));
  }

  function parsed(bytes) {
    const text = decoder.decode(bytes);
    try {
      return JSON.parse(text);
    } catch {
      return text;
    }
  }

  // The region as the js producer allocates in it: from after the header
  // up, growing the memory as it needs; reset when a step's jobs have all
  // ended.
  class Region {
    constructor(memory, base) {
      this.memory = memory;
      this.start = base + 64;
      this.top = this.start;
      // A job that timed out leaves its buffers to the host.
      this.abandoned = false;
    }

    get bytes() {
      return new Uint8Array(this.memory.buffer);
    }

    get words() {
      return new Int32Array(this.memory.buffer);
    }

    alloc(size, align = 64) {
      const at = Math.ceil(this.top / align) * align;
      const end = at + Math.max(size, 1);
      const have = this.memory.buffer.byteLength;
      if (end > have) {
        this.memory.grow(Math.ceil((end - have) / 65536));
      }
      this.top = end;
      return at;
    }

    // Copy `bytes` (this Worker's own memory) into a new block.
    copyIn(bytes) {
      const at = this.alloc(bytes.length);
      this.bytes.set(bytes, at);
      return at;
    }

    reset() {
      if (!this.abandoned) {
        this.top = this.start;
      }
    }
  }

  // The js producer: post every job, then answer each as the host moves it,
  // blocking in Atomics.wait while none has moved.
  function runJs(host, region, jobs, chain = false) {
    const word = (at, field) => Atomics.load(region.words, (at + field) >>> 2) >>> 0;
    const store = (at, field, value) => {
      region.words[(at + field) >>> 2] = value;
    };
    const cas = (at, from, to) => Atomics.compareExchange(region.words, (at + MAILBOX.state) >>> 2, from, to);
    const head = (host.base + HEADER.head) >>> 2;
    // The `next` a job's mode gives its mailbox in place of `old`: unaligned,
    // it is inside the mailbox, where `next` would be its `reply` (0 as it is
    // posted), so a list followed would end there.
    const nextFor = (mode, at, old) =>
      ({ 'next-outside': OUTSIDE, 'next-unaligned': at + 32, 'next-self': at })[mode] ?? old;
    // Push `at`, and `rider` linked after it in the same compare-exchange.
    const push = (at, mode = 'normal', rider = null) => {
      for (;;) {
        const old = Atomics.load(region.words, head) >>> 0;
        if (old === HEAD_CLOSED) {
          return false;
        }
        store(at, MAILBOX.next, nextFor(mode, at, old));
        if (rider !== null) {
          store(rider, MAILBOX.next, at);
        }
        if (Atomics.compareExchange(region.words, head, old, rider ?? at) >>> 0 === old) {
          Atomics.notify(region.words, head);
          return true;
        }
      }
    };
    const cancel = (live, from) => {
      const was = cas(live.at, from, CANCELLED);
      if (was !== from) {
        return was;
      }
      live.cancelledAt = STATE_NAMES[from];
      if (from === SIZED) {
        pushOut(live);
      }
      return CANCELLED;
    };

    const deadline = now() + JOB_TIMEOUT_MS;
    let ended = 0;
    const lives = jobs.map((job, index) => ({
      job,
      index,
      mode: job.mode ?? 'normal',
      result: null,
      cancelledAt: null,
      at: null,
    }));
    // Write a job's request (and payload) into mailbox `at`, and store
    // POSTED.
    const post = (live, at) => {
      const request = requestBytes(live.job.request);
      const payload = live.job.payload ? new Uint8Array(live.job.payload) : new Uint8Array(0);
      live.at = at;
      region.bytes.fill(0, at, at + MAILBOX_SIZE);
      const requestAt = region.copyIn(request);
      store(at, MAILBOX.request, live.mode === 'request-outside' ? OUTSIDE : requestAt);
      store(at, MAILBOX.requestLength, request.length);
      store(at, MAILBOX.payload, payload.length > 0 ? region.copyIn(payload) : 0);
      store(at, MAILBOX.payloadLength, payload.length);
      Atomics.store(region.words, (at + MAILBOX.state) >>> 2, POSTED);
      live.state = POSTED;
    };
    // A refused push leaves the mailbox the producer's: a reused one stays
    // POSTED and is watched (an answer to it would answer a mailbox the host
    // never took); any other is set FREE.
    const refuse = (live) => {
      if (live.job.reuse !== undefined) {
        live.refusedAt = now();
        return;
      }
      Atomics.store(region.words, (live.at + MAILBOX.state) >>> 2, FREE);
      live.result = { outcome: 'refused' };
    };
    // Push a job's mailbox out of SIZED, with the job that rides with it
    // posted and linked after it.
    function pushOut(live) {
      const rider = lives.find((other) => other.job.rides === live.index && other.at === null);
      if (rider !== undefined) {
        post(rider, region.alloc(MAILBOX_SIZE));
      }
      if (!push(live.at, 'normal', rider?.at ?? null) && rider !== undefined) {
        refuse(rider);
      }
    }
    for (const live of lives) {
      if (live.job.reuse === undefined && live.job.rides === undefined) {
        post(live, region.alloc(MAILBOX_SIZE));
      }
    }
    const posted = lives.filter((live) => live.at !== null);
    if (chain) {
      // Each mailbox's `next` the one before it, the first's the old head.
      for (;;) {
        const old = Atomics.load(region.words, head) >>> 0;
        if (old === HEAD_CLOSED) {
          posted.forEach(refuse);
          break;
        }
        posted.forEach((live, i) => store(live.at, MAILBOX.next, i === 0 ? old : posted[i - 1].at));
        const last = posted[posted.length - 1].at;
        if (Atomics.compareExchange(region.words, head, old, last) >>> 0 === old) {
          Atomics.notify(region.words, head);
          break;
        }
      }
    }
    for (const live of posted) {
      if (live.result !== null) {
        continue;
      }
      if (!chain && !push(live.at, live.mode)) {
        refuse(live);
      } else if (live.mode === 'cancel-posted') {
        live.state = cancel(live, POSTED);
      }
    }

    // Act on a job's state: true if it moved on.
    const act = (live) => {
      const state = live.state;
      if (live.bufferedAt !== undefined && live.pushedAt === undefined) {
        if (now() - live.bufferedAt < LATE_MS) {
          return false;
        }
        live.pushedAt = STATE_NAMES[state];
        pushOut(live);
        return true;
      }
      if (state === POSTED && live.mode === 'cancel-queued') {
        const first = lives[live.job.after];
        if (first.state !== POSTED) {
          live.state = cancel(live, POSTED);
          return true;
        }
        return false;
      }
      if (state === SIZED && live.mode === 'late') {
        live.sizedAt ??= now();
        if (now() - live.sizedAt < LATE_MS) {
          return false;
        }
      }
      if (state === SIZED && live.mode !== 'hold') {
        if (live.mode === 'cancel-sized' || live.mode === 'cancel-posted' || live.mode === 'cancel-queued') {
          live.state = cancel(live, SIZED);
          return true;
        }
        const replyLength = word(live.at, MAILBOX.replyLength);
        const count = word(live.at, MAILBOX.outputCount);
        live.reply = { at: region.alloc(replyLength), length: replyLength };
        store(live.at, MAILBOX.reply, live.mode === 'reply-outside' ? OUTSIDE : live.reply.at);
        live.outputs = [];
        for (let i = 0; i < count; i++) {
          const size = word(live.at, MAILBOX.outputs + 8 * i);
          const at = region.alloc(size);
          live.outputs.push({ at, size });
          const outside = live.mode === 'output-outside' && i === count - 1;
          store(live.at, MAILBOX.outputs + 8 * i + 4, outside ? OUTSIDE : at);
        }
        const was = cas(live.at, SIZED, BUFFERED);
        if (was !== SIZED) {
          live.state = was;
          return true;
        }
        live.state = BUFFERED;
        if (live.mode === 'push-late') {
          live.bufferedAt = now();
        } else {
          pushOut(live);
        }
        return true;
      }
      if (state === DONE || state === FAILED) {
        const result = { outcome: state === DONE ? 'done' : 'failed', cancelledAt: live.cancelledAt };
        if (state === DONE) {
          result.reply = parsed(region.bytes.slice(live.reply.at, live.reply.at + live.reply.length));
          result.outputs = live.outputs.map(({ at, size }) => region.bytes.slice(at, at + size).buffer);
        } else {
          result.failure = word(live.at, MAILBOX.failure);
        }
        if (live.pushedAt !== undefined) {
          result.pushedAt = live.pushedAt;
        }
        result.mailbox = live.at;
        ended += 1;
        result.order = ended;
        live.result = result;
        for (const next of lives) {
          if (next.job.reuse === live.index) {
            post(next, live.at);
            if (!push(next.at)) {
              refuse(next);
            }
          }
        }
        return true;
      }
      return false;
    };

    for (;;) {
      let moved = false;
      for (const live of lives) {
        if (live.result !== null || live.at === null) {
          continue;
        }
        const state = word(live.at, MAILBOX.state);
        if (state !== live.state) {
          live.state = state;
        }
        if (live.refusedAt !== undefined) {
          if (now() - live.refusedAt >= (live.job.watchMs ?? 0)) {
            live.result = { outcome: 'refused', later: STATE_NAMES[state], mailbox: live.at };
            moved = true;
          }
          continue;
        }
        const before = live.state;
        if (act(live)) {
          moved = true;
        } else if (before === SIZED && live.mode === 'hold' && !live.held) {
          live.held = true;
          if (live.job.then === 'fail') {
            host.worker.postMessage({ unknown: 'a message the coordinator does not know' });
          }
        }
      }
      const waiting = lives.filter((live) => live.result === null);
      if (waiting.length === 0) {
        break;
      }
      // A job still to be posted waits on one that is posted.
      const watched = waiting.find((live) => live.at !== null);
      if (now() > deadline || watched === undefined) {
        for (const live of waiting) {
          live.result = { outcome: 'timeout', state: STATE_NAMES[live.state] };
        }
        region.abandoned = true;
        break;
      }
      if (!moved) {
        Atomics.wait(region.words, (watched.at + MAILBOX.state) >>> 2, watched.state, 5);
      }
    }
    return lives.map((live) => live.result);
  }

  // Refuse a step that asks the c producer for a job mode or field that
  // only the js producer has: run otherwise, the step would not take the
  // path its case names. (`chain` is how the js producer posts its jobs at
  // once; the c producer posts them at once on its pthreads.)
  function refuseJsOnly(step) {
    for (const job of step.jobs) {
      if (!MODES.includes(job.mode ?? 'normal')) {
        throw new Error(`producer: the c producer has no mode ${job.mode}`);
      }
      const field = ['reuse', 'rides', 'watchMs'].find((name) => job[name] !== undefined);
      if (field !== undefined) {
        throw new Error(`producer: the c producer has no job field ${field}`);
      }
    }
  }

  // The c producer: producer.c's exports, its memory the region.
  class CProducer {
    constructor(module, header) {
      this.module = module;
      this.header = header;
    }

    get view() {
      return new DataView(this.module.wasmMemory.buffer);
    }

    get bytes() {
      return new Uint8Array(this.module.wasmMemory.buffer);
    }

    get words() {
      return new Int32Array(this.module.wasmMemory.buffer);
    }

    copyIn(bytes) {
      const at = this.module._malloc(Math.max(bytes.length, 1));
      if (at === 0) {
        throw new Error(`producer: no room for ${bytes.length} bytes`);
      }
      this.bytes.set(bytes, at);
      return at;
    }

    // Run `jobs` on `count` pthreads; resolves with each job's result.
    async run(host, jobs, count, mailboxes) {
      const JOB = 124;
      const RUN = 32;
      const C = this.module;
      const blocks = [];
      const jobsAt = C._malloc(JOB * jobs.length);
      const runAt = C._malloc(RUN);
      this.bytes.fill(0, jobsAt, jobsAt + JOB * jobs.length);
      this.bytes.fill(0, runAt, runAt + RUN);
      jobs.forEach((job, i) => {
        const at = jobsAt + JOB * i;
        const request = requestBytes(job.request);
        const requestAt = this.copyIn(request);
        blocks.push(requestAt);
        const payload = job.payload ? new Uint8Array(job.payload) : null;
        const payloadAt = payload ? this.copyIn(payload) : 0;
        if (payloadAt !== 0) {
          blocks.push(payloadAt);
        }
        const view = this.view;
        view.setUint32(at, requestAt, true);
        view.setUint32(at + 4, request.length, true);
        view.setUint32(at + 8, payloadAt, true);
        view.setUint32(at + 12, payload ? payload.length : 0, true);
        view.setUint32(at + 16, MODES.indexOf(job.mode ?? 'normal'), true);
        view.setUint32(at + 20, mailboxes === null ? 0 : mailboxes(), true);
        view.setUint32(at + 24, job.after === undefined ? 0 : job.after + 1, true);
      });
      const view = this.view;
      view.setUint32(runAt, this.header, true);
      view.setUint32(runAt + 4, jobsAt, true);
      view.setUint32(runAt + 8, jobs.length, true);
      view.setUint32(runAt + 12, count, true);
      view.setUint32(runAt + 16, JOB_TIMEOUT_MS, true);
      const started = C._gbp_run(runAt);
      if (started === -1) {
        throw new Error('producer: not a Worker host it speaks to (magic or version)');
      }
      if (started !== 0) {
        throw new Error(`producer: a pthread did not start (error ${started})`);
      }
      // Watch held jobs: once sized, the coordinator is sent a message it
      // does not know.
      const watching = jobs
        .map((job, i) => ({ job, at: jobsAt + JOB * i }))
        .filter(({ job }) => job.mode === 'hold' && job.then === 'fail');
      const finished = (runAt + 24) >>> 2;
      const deadline = now() + JOB_TIMEOUT_MS + 5000;
      for (;;) {
        const done = Atomics.load(this.words, finished);
        if (done === count) {
          break;
        }
        for (const watched of watching) {
          const mailbox = this.view.getUint32(watched.at + 20, true);
          if (!watched.sent && mailbox !== 0 && Atomics.load(this.words, mailbox >>> 2) === SIZED) {
            watched.sent = true;
            host.worker.postMessage({ unknown: 'a message the coordinator does not know' });
          }
        }
        if (now() > deadline) {
          // What each job had reached: its outcome, or its mailbox's state.
          const states = jobs.map((_, i) => {
            const at = jobsAt + JOB * i;
            const mailbox = this.view.getUint32(at + 20, true);
            const outcome = OUTCOMES[this.view.getUint32(at + 32, true)];
            return `${i}: ${outcome ?? (mailbox ? STATE_NAMES[Atomics.load(this.words, mailbox >>> 2)] : 'not posted')}`;
          });
          const h = headerWords(this.module.wasmMemory, this.header);
          throw new Error(
            `producer: the run did not finish (${done} of ${count} threads; ${states.join(', ')}; header ${JSON.stringify(h)})`,
          );
        }
        const { async, value } = Atomics.waitAsync(this.words, finished, done, 5);
        if (async) {
          await value;
        }
      }
      const results = jobs.map((_, i) => {
        const at = jobsAt + JOB * i;
        const v = this.view;
        const outcome = OUTCOMES[v.getUint32(at + 32, true)];
        const result = { outcome, mailbox: v.getUint32(at + 20, true) };
        const order = v.getUint32(at + 120, true);
        if (order !== 0) {
          result.order = order;
        }
        // A mailbox the run allocated, once the host has given it back.
        if (mailboxes === null && result.mailbox !== 0 && (outcome === 'done' || outcome === 'failed')) {
          blocks.push(result.mailbox);
        }
        const cancelledAt = v.getUint32(at + 40, true);
        if (cancelledAt !== 0) {
          result.cancelledAt = STATE_NAMES[cancelledAt];
        }
        if (outcome === 'failed') {
          result.failure = v.getUint32(at + 36, true);
        }
        if (outcome === 'done') {
          const reply = v.getUint32(at + 44, true);
          result.reply = parsed(this.bytes.slice(reply, reply + v.getUint32(at + 48, true)));
          blocks.push(reply);
          result.outputs = [];
          for (let k = 0; k < v.getUint32(at + 52, true); k++) {
            const data = v.getUint32(at + 56 + 8 * k, true);
            const size = v.getUint32(at + 60 + 8 * k, true);
            result.outputs.push(this.bytes.slice(data, data + size).buffer);
            blocks.push(data);
          }
        }
        return result;
      });
      for (const block of [...blocks, jobsAt, runAt]) {
        C._free(block);
      }
      return results;
    }
  }

  // The module's reply to `request` on an instance in this Worker, with its
  // outputs' bytes.
  async function oracle({ loader, wasm, request, payload }) {
    const copies = noCopies();
    const entry = { factory: loadFactory('oracle', loader), wasm: await moduleBytes('oracle', wasm) };
    const instance = new Instance('oracle', entry, copies);
    return instance.call(request, new Uint8Array(payload ?? 0), (reply) => ({
      reply,
      outputs: (reply.outputs ?? []).map(({ ptr, size }) => {
        const bytes = new Uint8Array(size);
        instance.copyOut(ptr, size, bytes);
        return bytes.buffer;
      }),
    }));
  }

  function headerWords(memory, base) {
    const words = new Uint32Array(memory.buffer, base, 16);
    const read = (field) => Atomics.load(words, field >>> 2);
    return {
      magic: read(HEADER.magic),
      version: read(HEADER.version),
      state: read(HEADER.state),
      heartbeat: read(HEADER.heartbeat),
      head: read(HEADER.head),
      failure: read(HEADER.failure),
    };
  }

  // Wait, without blocking this Worker (whose event loop must turn for the
  // host's coordinator to start), for the header to leave STARTING.
  async function ready(memory, base) {
    // The header's magic and version are written before startWorkerHost
    // returns: a host of another kind is refused before any wait.
    const written = headerWords(memory, base);
    if (written.magic !== MAGIC || written.version !== HOST_VERSION) {
      throw new Error(`not a Worker host this producer speaks to: ${JSON.stringify(written)}`);
    }
    const words = new Int32Array(memory.buffer);
    const state = (base + HEADER.state) >>> 2;
    const deadline = now() + READY_TIMEOUT_MS;
    while (Atomics.load(words, state) === STARTING) {
      if (now() > deadline) {
        throw new Error(`the host did not become READY in ${READY_TIMEOUT_MS} ms`);
      }
      const { async, value } = Atomics.waitAsync(words, state, STARTING, 100);
      if (async) {
        await value;
      }
    }
    const header = headerWords(memory, base);
    if (header.state !== READY) {
      throw new Error(`the host is not READY: ${JSON.stringify(header)}`);
    }
  }

  // Wait, without blocking, for the header to leave STARTING: the header.
  async function settled(memory, base) {
    const words = new Int32Array(memory.buffer);
    const state = (base + HEADER.state) >>> 2;
    const deadline = now() + READY_TIMEOUT_MS;
    while (Atomics.load(words, state) === STARTING) {
      if (now() > deadline) {
        throw new Error(`the host did not leave STARTING in ${READY_TIMEOUT_MS} ms`);
      }
      const { async, value } = Atomics.waitAsync(words, state, STARTING, 100);
      if (async) {
        await value;
      }
    }
    return headerWords(memory, base);
  }

  // What startWorkerHost throws for each of a list of options it refuses
  // (null for one it took).
  function refusals({ families, coordinator }) {
    const shared = new WebAssembly.Memory({ initial: 1, maximum: 2, shared: true });
    const unshared = new WebAssembly.Memory({ initial: 1 });
    const [name] = Object.keys(families);
    const entry = families[name];
    const family = (changed) => ({ [name]: { ...entry, ...changed } });
    const cases = [
      ['options that are not an object', null],
      ['an unknown option', { families, coordinator, extra: 1 }],
      ['no families', { families: {}, coordinator }],
      ['a family with an unknown key', { families: { [name]: { ...entry, factory: 1 } }, coordinator }],
      ['a loader that is not a string', { families: family({ loader: 7 }), coordinator }],
      ['module bytes that are neither a URL nor bytes', { families: family({ wasm: 7 }), coordinator }],
      ['a region with an unknown key', { families, coordinator, region: { memory: shared, base: 0, size: 64 } }],
      ['a region whose memory is not shared', { families, coordinator, region: { memory: unshared, base: 0 } }],
      ['a base that is not a multiple of 64', { families, coordinator, region: { memory: shared, base: 32 } }],
      ['a base whose header is past the memory', { families, coordinator, region: { memory: shared, base: 65536 } }],
      ['maxInstances 0', { families, coordinator, maxInstances: 0 }],
      ['maxInstances that is not an integer', { families, coordinator, maxInstances: 1.5 }],
      ['a negative idleMs', { families, coordinator, idleMs: -1 }],
      ['an idleMs that is not a number', { families, coordinator, idleMs: '300' }],
    ];
    if (!node) {
      cases.push(['no coordinator, in a browser', { families }]);
    }
    return cases.map(([what, options]) => {
      try {
        startWorkerHost(options);
        return { what, threw: null };
      } catch (error) {
        return { what, threw: `${error.constructor.name}: ${error.message}` };
      }
    });
  }

  // The host the steps run on, its region, and the c producer if it is
  // that one's.
  let opened = null;

  async function open({ producer, families, coordinator, host: options = {}, cWasm, waitReady = true }) {
    let c = null;
    let host;
    if (producer === 'c') {
      const createProducer = node ? require(cLoader) : (importScripts(cLoader), self.createProducer);
      const module = await createProducer({ wasmBinary: cWasm });
      const header = module._gbp_header();
      c = new CProducer(module, header);
      host = startWorkerHost({ ...options, families, coordinator, region: { memory: module.wasmMemory, base: header } });
    } else {
      host = startWorkerHost({ ...options, families, coordinator });
    }
    if (waitReady) {
      await ready(host.memory, host.base);
    }
    // grownMailboxes: where the c producer's next mailboxes go once the
    // region has grown.
    opened = { c, host, region: new Region(host.memory, host.base), grownMailboxes: null };
    return null;
  }

  async function steps(list) {
    if (opened === null) {
      throw new Error('steps: no host opened');
    }
    const { c, host, region } = opened;
    const results = [];
    for (const step of list) {
      if (step.jobs) {
        let ended;
        if (c !== null) {
          refuseJsOnly(step);
          ended = await c.run(host, step.jobs, step.threads ?? 1, opened.grownMailboxes);
        } else {
          ended = runJs(host, region, step.jobs, step.chain === true);
          region.reset();
        }
        results.push(ended);
      } else if (step.header) {
        const first = headerWords(host.memory, host.base);
        await new Promise((resolve) => setTimeout(resolve, step.header.waitMs));
        results.push({ ...first, later: headerWords(host.memory, host.base) });
      } else if (step.grow) {
        const before = host.memory.buffer.byteLength;
        if (c !== null) {
          const block = c.module._gbp_grow(step.grow.bytes);
          if (block === 0) {
            throw new Error(`producer: could not grow by ${step.grow.bytes} bytes`);
          }
          // Mailboxes at the block's end, past the memory's size before.
          let next = Math.floor((block + step.grow.bytes - MAILBOX_SIZE) / 64) * 64;
          opened.grownMailboxes = () => {
            const at = next;
            next -= MAILBOX_SIZE;
            return at;
          };
        } else {
          host.memory.grow(Math.ceil(step.grow.bytes / 65536));
          region.start = before;
          region.top = before;
        }
        results.push({ before, after: host.memory.buffer.byteLength });
      } else if (step.wait) {
        await new Promise((resolve) => setTimeout(resolve, step.wait.ms));
        results.push(null);
      } else if (step.settled) {
        results.push(await settled(host.memory, host.base));
      } else if (step.terminate) {
        // Under node the promise settles once the Worker has stopped and its
        // exit has been handled; a browser gives no such signal.
        await host.worker.terminate();
        await new Promise((resolve) => setTimeout(resolve, 100));
        results.push(headerWords(host.memory, host.base));
      } else if (step.oracle) {
        results.push(await oracle(step.oracle));
      } else {
        throw new Error(`not a step: ${JSON.stringify(Object.keys(step))}`);
      }
    }
    return results;
  }

  async function handle(message) {
    try {
      if (message?.open !== undefined) {
        post({ results: await open(message.open) });
      } else if (message?.steps !== undefined) {
        post({ results: await steps(message.steps) });
      } else if (message?.refusals !== undefined) {
        post({ results: refusals(message.refusals) });
      } else {
        throw new Error(`not a message: ${JSON.stringify(Object.keys(message ?? {}))}`);
      }
    } catch (error) {
      post({ error: error?.stack ?? String(error) });
    }
  }

  if (node) {
    threads.parentPort.on('message', handle);
  } else {
    self.onmessage = (event) => handle(event.data);
  }
})();
