// The Worker host's coordinator (PROTOCOL.md), started by startWorkerHost
// (host.js). It loads every family's module and keeps an instance of each
// (with no pool of threads) to answer init, describe and fingerprints; it
// takes the mailboxes producers post, and runs each batch on the instance
// Worker of its key (instance-worker.js), as the pool's policy has it
// (pool.js): one at a time per key, in the order they were posted, distinct
// keys at once, at most maxInstances Workers. Its first message is {start:
// {families, memory, base, maxInstances, idleMs}}; any other message is a
// fault of its host's, and fails it.
//
// A classic script, run as a browser Worker or a node worker_threads Worker.

'use strict';

(() => {
  const node = typeof importScripts !== 'function';
  const threads = node ? require('node:worker_threads') : null;
  const here = (name) => (node ? require('node:path').join(__dirname, name) : new URL(name, self.location.href).href);
  if (!node) {
    importScripts(here('../instance.js'), here('host.js'), here('pool.js'));
  }
  const { ABI_VERSION, Instance, Refusal, refusal, unknownTool, copyOf, loadFactory, moduleBytes, pathError, directories, tally } = node
    ? require('../instance.js')
    : self.GplBoundaryInstance;
  const { LAYOUT, HOST_VERSION } = node ? require('./host.js') : self.GplBoundaryWorkerHost;
  const { Pool } = node ? require('./pool.js') : self.GplBoundaryWorkerPool;
  const { HEADER, HOST, HOST_FAILURE, MAILBOX, STATE, FAILURE } = LAYOUT;
  const INSTANCE_WORKER = here('instance-worker.js');
  // How long the fallback wait (without Atomics.waitAsync) blocks before it
  // yields to the event loop.
  const FALLBACK_SLICE_MS = 10;

  const encoder = new TextEncoder();
  const decoder = new TextDecoder('utf-8', { fatal: true });

  // The region, viewed afresh once an offset passes the length last seen.
  let memory = null;
  let base = 0;
  let bytes = null;
  let words = null;

  function refresh() {
    bytes = new Uint8Array(memory.buffer);
    words = new Int32Array(memory.buffer);
  }

  // Whether `length` bytes at `offset` are inside the region, summed as
  // doubles (32-bit sums would wrap at 4 GiB).
  function inside(offset, length) {
    const end = offset + length;
    if (end > bytes.length) {
      refresh();
    }
    return end <= bytes.length;
  }

  const headerWord = (name) => (base + HEADER[name]) >>> 2;
  const stateOf = (at) => Atomics.load(words, at >>> 2) >>> 0;
  const field = (at, name) => words[(at + MAILBOX[name]) >>> 2] >>> 0;
  const setField = (at, name, value) => {
    words[(at + MAILBOX[name]) >>> 2] = value;
  };
  const outputField = (at, i, which) => (at + MAILBOX.outputs + 8 * i + (which === 'size' ? 0 : 4)) >>> 2;

  // Move mailbox `at` from `from` to `to` and wake its producer: false if it
  // was not in `from`.
  function move(at, from, to) {
    if (Atomics.compareExchange(words, at >>> 2, from, to) >>> 0 !== from) {
      return false;
    }
    Atomics.notify(words, at >>> 2);
    return true;
  }

  // Set mailbox `at` FAILED with `code`, from whichever state of the host's
  // it is in; nothing if it is the producer's.
  function failMailbox(at, code) {
    for (;;) {
      const state = stateOf(at);
      if (![STATE.POSTED, STATE.SIZED, STATE.BUFFERED, STATE.CANCELLED].includes(state)) {
        return;
      }
      setField(at, 'failure', code);
      if (move(at, state, STATE.FAILED)) {
        return;
      }
    }
  }

  let hostState = HOST.STARTING;
  // Every family: its loader, its module's bytes, its factory, and the
  // instance that answers init, describe and fingerprints.
  const families = new Map();
  const toolFamily = new Map();
  const descriptions = new Map();
  let initReply = null;
  const copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
  // The copies made by instance Workers that have ended; a live one's are
  // its slot's, as it last reported them.
  const retired = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
  // The requests the host holds, by mailbox offset, until DONE or FAILED.
  // A request's phase: taken, queued (on its key's Worker, or its key
  // waiting for one), running (a call in its Worker), sized (the producer
  // allocates), giving (its Worker copies the outputs), freeing (its Worker
  // frees them, the mailbox to be failed: discard).
  const held = new Map();
  // The instance Workers, a slot each (pool.js), once the host has
  // started.
  let pool = null;
  // The files the host put: path → its one copy, in shared memory, mounted
  // in every instance Worker; and the directories every instance starts
  // with.
  const files = new Map();
  let freshDirectories = null;
  // The close request, once taken.
  let closing = null;

  // Fail the host: the header FAILED with `code`, every later push refused,
  // and every mailbox it holds or finds on the list (`also`) FAILED, a close
  // waiting to drain among them. A busy request is failed when its Worker
  // answers (see busy); one with no live Worker (none, or the host failing
  // as it starts the key's next Worker) is failed now.
  function failHost(code, reason, also = []) {
    if (hostState === HOST.FAILED || hostState === HOST.CLOSED) {
      return;
    }
    globalThis.console?.error(`gpl-boundary Worker host: ${reason}`);
    hostState = HOST.FAILED;
    if (words === null) {
      return;
    }
    Atomics.store(words, headerWord('failure'), code);
    Atomics.store(words, headerWord('state'), HOST.FAILED);
    const top = Atomics.exchange(words, headerWord('head'), LAYOUT.HEAD_CLOSED) >>> 0;
    for (const at of [...also, ...list(top).found]) {
      if (!held.has(at)) {
        failMailbox(at, FAILURE.HOST);
      }
    }
    closing = null;
    for (const entry of [...held.values()]) {
      if (busy(entry) && entry.slot !== null && !entry.slot.ended) {
        entry.failing = FAILURE.HOST;
      } else {
        failMailbox(entry.at, FAILURE.HOST);
        held.delete(entry.at);
      }
    }
    pool?.halt();
    for (const slot of pool?.instances() ?? []) {
      if (!(slot.running !== null && busy(slot.running))) {
        pool.end(slot, false);
      }
    }
    Atomics.notify(words, headerWord('state'));
  }

  // The mailboxes on the list from `top`, in the order they were pushed;
  // `broken` if a link is not a mailbox inside the region, or comes back.
  function list(top) {
    const found = [];
    const seen = new Set();
    let broken = false;
    for (let at = top; at !== 0; at = field(at, 'next')) {
      if (at % LAYOUT.MAILBOX_ALIGN !== 0 || !inside(at, LAYOUT.MAILBOX_SIZE) || seen.has(at)) {
        broken = true;
        break;
      }
      seen.add(at);
      found.push(at);
    }
    return { found: found.reverse(), broken };
  }

  // One pass: count the heartbeat up, take the list, handle each mailbox.
  function pass() {
    Atomics.add(words, headerWord('heartbeat'), 1);
    const top = Atomics.exchange(words, headerWord('head'), 0) >>> 0;
    if (top === 0) {
      return;
    }
    const { found, broken } = list(top);
    if (broken) {
      failHost(HOST_FAILURE.LIST, `a mailbox list the host could not follow, from ${top}`, found);
      return;
    }
    for (let i = 0; i < found.length; i++) {
      try {
        receive(found[i]);
      } catch (error) {
        // The mailboxes after it are off the list: the host's failure
        // answers them.
        failHost(HOST_FAILURE.EXCEPTION, `an exception in the coordinator: ${error?.stack ?? error}`, found.slice(i));
        return;
      }
      if (hostState !== HOST.READY) {
        return;
      }
    }
  }

  function receive(at) {
    const entry = held.get(at);
    const state = stateOf(at);
    if (entry !== undefined) {
      if (state === STATE.BUFFERED && entry.phase === 'sized') {
        buffered(entry);
      } else if (state === STATE.CANCELLED) {
        cancelled(entry);
      }
      return;
    }
    if (state === STATE.POSTED) {
      take(at);
    } else if (state === STATE.CANCELLED) {
      // Cancelled before the host took it.
      failMailbox(at, FAILURE.CANCELLED);
    }
  }

  // What each request kind takes: a required string (string!), a JSON value
  // (json), an unsigned integer (uint).
  const KINDS = {
    init: {},
    describe: { tool: 'string!' },
    batch: { tool: 'string!', config: 'json', batch_id: 'uint', session: 'uint' },
    stats: {},
    put_file: { path: 'string!' },
    remove_file: { path: 'string!' },
    take_file: { tool: 'string!', config: 'json', session: 'uint', path: 'string!' },
    close: {},
  };

  // A request's kind and fields, or the error that refuses it.
  function readRequest(raw, withPayload) {
    let text;
    try {
      text = decoder.decode(raw);
    } catch {
      return { error: 'request: not UTF-8' };
    }
    let value;
    try {
      value = JSON.parse(text);
    } catch (error) {
      return { error: `request: not JSON (${error.message})` };
    }
    if (typeof value !== 'object' || value === null || Array.isArray(value) || Object.keys(value).length !== 1) {
      return { error: 'request: an object with one key, its kind' };
    }
    const [kind] = Object.keys(value);
    if (!Object.hasOwn(KINDS, kind)) {
      return { error: `request: unknown kind ${JSON.stringify(kind)} (it takes ${Object.keys(KINDS).join(', ')})` };
    }
    const spec = KINDS[kind];
    const fields = value[kind];
    if (typeof fields !== 'object' || fields === null || Array.isArray(fields)) {
      return { error: `request: ${kind}: an object` };
    }
    for (const key of Object.keys(fields)) {
      if (!Object.hasOwn(spec, key)) {
        return { error: `request: ${kind}: unknown field ${JSON.stringify(key)}` };
      }
    }
    for (const [key, type] of Object.entries(spec)) {
      const given = fields[key];
      if (given === undefined) {
        if (type.endsWith('!')) {
          return { error: `request: ${kind}: missing field ${JSON.stringify(key)}` };
        }
      } else if (type.startsWith('string') && typeof given !== 'string') {
        return { error: `request: ${kind}.${key}: a string` };
      } else if (type === 'uint' && !(Number.isSafeInteger(given) && given >= 0)) {
        return { error: `request: ${kind}.${key}: an unsigned integer` };
      }
    }
    if (withPayload && kind !== 'batch' && kind !== 'put_file') {
      return { error: `request: ${kind} takes no payload (only batch and put_file do)` };
    }
    return { kind, fields };
  }

  // Take a newly posted mailbox.
  function take(at) {
    if (closing !== null) {
      failMailbox(at, FAILURE.CLOSED);
      return;
    }
    const request = field(at, 'request');
    const requestLength = field(at, 'requestLength');
    const payload = field(at, 'payload');
    const payloadLength = field(at, 'payloadLength');
    if (!inside(request, requestLength) || (payloadLength > 0 && !inside(payload, payloadLength))) {
      failMailbox(at, FAILURE.REGION);
      return;
    }
    const entry = { at, phase: 'taken', echo: {}, slot: null, heldOutputs: false, failing: null };
    held.set(at, entry);
    const read = readRequest(bytes.slice(request, request + requestLength), payloadLength > 0);
    if (read.error !== undefined) {
      answer(entry, refusal(read.error));
      return;
    }
    const { kind, fields } = read;
    if (kind === 'init') {
      answer(entry, copyOf(initReply));
    } else if (kind === 'describe') {
      const description = descriptions.get(fields.tool);
      answer(entry, description === undefined ? unknownTool(fields.tool) : copyOf(description));
    } else if (kind === 'batch') {
      entry.echo = fields.batch_id === undefined ? {} : { batch_id: fields.batch_id };
      route(entry, fields, payloadLength > 0 ? { offset: payload, length: payloadLength } : null);
    } else if (kind === 'stats') {
      answer(entry, stats());
    } else if (kind === 'put_file') {
      answer(entry, putFile(fields.path, payload, payloadLength));
    } else if (kind === 'remove_file') {
      answer(entry, removeFile(fields.path));
    } else if (kind === 'take_file') {
      takeFile(entry, fields);
    } else if (kind === 'close') {
      closing = entry;
      drained();
    } else {
      throw new Error(`request: kind ${kind} has no handler`);
    }
  }

  // Size the reply (and the outputs, as the instance holds them) in the
  // mailbox: SIZED, for the producer to allocate.
  function answer(entry, reply, outputs = []) {
    const at = entry.at;
    if (outputs.length > LAYOUT.MAX_OUTPUTS) {
      discard(entry, FAILURE.OUTPUTS);
      return;
    }
    entry.reply = encoder.encode(JSON.stringify(reply));
    entry.sizes = outputs.map(({ size }) => size);
    setField(at, 'replyLength', entry.reply.length);
    setField(at, 'outputCount', outputs.length);
    entry.sizes.forEach((size, i) => {
      words[outputField(at, i, 'size')] = size;
    });
    entry.phase = 'sized';
    // The producer's only move from POSTED is a cancel.
    if (!move(at, STATE.POSTED, STATE.SIZED)) {
      cancelled(entry);
    }
  }

  // The producer has allocated the reply's and the outputs' buffers.
  function buffered(entry) {
    if (entry.failing !== null) {
      settleFailing(entry);
      return;
    }
    const at = entry.at;
    const reply = field(at, 'reply');
    const offsets = entry.sizes.map((_, i) => words[outputField(at, i, 'offset')] >>> 0);
    const fits = inside(reply, entry.reply.length) && offsets.every((offset, i) => inside(offset, entry.sizes[i]));
    if (!fits) {
      if (entry === closing) {
        closed(entry, FAILURE.REGION);
      } else {
        discard(entry, FAILURE.REGION);
      }
      return;
    }
    if (entry === closing) {
      closed(entry, null, reply);
      return;
    }
    bytes.set(entry.reply, reply);
    if (!entry.heldOutputs) {
      complete(entry);
      return;
    }
    entry.phase = 'giving';
    const slot = entry.slot;
    slot.channel.ask({ give: { offsets } }).then(
      (given) => {
        entry.heldOutputs = false;
        if (entry.failing !== null) {
          settleFailing(entry);
        } else if (given.given === undefined) {
          // The instance failed as it freed its reply.
          pool.end(slot, true);
          settle(entry, FAILURE.INSTANCE);
        } else {
          complete(entry);
        }
      },
      () => {},
    );
  }

  // The producer cancelled a sized request (it pushed it). A cancel from
  // POSTED is not pushed: the host sees it when it next looks at the
  // mailbox (on the list, before its call, as its call is answered).
  function cancelled(entry) {
    if (entry === closing) {
      closed(entry, FAILURE.CANCELLED);
    } else if (entry.phase === 'sized') {
      discard(entry, FAILURE.CANCELLED);
    }
  }

  function complete(entry) {
    move(entry.at, STATE.BUFFERED, STATE.DONE);
    finish(entry);
  }

  // Fail the request's mailbox and finish it, once: only while it is the
  // request the host holds at its mailbox (a request failed already, by
  // failHost, is not answered again, nor a new post in its mailbox).
  function settle(entry, code) {
    if (held.get(entry.at) !== entry) {
      return;
    }
    failMailbox(entry.at, code);
    finish(entry);
  }

  // Settle a request failed (`failing`) while its Worker worked on it, once
  // that Worker has answered or is gone: the Worker ended. The requests the
  // pool's end returns are already answered: a live slot gets here only
  // after failHost, which failed every request it held, and an ended slot
  // returns none.
  function settleFailing(entry) {
    if (entry.slot !== null) {
      pool.end(entry.slot, false);
    }
    settle(entry, entry.failing);
  }

  // The host is done with the request: its key's next runs.
  function finish(entry) {
    held.delete(entry.at);
    const slot = entry.slot;
    if (slot !== null && slot.running === entry) {
      pool.finished(slot);
    }
    drained();
  }

  // A request its instance Worker is working on: running it, giving its
  // outputs, or freeing them. While that Worker is alive, the host's failure
  // waits for its answer (`failing`, then settleFailing); if the Worker is
  // lost meanwhile, lost settles the request instead. Either way, settle
  // answers it once.
  function busy(entry) {
    return entry.phase === 'running' || entry.phase === 'giving' || entry.phase === 'freeing';
  }

  // Fail the request's mailbox with `code` once its instance has freed what
  // it holds for it, or with the host's failure if the host failed
  // meanwhile; its Worker answers the free even when it is lost (the ask is
  // rejected), so the mailbox is answered once, here.
  function discard(entry, code) {
    entry.phase = 'freeing';
    release(entry).then(() => {
      if (entry.failing === null) {
        settle(entry, code);
      } else {
        settleFailing(entry);
      }
    });
  }

  // Free what the request's instance holds for it (its reply and outputs).
  function release(entry) {
    if (!entry.heldOutputs) {
      return Promise.resolve();
    }
    entry.heldOutputs = false;
    const slot = entry.slot;
    return slot.channel.ask({ free: {} }).then(
      (freed) => {
        if (freed.freed === undefined) {
          pool.end(slot, true);
        }
      },
      () => {},
    );
  }

  // The fingerprint of `tool` with `config`, asked of the family's own
  // instance: the module's reply, or a refusal (with `echo`). An instance
  // that fails as it is asked is dropped (none of its exports is called
  // again) and a new one asked, whose answer is the batch's whatever it is,
  // as the inline host's: its failure is answered dead.
  function fingerprintOf(name, tool, config, echo) {
    const family = families.get(name);
    for (let attempt = 0; ; attempt++) {
      if (family.control === null) {
        try {
          family.control = control(name, family);
        } catch (error) {
          return refusal(`family ${name}: an instance did not start: ${error.message}`, echo);
        }
      }
      const asked = family.control;
      try {
        return asked.ask({ fingerprint: { tool, config } });
      } catch (error) {
        if (!asked.failed) {
          if (error instanceof Refusal) {
            return refusal(error.message, echo);
          }
          throw error;
        }
        family.control = null;
        if (attempt > 0) {
          return { success: false, error: `the module failed, and its instance is discarded: ${error.message}`, ...echo, dead: true };
        }
      }
    }
  }

  // What the pool keeps of a key: its family, session and fingerprint, and
  // the threads its runs start (the fingerprint's reply), which its instance
  // Worker's module gets as its pool of threads.
  function keyMeta(family, session, { fingerprint, threads }) {
    return { family, session, fingerprint, threads };
  }

  function route(entry, { tool, config = null, batch_id: batchId, session = 0 }, payload) {
    const family = toolFamily.get(tool);
    if (family === undefined) {
      answer(entry, unknownTool(tool, entry.echo));
      return;
    }
    const fingerprint = fingerprintOf(family, tool, config, entry.echo);
    if (!fingerprint.success) {
      answer(entry, { ...fingerprint, ...entry.echo });
      return;
    }
    const key = JSON.stringify([session, fingerprint.fingerprint]);
    entry.message = { call: { request: { batch: { tool, config, batch_id: batchId } }, payload } };
    entry.phase = 'queued';
    pool.submit(key, keyMeta(family, session, fingerprint), entry);
  }

  // The stats reply: the instance Workers and the keys waiting for one, and
  // the copies made between the region and the instances.
  function stats() {
    const now = performance.now();
    const total = { ...retired };
    tallyInto(total, copies);
    for (const slot of pool.instances()) {
      tallyInto(total, slot.copies);
    }
    const about = ({ family, session, fingerprint }) => ({ family, session, fingerprint });
    return {
      success: true,
      instances: pool.instances().map((slot) => ({
        ...about(slot.meta),
        threads: slot.meta.threads,
        running: slot.running !== null,
        queued: slot.queue.length,
        unusedMs: Math.floor(now - slot.lastUsed),
      })),
      waiting: pool.waiters().map(({ meta, queue }) => ({ ...about(meta), queued: queue.length })),
      copies: total,
    };
  }

  function tallyInto(total, counts) {
    for (const name of Object.keys(total)) {
      total[name] += counts[name];
    }
  }

  // A Worker's messages, as answers to what was posted to it, in order;
  // the copies each reports are its slot's. A fault it reports, an error or
  // its exit fails every answer still awaited, and loses the slot (lost).
  function channel(worker, slot) {
    const waiting = [];
    let ended = null;
    const deliver = (data) => {
      if (data?.fault !== undefined) {
        fail(new Error(`the instance Worker failed: ${data.fault}`));
        return;
      }
      if (data?.copies !== undefined) {
        slot.copies = data.copies;
      }
      waiting.shift()?.resolve(data);
    };
    const fail = (error) => {
      if (ended !== null) {
        return;
      }
      ended = error;
      lost(slot, error);
      for (const next of waiting.splice(0)) {
        next.reject(ended);
      }
    };
    if (node) {
      worker.on('message', deliver);
      worker.on('error', fail);
      worker.on('exit', (code) => fail(new Error(`the instance Worker exited (code ${code})`)));
    } else {
      worker.onmessage = (event) => deliver(event.data);
      worker.onerror = (event) => {
        event.preventDefault();
        fail(new Error(`the instance Worker failed: ${event.message || 'its script did not load'}`));
      };
    }
    return {
      ask(message) {
        if (ended !== null) {
          return Promise.reject(ended);
        }
        return new Promise((resolve, reject) => {
          waiting.push({ resolve, reject });
          worker.postMessage(message);
        });
      },
      terminate() {
        fail(new Error('the instance Worker was ended'));
        worker.terminate();
      },
    };
  }

  function spawn(loader) {
    if (node) {
      return new threads.Worker(INSTANCE_WORKER, { workerData: { loader } });
    }
    return new Worker(`${INSTANCE_WORKER}?loader=${encodeURIComponent(loader)}`);
  }

  // Start a slot's instance Worker, loading its family's module (the pool's
  // spawn).
  function startInstance(slot) {
    const name = slot.meta.family;
    const family = families.get(name);
    slot.channel = channel(spawn(family.loader), slot);
    slot.copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
    // Every batch queued is answered with why the instance did not start;
    // the key's next batch starts another.
    const failed = (error) => {
      for (const entry of pool.end(slot, false)) {
        entry.phase = 'taken';
        answer(entry, refusal(`family ${name}: an instance did not start: ${error.message}`, entry.echo));
      }
    };
    const load = { family: name, wasm: family.wasm, poolSize: slot.meta.threads, region: memory, files: [...files] };
    slot.channel.ask({ load }).then((loaded) => {
      if (loaded.loaded === undefined) {
        failed(new Error(loaded.error));
        return;
      }
      pool.loaded(slot);
    }, failed);
  }

  // End a slot's Worker (the pool's terminate): its copies are kept.
  function stopInstance(slot) {
    slot.channel.terminate();
    tallyInto(retired, slot.copies);
    slot.copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
  }

  // Run a request on its slot's Worker (the pool's dispatch); one cancelled
  // while it was queued is failed instead, and not run.
  function dispatch(slot, entry) {
    if (stateOf(entry.at) === STATE.CANCELLED) {
      entry.phase = 'taken';
      failMailbox(entry.at, FAILURE.CANCELLED);
      held.delete(entry.at);
      drained();
      return false;
    }
    entry.slot = slot;
    entry.phase = 'running';
    // A Worker that fails is lost (channel): the ask's rejection is not.
    slot.channel.ask(entry.message).then(
      (answered) => called(entry, answered),
      () => {},
    );
    return true;
  }

  // Answer a request whose instance failed as it ran: a batch dead, a take
  // refused (it ran no module code of its own).
  function dead(entry, why) {
    const error = `the module failed, and its instance is discarded: ${why}`;
    answer(entry, entry.kind === 'take' ? refusal(`take_file: ${error}`) : { success: false, error, ...entry.echo, dead: true });
  }

  // A key's Worker answered a call or a take.
  function called(entry, answered) {
    const slot = entry.slot;
    entry.heldOutputs = answered.held === true;
    if (entry.failing !== null) {
      settleFailing(entry);
      return;
    }
    // Its Worker no longer holds the host's files: it did not run the
    // request, which goes on, first of its key's, on a new Worker.
    if (answered.diverged !== undefined) {
      // A take starts no Worker: its instance, and the file, are gone.
      if (entry.kind === 'take') {
        pool.end(slot, true);
        answer(entry, unserved(entry));
        return;
      }
      entry.phase = 'queued';
      entry.slot = null;
      pool.retry(slot);
      return;
    }
    if (answered.failed !== undefined || answered.error !== undefined) {
      pool.end(slot, true);
      dead(entry, answered.failed ?? `the instance Worker failed: ${answered.error}`);
      return;
    }
    // Cancelled while it ran: a cancel does not stop a run.
    if (stateOf(entry.at) === STATE.CANCELLED) {
      discard(entry, FAILURE.CANCELLED);
      return;
    }
    if (answered.refused !== undefined) {
      const why = entry.kind === 'take' ? `take_file: ${answered.refused} serving ${entry.fingerprint}` : answered.refused;
      answer(entry, refusal(why, entry.echo));
      return;
    }
    const { reply } = answered;
    if (entry.kind === 'take') {
      answer(entry, reply, [{ size: reply.size }]);
      return;
    }
    if (reply.dead === true) {
      // A panic the module caught (it has no batch_id): the instance is
      // discarded.
      pool.end(slot, true);
      answer(entry, { ...reply, ...entry.echo });
      return;
    }
    if (!reply.success) {
      answer(entry, { ...reply, ...entry.echo });
      return;
    }
    const outputs = reply.outputs ?? [];
    answer(entry, { ...reply, outputs: outputs.map(({ label, size }) => ({ label, size })) }, outputs);
  }

  // A key's Worker failed (its error event, its exit, or a fault it
  // reported), once: it is ended, its queued requests going on on a new
  // one. Its running request is answered dead; one whose outputs it held
  // fails 6. One that is loading is answered by its load (startInstance).
  function lost(slot, error) {
    if (slot.ended || slot.loading) {
      return;
    }
    const entry = slot.running;
    pool.end(slot, true);
    // A request being freed is answered as its free is (discard).
    if (entry === null || !held.has(entry.at) || entry.phase === 'freeing') {
      return;
    }
    if (entry.failing !== null) {
      entry.heldOutputs = false;
      settleFailing(entry);
    } else if (entry.phase === 'running') {
      dead(entry, error.message);
    } else if (entry.heldOutputs) {
      entry.heldOutputs = false;
      if (entry.phase !== 'sized') {
        settle(entry, FAILURE.INSTANCE);
        return;
      }
      // A sized mailbox the producer has moved on (BUFFERED, or cancelled) is
      // on the list, or about to be: it is failed as the host takes it
      // (buffered, cancelled), never under the producer while on the list.
      setField(entry.at, 'failure', FAILURE.INSTANCE);
      if (move(entry.at, STATE.SIZED, STATE.FAILED)) {
        finish(entry);
      } else {
        entry.failing = FAILURE.INSTANCE;
      }
    }
  }

  // Post a change of the host's files to a slot's Worker. One that cannot
  // make it refuses every call and take after it (diverged), which the
  // coordinator then runs on a new Worker, or refuses (called).
  function tell(slot, message) {
    slot.channel.ask(message).then(
      () => {},
      () => {},
    );
  }

  // Why a file cannot be put at `path`, or null: the host's own files, or a
  // directory every instance has. What an instance Worker holds there is
  // not checked: one that cannot hold the file is ended (tell).
  function clashOf(path) {
    for (const file of files.keys()) {
      if (path.startsWith(`${file}/`)) {
        return `${file} is a file the host put`;
      }
      if (file.startsWith(`${path}/`)) {
        return `${path} is a directory of files the host put`;
      }
    }
    if (freshDirectories.has(path)) {
      return `${path} is a directory in every instance`;
    }
    return null;
  }

  // put_file: the payload copied once, into shared memory the host keeps,
  // and mounted, not copied, in every instance Worker, and in every one
  // started later.
  function putFile(path, at, length) {
    const invalid = pathError(path);
    if (invalid !== null) {
      return refusal(`put_file: ${invalid}`);
    }
    const clash = clashOf(path);
    if (clash !== null) {
      return refusal(`put_file ${path}: ${clash}`);
    }
    const copy = new Uint8Array(new SharedArrayBuffer(length));
    copy.set(bytes.subarray(at, at + length));
    tally(copies, 'in', length);
    files.set(path, copy);
    for (const slot of pool.instances()) {
      tell(slot, { put: { path, bytes: copy } });
    }
    return { success: true };
  }

  function removeFile(path) {
    if (!files.has(path)) {
      return refusal(`remove_file ${path}: not a file the host put`);
    }
    files.delete(path);
    for (const slot of pool.instances()) {
      tell(slot, { remove: { path } });
    }
    return { success: true };
  }

  function unserved({ take: { tool, session, path } }) {
    return refusal(
      `take_file ${path}: no instance serves ${tool} with this config in session ${session}: none ran a batch of it, or its instance was ended`,
    );
  }

  // take_file: queued on its key's Worker, behind the key's requests; it
  // starts no Worker.
  function takeFile(entry, { tool, config = null, session = 0, path }) {
    const family = toolFamily.get(tool);
    if (family === undefined) {
      answer(entry, unknownTool(tool));
      return;
    }
    const invalid = pathError(path);
    if (invalid !== null) {
      answer(entry, refusal(`take_file: ${invalid}`));
      return;
    }
    if (files.has(path)) {
      answer(entry, refusal(`take_file ${path}: a file the host put; remove_file removes it`));
      return;
    }
    const fingerprint = fingerprintOf(family, tool, config, {});
    if (!fingerprint.success) {
      answer(entry, refusal(fingerprint.error));
      return;
    }
    const key = JSON.stringify([session, fingerprint.fingerprint]);
    entry.kind = 'take';
    entry.take = { tool, session, path };
    if (!pool.has(key)) {
      answer(entry, unserved(entry));
      return;
    }
    entry.fingerprint = fingerprint.fingerprint;
    entry.message = { take: { path } };
    entry.phase = 'queued';
    pool.submit(key, keyMeta(family, session, fingerprint), entry);
  }

  // Once every request posted before the close is answered: end the
  // Workers and size the close's reply.
  function drained() {
    if (closing === null || closing.phase !== 'taken' || held.size > 1) {
      return;
    }
    pool.halt();
    for (const slot of pool.instances()) {
      pool.end(slot, false);
    }
    answer(closing, { success: true });
  }

  // Close: the header CLOSED, every later push refused, the mailboxes on
  // the list failed, then the close's mailbox DONE (its reply written at
  // `reply`) or FAILED with `code`.
  function closed(entry, code, reply) {
    hostState = HOST.CLOSED;
    Atomics.store(words, headerWord('state'), HOST.CLOSED);
    const top = Atomics.exchange(words, headerWord('head'), LAYOUT.HEAD_CLOSED) >>> 0;
    for (const at of list(top).found) {
      failMailbox(at, FAILURE.CLOSED);
    }
    if (code === null) {
      bytes.set(entry.reply, reply);
      move(entry.at, STATE.BUFFERED, STATE.DONE);
    } else {
      failMailbox(entry.at, code);
    }
    held.delete(entry.at);
    Atomics.notify(words, headerWord('state'));
    if (node) {
      process.exit(0);
    } else {
      self.close();
    }
  }

  // Wait for a push: Atomics.waitAsync where the engine has it, at most a
  // heartbeat's time; otherwise a short Atomics.wait, then a turn of the
  // event loop (a timer: the instance Workers' answers are handled then).
  function wake() {
    const head = headerWord('head');
    if (typeof Atomics.waitAsync === 'function') {
      const { async, value } = Atomics.waitAsync(words, head, 0, LAYOUT.HEARTBEAT_MS);
      if (async) {
        return value;
      }
    } else {
      Atomics.wait(words, head, 0, FALLBACK_SLICE_MS);
    }
    return new Promise((resolve) => setTimeout(resolve, 0));
  }

  async function consume() {
    while (hostState === HOST.READY) {
      pass();
      if (hostState !== HOST.READY) {
        return;
      }
      await wake();
    }
  }

  // The instance of a family that answers init, describe and fingerprints:
  // with no pool, so the module built with threads starts here too.
  function control(name, family) {
    return new Instance(name, { factory: family.factory, wasm: family.wasm }, copies, { poolSize: 0 });
  }

  async function start({ families: entries, memory: given, base: at, maxInstances, idleMs }) {
    memory = given;
    base = at;
    refresh();
    try {
      pool = new Pool({
        maxInstances,
        idleMs,
        clock: { now: () => performance.now(), setTimeout: (fn, ms) => setTimeout(fn, ms), clearTimeout: (handle) => clearTimeout(handle) },
        spawn: startInstance,
        dispatch,
        terminate: stopInstance,
      });
      const tools = [];
      let version;
      for (const [name, { loader, wasm }] of Object.entries(entries)) {
        const family = { loader, wasm: await moduleBytes(name, wasm) };
        // Compiled here for its error: a module that does not compile fails
        // to start, and the start's error reaches only the factory's
        // promise.
        try {
          new WebAssembly.Module(family.wasm);
        } catch (error) {
          throw new Error(`family ${name}: ${error.message}`);
        }
        family.factory = loadFactory(name, loader);
        family.control = control(name, family);
        freshDirectories ??= directories(family.control.module.FS);
        families.set(name, family);
        const init = family.control.ask({ init: {} });
        if (!init.success) {
          throw new Error(`family ${name}: init failed: ${init.error}`);
        }
        if (version !== undefined && init.gpl_boundary_version !== version) {
          throw new Error(`family ${name} is gpl-boundary ${init.gpl_boundary_version}; another family is ${version}`);
        }
        version = init.gpl_boundary_version;
        for (const tool of init.tools) {
          const other = toolFamily.get(tool.name);
          if (other !== undefined) {
            throw new Error(`tool ${tool.name} is in two families: ${other} and ${name}`);
          }
          toolFamily.set(tool.name, name);
          const description = family.control.ask({ describe: { tool: tool.name } });
          if (!description.success) {
            throw new Error(`family ${name}: describe ${tool.name} failed: ${description.error}`);
          }
          descriptions.set(tool.name, description);
          tools.push(tool);
        }
      }
      tools.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
      initReply = {
        success: true,
        host_version: HOST_VERSION,
        abi_version: ABI_VERSION,
        gpl_boundary_version: version,
        tools,
      };
    } catch (error) {
      failHost(HOST_FAILURE.START, error.message);
      return;
    }
    hostState = HOST.READY;
    Atomics.store(words, headerWord('state'), HOST.READY);
    Atomics.notify(words, headerWord('state'));
    consume();
  }

  const fault = (error) =>
    failHost(HOST_FAILURE.EXCEPTION, `an exception in the coordinator: ${error?.stack ?? error}`);
  let started = false;
  function message(data) {
    if (started || typeof data !== 'object' || data === null || data.start === undefined) {
      throw new Error(`coordinator: not a message it takes: ${JSON.stringify(data)}`);
    }
    started = true;
    start(data.start);
  }

  if (node) {
    process.on('uncaughtException', fault);
    process.on('unhandledRejection', fault);
    threads.parentPort.on('message', message);
  } else {
    self.addEventListener('error', (event) => {
      event.preventDefault();
      fault(event.error ?? event.message);
    });
    self.addEventListener('unhandledrejection', (event) => {
      event.preventDefault();
      fault(event.reason);
    });
    self.onmessage = (event) => message(event.data);
  }
})();
