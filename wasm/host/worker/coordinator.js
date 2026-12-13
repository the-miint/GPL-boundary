// The Worker host's coordinator (PROTOCOL.md), started by startWorkerHost
// (host.js). It loads every family's module and keeps an instance of each
// (with no pool of threads) to answer init, describe and fingerprints; it
// takes the mailboxes producers post, and runs each batch on the instance
// Worker of its key (instance-worker.js): one at a time per key, in the
// order they were posted, distinct keys at once. Its first message is
// {start: {families, memory, base}}; any other message is a fault of its
// host's, and fails it.
//
// A classic script, run as a browser Worker or a node worker_threads Worker.

'use strict';

(() => {
  const node = typeof importScripts !== 'function';
  const threads = node ? require('node:worker_threads') : null;
  const here = (name) => (node ? require('node:path').join(__dirname, name) : new URL(name, self.location.href).href);
  if (!node) {
    importScripts(here('../instance.js'), here('host.js'));
  }
  const { ABI_VERSION, Instance, Refusal, refusal, unknownTool, copyOf, loadFactory, moduleBytes } = node
    ? require('../instance.js')
    : self.GplBoundaryInstance;
  const { LAYOUT, HOST_VERSION } = node ? require('./host.js') : self.GplBoundaryWorkerHost;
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
  // The requests the host holds, by mailbox offset, until DONE or FAILED.
  // A request's phase: taken, queued (on its key's Worker), running (a call
  // in its Worker), sized (the producer allocates), giving (its Worker
  // copies the outputs).
  const held = new Map();
  // The instance Worker of each key.
  const keys = new Map();
  // The close request, once taken.
  let closing = null;

  // Fail the host: the header FAILED with `code`, every later push refused,
  // and every mailbox it holds or finds on the list (`also`) FAILED. A
  // request its Worker is running or giving is failed when the Worker
  // answers.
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
    for (const entry of [...held.values()]) {
      if (entry.phase === 'running' || entry.phase === 'giving') {
        entry.failing = FAILURE.HOST;
      } else {
        failMailbox(entry.at, FAILURE.HOST);
        held.delete(entry.at);
      }
    }
    for (const worker of [...keys.values()]) {
      if (!(worker.busy?.phase === 'running' || worker.busy?.phase === 'giving')) {
        end(worker, false);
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
    if (withPayload && kind !== 'batch') {
      return { error: `request: ${kind} takes no payload (only a batch does)` };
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
    const entry = { at, phase: 'taken', echo: {}, worker: null, heldOutputs: false, failing: null };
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
    } else {
      closing = entry;
      drained();
    }
  }

  // Size the reply (and the outputs, as the instance holds them) in the
  // mailbox: SIZED, for the producer to allocate.
  function answer(entry, reply, outputs = []) {
    const at = entry.at;
    if (outputs.length > LAYOUT.MAX_OUTPUTS) {
      release(entry).then(() => settle(entry, FAILURE.OUTPUTS));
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
    const at = entry.at;
    const reply = field(at, 'reply');
    const offsets = entry.sizes.map((_, i) => words[outputField(at, i, 'offset')] >>> 0);
    const fits = inside(reply, entry.reply.length) && offsets.every((offset, i) => inside(offset, entry.sizes[i]));
    if (!fits) {
      if (entry === closing) {
        closed(entry, FAILURE.REGION);
      } else {
        release(entry).then(() => settle(entry, FAILURE.REGION));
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
    const worker = entry.worker;
    worker.channel.ask({ give: { offsets } }).then(
      (given) => {
        entry.heldOutputs = false;
        if (entry.failing !== null) {
          end(worker, false);
          settle(entry, entry.failing);
        } else if (given.given === undefined) {
          // The instance failed as it freed its reply.
          end(worker, true);
          settle(entry, FAILURE.INSTANCE);
        } else {
          complete(entry);
        }
      },
      (error) => crashed(worker, error),
    );
  }

  // The producer cancelled a sized request (it pushed it). A cancel from
  // POSTED is not pushed: the host sees it when it next looks at the
  // mailbox (on the list, before its call, as its call is answered).
  function cancelled(entry) {
    if (entry === closing) {
      closed(entry, FAILURE.CANCELLED);
    } else if (entry.phase === 'sized') {
      release(entry).then(() => settle(entry, FAILURE.CANCELLED));
    }
  }

  function complete(entry) {
    move(entry.at, STATE.BUFFERED, STATE.DONE);
    finish(entry);
  }

  function settle(entry, code) {
    failMailbox(entry.at, code);
    finish(entry);
  }

  // The host is done with the request: its key's next runs.
  function finish(entry) {
    held.delete(entry.at);
    const worker = entry.worker;
    if (worker !== null && worker.busy === entry) {
      worker.busy = null;
      pump(worker);
    }
    drained();
  }

  // Free what the request's instance holds for it (its reply and outputs).
  function release(entry) {
    if (!entry.heldOutputs) {
      return Promise.resolve();
    }
    entry.heldOutputs = false;
    const worker = entry.worker;
    return worker.channel.ask({ free: {} }).then(
      (freed) => {
        if (freed.freed === undefined) {
          end(worker, true);
        }
      },
      () => end(worker, true),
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
    const worker = keys.get(key) ?? startInstance(key, family);
    entry.worker = worker;
    entry.call = { request: { batch: { tool, config, batch_id: batchId } }, payload };
    entry.phase = 'queued';
    worker.queue.push(entry);
    pump(worker);
  }

  // A Worker's messages, as answers to what was posted to it, in order.
  function channel(worker) {
    const waiting = [];
    let ended = null;
    const deliver = (data) => waiting.shift()?.resolve(data);
    const fail = (error) => {
      ended ??= error;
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

  // A key's instance Worker, loading its family's module.
  function startInstance(key, name) {
    const family = families.get(name);
    const worker = { key, family: name, queue: [], busy: null, ended: false, loading: true };
    worker.channel = channel(spawn(family.loader));
    keys.set(key, worker);
    // Every batch queued is answered with why the instance did not start;
    // the key's next batch starts another.
    const failed = (error) => {
      end(worker, false);
      for (const entry of worker.queue.splice(0)) {
        entry.phase = 'taken';
        entry.worker = null;
        answer(entry, refusal(`family ${name}: an instance did not start: ${error.message}`, entry.echo));
      }
    };
    worker.channel.ask({ load: { family: name, wasm: family.wasm, poolSize: 0, region: memory } }).then((loaded) => {
      if (loaded.loaded === undefined) {
        failed(new Error(loaded.error));
        return;
      }
      worker.loading = false;
      pump(worker);
    }, failed);
    return worker;
  }

  // End a key's Worker; with `requeue`, its queued requests go on, in
  // order, on a new one.
  function end(worker, requeue) {
    if (worker.ended) {
      return;
    }
    worker.ended = true;
    worker.channel.terminate();
    if (keys.get(worker.key) === worker) {
      keys.delete(worker.key);
    }
    if (requeue && worker.queue.length > 0 && hostState === HOST.READY) {
      const next = startInstance(worker.key, worker.family);
      for (const entry of worker.queue.splice(0)) {
        entry.worker = next;
        next.queue.push(entry);
      }
    }
  }

  // Run the key's next request, if its Worker is free.
  function pump(worker) {
    if (worker.ended || worker.loading || worker.busy !== null || hostState === HOST.FAILED) {
      return;
    }
    while (worker.queue.length > 0) {
      const entry = worker.queue.shift();
      if (stateOf(entry.at) === STATE.CANCELLED) {
        entry.phase = 'taken';
        failMailbox(entry.at, FAILURE.CANCELLED);
        held.delete(entry.at);
        continue;
      }
      worker.busy = entry;
      entry.phase = 'running';
      worker.channel.ask({ call: entry.call }).then(
        (answered) => called(entry, answered),
        (error) => crashed(worker, error),
      );
      return;
    }
    drained();
  }

  function dead(entry, error) {
    answer(entry, { success: false, error, ...entry.echo, dead: true });
  }

  // A key's Worker answered a call.
  function called(entry, answered) {
    const worker = entry.worker;
    entry.heldOutputs = answered.held === true;
    if (entry.failing !== null) {
      end(worker, false);
      settle(entry, entry.failing);
      return;
    }
    if (answered.failed !== undefined || answered.error !== undefined) {
      end(worker, true);
      const why = answered.failed ?? `the instance Worker failed: ${answered.error}`;
      dead(entry, `the module failed, and its instance is discarded: ${why}`);
      return;
    }
    // Cancelled while it ran: a cancel does not stop a run.
    if (stateOf(entry.at) === STATE.CANCELLED) {
      release(entry).then(() => settle(entry, FAILURE.CANCELLED));
      return;
    }
    if (answered.refused !== undefined) {
      answer(entry, refusal(answered.refused, entry.echo));
      return;
    }
    const { reply } = answered;
    if (reply.dead === true) {
      // A panic the module caught (it has no batch_id): the instance is
      // discarded.
      end(worker, true);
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

  // A key's Worker failed (its error event, or it exited) with a request
  // in it.
  function crashed(worker, error) {
    const entry = worker.busy;
    end(worker, true);
    if (entry === null || !held.has(entry.at)) {
      return;
    }
    entry.heldOutputs = false;
    if (entry.failing !== null) {
      settle(entry, entry.failing);
    } else if (entry.phase === 'giving') {
      settle(entry, FAILURE.INSTANCE);
    } else {
      dead(entry, `the module failed, and its instance is discarded: ${error.message}`);
    }
  }

  // Once every request posted before the close is answered: end the
  // Workers and size the close's reply.
  function drained() {
    if (closing === null || closing.phase !== 'taken' || held.size > 1) {
      return;
    }
    for (const worker of [...keys.values()]) {
      end(worker, false);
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

  async function start({ families: entries, memory: given, base: at }) {
    memory = given;
    base = at;
    refresh();
    try {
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
