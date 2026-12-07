// The inline host: runs gpl-boundary's tools for a caller in the same
// thread, synchronously (for miint, from C through EM_JS, in the Worker
// that runs DuckDB). It loads the family modules, keeps an instance per
// fingerprint, and makes the copies: the input into an instance, and each
// output into memory the caller allocates. API.md specifies it, and the
// module it calls is specified by wasm/ABI.md.
//
// A plain script: under CommonJS it is the module's exports; otherwise it
// sets globalThis.GplBoundaryInlineHost.

(function (root, define) {
  const api = define();
  if (typeof module === 'object' && module !== null && module.exports) {
    module.exports = api;
  } else {
    root.GplBoundaryInlineHost = api;
  }
})(globalThis, () => {
  'use strict';

  // This API's version (API.md, "Versions").
  const HOST_VERSION = 1;
  // The module ABI this host speaks.
  const ABI_VERSION = 1;
  // The module's exports it calls, as the loader names them.
  const EXPORTS = [
    '_gb_abi_version',
    '_gb_alloc',
    '_gb_dealloc',
    '_gb_call',
    '_gb_reply_json',
    '_gb_reply_json_len',
    '_gb_reply_free',
  ];

  const EMPTY = new Uint8Array(0);
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  // The instance's device and process trees, which no file may shadow.
  const RESERVED = ['/dev', '/proc'];
  // The longest delay setTimeout keeps (a longer one fires at once).
  const MAX_DELAY = 2 ** 31 - 1;

  // What a gb_* call threw: a trap, or an exception (emscripten's abort).
  // The instance is unusable from then on, and none of its exports is
  // called again.
  class ModuleFailure extends Error {
    constructor(cause, aborted) {
      const message = cause instanceof Error ? cause.message : String(cause);
      super(aborted ? `${message} (aborted: ${aborted})` : message);
      this.cause = cause;
    }
  }

  // A failure the caller gets as an error reply.
  class Refusal extends Error {}

  function refusal(error, echo) {
    return { success: false, error, ...echo };
  }

  function unknownTool(tool, echo) {
    return refusal(`Unknown tool: ${tool}`, echo);
  }

  function copyOf(value) {
    return JSON.parse(JSON.stringify(value));
  }

  // Throw, naming the key, if `object` has a key not in `known`.
  function onlyKeys(what, object, known) {
    for (const key of Object.keys(object)) {
      if (!known.includes(key)) {
        throw new TypeError(`${what}: unknown key ${JSON.stringify(key)} (it takes ${known.join(', ')})`);
      }
    }
  }

  function requireString(what, value) {
    if (typeof value !== 'string') {
      throw new TypeError(`${what}: a string (got ${typeof value})`);
    }
  }

  function requireBytes(what, value) {
    if (!(value instanceof Uint8Array)) {
      throw new TypeError(`${what}: a Uint8Array`);
    }
  }

  function requireFunction(what, value) {
    if (typeof value !== 'function') {
      throw new TypeError(`${what}: a function (size, name) giving a Uint8Array of size bytes`);
    }
  }

  // `config` as the module gets it: the JSON JSON.stringify writes of it (a
  // missing config is null), parsed. Throws for a value it cannot write.
  function jsonConfig(config) {
    let json;
    try {
      json = JSON.stringify(config === undefined ? null : config);
    } catch (error) {
      throw new TypeError(`config: not a JSON value (${error.message})`);
    }
    if (json === undefined) {
      throw new TypeError(`config: not a JSON value (a ${typeof config})`);
    }
    return JSON.parse(json);
  }

  // The instance in `instances` used most recently, or undefined.
  function mostRecent(instances) {
    return instances.reduce((a, b) => (a === undefined || b.recency > a.recency ? b : a), undefined);
  }

  // Throw unless `target`, what allocate gave for `name`, is a Uint8Array of
  // `size` bytes.
  function requireTarget(target, size, name) {
    if (!(target instanceof Uint8Array) || target.length !== size) {
      throw new TypeError(`allocate(${size}, ${JSON.stringify(name)}) must give a Uint8Array of ${size} bytes`);
    }
  }

  // A file-system error, as words: emscripten's ErrnoError carries its
  // errno and name, and no message.
  function fsError(error) {
    if (error?.errno !== undefined) {
      return `${error.name ?? 'ErrnoError'} ${error.errno}`;
    }
    return error instanceof Error ? error.message : String(error);
  }

  function tally(copies, direction, size) {
    if (direction === 'in') {
      copies.in += 1;
      copies.bytesIn += size;
    } else {
      copies.out += 1;
      copies.bytesOut += size;
    }
  }

  // One instance of a family's module, with its own memory and file system.
  class Instance {
    constructor(family, entry, copies) {
      this.family = family;
      // The fingerprint of the first batch sent to it, whatever came of
      // the batch; it is sent no other.
      this.fingerprint = null;
      // When it started, last ran a batch or last gave up a file of its own
      // (Date.now(), for the idle limit), and the order of those uses among
      // all instances (for the least recently used).
      this.lastUsed = Date.now();
      this.recency = 0;
      // The host's copy counters, which this instance adds to.
      this.copies = copies;
      this.failed = false;
      this.aborted = undefined;
      let started = false;
      const module = {
        wasmBinary: entry.wasm,
        onRuntimeInitialized() {
          started = true;
        },
        onAbort: (what) => {
          this.aborted = what;
        },
      };
      // The module starts within this call (a build with synchronous
      // compilation): its runtime is initialized, and the object passed is
      // the instance, when the call returns, or the start failed. The
      // promise settles later, with the start's error if it failed.
      Promise.resolve(entry.factory(module)).catch((error) => {
        globalThis.console?.error(`gpl-boundary inline host: family ${family} did not start: ${error}`);
      });
      // The memory exists once the module is compiled, before its runtime
      // starts.
      if (module.wasmMemory !== undefined && !(module.wasmMemory.buffer instanceof ArrayBuffer)) {
        throw new Refusal(
          `family ${family}: a build with threads (its memory is shared); the inline host runs one thread`,
        );
      }
      if (!started) {
        throw new Refusal(
          `family ${family}: the module did not start${this.aborted ? `: ${this.aborted}` : ''}`,
        );
      }
      let abi = 'none';
      if (typeof module._gb_abi_version === 'function') {
        try {
          abi = module._gb_abi_version() >>> 0;
        } catch (error) {
          throw new Refusal(`family ${family}: the module failed as it started: ${error?.message ?? error}`);
        }
      }
      if (abi !== ABI_VERSION) {
        throw new Refusal(`family ${family}: the module speaks ABI ${abi}; this host speaks ${ABI_VERSION}`);
      }
      const missing = EXPORTS.filter((name) => typeof module[name] !== 'function');
      if (module.wasmMemory === undefined) {
        missing.push('wasmMemory');
      }
      if (missing.length > 0) {
        throw new Refusal(`family ${family}: the module lacks ${missing.join(', ')}`);
      }
      this.module = module;
    }

    // The instance's memory, viewed afresh: growing it replaces its buffer.
    memory() {
      return new Uint8Array(this.module.wasmMemory.buffer);
    }

    // Call an export. What it throws ends the instance.
    run(name, ...args) {
      try {
        return this.module[name](...args);
      } catch (error) {
        this.failed = true;
        throw new ModuleFailure(error, this.aborted);
      }
    }

    // A new block holding `bytes`, or 0 when the instance's memory cannot
    // hold it.
    write(bytes) {
      const block = this.run('_gb_alloc', bytes.length) >>> 0;
      if (block !== 0) {
        this.memory().set(bytes, block);
      }
      return block;
    }

    // Send `request` with `payload` (copied in: the input's one copy) and
    // pass the reply, parsed, to `use`; the reply is freed when `use`
    // returns or throws. Returns what `use` returns. What `use` throws goes
    // on even if the reply's free then fails (which ends the instance).
    call(request, payload, use) {
      const json = encoder.encode(JSON.stringify(request));
      const requestBlock = this.write(json);
      if (requestBlock === 0) {
        throw new Refusal(`module memory is full: no room for a request of ${json.length} bytes`);
      }
      let payloadBlock = 0;
      if (payload.length > 0) {
        payloadBlock = this.write(payload);
        if (payloadBlock === 0) {
          this.run('_gb_dealloc', requestBlock, json.length);
          throw new Refusal(`module memory is full: no room for an input of ${payload.length} bytes`);
        }
        tally(this.copies, 'in', payload.length);
      }
      // The payload block is the module's from here on, whatever the call
      // does.
      const reply = this.run('_gb_call', requestBlock, json.length, payloadBlock, payload.length) >>> 0;
      this.run('_gb_dealloc', requestBlock, json.length);
      let result;
      try {
        const at = this.run('_gb_reply_json', reply) >>> 0;
        const length = this.run('_gb_reply_json_len', reply) >>> 0;
        let parsed;
        try {
          parsed = JSON.parse(decoder.decode(this.memory().subarray(at, at + length)));
        } catch (error) {
          // A reply that is not JSON says the module's memory is not as the
          // ABI has it: its reply is not freed, since freeing it could
          // corrupt that memory further, and the instance ends.
          this.failed = true;
          throw new ModuleFailure(new Error(`its reply is not JSON: ${error.message}`), this.aborted);
        }
        result = use(parsed);
      } catch (error) {
        if (!this.failed) {
          try {
            this.run('_gb_reply_free', reply);
          } catch {
            // The instance has ended (run marked it), and `error` goes on.
          }
        }
        throw error;
      }
      this.run('_gb_reply_free', reply);
      return result;
    }

    // A request without a payload, and its reply.
    ask(request) {
      return this.call(request, EMPTY, (reply) => reply);
    }

    // Copy `size` bytes at `ptr` into `target`: an output's one copy.
    copyOut(ptr, size, target) {
      target.set(this.memory().subarray(ptr, ptr + size));
      tally(this.copies, 'out', size);
    }
  }

  // Why `path` cannot name a file the host puts or takes, or null: it must be
  // absolute, with no empty, `.` or `..` segment, and not in a reserved
  // tree.
  function pathError(path) {
    if (!path.startsWith('/') || path === '/') {
      return `${JSON.stringify(path)} is not an absolute path to a file`;
    }
    if (path.slice(1).split('/').some((part) => part === '' || part === '.' || part === '..')) {
      return `${JSON.stringify(path)} is not a plain path (an empty, . or .. segment)`;
    }
    if (RESERVED.some((tree) => path === tree || path.startsWith(`${tree}/`))) {
      return `${path}: a path under ${RESERVED.join(' or ')}, the instance's own`;
    }
    return null;
  }

  // The directories of `FS`, an instance's file system as it starts, but
  // for the reserved trees' contents.
  function directories(FS, dir = '/', found = new Set()) {
    for (const name of FS.readdir(dir)) {
      if (name === '.' || name === '..') {
        continue;
      }
      const path = dir === '/' ? `/${name}` : `${dir}/${name}`;
      if (FS.isDir(FS.stat(path).mode)) {
        found.add(path);
        if (!RESERVED.includes(path)) {
          directories(FS, path, found);
        }
      }
    }
    return found;
  }

  // Why a file cannot be put at `path` in the instance whose file system is
  // `FS`, or null: a file where a directory of the path is, or a directory
  // that holds anything where the file would be. A file there is replaced,
  // and so is an empty directory.
  function blocker(FS, path) {
    const parts = path.slice(1).split('/');
    let prefix = '';
    for (const [i, part] of parts.entries()) {
      prefix += `/${part}`;
      const found = FS.analyzePath(prefix);
      if (!found.exists) {
        return null;
      }
      const directory = FS.isDir(found.object.mode);
      if (i < parts.length - 1 && !directory) {
        return `${prefix} is a file in an instance`;
      }
      // An empty directory (one a removed put file left) is replaced.
      if (i === parts.length - 1 && directory && FS.readdir(prefix).length > 2) {
        return `${prefix} is a directory in an instance`;
      }
    }
    return null;
  }

  // Put `bytes` at `path` in the file system `FS`: shared, not copied
  // (canOwn), and read-only, so a tool cannot change the host's copy (it
  // can still replace the file in its instance, by renaming another over
  // it).
  function mount(FS, path, bytes) {
    const parent = path.slice(0, path.lastIndexOf('/'));
    if (parent !== '') {
      FS.mkdirTree(parent);
    }
    const found = FS.analyzePath(path);
    if (found.exists) {
      if (FS.isDir(found.object.mode)) {
        FS.rmdir(path);
      } else {
        FS.unlink(path);
      }
    }
    FS.writeFile(path, bytes, { canOwn: true, mode: 0o444 });
  }

  // A family's module bytes: an ArrayBuffer is held as given, a view is
  // copied.
  function wasmBuffer(family, wasm) {
    if (wasm instanceof ArrayBuffer) {
      return wasm;
    }
    if (ArrayBuffer.isView(wasm)) {
      return wasm.buffer.slice(wasm.byteOffset, wasm.byteOffset + wasm.byteLength);
    }
    throw new TypeError(`family ${family}: wasm must be the module's bytes, an ArrayBuffer or a view of one`);
  }

  class InlineHost {
    constructor(options) {
      if (typeof options !== 'object' || options === null) {
        throw new TypeError('options: {families, maxInstances, idleMs}');
      }
      onlyKeys('options', options, ['families', 'maxInstances', 'idleMs']);
      const { families, maxInstances = 4, idleMs = 300000 } = options;
      if (typeof families !== 'object' || families === null || Object.keys(families).length === 0) {
        throw new TypeError('families: an object naming each family module, {<name>: {factory, wasm}}');
      }
      if (!Number.isInteger(maxInstances) || maxInstances < 1) {
        throw new TypeError(`maxInstances: an integer of at least 1 (got ${maxInstances})`);
      }
      if (typeof idleMs !== 'number' || Number.isNaN(idleMs) || idleMs < 0) {
        throw new TypeError(`idleMs: a number of milliseconds, at least 0, or Infinity (got ${idleMs})`);
      }
      this.maxInstances = maxInstances;
      this.idleMs = idleMs;
      this.families = new Map();
      this.toolFamily = new Map();
      this.descriptions = new Map();
      this.instances = [];
      this.uses = 0;
      // Running totals since the host was made.
      this.copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
      // The files the host put: path → its copy, in every instance.
      this.files = new Map();
      // The directories every instance starts with.
      this.freshDirectories = null;
      this.timer = null;
      this.running = false;
      this.closed = false;

      // Every family's entry is checked before any starts.
      for (const [family, entry] of Object.entries(families)) {
        if (typeof entry !== 'object' || entry === null) {
          throw new TypeError(`family ${family}: {factory, wasm}`);
        }
        onlyKeys(`family ${family}`, entry, ['factory', 'wasm']);
        if (typeof entry.factory !== 'function') {
          throw new TypeError(`family ${family}: factory must be the module loader's createGplBoundary`);
        }
        const wasm = wasmBuffer(family, entry.wasm);
        // Compiled here for its error: a module that does not compile fails
        // to start, and the start's error reaches only the factory's
        // promise.
        try {
          new WebAssembly.Module(wasm);
        } catch (error) {
          throw new Error(`family ${family}: ${error.message}`);
        }
        this.families.set(family, { factory: entry.factory, wasm });
      }

      const tools = [];
      let version;
      for (const family of this.families.keys()) {
        const instance = this.spawn(family);
        this.freshDirectories ??= directories(instance.module.FS);
        const init = instance.ask({ init: {} });
        if (!init.success) {
          throw new Error(`family ${family}: init failed: ${init.error}`);
        }
        if (version !== undefined && init.gpl_boundary_version !== version) {
          throw new Error(
            `family ${family} is gpl-boundary ${init.gpl_boundary_version}; another family is ${version}`,
          );
        }
        version = init.gpl_boundary_version;
        for (const tool of init.tools) {
          const other = this.toolFamily.get(tool.name);
          if (other !== undefined) {
            throw new Error(`tool ${tool.name} is in two families: ${other} and ${family}`);
          }
          this.toolFamily.set(tool.name, family);
          // A build's descriptions do not change, so they are kept, and
          // describe starts no instance.
          const description = instance.ask({ describe: { tool: tool.name } });
          if (!description.success) {
            throw new Error(`family ${family}: describe ${tool.name} failed: ${description.error}`);
          }
          this.descriptions.set(tool.name, description);
          tools.push(tool);
        }
      }
      tools.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
      this.initReply = {
        success: true,
        host_version: HOST_VERSION,
        abi_version: ABI_VERSION,
        gpl_boundary_version: version,
        tools,
      };
      this.arm();
    }

    // The host and every family's tools.
    init() {
      return this.serving(() => copyOf(this.initReply));
    }

    // The tool's description, as the module gives it.
    describe(tool) {
      requireString('tool', tool);
      return this.serving(() => {
        const description = this.descriptions.get(tool);
        return description === undefined ? unknownTool(tool) : copyOf(description);
      });
    }

    // Run one batch of `request.tool` with `request.config` on `input` (a
    // Uint8Array: an Arrow IPC stream, or empty for none), on the instance
    // that serves the pair's fingerprint. Each output is copied into the
    // Uint8Array `allocate(size, label)` returns, in the order the reply
    // lists them, and appears in the reply as {label, size}.
    batch(request, input, allocate) {
      if (typeof request !== 'object' || request === null) {
        throw new TypeError('request: {tool, config, batch_id}');
      }
      onlyKeys('request', request, ['tool', 'config', 'batch_id']);
      const { tool, batch_id: batchId } = request;
      requireString('tool', tool);
      const config = jsonConfig(request.config);
      if (batchId !== undefined && !(Number.isSafeInteger(batchId) && batchId >= 0)) {
        throw new TypeError(`batch_id: an unsigned integer (got ${JSON.stringify(batchId)})`);
      }
      requireBytes('input', input);
      requireFunction('allocate', allocate);
      const echo = batchId === undefined ? {} : { batch_id: batchId };
      return this.serving(() => {
        const family = this.toolFamily.get(tool);
        if (family === undefined) {
          return unknownTool(tool, echo);
        }
        const fingerprint = this.fingerprint(family, tool, config, echo, true);
        if (!fingerprint.success) {
          return { ...fingerprint, ...echo };
        }
        const instance = this.instanceFor(family, fingerprint.fingerprint);
        instance.fingerprint = fingerprint.fingerprint;
        try {
          const { reply: answer } = this.attempt(instance, echo, () =>
            instance.call({ batch: { tool, config, batch_id: batchId } }, input, (reply) => {
              if (!reply.success) {
                return reply;
              }
              const outputs = reply.outputs.map(({ label, ptr, size }) => {
                const target = allocate(size, label);
                requireTarget(target, size, label);
                instance.copyOut(ptr, size, target);
                return { label, size };
              });
              return { ...reply, outputs };
            }),
          );
          return answer;
        } finally {
          // Unused from the batch's end, however long it ran, and whatever
          // came of it.
          if (instance.module !== null) {
            this.touch(instance);
          }
        }
      }, echo);
    }

    // Put a file in every instance, and in every one made later: `bytes`
    // (a Uint8Array) is copied once, into the host. A file the host put
    // before at `path` is replaced, and so is a file a tool wrote there.
    putFile(path, bytes) {
      requireString('path', path);
      requireBytes('bytes', bytes);
      return this.serving(() => {
        const invalid = pathError(path);
        if (invalid !== null) {
          return refusal(`putFile: ${invalid}`);
        }
        const clash = this.clash(path);
        if (clash !== null) {
          return refusal(`putFile ${path}: ${clash}`);
        }
        const copy = bytes.slice();
        tally(this.copies, 'in', copy.length);
        for (const instance of [...this.instances]) {
          try {
            mount(instance.module.FS, path, copy);
          } catch {
            // An instance that cannot hold a file the host holds no longer
            // mirrors the host's files.
            this.discard(instance);
          }
        }
        this.files.set(path, copy);
        return { success: true };
      });
    }

    // Remove a file the host put, from the host and every instance (a file
    // a tool renamed over it there included).
    removeFile(path) {
      requireString('path', path);
      return this.serving(() => {
        if (!this.files.has(path)) {
          return refusal(`removeFile ${path}: not a file the host put`);
        }
        for (const instance of this.instances) {
          if (instance.module.FS.analyzePath(path).exists) {
            instance.module.FS.unlink(path);
          }
        }
        this.files.delete(path);
        return { success: true };
      });
    }

    // Take the file a tool wrote at `path` out of the instance serving
    // `request`'s tool and config: copied into the Uint8Array
    // `allocate(size, path)` returns, then removed from the instance.
    takeFile(request, path, allocate) {
      if (typeof request !== 'object' || request === null) {
        throw new TypeError('request: {tool, config}');
      }
      onlyKeys('request', request, ['tool', 'config']);
      const { tool } = request;
      requireString('tool', tool);
      const config = jsonConfig(request.config);
      requireString('path', path);
      requireFunction('allocate', allocate);
      return this.serving(() => {
        const family = this.toolFamily.get(tool);
        if (family === undefined) {
          return unknownTool(tool);
        }
        const invalid = pathError(path);
        if (invalid !== null) {
          return refusal(`takeFile: ${invalid}`);
        }
        if (this.files.has(path)) {
          return refusal(`takeFile ${path}: a file the host put; removeFile removes it`);
        }
        const unserved = refusal(
          `takeFile ${path}: no instance serves ${tool} with this config: none ran a batch of it, or its instance was dropped`,
        );
        const fingerprint = this.fingerprint(family, tool, config, {}, false);
        if (fingerprint === null) {
          return unserved;
        }
        if (!fingerprint.success) {
          return fingerprint;
        }
        const instance = this.instances.find(
          (candidate) => candidate.family === family && candidate.fingerprint === fingerprint.fingerprint,
        );
        if (instance === undefined) {
          return unserved;
        }
        const FS = instance.module.FS;
        const found = FS.analyzePath(path);
        if (!found.exists || !FS.isFile(found.object.mode)) {
          return refusal(`takeFile: no file ${path} in the instance serving ${fingerprint.fingerprint}`);
        }
        const { size } = FS.stat(path);
        const target = allocate(size, path);
        requireTarget(target, size, path);
        const stream = FS.open(path, 'r');
        try {
          FS.read(stream, target, 0, size, 0);
        } finally {
          FS.close(stream);
        }
        tally(this.copies, 'out', size);
        FS.unlink(path);
        this.touch(instance);
        return { success: true, size };
      });
    }

    // A snapshot of the live instances, and the copies made across the
    // boundary since the host was made. Not a call: it answers at any
    // time, and drops nothing.
    stats() {
      const now = Date.now();
      return {
        instances: this.instances.map((instance) => ({
          family: instance.family,
          fingerprint: instance.fingerprint,
          unusedMs: now - instance.lastUsed,
        })),
        copies: { ...this.copies },
      };
    }

    // Drop every instance and every file; the host takes no call after.
    close() {
      this.serving(() => {
        for (const instance of [...this.instances]) {
          this.discard(instance);
        }
        this.files.clear();
        this.closed = true;
      });
    }

    // Run `body` as the one call the host is running. A refusal it throws
    // (an instance that did not start, a module whose memory is full) is
    // answered as an error reply, with `echo`.
    serving(body, echo = {}) {
      if (this.closed) {
        throw new Error('the host is closed');
      }
      if (this.running) {
        throw new Error('a call is running: the host takes one at a time, and none from inside allocate');
      }
      this.running = true;
      try {
        this.sweep();
        return body();
      } catch (error) {
        if (error instanceof Refusal) {
          return refusal(error.message, echo);
        }
        throw error;
      } finally {
        this.running = false;
        this.arm();
      }
    }

    // Drop every instance unused for idleMs.
    sweep() {
      const now = Date.now();
      for (const instance of [...this.instances]) {
        if (now - instance.lastUsed >= this.idleMs) {
          this.discard(instance);
        }
      }
    }

    // Set the one timer for the first instance to reach idleMs unused; a
    // timer cannot fire while a call runs (the host is called in the thread
    // that runs it), so a call's own sweep covers the time a busy thread
    // kept the timer from running.
    arm() {
      if (this.timer !== null) {
        clearTimeout(this.timer);
        this.timer = null;
      }
      if (this.closed || this.instances.length === 0 || !Number.isFinite(this.idleMs)) {
        return;
      }
      const due = Math.min(...this.instances.map((instance) => instance.lastUsed)) + this.idleMs;
      const delay = Math.min(Math.max(due - Date.now(), 0), MAX_DELAY);
      this.timer = setTimeout(() => {
        this.timer = null;
        this.sweep();
        this.arm();
      }, delay);
      // Under node, the timer does not keep the process alive.
      this.timer?.unref?.();
    }

    // Count a use of `instance`: its start, a batch of its own, or a file
    // taken from it. Asking it what needs no binding (a fingerprint) is not
    // a use.
    touch(instance) {
      instance.lastUsed = Date.now();
      this.uses += 1;
      instance.recency = this.uses;
    }

    // `use(instance)`: {reply, failed}, `failed` when the instance failed
    // rather than the request. An instance whose export threw is discarded,
    // and so is one whose reply says it is dead: the reply is an error
    // saying `dead`, with `echo`. A module whose memory cannot hold the
    // request or the input is refused (the instance serves on). Anything
    // else is rethrown (the caller's allocate threw), after discarding the
    // instance if an export threw meanwhile (the reply's free).
    attempt(instance, echo, use) {
      try {
        const reply = use(instance);
        if (reply.dead === true) {
          this.discard(instance);
          // The module's dead reply (a panic it caught) has no batch_id.
          return { reply: { ...reply, ...echo }, failed: true };
        }
        return { reply, failed: false };
      } catch (error) {
        if (instance.failed) {
          this.discard(instance);
        }
        if (error instanceof ModuleFailure) {
          const reply = {
            success: false,
            error: `the module failed, and its instance is discarded: ${error.message}`,
            ...echo,
            dead: true,
          };
          return { reply, failed: true };
        }
        if (error instanceof Refusal) {
          return { reply: refusal(error.message, echo), failed: true };
        }
        throw error;
      }
    }

    // The module's fingerprint of `tool` with `config`, asked of the
    // family's instances in turn: one serving none, then the others, the
    // most recently used first; then, when `spawn` allows, a new one, whose
    // reply answers the call whatever it is. An instance that fails as it is
    // asked (it is discarded, or its memory is full) is passed over: its
    // failure is not the asking call's. Without `spawn`, when none is left to
    // ask: null, or the refusal of an instance whose memory was full (it may
    // be the one serving the fingerprint).
    fingerprint(family, tool, config, echo, spawn) {
      const passed = new Set();
      let refused = null;
      for (;;) {
        const mine = this.instances.filter((instance) => instance.family === family && !passed.has(instance));
        const old = mine.find((instance) => instance.fingerprint === null) ?? mostRecent(mine);
        if (old === undefined && !spawn) {
          return refused;
        }
        const instance = old ?? this.spawn(family);
        const { reply, failed } = this.attempt(instance, echo, () => instance.ask({ fingerprint: { tool, config } }));
        if (!failed || old === undefined) {
          return reply;
        }
        passed.add(instance);
        if (reply.dead !== true) {
          refused = reply;
        }
      }
    }

    // The instance serving `fingerprint`: the one it is bound to, else one
    // of its family serving none, else a new one.
    instanceFor(family, fingerprint) {
      const mine = this.instances.filter((instance) => instance.family === family);
      return (
        mine.find((instance) => instance.fingerprint === fingerprint) ??
        mine.find((instance) => instance.fingerprint === null) ??
        this.spawn(family)
      );
    }

    // Why a file cannot be put at `path`, or null: a clash with the host's
    // files, a directory every instance has, or what a live instance holds.
    clash(path) {
      for (const file of this.files.keys()) {
        if (path.startsWith(`${file}/`)) {
          return `${file} is a file the host put`;
        }
        if (file.startsWith(`${path}/`)) {
          return `${path} is a directory of files the host put`;
        }
      }
      if (this.freshDirectories.has(path)) {
        return `${path} is a directory in every instance`;
      }
      for (const instance of this.instances) {
        const found = blocker(instance.module.FS, path);
        if (found !== null) {
          return found;
        }
      }
      return null;
    }

    // A new instance of `family`, holding the host's files, in room the
    // least recently used ones leave.
    spawn(family) {
      while (this.instances.length >= this.maxInstances) {
        this.discard(this.instances.reduce((a, b) => (b.recency < a.recency ? b : a)));
      }
      const instance = new Instance(family, this.families.get(family), this.copies);
      for (const [path, bytes] of this.files) {
        try {
          mount(instance.module.FS, path, bytes);
        } catch (error) {
          throw new Refusal(`family ${family}: a new instance cannot hold ${path}: ${fsError(error)}`);
        }
      }
      this.touch(instance);
      this.instances.push(instance);
      return instance;
    }

    // Drop an instance: the host keeps no reference to it.
    discard(instance) {
      this.instances = this.instances.filter((other) => other !== instance);
      instance.module = null;
    }
  }

  function createInlineHost(options) {
    return new InlineHost(options);
  }

  return { HOST_VERSION, createInlineHost };
});
