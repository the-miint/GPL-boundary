// The inline host: runs gpl-boundary's tools for a caller in the same
// thread, synchronously (for miint, from C through EM_JS, in the Worker
// that runs DuckDB). It loads the family modules, keeps an instance per
// fingerprint, and makes the copies: the input into an instance, and each
// output into memory the caller allocates. API.md specifies it, and the
// module it calls is specified by wasm/ABI.md.
//
// A plain script: under CommonJS it is the module's exports, and it
// requires ../instance.js; otherwise it sets globalThis.GplBoundaryInlineHost,
// and ../instance.js must have been loaded before it.

(function (root, define) {
  const commonjs = typeof module === 'object' && module !== null && module.exports;
  const shared = commonjs ? require('../instance.js') : root.GplBoundaryInstance;
  if (shared === undefined) {
    throw new Error('gpl-boundary inline host: load wasm/host/instance.js first (it sets GplBoundaryInstance)');
  }
  const api = define(shared);
  if (commonjs) {
    module.exports = api;
  } else {
    root.GplBoundaryInlineHost = api;
  }
})(globalThis, (shared) => {
  'use strict';

  const {
    ABI_VERSION,
    ModuleFailure,
    Refusal,
    refusal,
    unknownTool,
    copyOf,
    onlyKeys,
    requireString,
    requireBytes,
    requireFunction,
    jsonConfig,
    fsError,
    tally,
    Instance,
    pathError,
    directories,
    blocker,
    mount,
    wasmBuffer,
  } = shared;

  // This API's version (API.md, "Versions").
  const HOST_VERSION = 1;
  // The longest delay setTimeout keeps (a longer one fires at once).
  const MAX_DELAY = 2 ** 31 - 1;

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
