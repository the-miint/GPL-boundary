// The inline host: runs gpl-boundary's tools for a caller in the same
// thread, synchronously (miint, from C through EM_JS, in the Worker that
// runs DuckDB). It loads the family modules, keeps an instance per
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
    constructor(cause) {
      super(cause instanceof Error ? cause.message : String(cause));
      this.cause = cause;
    }
  }

  // A failure the caller gets as an error reply.
  class Refusal extends Error {}

  function refusal(error, echo) {
    return { success: false, error, ...echo };
  }

  // One instance of a family's module, with its own memory and file system.
  class Instance {
    constructor(family, entry, copies) {
      this.family = family;
      // The fingerprint of the first batch sent to it, whatever came of
      // the batch; it is sent no other.
      this.fingerprint = null;
      this.lastUsed = Date.now();
      // The host's copy counters, which this instance adds to.
      this.copies = copies;
      this.failed = false;
      let aborted;
      const module = {
        wasmBinary: entry.wasm,
        onAbort(what) {
          aborted = what;
        },
      };
      // The module starts within this call (a build with synchronous
      // compilation), so the object passed is the instance when it returns;
      // the promise settles later, and a failure to start shows here too.
      Promise.resolve(entry.factory(module)).catch(() => {});
      if (aborted !== undefined || !module.wasmMemory || EXPORTS.some((name) => typeof module[name] !== 'function')) {
        throw new Refusal(
          `family ${family}: the module did not start${aborted === undefined ? '' : `: ${aborted}`}`,
        );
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
        throw new ModuleFailure(error);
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
    // returns or throws. Returns what `use` returns.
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
        this.copies.in += 1;
        this.copies.bytesIn += payload.length;
      }
      // The payload block is the module's from here on, whatever the call
      // does.
      const reply = this.run('_gb_call', requestBlock, json.length, payloadBlock, payload.length) >>> 0;
      this.run('_gb_dealloc', requestBlock, json.length);
      try {
        const at = this.run('_gb_reply_json', reply) >>> 0;
        const length = this.run('_gb_reply_json_len', reply) >>> 0;
        return use(JSON.parse(decoder.decode(this.memory().subarray(at, at + length))));
      } finally {
        if (!this.failed) {
          this.run('_gb_reply_free', reply);
        }
      }
    }

    // Copy `size` bytes at `ptr` into `target`: an output's one copy.
    copyOut(ptr, size, target) {
      target.set(this.memory().subarray(ptr, ptr + size));
      this.copies.out += 1;
      this.copies.bytesOut += size;
    }
  }

  // Why `path` cannot name a file the host puts or takes, or null: it must be
  // absolute, with no empty, `.` or `..` segment, and not in a reserved
  // tree.
  function pathError(path) {
    if (typeof path !== 'string' || !path.startsWith('/') || path === '/') {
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
  // where the file would be. A file there is replaced.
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
      if (i === parts.length - 1 && directory) {
        return `${prefix} is a directory in an instance`;
      }
    }
    return null;
  }

  // Put `bytes` at `path` in the file system `FS`: shared, not copied
  // (canOwn), and read-only, so a tool cannot change the host's copy.
  function mount(FS, path, bytes) {
    const parent = path.slice(0, path.lastIndexOf('/'));
    if (parent !== '') {
      FS.mkdirTree(parent);
    }
    if (FS.analyzePath(path).exists) {
      FS.unlink(path);
    }
    FS.writeFile(path, bytes, { canOwn: true, mode: 0o444 });
  }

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
      const { families, maxInstances = 4, idleMs = 300000 } = options ?? {};
      if (typeof families !== 'object' || families === null || Object.keys(families).length === 0) {
        throw new TypeError('families: an object naming each family module, {<name>: {factory, wasm}}');
      }
      if (!Number.isInteger(maxInstances) || maxInstances < 1) {
        throw new TypeError(`maxInstances: an integer of at least 1 (got ${maxInstances})`);
      }
      if (typeof idleMs !== 'number' || !(idleMs >= 0)) {
        throw new TypeError(`idleMs: a number of milliseconds, at least 0, or Infinity (got ${idleMs})`);
      }
      this.maxInstances = maxInstances;
      this.idleMs = idleMs;
      this.families = new Map();
      this.toolFamily = new Map();
      this.instances = [];
      this.copies = { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
      // The files the host put: path → its copy, in every instance.
      this.files = new Map();
      // The directories every instance starts with.
      this.freshDirectories = null;
      this.timer = null;
      this.running = false;
      this.closed = false;

      const tools = [];
      let version;
      for (const [family, entry] of Object.entries(families)) {
        if (typeof entry?.factory !== 'function') {
          throw new TypeError(`family ${family}: factory must be the module loader's createGplBoundary`);
        }
        const wasm = wasmBuffer(family, entry.wasm);
        try {
          new WebAssembly.Module(wasm);
        } catch (error) {
          throw new Error(`family ${family}: ${error.message}`);
        }
        this.families.set(family, { factory: entry.factory, wasm });
        const instance = this.spawn(family);
        this.freshDirectories ??= directories(instance.module.FS);
        if (typeof SharedArrayBuffer !== 'undefined' && instance.module.wasmMemory.buffer instanceof SharedArrayBuffer) {
          this.discard(instance);
          throw new Error(`family ${family}: a build with threads (its memory is shared); the inline host runs one thread`);
        }
        const abi = instance.run('_gb_abi_version') >>> 0;
        if (abi !== ABI_VERSION) {
          throw new Error(`family ${family}: the module speaks ABI ${abi}; this host speaks ${ABI_VERSION}`);
        }
        const init = instance.call({ init: {} }, EMPTY, (reply) => reply);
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
      return this.serving(() => JSON.parse(JSON.stringify(this.initReply)));
    }

    // The tool's description, as the module gives it.
    describe(tool) {
      return this.serving(() => {
        const family = this.toolFamily.get(tool);
        if (family === undefined) {
          return refusal(`Unknown tool: ${tool}`);
        }
        return this.attempt(this.anyInstance(family), {}, (instance) =>
          instance.call({ describe: { tool } }, EMPTY, (reply) => reply),
        );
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
      const { tool, config, batch_id: batchId } = request;
      const echo = batchId === undefined ? {} : { batch_id: batchId };
      return this.serving(() => {
        if (!(input instanceof Uint8Array)) {
          throw new TypeError('input: a Uint8Array (an empty one for no input)');
        }
        if (typeof allocate !== 'function') {
          throw new TypeError('allocate: a function (size, label) giving a Uint8Array of size bytes');
        }
        const family = this.toolFamily.get(tool);
        if (family === undefined) {
          return refusal(`Unknown tool: ${tool}`, echo);
        }
        const fingerprint = this.attempt(this.anyInstance(family), echo, (instance) =>
          instance.call({ fingerprint: { tool, config } }, EMPTY, (reply) => reply),
        );
        if (!fingerprint.success) {
          return { ...fingerprint, ...echo };
        }
        const instance = this.instanceFor(family, fingerprint.fingerprint);
        instance.fingerprint = fingerprint.fingerprint;
        return this.attempt(instance, echo, () =>
          instance.call({ batch: { tool, config, batch_id: batchId } }, input, (reply) => {
            if (!reply.success) {
              return reply;
            }
            const outputs = reply.outputs.map(({ label, ptr, size }) => {
              const target = allocate(size, label);
              if (!(target instanceof Uint8Array) || target.length !== size) {
                throw new TypeError(
                  `allocate(${size}, ${JSON.stringify(label)}) must give a Uint8Array of ${size} bytes`,
                );
              }
              instance.copyOut(ptr, size, target);
              return { label, size };
            });
            return { ...reply, outputs };
          }),
        );
      }, echo);
    }

    // Put a file in every instance, and in every one made later: `bytes`
    // (a Uint8Array) is copied once, into the host. A file the host put
    // before at `path` is replaced, and so is a file a tool wrote there.
    putFile(path, bytes) {
      return this.serving(() => {
        const invalid = pathError(path);
        if (invalid !== null) {
          return refusal(`putFile: ${invalid}`);
        }
        if (!(bytes instanceof Uint8Array)) {
          throw new TypeError('bytes: a Uint8Array');
        }
        const clash = this.clash(path);
        if (clash !== null) {
          return refusal(`putFile ${path}: ${clash}`);
        }
        const copy = bytes.slice();
        this.copies.in += 1;
        this.copies.bytesIn += copy.length;
        for (const instance of this.instances) {
          mount(instance.module.FS, path, copy);
        }
        this.files.set(path, copy);
        return { success: true };
      });
    }

    // Remove a file the host put, from the host and every instance.
    removeFile(path) {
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
      return this.serving(() => {
        if (typeof allocate !== 'function') {
          throw new TypeError('allocate: a function (size, path) giving a Uint8Array of size bytes');
        }
        const { tool, config } = request;
        const family = this.toolFamily.get(tool);
        if (family === undefined) {
          return refusal(`Unknown tool: ${tool}`);
        }
        const invalid = pathError(path);
        if (invalid !== null) {
          return refusal(`takeFile: ${invalid}`);
        }
        if (this.files.has(path)) {
          return refusal(`takeFile ${path}: a file the host put; removeFile removes it`);
        }
        const unserved = refusal(
          `takeFile ${path}: no instance serves ${tool} with this config: none ran a batch of it, or it was evicted`,
        );
        const mine = this.instances.filter((instance) => instance.family === family);
        if (mine.length === 0) {
          return unserved;
        }
        const fingerprint = this.attempt(mine[mine.length - 1], {}, (instance) =>
          instance.call({ fingerprint: { tool, config } }, EMPTY, (reply) => reply),
        );
        if (!fingerprint.success) {
          return fingerprint;
        }
        const instance = mine.find((candidate) => candidate.fingerprint === fingerprint.fingerprint);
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
        if (!(target instanceof Uint8Array) || target.length !== size) {
          throw new TypeError(`allocate(${size}, ${JSON.stringify(path)}) must give a Uint8Array of ${size} bytes`);
        }
        const stream = FS.open(path, 'r');
        try {
          FS.read(stream, target, 0, size, 0);
        } finally {
          FS.close(stream);
        }
        this.copies.out += 1;
        this.copies.bytesOut += size;
        FS.unlink(path);
        instance.lastUsed = Date.now();
        return { success: true, size };
      });
    }

    // Live instances, and the copies made across the boundary.
    stats() {
      const now = Date.now();
      return {
        instances: this.instances.map((instance) => ({
          family: instance.family,
          fingerprint: instance.fingerprint,
          idleMs: now - instance.lastUsed,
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
    // (an instance that did not start) is answered as an error reply,
    // with `echo`.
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

    // `use(instance)`, as one use of it. An export that throws discards it,
    // and the call is answered with an error reply; so is a reply saying the
    // instance is dead.
    attempt(instance, echo, use) {
      try {
        const reply = use(instance);
        instance.lastUsed = Date.now();
        if (reply.dead === true) {
          this.discard(instance);
        }
        return reply;
      } catch (error) {
        if (error instanceof ModuleFailure) {
          this.discard(instance);
          return {
            success: false,
            error: `the module failed, and its instance is discarded: ${error.message}`,
            ...echo,
            dead: true,
          };
        }
        if (error instanceof Refusal) {
          return refusal(error.message, echo);
        }
        throw error;
      }
    }

    // An instance of `family` to ask what needs no binding (describe, a
    // fingerprint): one serving no fingerprint, else the latest used.
    anyInstance(family) {
      const mine = this.instances.filter((instance) => instance.family === family);
      const free = mine.find((instance) => instance.fingerprint === null);
      if (free !== undefined) {
        return free;
      }
      if (mine.length > 0) {
        return mine.reduce((a, b) => (b.lastUsed > a.lastUsed ? b : a));
      }
      return this.spawn(family);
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
        this.discard(this.instances.reduce((a, b) => (b.lastUsed < a.lastUsed ? b : a)));
      }
      const instance = new Instance(family, this.families.get(family), this.copies);
      for (const [path, bytes] of this.files) {
        mount(instance.module.FS, path, bytes);
      }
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
