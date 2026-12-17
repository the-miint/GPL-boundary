// What a host of gpl-boundary's modules needs, whichever thread it runs an
// instance on: an instance of a family's module and the calls into it
// (wasm/ABI.md), the checks on what a caller passes, the helpers for an
// instance's file system, and what both hosts answer alike: the families'
// tools and the reply to init (Catalogue), the pool's options, a dead
// reply, a file put where the host's files or every instance's directories
// are. Both hosts are built on it: the inline host
// (wasm/host/inline/host.js), and the Worker host's coordinator, pool
// policy and instance Workers (wasm/host/worker/).
//
// A plain script: under CommonJS it is the module's exports; otherwise it
// sets globalThis.GplBoundaryInstance, which a host loaded after it reads.

(function (root, define) {
  const api = define();
  if (typeof module === 'object' && module !== null && module.exports) {
    module.exports = api;
  } else {
    root.GplBoundaryInstance = api;
  }
})(globalThis, () => {
  'use strict';

  // The module ABI the hosts speak.
  const ABI_VERSION = 2;
  // The module's exports they call, as the loader names them.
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

  // A file-system error, as words: emscripten's ErrnoError carries its
  // errno and name, and no message.
  function fsError(error) {
    if (error?.errno !== undefined) {
      return `${error.name ?? 'ErrnoError'} ${error.errno}`;
    }
    return error instanceof Error ? error.message : String(error);
  }

  // Copy counts, none yet (tally counts into them).
  function noCopies() {
    return { in: 0, bytesIn: 0, out: 0, bytesOut: 0 };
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

  // The longest delay a timer takes (a longer one fires at once).
  const MAX_DELAY = 2 ** 31 - 1;

  // A pool's options: at most `maxInstances` instances alive, each ended
  // once idle for `idleMs`; both required.
  function checkPoolOptions({ maxInstances, idleMs }) {
    if (!Number.isInteger(maxInstances) || maxInstances < 1) {
      throw new TypeError(`maxInstances: an integer of at least 1 (got ${maxInstances})`);
    }
    if (typeof idleMs !== 'number' || Number.isNaN(idleMs) || idleMs < 0) {
      throw new TypeError(`idleMs: a number of milliseconds, at least 0, or Infinity (got ${idleMs})`);
    }
    return { maxInstances, idleMs };
  }

  // A host's pool options, their defaults filled in.
  function poolOptions({ maxInstances = 4, idleMs = 300000 } = {}) {
    return checkPoolOptions({ maxInstances, idleMs });
  }

  // The reply to a call whose module failed: its instance is discarded.
  function deadReply(why, echo) {
    return { success: false, error: `the module failed, and its instance is discarded: ${why}`, ...echo, dead: true };
  }

  // Compile a family's module for its error: a module that does not compile
  // fails to start, and the start's error reaches only the factory's
  // promise.
  function requireCompiled(family, wasm) {
    try {
      new WebAssembly.Module(wasm);
    } catch (error) {
      throw new Error(`family ${family}: ${error.message}`);
    }
  }

  // The tools a host's families serve, read from an instance of each family
  // as it starts (add), and the reply to init (initReply).
  class Catalogue {
    constructor() {
      this.toolFamily = new Map();
      this.descriptions = new Map();
      this.tools = [];
      this.version = undefined;
    }

    // Read `family`'s tools from `instance`. Refused: a failed init or
    // describe, a gpl-boundary version other than an earlier family's, a
    // tool another family serves. A build's descriptions do not change, so
    // they are kept, and describe starts no instance.
    add(family, instance) {
      const init = instance.ask({ init: {} });
      if (!init.success) {
        throw new Error(`family ${family}: init failed: ${init.error}`);
      }
      if (this.version !== undefined && init.gpl_boundary_version !== this.version) {
        throw new Error(
          `family ${family} is gpl-boundary ${init.gpl_boundary_version}; another family is ${this.version}`,
        );
      }
      this.version = init.gpl_boundary_version;
      for (const tool of init.tools) {
        const other = this.toolFamily.get(tool.name);
        if (other !== undefined) {
          throw new Error(`tool ${tool.name} is in two families: ${other} and ${family}`);
        }
        this.toolFamily.set(tool.name, family);
        const description = instance.ask({ describe: { tool: tool.name } });
        if (!description.success) {
          throw new Error(`family ${family}: describe ${tool.name} failed: ${description.error}`);
        }
        this.descriptions.set(tool.name, description);
        this.tools.push(tool);
      }
    }

    // The host's reply to init: its version (`hostVersion`), the ABI's, and
    // every family's tools, by name.
    initReply(hostVersion) {
      const tools = [...this.tools].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
      return {
        success: true,
        host_version: hostVersion,
        abi_version: ABI_VERSION,
        gpl_boundary_version: this.version,
        tools,
      };
    }
  }

  // Why a file cannot be put at `path`, or null: a clash with the host's
  // files (`files`, by path), or a directory every instance has
  // (`freshDirectories`).
  function fileClash(files, freshDirectories, path) {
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

  // One instance of a family's module, with its own memory and file system.
  // `threads` is null for a host that runs the instance on one thread, which
  // refuses the module built with threads; or {poolSize}, for a host that
  // runs it on a thread of its own, which can block: the module built with
  // threads (its memory is shared) is then started with a pool of
  // `poolSize` Workers for its pthreads, and is `ready` once they have
  // loaded it. A thread past the pool fails to start (in a browser; node
  // starts a Worker for it).
  class Instance {
    constructor(family, entry, copies, threads = null) {
      // The module counts the pool down to 0 as it starts: a fraction or a
      // negative number would never get there.
      if (threads !== null && (!Number.isSafeInteger(threads.poolSize) || threads.poolSize < 0)) {
        const got = JSON.stringify(threads.poolSize) ?? String(threads.poolSize);
        throw new TypeError(`family ${family}: poolSize: a non-negative integer (got ${got})`);
      }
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
      if (threads !== null) {
        // Read by the module built with threads as it starts
        // (-sPTHREAD_POOL_SIZE=Module.gbPoolSize); others ignore it.
        module.gbPoolSize = threads.poolSize;
      }
      // The module starts within this call (a build with synchronous
      // compilation): its runtime is initialized, and the object passed is
      // the instance, when the call returns, or the start failed. The
      // promise settles later, with the start's error if it failed.
      Promise.resolve(entry.factory(module)).catch((error) => {
        globalThis.console?.error(`gpl-boundary host: family ${family} did not start: ${error}`);
      });
      // The memory exists once the module is compiled, before its runtime
      // starts.
      this.shared = module.wasmMemory !== undefined && !(module.wasmMemory.buffer instanceof ArrayBuffer);
      if (this.shared && threads === null) {
        throw new Refusal(
          `family ${family}: a build with threads (its memory is shared); this host runs one thread`,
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
      // Settled once the pool's Workers have loaded the module (they start
      // only when this thread's event loop turns); at once without a pool.
      this.ready = Promise.resolve(module.pthreadPoolReady);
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
      const { reply, handle } = this.send(request, payload);
      let result;
      try {
        result = use(reply);
      } catch (error) {
        if (!this.failed) {
          try {
            this.release(handle);
          } catch {
            // The instance has ended (run marked it), and `error` goes on.
          }
        }
        throw error;
      }
      this.release(handle);
      return result;
    }

    // Send `request` with `payload` (copied in: the input's one copy) and
    // return the reply, parsed, held: it and its outputs stay in the
    // instance's memory until `release(handle)`. A reply that is not JSON
    // ends the instance, and is not freed.
    send(request, payload) {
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
      // A failing export ends the instance (run marks it): the reply is not
      // freed.
      const at = this.run('_gb_reply_json', reply) >>> 0;
      const length = this.run('_gb_reply_json_len', reply) >>> 0;
      let parsed;
      try {
        // A browser's TextDecoder refuses a view of shared memory.
        const text = this.shared ? this.memory().slice(at, at + length) : this.memory().subarray(at, at + length);
        parsed = JSON.parse(decoder.decode(text));
      } catch (error) {
        // A reply that is not JSON says the module's memory is not as the
        // ABI has it: its reply is not freed, since freeing it could
        // corrupt that memory further, and the instance ends.
        this.failed = true;
        throw new ModuleFailure(new Error(`its reply is not JSON: ${error.message}`), this.aborted);
      }
      return { reply: parsed, handle: reply };
    }

    // Free a reply `send` returned (its outputs with it).
    release(handle) {
      this.run('_gb_reply_free', handle);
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

  const node = typeof process === 'object' && typeof process.versions?.node === 'string';

  // The factory a family's loader gives (its createGplBoundary), loaded into
  // this thread: the loader is a path under node, a URL in a Worker.
  function loadFactory(family, loader) {
    let factory;
    if (node) {
      factory = require(loader);
    } else if (typeof importScripts === 'function') {
      importScripts(loader);
      factory = globalThis.createGplBoundary;
    } else {
      throw new Error(`family ${family}: a loader is loaded in a Worker or under node`);
    }
    if (typeof factory !== 'function') {
      throw new Error(`family ${family}: ${loader} gives no createGplBoundary`);
    }
    return factory;
  }

  // A family module's bytes: `wasm` itself (an ArrayBuffer), or read from
  // its path (node) or URL.
  async function moduleBytes(family, wasm) {
    if (typeof wasm !== 'string') {
      return wasm;
    }
    if (node) {
      const read = require('node:fs').readFileSync(wasm);
      return read.buffer.slice(read.byteOffset, read.byteOffset + read.byteLength);
    }
    const response = await fetch(wasm);
    if (!response.ok) {
      throw new Error(`family ${family}: ${wasm}: HTTP ${response.status}`);
    }
    return response.arrayBuffer();
  }

  return {
    ABI_VERSION,
    EXPORTS,
    loadFactory,
    moduleBytes,
    EMPTY,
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
    noCopies,
    tally,
    MAX_DELAY,
    checkPoolOptions,
    poolOptions,
    deadReply,
    requireCompiled,
    Catalogue,
    fileClash,
    Instance,
    pathError,
    directories,
    blocker,
    mount,
    wasmBuffer,
  };
});
