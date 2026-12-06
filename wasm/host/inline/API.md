# The inline host

`host.js` runs gpl-boundary's tools for a caller in the same thread,
synchronously: miint, from C through `EM_JS`, in the Worker that runs DuckDB.
It loads the family modules (`wasm/ABI.md`), keeps an instance for each
fingerprint, evicts them, and makes the copies across the boundary. This is
its API. The tests are `wasm/host/inline/*.test.mjs`, run by
`scripts/check-wasm.sh`.

The host runs one thread. It refuses the module built with threads, and a
tool's thread knobs above 1 are refused by the modules it serves
(`CLAUDE.md`, "WebAssembly").

## Versions

`HOST_VERSION` is 1. `init` reports it as `host_version`, beside the module
ABI's `abi_version` (`wasm/ABI.md`). It is bumped on any change to a call's
arguments or meaning, to a field of a reply, to an option, or to a rule
below (routing, copies, files, the pool, failures). The fields a tool fills
(a description, a batch's `result` and outputs) are the tool's, versioned by
its `describe_version` and `schema_version`.

## Loading

`host.js` is a plain script. Under CommonJS it is the module's exports;
otherwise it sets `globalThis.GplBoundaryInlineHost`. Either way it holds
`HOST_VERSION` and `createInlineHost`.

```js
const host = createInlineHost({
  families: {
    fasttree: { factory: createGplBoundary, wasm: fasttreeBytes },
    bowtie2: { factory: createGplBoundary2, wasm: bowtie2Bytes },
  },
  maxInstances: 4,     // default 4
  idleMs: 300000,      // default 300000; Infinity keeps instances
});
```

- `families`: each family module the host serves, by a name of the caller's:
  `factory` is the `createGplBoundary` its loader (`gpl-boundary.js`)
  exports, and `wasm` the bytes of its `gpl_boundary.wasm`, an `ArrayBuffer`
  or a view of one. `scripts/build-wasm.sh` builds each.
- `maxInstances`: the most instances alive at once.
- `idleMs`: how long an instance may go unused before it is dropped.

`createInlineHost` is synchronous: it starts an instance of each family and
sends it `init`. It throws for a module that does not compile or start, a
module built with threads, a module of another ABI, families of different
gpl-boundary versions, and a tool in two families. The instances it started
stay, serving no fingerprint yet.

## Calls

The host takes one call at a time. Each call answers with a reply, an object
with `success`, and on failure `error`, a message for people. A call throws
only for a mistake of the caller's: an argument of the wrong type, an
`allocate` that gives the wrong view, a call made while another runs (from
inside `allocate`), or a call after `close`. An exception `allocate` throws
is rethrown, after the host has freed what it held.

| Call | Reply |
|---|---|
| `init()` | `{success, host_version, abi_version, gpl_boundary_version, tools}`: `tools` is every family's `{name, schema_version}`, sorted by name |
| `describe(tool)` | `{success, description}`, the tool's `--describe` in this build |
| `batch({tool, config, batch_id}, input, allocate)` | the batch's reply (below) |
| `putFile(path, bytes)` | `{success}` |
| `removeFile(path)` | `{success}` |
| `takeFile({tool, config}, path, allocate)` | `{success, size}` |
| `stats()` | `{instances: [{family, fingerprint, idleMs}], copies: {in, bytesIn, out, bytesOut}}` |
| `close()` | drops every instance and file; nothing |

An unknown tool is refused, as natively: `{success:false, error:"Unknown
tool: <name>"}`, with the batch's `batch_id` on a batch.

### batch

`input` is a `Uint8Array`: an Arrow IPC stream ended by its end-of-stream
marker, or empty for no input. `config` is the tool's config (missing:
`null`), and `batch_id`, if given, an unsigned integer that the reply echoes.

The reply is the module's (`wasm/ABI.md`, "batch"):
`{success, schema_version, batch_id, result, outputs}`, with each output as
`{label, size}`, in the order the tool's description lists them. Before it
returns, the host calls `allocate(size, label)` for each output, in that
order: `allocate` gives a `Uint8Array` of exactly `size` bytes, and the host
copies the output into it. A refused batch's reply is
`{success:false, error, batch_id}`, and `allocate` is not called.

A bridge whose caller lives in another module's memory allocates there and
views it afresh, since allocating may grow that memory:

```js
const pointers = [];
const reply = host.batch({ tool, config, batch_id }, HEAPU8.subarray(ptr, ptr + len), (size) => {
  const at = _malloc(size);
  pointers.push(at);
  return HEAPU8.subarray(at, at + size);
});
```

If `allocate` throws, the caller frees what it allocated before.

## Copies

Bytes cross the boundary once in each direction: a batch's input is copied
into the instance, each output out of it into what `allocate` gives, a put
file into the host, and a taken file out of its instance into what
`allocate` gives. The host keeps no reference to the caller's memory after a
call. `stats().copies` counts the copies and their bytes.

## Routing

A batch goes to the instance serving its fingerprint: the module's
fingerprint of its tool and config (`wasm/ABI.md`, "fingerprint"), so two
batches share an instance exactly when the native daemon would run them in
the same worker. An instance serves the first fingerprint it is sent a
batch of, whatever came of that batch, and no other. A batch of a new
fingerprint goes to an instance of its family serving none (one
`createInlineHost` started), or to a new one. A tool's streaming context (a
loaded index or model) is kept in its instance for the fingerprint's later
batches; a context that did not open is tried again on the next batch.

## Files

Paths in a config (`index_path`, `training_path`) name files in the
instance's own file system, in memory. A path the host takes is absolute,
with no empty, `.` or `..` segment, and not under `/dev` or `/proc`.

- `putFile(path, bytes)` copies `bytes` into the host, and puts the file in
  every instance alive and every one started later, without copying it
  again, read-only: a tool cannot change it. A file put before at `path` is
  replaced, and so is one a tool wrote there. Refused: a path a directory
  is at in the host's files, in every instance (`/tmp`) or in an instance
  alive, and a path under a file. Put files survive the eviction and
  discarding of instances.
- `removeFile(path)` removes a put file from the host and from every
  instance. A path the host did not put is refused.
- `takeFile({tool, config}, path, allocate)` takes a file a tool wrote out of
  the instance serving that tool and config: the host calls
  `allocate(size, path)`, copies the file into it, and removes it from the
  instance. Refused: a fingerprint no instance serves (none ran a batch of
  it, or it was evicted), a path with no file, and a put file.

A tool writes its files in an instance's directories: `/tmp`, or a directory
a put file is in. To hand a file one tool wrote to another, take it and put
it: bowtie2-build's index, then bowtie2-align; prodigal-train's model, then
prodigal.

## The pool

At most `maxInstances` instances are alive. Starting one more drops the
least recently used. An instance unused for `idleMs` is dropped by a timer,
or, when the thread was busy and the timer could not run, at the start of
the next call. A dropped instance is unreachable from the host, so its
memory (a loaded index included) is the garbage collector's; WebAssembly
memory does not shrink, so this is how it returns.

## Failures

- **A refused request** (a config the tool refuses, an input it cannot
  read) gets the module's error reply; the instance serves on.
- **A trap or an exception** in the module (a stack overflow, an allocation
  it cannot recover from, emscripten's `abort`) discards the instance, and
  so does a reply saying the instance is dead (a panic in a tool's
  streaming context). The call is answered `{success:false, error,
  batch_id, dead:true}`, and the fingerprint's next batch runs on a new
  instance, which holds the put files.
- **An instance that does not start** (memory exhausted) is a refused call:
  `{success:false, error}`.
- **Memory** of an instance is its own: a batch too large for it fails that
  batch (`wasm/ABI.md`, "Failures"), not the caller's memory.
