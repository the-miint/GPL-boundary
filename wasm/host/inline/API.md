# The inline host

`host.js` runs gpl-boundary's tools for a caller in the same thread,
synchronously: it is for miint's bridge, called from C through `EM_JS` in the
Worker that runs DuckDB. It loads the family modules (`wasm/ABI.md`), keeps
an instance for each fingerprint, evicts them, and makes the copies across
the boundary. This is its API. The tests are `wasm/host/inline/*.test.mjs`:
`scripts/check-wasm.sh` runs them on each family's module, and
`scripts/check-wasm-hosts.sh` runs `families.test.mjs` on every family's at
once.

The host runs one thread. It refuses the module built with threads, and a
tool's thread knobs above 1 are refused by the modules it serves
(`CLAUDE.md`, "WebAssembly").

## Versions

`HOST_VERSION` is 1. `init` reports it as `host_version`, beside the module
ABI's `abi_version` (`wasm/ABI.md`). Once a release that ships the
WebAssembly artifacts has shipped a version (none has yet), it is bumped on
any change to a call's arguments or meaning, to a field of a reply or of `stats`, to an option, or
to a rule below (routing, copies, files, the pool, failures). The fields a
tool fills (a description, a batch's `result` and outputs) are the tool's,
versioned by its `describe_version` and `schema_version`.

## Loading

`host.js` is a plain script, and so is `../instance.js` (what both hosts
share: the instance of a module and the calls into it). Under CommonJS,
`host.js` is the module's exports and requires `../instance.js` itself.
Otherwise `../instance.js` is loaded first (it sets
`globalThis.GplBoundaryInstance`), then `host.js`, which sets
`globalThis.GplBoundaryInlineHost`; loaded alone, `host.js` throws, naming
`instance.js`. Either way the host holds `HOST_VERSION` and
`createInlineHost`.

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
  exports, and `wasm` the bytes of its `gpl_boundary.wasm`: an `ArrayBuffer`,
  which the host keeps and reads at each start (the caller does not change
  it), or a view, which the host copies. `scripts/build-wasm.sh` builds each.
- `maxInstances`: the most instances alive at once, an integer of at least 1.
- `idleMs`: how long an instance may go unused (see "The pool") before it is
  dropped, in milliseconds: the native daemon's `worker_idle_ms`. 0 drops
  each instance at the next call or tick after its use; `Infinity` turns the
  limit off.

`createInlineHost` is synchronous. It checks every family's entry, then
starts an instance of each family and sends it `init` and a `describe` of
each tool (the descriptions are kept: a build's do not change). It throws
for options of the wrong type or with an unknown key, a module that does not
compile, does not start, is built with threads, speaks another ABI or lacks
an export, an `init` or `describe` that fails, families of different
gpl-boundary versions, and a tool in two families. The instances it started
stay, as many as `maxInstances` holds, serving no fingerprint yet.

A module's writes to stderr (a tool's `verbose` log) go to `console.error`,
emscripten's default. So does the reason a module did not start, which
reaches the host only after the call that refused it.

## Calls

The host takes one call at a time. Each call but `stats` and `close` answers
with a reply: an object with `success`, and on failure `error`, a message
for people. A call throws only for a mistake of the caller's, before it does
anything:

- an argument of the wrong type: a `tool`, `path` or `bytes` that is not a
  string or `Uint8Array` as listed below, an `input` that is not a
  `Uint8Array`, an `allocate` that is not a function, a `batch_id` that is
  not an unsigned integer, a `config` that `JSON.stringify` cannot write (a
  `BigInt`, a cycle, a function), and an unknown key in a request or the
  options;
- a call made while another runs (from inside `allocate`), and any call but
  `stats` after `close`;

and while it runs, for an `allocate` that gives anything but a `Uint8Array`
of the size asked for, or that throws (its exception is rethrown, even when
the instance then fails as its reply is freed: that instance is discarded).
A path that is a string but names no file the host can put or take is
refused with a reply.

| Call | Answer |
|---|---|
| `init()` | `{success, host_version, abi_version, gpl_boundary_version, tools}`: `tools` is every family's `{name, schema_version}`, sorted by name |
| `describe(tool)` | `{success, description}`, the tool's `--describe` in this build; starts no instance |
| `batch({tool, config, batch_id}, input, allocate)` | the batch's reply (below) |
| `putFile(path, bytes)` | `{success}` |
| `removeFile(path)` | `{success}` |
| `takeFile({tool, config}, path, allocate)` | `{success, size}` |
| `stats()` | `{instances: [{family, fingerprint, unusedMs}], copies: {in, bytesIn, out, bytesOut}}`, at any time, after `close` too: a snapshot (it drops nothing); `fingerprint` is `null` for an instance serving none, and the copies are counted since `createInlineHost` |
| `close()` | drops every instance and file; returns nothing |

An unknown tool is refused, as natively: `{success:false, error:"Unknown
tool: <name>"}`. Every reply to a batch carries the batch's `batch_id` when
it was given one; the replies to other calls carry none.

### batch

`input` is a `Uint8Array`: an Arrow IPC stream ended by its end-of-stream
marker, or empty for no input. `config` is the tool's config, sent as
`JSON.stringify` writes it (`NaN` as `null`, a key whose value is
`undefined`, a function or a symbol left out; missing: `null`), and
`batch_id`, if given, an unsigned integer that the reply echoes.

The reply is the module's (`wasm/ABI.md`, "batch"):
`{success, schema_version, batch_id, result, outputs}`, with each output as
`{label, size}`, in the order the tool's description lists them. Before it
returns, the host calls `allocate(size, label)` for each output, in that
order: `allocate` gives a `Uint8Array` of exactly `size` bytes, and the host
copies the output into it. A batch the module refuses gets
`{success:false, error, batch_id}` before `allocate` is called.

**What `allocate` gives is the caller's, in `batch` and `takeFile`, whatever
the call returns or throws:** on a success it holds the outputs (or the
file); on an error reply or an exception the caller frees it. (A batch can
fail after `allocate` ran: the module can fail as its reply is freed, and a
later `allocate` can throw.)

A bridge whose caller lives in another module's memory allocates there and
views it afresh, since allocating may grow that memory:

```js
const pointers = [];
let reply;
try {
  reply = host.batch({ tool, config, batch_id }, HEAPU8.subarray(ptr, ptr + len), (size) => {
    const at = _malloc(size);
    if (at === 0) {
      throw new Error(`out of memory: ${size} bytes`);
    }
    pointers.push(at);
    return HEAPU8.subarray(at, at + size);
  });
} finally {
  if (!reply?.success) {
    pointers.forEach(_free);
  }
}
```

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
fingerprint goes to an instance of its family serving none, or to a new
one, which may drop the least recently used (see "The pool"). The
fingerprint is asked of the family's instances in turn: one serving none,
then the others, the one used last first, then (for a batch) a new one,
whose answer is the call's whatever it is. An instance that fails as it is
asked (it traps, and is discarded, or its memory has no room for the
request) is passed over, so a batch is not answered for another
fingerprint's instance. A tool's
streaming context (a loaded index or model) is kept in its instance for the
fingerprint's later batches; a context that did not open (its file not put
yet) is tried again on the next batch.

## Files

Paths in a config (`index_path`, `training_path`) name files in the
instance's own file system, in memory. A path the host puts or takes is
absolute, with no empty, `.` or `..` segment, and not under `/dev` or
`/proc`.

- `putFile(path, bytes)` copies `bytes` into the host, and puts the file in
  every instance alive and every one started later, without copying it
  again, read-only. A tool cannot change the host's copy; it can replace the
  file in its own instance by renaming another file over it (prodigal-train
  writes its model so), and that instance then holds the tool's file at the
  path, until `removeFile` or the instance is dropped. A file put before at
  `path` is replaced, and so is one a tool wrote there, and an empty
  directory (one a removed put file left). Refused: a path a directory is
  at in the host's files, in every instance (`/tmp`) or, holding anything,
  in an instance alive, and a path under a file. An instance alive that
  cannot hold the file all the same is dropped, and a new instance that
  cannot is a refused call. Put files survive the dropping of instances.
- `removeFile(path)` removes a put file from the host, and what is at the
  path from every instance (a tool's file renamed over it too). A path the
  host did not put is refused.
- `takeFile({tool, config}, path, allocate)` takes a file a tool wrote out of
  the instance serving that tool and config: the host calls
  `allocate(size, path)`, copies the file into it, and removes it from the
  instance. Refused: a fingerprint no instance serves (none ran a batch of
  it, or its instance was dropped), a path with no file, and a path the host
  put. `takeFile` starts no instance: when every instance asked for the
  fingerprint fails as it is asked, none serves it, unless one had no room
  for the request; that refusal is the answer then.

A tool writes its files in a directory that exists in its instance: `/` and
`/tmp` in every instance, or one a put file is in. They stay in that
instance only: an instance dropped (evicted, or discarded after a failure)
takes them with it. To hand a file one tool wrote to another, take it and
put it: bowtie2-build's index, then bowtie2-align; prodigal-train's model,
then prodigal.

## The pool

An instance is used when it starts, when a batch of its own fingerprint
ends (however long it ran, and whatever came of it), and when it gives up a
file (`takeFile`); asking it for a fingerprint, or `describe`, is not a
use. At most `maxInstances` instances are alive: starting one more drops the
one used least recently. An instance unused for `idleMs` is dropped by a
timer, or, when the thread was busy and the timer could not run, at the
start of the next call. A dropped instance is unreachable from the host, so
its memory (a loaded index included) is the garbage collector's; WebAssembly
memory does not shrink, so this is how it returns.

## Failures

- **A refused request** (a config the tool refuses, an input it cannot
  read) gets the module's error reply; the instance serves on.
- **A trap or an exception** in the module (a stack overflow, an allocation
  it cannot recover from, emscripten's `abort`) discards the instance, and
  so does a reply saying the instance is dead (a panic in a tool's
  streaming context). When it is the instance the batch was sent to, or a
  new one asked for the batch's fingerprint, the batch is answered
  `{success:false, error, dead:true}` with its `batch_id`, and the
  fingerprint's next batch runs on a new instance, which holds the put
  files. An instance that fails as it is asked a fingerprint, but for a new
  one, is passed over instead (see "Routing"), and `takeFile` is never
  answered `dead`.
- **An instance that does not start** (or fails as it starts, or cannot
  hold the put files), and **a module whose memory cannot hold a request or
  an input**, are refused calls: `{success:false, error}` (an instance with
  no room to be asked a fingerprint is passed over instead: "Routing"). A module whose
  reply is not JSON is treated as one that trapped, and that reply is not
  freed.
- **Memory** of an instance is its own: a batch too large for it fails that
  batch (`wasm/ABI.md`, "Failures"), not the caller's memory.
