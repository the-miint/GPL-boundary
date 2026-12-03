# The gpl-boundary WebAssembly module

On `wasm32-unknown-emscripten`, gpl-boundary is a module that a JavaScript
host loads and calls through seven exports. This is its ABI: what a host
may call, what it owns, and what each request gets back. The code is
`src/module/`, and the tests are `src/module/` (Rust) and `wasm/test/`
(through the exports, under node).

## Versions

`abi_version` is 1. `gb_abi_version()` returns it, and so does `init`. It is
bumped on any change to an export's signature or meaning, to a request kind,
or to a reply field (one added, renamed, removed or given another type);
`module::tests::test_abi_version_landmark` pins it. A tool's output schema
and its `--describe` surface have versions of their own (`schema_version`,
`describe_version`), as natively.

## Loading

`scripts/build-wasm.sh <variant>` writes a variant's module to
`target/wasm-dist/<variant>/`: `gpl-boundary.js`, its loader, and
`gpl_boundary.wasm`. The variants are a tool family each (`prodigal`,
`fasttree`, `bowtie2`) and `bowtie2-threads` (bowtie2 with WebAssembly
threads).

The loader is a CommonJS module that exports one async factory,
`createGplBoundary(options)`; each call makes an instance, with its own
memory and file system. A host that makes many instances compiles the
`.wasm` once and passes `instantiateWasm` (`wasm/test/module.mjs` does). The
module has no `main`: the instance is ready when the factory resolves. It
has:

- the exports, `_gb_abi_version` and the six below;
- `wasmMemory`, the instance's `WebAssembly.Memory`;
- `FS`, the instance's file system (see "Files").

## Memory

A pointer is an offset into the instance's memory: unsigned and 32 bits
wide. An export returns it as a JavaScript number that may be negative, so
a host reads it as `ptr >>> 0`. A pointer of 0 is null.

A host reads and writes memory through a view it makes from
`wasmMemory.buffer` at each access. Memory grows on demand, up to 2 GB, and
growing it replaces the buffer, which leaves an older view empty. In the
threads variant the buffer is a `SharedArrayBuffer`: copy bytes out
(`slice`) before decoding them as text.

## Exports

| Export | Does |
|---|---|
| `gb_abi_version() -> u32` | The ABI's version. |
| `gb_alloc(len) -> ptr` | A block of `len` bytes, aligned to 64. Null when `len` is 0 or memory cannot hold it. |
| `gb_dealloc(ptr, len)` | Free a block that was not passed to `gb_call` as a payload, with the `len` it was made with. Null, or a `len` of 0, frees nothing. |
| `gb_call(request, request_len, payload, payload_len) -> reply` | Answer one request (below). Never returns null. |
| `gb_reply_json(reply) -> ptr` | The reply's JSON: UTF-8, valid until the reply is freed. |
| `gb_reply_json_len(reply) -> len` | Its length in bytes. |
| `gb_reply_free(reply)` | Free the reply: its JSON and a batch's outputs. |

`gb_call`'s request is `request_len` bytes of JSON at `request`, in a block
from `gb_alloc`; the host still owns it, and frees it after the call. The
payload is a block from `gb_alloc`, or null and 0 for none. It is the
module's from the call on, whatever the reply: the module frees it, and the
host must not read, write or free it again. A null pointer with a length,
for the request or the payload, is refused.

One call runs at a time in an instance. A call made while another holds it
(one still running on another thread, or one that trapped) gets an error
reply saying to discard the instance.

## Requests

A request is a JSON object with one key, its kind. Every reply has
`success`; a refused request's has `error`, a message for people. A request
the module cannot read (not JSON, not UTF-8, an unknown kind, an unknown or
missing field, a field of the wrong type) is refused with an `error` that
starts `request: `, and nothing else. Only a batch takes a payload; on any
other kind it is refused (and freed).

### init

`{"init":{}}` →
`{"success":true,"abi_version":1,"gpl_boundary_version":"0.5.0","tools":[{"name":"prodigal","schema_version":2},…]}`

`tools` are the module's tools, sorted by name; a variant has its family's.

### describe

`{"describe":{"tool":"<name>"}}` → `{"success":true,"description":{…}}`

The description is the native `gpl-boundary --describe <name>`. An unknown
tool: `{"success":false,"error":"Unknown tool: <name>"}`.

### fingerprint

`{"fingerprint":{"tool":"<name>","config":{…}}}` →
`{"success":true,"fingerprint":"[\"<name>\",{…}]"}`

The fingerprint of a batch of that tool and config: the JSON of
`[tool, config]`, every object's keys sorted, recursively, and arrays in
their order. Two batches have the same fingerprint exactly when the native
daemon would run them in the same worker. A missing `config` is `null`, as
natively. The tool is not looked up.

### batch

`{"batch":{"tool":"<name>","config":{…},"batch_id":N}}`, with the input as
the payload: an Arrow IPC stream, ended by its end-of-stream marker, or no
payload for no input. `config` is the tool's config (missing: `null`), and
`batch_id`, if given, an unsigned integer, which the reply echoes.

The module reads the payload where it lies: its buffers must be aligned as
Arrow requires, as they are in a stream Arrow writes into a block from
`gb_alloc`.

Success:

```json
{"success":true,"schema_version":2,"batch_id":N,
 "result":{…},
 "outputs":[{"label":"genes","ptr":…,"size":…},{"label":"contigs","ptr":…,"size":…}]}
```

`result` is the tool's result JSON, and `outputs` its outputs, in the order
its description lists them: each an Arrow IPC stream of `size` bytes at
`ptr`, valid until the reply is freed. A tool without Arrow outputs
(bowtie2-build, prodigal-train) has none. The values are the native
daemon's: the same tool, input and config give the same result and output
tables.

Refused: `{"success":false,"error":"…","batch_id":N}`, with
`"dead":true` while the instance is dead (see "Failures").

### close

`{"close":{}}` → `{"success":true}`

Drop the instance's runner (a streaming context's C library state is
destroyed), so that the instance serves no fingerprint. Closing an instance
that serves none succeeds.

## One fingerprint per instance

An instance serves one fingerprint. The first batch whose runner opens binds
the instance to the batch's fingerprint: the runner is the tool's streaming
context (a loaded index or model), kept for the fingerprint's later
batches, or, for a tool without one, the tool, run afresh for each batch. A
runner that does not open (a missing index) binds nothing. A batch of
another fingerprint is refused, naming both, until `close`. A host serving
several fingerprints at once keeps an instance for each.

## Files

A tool's files (a bowtie2 index, a prodigal-train model) are in the
instance's own file system, in memory (emscripten's MEMFS): paths in a
config (`index_path`, `training_path`) name files there. A host writes input
files with `FS.mkdirTree` and `FS.writeFile`, and reads output files with
`FS.readFile`; a file is kept until the host removes it (`FS.unlink`) or
discards the instance. An index another instance built is copied into each
instance that aligns against it. Temporary files go to `/tmp`.

## Failures

- **A refused request** gets an error reply; the instance answers on.
- **A panic** while a batch is handled (decoding it, the tool call, writing
  its outputs) is that batch's error. If the runner was a streaming
  context, which the panic may have left mid-update, it is dropped: the
  instance is then dead, and that reply and every later batch reply carry
  `"dead":true`, the batches failing at once. The other kinds still answer,
  and `close` makes the instance serve none again. A per-batch runner runs
  on. A panic anywhere else in a call is answered with an error reply.
- **A trap** (an abort or `exit` in C or C++, a stack overflow, an
  allocation the module cannot recover from) throws from the `gb_*` call.
  The instance is then unusable: the host discards it and calls none of its
  exports again, not even to free.
- **Memory.** The module reserves its copy of each encoded output
  fallibly: an output memory cannot hold that copy of fails its batch
  (`module memory is full`). The tools' own allocations, and the buffer the
  Arrow encoder builds each output in first, are not fallible: a batch too
  large for memory at all traps.
