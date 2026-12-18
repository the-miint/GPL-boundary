# The gpl-boundary WebAssembly module

On `wasm32-unknown-emscripten`, gpl-boundary is a module that a JavaScript
host loads and calls through its exports. This is its ABI: what a host
may call, what it owns, and what each request gets back. The code is
`src/module/`, and the tests are `src/module/` (Rust) and `wasm/test/`
(through the exports, under node). The inline host
(`wasm/host/inline/API.md`) and the Worker host
(`wasm/host/worker/PROTOCOL.md`) are hosts built on it.

## Versions

`abi_version` is 2. `gb_abi_version()` returns it, and so does `init`. Once a
release that ships the WebAssembly artifacts has shipped a version (none has
yet), it is bumped on any change to an export's signature or meaning, to a
request kind, or to a field of a request or reply (one added, renamed, removed
or given another type); `module::tests::test_abi_version_landmark` pins it. It
does not cover "Loading": a host reads it only from an instance that started.
The fields a tool fills are the tool's: a description's contents, and a
batch's `result` and outputs, change with the tool's `describe_version` and
`schema_version`, as natively.

## Loading

`scripts/build-wasm.sh <variant>` writes a variant's module to
`target/wasm-dist/<variant>/`: `gpl-boundary.js`, its loader, and
`gpl_boundary.wasm`. The variants are `VARIANTS` in `scripts/wasm-env.sh`:
one per tool family, and one with WebAssembly threads.

The loader is a CommonJS module that exports one factory,
`createGplBoundary(options)`; each call makes an instance, with its own
memory and file system. A host passes the `.wasm`'s bytes as
`options.wasmBinary`, an `ArrayBuffer` (the loader copies a typed array for
each instance), and each instance compiles them. The module compiles and
starts within the call, and has no `main`: when the factory returns, the
object passed as `options` is the instance, ready, though the promise the
factory returns resolves to it only later. A host that cannot wait (one
called synchronously) uses `options` at once. A host must not pass
`instantiateWasm`: the loader would take the promise it then makes for the
instance as the instance's exports. The start compiles the module
synchronously; emscripten's settings (`WASM_ASYNC_COMPILATION`) note that
Chrome requires asynchronous compilation for all but the smallest modules.
A browser host loads the module in a Worker, as the inline host is: a page's
main thread is not a place this build supports. The instance has:

- the exports, each under its name with a leading `_` (`_gb_call`);
- `wasmMemory`, the instance's `WebAssembly.Memory`;
- `FS`, the instance's file system (see "Files").

The module built with threads (its memory is shared) runs a tool's threads
as pthreads, each on a Worker from a pool it starts as it starts:
`options.gbPoolSize` Workers (none if it is unset), read once, during the
factory call. It must be a non-negative integer: the module counts it down
to 0, and a fraction or a negative number never gets there. The module
still starts within the call; the pool's Workers load it after, and
`options.pthreadPoolReady` is a promise that settles once they have. In a
browser, a Worker starts only when the thread that started it returns to
its event loop, and a thread started past the pool fails to start (EAGAIN,
which the tool reports as an error); under node, emscripten starts a Worker
for it. So a host whose thread blocks while a call runs gives the instance a
pool for every thread the call starts (a fingerprint's `threads`) and waits
for `pthreadPoolReady` before the first call. Every thread a call starts has been joined by the
time it returns, its Worker back in the pool, so calls run back to back
need a pool for one call's threads, not for all of theirs. In a browser each pool Worker runs the script of the
Worker the instance runs in (that Worker's URL), named `em-pthread`, and
that script, so named, must load the module's loader and do nothing else:
the loader then runs the pthread (`wasm/host/worker/instance-worker.js` is
such a script). Under node they run the loader itself.

## Memory

A pointer is an offset into the instance's memory: unsigned and 32 bits
wide. An export returns it as a JavaScript number that may be negative, so
a host reads it as `ptr >>> 0`. A pointer of 0 is null.

Memory grows on demand, up to 2 GiB (emscripten's default maximum, at the
emsdk `scripts/wasm-env.sh` pins). Growing it
replaces `wasmMemory.buffer`: a view of the old buffer is then empty, or, in
the threads variant (a `SharedArrayBuffer`), ends where memory used to. So a
host reads and writes through a view it makes from `wasmMemory.buffer` at
each access. In the threads variant it copies bytes out (`slice`) before
decoding them as text.

## Exports

| Export | Does |
|---|---|
| `gb_abi_version() -> u32` | The ABI's version. |
| `gb_alloc(len) -> ptr` | A block of `len` bytes, zeroed, aligned to 64. Null when `len` is 0 or memory cannot hold it. |
| `gb_dealloc(ptr, len)` | Free a block that was not passed to `gb_call` as a payload, with the `len` it was made with. Null, or a `len` of 0, frees nothing. |
| `gb_call(request, request_len, payload, payload_len) -> reply` | Answer one request (below). Never returns null. |
| `gb_reply_json(reply) -> ptr` | The reply's JSON: UTF-8, valid until the reply is freed. |
| `gb_reply_json_len(reply) -> len` | Its length in bytes. |
| `gb_reply_free(reply)` | Free the reply: its JSON and a batch's outputs. |

`gb_call`'s request is `request_len` bytes of JSON at `request`, in a block
from `gb_alloc`; the host still owns it, and frees it after the call. The
payload is a block from `gb_alloc`, passed with the `len` it was made with
(the stream fills it), or null and 0 for none: the module reads that many
bytes as the stream and frees the block with that length, as `gb_dealloc`
does, so another length is undefined behaviour. It is the module's from
the call on, whatever the reply: the module frees it, and the host must not
read, write or free it again. Refused, before the request is
read: a null pointer with a length, for the request or the payload, and a
payload pointer with a length of 0 (`gb_alloc` makes no such block; the
host still owns the block).

One call runs at a time in an instance. A call made while another holds
it, one still running on another thread or one that a trap or an exception
ended (see "Failures"), is refused before the request is read, with an
error saying to discard the instance.

## Requests

A request is a JSON object with one key, its kind. Every reply has
`success`; a refused request's has `error`, a message for people. A request
the module cannot read (not JSON, not UTF-8, an unknown kind, an unknown or
missing field, a field of the wrong type) is refused with an `error` that
starts `request: `, and nothing else. Only a batch takes a payload; on any
other kind it is refused (and freed).

### init

`{"init":{}}` →
`{"success":true,"abi_version":2,"gpl_boundary_version":"<version>","tools":[{"name":"<tool>","schema_version":N},…]}`

`tools` are the module's tools, sorted by name: a variant has its family's.

### describe

`{"describe":{"tool":"<name>"}}` → `{"success":true,"description":{…}}`

The description is this build's `--describe <name>`: the native one, but
for a knob a WebAssembly build cannot honour, whose default and description
say so (`CLAUDE.md`, "WebAssembly"). An unknown tool:
`{"success":false,"error":"Unknown tool: <name>"}`.

### fingerprint

`{"fingerprint":{"tool":"<name>","config":{…}}}` →
`{"success":true,"fingerprint":"[\"<name>\",{…}]","threads":N}`

The fingerprint of a batch of that tool and config: the JSON of
`[tool, config]`, every object's keys sorted, recursively, and arrays in
their order. Two batches have the same fingerprint exactly when the native
daemon would run them in the same worker. A missing `config` is `null`, as
natively. The tool is not looked up for the fingerprint.

`threads` is how many threads a batch of that tool and config starts besides
the calling one, all of them joined before the call returns: the pool an
instance of the module built with threads needs to serve the fingerprint (see
"Loading"). bowtie2-align at `nthreads` = N above 1 starts N + 2 (N aligning,
the read-ahead reader and the output writer), and bowtie2-build N - 1 (its
pool). It is 0 for every other tool, for a tool the build does not have, and
for a config whose thread count the tool refuses, since that batch fails
before it starts any. The module built with threads refuses an `nthreads`
above the logical cores the JavaScript host reports
(`navigator.hardwareConcurrency`; under node, `os.cpus()`'s length; a host
that reports none counts as one), naming the knob; one built without
threads refuses any above 1.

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
its description lists them (`[]` for a tool whose description lists none):
each an Arrow IPC stream of `size` bytes at `ptr`, valid until the reply is
freed. The module promises nothing about an output's alignment: a host that
decodes it in place checks it, or copies it first. A config this build
refuses is refused as the tool's error (`CLAUDE.md`, "WebAssembly").

Refused: `{"success":false,"error":"…","batch_id":N}`, with `"dead":true`
while the instance is dead (see "Failures"). A refusal made before the
request is read (above) has neither.

### close

`{"close":{}}` → `{"success":true}`

Drop the instance's runner (see "One fingerprint per instance"; a
streaming context's C library state is destroyed), so that the instance
serves no fingerprint. Closing an instance that serves none succeeds.

## One fingerprint per instance

An instance serves one fingerprint. The first batch whose runner opens binds
the instance to the batch's fingerprint: the runner is the tool's streaming
context (a loaded index or model), kept for the fingerprint's later
batches, or, for a tool without one, the tool, run afresh for each batch. A
runner that does not open (a missing index), or whose opening panics, binds
nothing. A tool without a streaming context opens without reading its
config, so its first batch binds the instance even when the tool then
refuses that config. A batch of another fingerprint is refused, naming both, until
`close`. A host serving several fingerprints at once keeps an instance for
each.

## Files

A tool's files (a bowtie2 index, a prodigal-train model) are in the
instance's own file system, in memory (emscripten's MEMFS): paths in a
config (`index_path`, `training_path`) name files there. A host writes input
files with `FS.mkdirTree` and `FS.writeFile`, and reads output files with
`FS.readFile`; a file is kept until the host removes it (`FS.unlink`) or
discards the instance. An index another instance built is written into each
instance that aligns against it; `FS.writeFile` with `canOwn` keeps the
host's bytes there rather than copying them, as the inline host does with
the files it puts. Temporary files go to `/tmp`.

## Failures

- **A refused request** gets an error reply; the instance answers on.
- **A panic** while a batch is handled (opening its runner, decoding it,
  the tool call, writing its outputs) is that batch's error. If the runner
  was a streaming context, which the panic may have left mid-update, it is
  dropped: the instance is then dead, and that reply and every later batch
  reply carry `"dead":true`, every later batch refused at once, whatever
  its fingerprint and after a `close` too, while the other kinds still
  answer. The panic may also have left the tool's C library state
  inconsistent, so the host discards a dead instance. A per-batch runner
  runs on. A panic anywhere else in a call (a context's drop on `close`,
  for one) is answered with an error reply (`gpl-boundary panicked: …`)
  that carries `"dead":true`, and leaves the instance dead in the same way.
- **A trap or an exception** ends a call by throwing from the `gb_*` call:
  a trap (a stack overflow, an allocation the module cannot recover from)
  or a JavaScript exception (emscripten's `abort` and `exit`, called in C or
  C++, throw one). The instance is then unusable, and still held, so that a
  later call is refused: the host discards it and calls none of its exports
  again, not even to free. In the module built with threads, a trap or an
  uncaught exception on one of a call's pthreads fails the call too: where
  the call next waits, emscripten throws `unwind` into it, which bowtie2's
  C++ turns into an abort (a trap). The pthread's Worker reports its error
  after, as an uncaught exception in the Worker the instance runs in.
- **Memory.** The module reserves its copy of each encoded output
  fallibly: an output whose copy memory cannot hold fails its batch, with
  an error that names the output and says `module memory is full`. The
  tools' own allocations,
  and the buffer the Arrow encoder builds each output in first, are not
  fallible: a batch too large for memory at all traps.
