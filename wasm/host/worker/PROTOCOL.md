# The Worker host

The Worker host runs gpl-boundary's tools for callers on a page that is
cross-origin isolated, where `SharedArrayBuffer` and `Atomics.wait` are
available and DuckDB runs in a Worker. It runs in Workers of its own: a
**coordinator**, started by `startWorkerHost`, and an **instance Worker** for
each routing key (see "Routing"), each holding one instance of a family's
module (`wasm/ABI.md`). Callers, the **producers**, post requests to the
coordinator through **mailboxes** in shared memory and block until they are
answered; a producer can be on any thread that can block, and several can
post at once. This is the protocol between them: the memory layout, the
states, the requests and their replies. A producer implements it from this
document alone. The tests are `wasm/host/worker/host.test.mjs`, run by
`scripts/check-wasm-hosts.sh` with two test producers: a C client on
pthreads, with the region in its own memory, and a JavaScript producer in a
Worker whose own memory is not shared.

## Versions

`PROTOCOL_VERSION` is 1. The header carries it, and `init` reports it as
`protocol_version`, beside the module ABI's `abi_version`. It is bumped on
any change to the header, a mailbox, a state or its transitions, a failure
code, a request or a field of its reply, an option of `startWorkerHost`, or
a rule below. The fields a tool fills (a description, a batch's `result` and
outputs) are the tool's, versioned by its `describe_version` and
`schema_version`.

## Starting

`host.js` is a plain script, and needs `../instance.js` (what both hosts
share): under CommonJS it requires it, and is the module's exports;
otherwise `../instance.js` is loaded first (it sets
`globalThis.GplBoundaryInstance`), then `host.js`, which sets
`globalThis.GplBoundaryWorkerHost`. Either way the host holds
`PROTOCOL_VERSION`, `startWorkerHost`, and `LAYOUT`, this document's tables
as constants (the coordinator reads them there).

```js
const { memory, base, worker } = startWorkerHost({
  families: {
    fasttree: { loader: 'https://…/fasttree/gpl-boundary.js', wasm: 'https://…/fasttree/gpl_boundary.wasm' },
    prodigal: { loader: 'https://…/prodigal/gpl-boundary.js', wasm: prodigalBytes },
  },
  coordinator: 'https://…/wasm/host/worker/coordinator.js',
  region: { memory, base },   // optional
});
```

- `families`: each family module the host serves, by a name of the
  caller's: `loader` is the URL of its `gpl-boundary.js` (a path under node),
  and `wasm` the URL of its `gpl_boundary.wasm`, or its bytes (an
  `ArrayBuffer` or a view, copied to the coordinator). A relative URL or
  path is resolved against the caller's location (its working directory
  under node).
- `coordinator`: the URL of `coordinator.js`, beside `host.js` and
  `instance-worker.js`, which the coordinator starts its instance Workers
  from. Under node it defaults to the `coordinator.js` beside `host.js`.
- `region`: where the mailboxes and every buffer they name are: `memory`, a
  shared `WebAssembly.Memory`, and `base`, the offset of the header in it, a
  multiple of 64 with the header's 64 bytes inside the memory (a C or C++
  producer passes its own memory and a block it allocated). Without it the
  host creates a shared memory of one page that can grow to 65536, with the
  header at offset 0; the rest of it is the producer's.

`startWorkerHost` is synchronous. It checks the options (it throws a
`TypeError` for an option of the wrong type or an unknown key), writes the
header, with the state STARTING, starts the coordinator, and returns the
memory, the header's offset in it and the coordinator's `Worker`. The
coordinator compiles and starts an instance of each family, sends it `init`
and a `describe` of each tool, keeps those instances (with no pool of
threads) to answer `init`, `describe` and fingerprints, and sets the state
READY. A family that does not load, a module that does not start or speaks
another ABI, an `init` or `describe` that fails, families of different
gpl-boundary versions and a tool in two families set it FAILED instead (the
reason goes to `console.error`).

**A Worker starts only once the thread that created it returns to its event
loop** (in Chrome; node starts it at once). The coordinator is the thread's
that called `startWorkerHost`: until that thread's loop has turned, the
state stays STARTING. A producer waits for READY before its first post. A
producer on another thread can block for it; one on the thread that started
the host waits for it asynchronously (`Atomics.waitAsync`), or, when it
must block, fails at once if its thread has not returned to its loop since
the call (blocking would wait out its timeout: the host cannot start while
it blocks). The coordinator lives as long as that thread: a C or C++
producer starts the host from its main runtime thread.

## The region

Every address in this protocol is a byte offset into the region's memory
(for a C or C++ producer, a pointer into its own memory). The producer
allocates the mailboxes and every buffer one names, and frees them; the
host never allocates in the region and writes only the header and what a
mailbox gives it to write. The memory may grow while the host runs (it never
shrinks), and the host reads `memory.buffer` afresh for any offset past the
length it saw last. A buffer is inside the region when its offset plus its
length is at most the memory's size, summed without wrapping.

Words are 32-bit unsigned, little-endian, at offsets that are multiples of
4. A **futex word** is waited on and notified (`Atomics.wait` and
`Atomics.notify` on an `Int32Array` of the memory; in C or C++,
`emscripten_futex_wait` and `emscripten_futex_wake`); it is read and written
only with atomic operations. Other fields are written before the atomic
operation that hands them over and read after the one that receives them.

### The header

64 bytes at `base`, written by `startWorkerHost` before it returns.

| Offset | Field | |
|---|---|---|
| 0 | `magic` | `0x48574247`: the bytes `GBWH` |
| 4 | `version` | `PROTOCOL_VERSION` |
| 8 | `state` | futex word: 0 STARTING, 1 READY, 2 FAILED, 3 CLOSED |
| 12 | `heartbeat` | counted up by the coordinator (see "Liveness") |
| 16 | `head` | futex word: the mailbox posted last, 0 for none, 1 once the host has failed or closed |
| 20 | `failure` | when FAILED: 1 a family did not load, 2 an exception in the coordinator, 3 a mailbox list the host could not follow |
| 24 | reserved | 40 bytes, 0 |

### A mailbox

128 bytes at a multiple of 64, inside the region, allocated by the producer
and reused as it likes once it is the producer's again (see "States").

| Offset | Field | Written by |
|---|---|---|
| 0 | `state` | futex word (see "States") |
| 4 | `next` | the producer, as it posts (see "Posting") |
| 8 | `request` | the producer: the request's offset, its JSON in UTF-8 |
| 12 | `request_length` | the producer |
| 16 | `payload` | the producer: the payload's offset (a batch's input) |
| 20 | `payload_length` | the producer: 0 for none |
| 24 | `reply_length` | the host, at SIZED: the reply's length in bytes |
| 28 | `output_count` | the host, at SIZED: 0 to 8 |
| 32 | `failure` | the host, at FAILED (see "Failures") |
| 36 | `reply` | the producer, at BUFFERED: the offset of `reply_length` bytes for the reply |
| 40 + 8·i | output i's `size` | the host, at SIZED, for i below `output_count` |
| 44 + 8·i | output i's `offset` | the producer, at BUFFERED: where the host writes output i, `size` bytes |
| 104 | reserved | 24 bytes |

## States

| Value | State | Set by | The mailbox and its buffers are |
|---|---|---|---|
| 0 | FREE | the producer | the producer's |
| 1 | POSTED | the producer, from FREE, DONE or FAILED | the host's |
| 2 | SIZED | the host, from POSTED | the host's, but for `reply` and the output offsets, which the producer writes |
| 3 | BUFFERED | the producer, from SIZED | the host's |
| 4 | DONE | the host, from BUFFERED | the producer's: the reply and the outputs are written |
| 5 | FAILED | the host, from POSTED, SIZED, BUFFERED or CANCELLED | the producer's, with `failure` set (see "Failures") |
| 6 | CANCELLED | the producer, from POSTED or SIZED | the host's, until it sets FAILED |

A request runs POSTED → SIZED → BUFFERED → DONE: the producer posts it; the
host runs it and sizes the reply and the outputs; the producer allocates
room for them; the host writes them. A transition out of a state the other
side can also leave (POSTED, SIZED, BUFFERED) is a compare-exchange from that
state; one that finds another has happened first: the other side's. The
producer stores POSTED (the mailbox is its own) and compare-exchanges
BUFFERED and CANCELLED; the host compare-exchanges the rest. After each
transition the host notifies the mailbox's `state`; the producer waits on
it, looping on the state it reads.

- **Posting.** The producer writes the request (and the payload), sets
  `request`, `request_length`, `payload`, `payload_length`, stores POSTED in
  `state`, then pushes the mailbox (below).
- **Sized.** The producer reads `reply_length`, `output_count` and each
  output's `size`, allocates a buffer for the reply and one for each output
  (an output of size 0 still has an offset, inside the region), writes their
  offsets, compare-exchanges SIZED to BUFFERED, and pushes the mailbox
  again. If it cannot allocate, it cancels.
- **Done.** The reply is `reply_length` bytes of JSON at `reply` (see
  "Requests"), and output i is `size` bytes at its offset: an Arrow IPC
  stream, as natively.
- **Cancelling.** A producer that cannot allocate, or gives up (see
  "Liveness"), compare-exchanges POSTED or SIZED to CANCELLED. From SIZED it
  pushes the mailbox; from POSTED it does not (the mailbox may still be on
  the list). The host frees what it holds for the request, writes nothing
  more to its buffers, and sets FAILED with `failure` 4. A request already
  running in an instance runs on, and the host sets FAILED when it ends: a
  cancel releases a mailbox, it does not stop a run.

### Posting

Producers post on a list: `head` holds the mailbox posted last, and each
mailbox's `next` the one posted before it (0 at the end). To push a mailbox,
a producer loads `head`; if it is 1, the host has failed or closed (the
header's `state` says which), the push is refused and the mailbox is the
producer's again (the host never saw it); otherwise it stores that value in the mailbox's `next`,
compare-exchanges `head` from it to the mailbox's offset (and loads again
if `head` changed meanwhile), then notifies `head`. A producer pushes a
mailbox when it posts it and when it moves it out of SIZED; at both times
the mailbox is not on the list.

The coordinator takes the whole list at once (it exchanges `head` with 0),
follows it, and handles the mailboxes in the order they were pushed. It
waits on `head` while it is 0. A `head` or `next` that is not a multiple of
64 with a mailbox's 128 bytes inside the region, or a list that comes back
to a mailbox, fails the host (`failure` 3).

## Liveness

The coordinator counts `heartbeat` up at least every 100 ms while it is
READY. A producer waiting on a mailbox may give up once `heartbeat` has not
changed for 10 seconds (it allows for a coordinator busy with a long copy):
it cancels the mailbox. If the host never answers the cancel, the mailbox
and its buffers stay the host's: the producer never reuses them.

## Failures

A mailbox the host cannot answer with a reply is set FAILED, with a code in
`failure`; it and every buffer it names are the producer's again, and the
host wrote nothing to them but under `failure` 6.

| `failure` | Cause |
|---|---|
| 1 | a buffer the mailbox names (the request, the payload, the reply or an output) is outside the region: set from POSTED or BUFFERED |
| 2 | the host failed (the header's `state` is FAILED) |
| 3 | the host closed, or was closing when the mailbox was taken (see `close`) |
| 4 | the producer cancelled it |
| 5 | the reply has more outputs than a mailbox holds |
| 6 | the instance failed as it gave up the outputs (the reply and part of the outputs may be written): it is discarded |

When the coordinator fails (an exception it did not catch, a family that
did not load, a list it could not follow) it sets the header's `state`
FAILED with its `failure`, exchanges `head` with 1, and sets every mailbox
it holds FAILED with `failure` 2; one that an instance Worker is reading or
writing when the coordinator fails is set FAILED once that Worker answers.
Every later push is refused.

A request the host can answer is answered with a reply, even when it fails:
`{"success":false,"error":"…"}` (see "Requests").

## Requests

A request is a JSON object with one key, its kind, mirroring the inline
host's calls (`wasm/host/inline/API.md`). Every reply has `success`; a
failure's has `error`, a message for people. A request the host cannot read
(not UTF-8, not JSON, not an object with one key, an unknown kind, an
unknown or missing field, a field of the wrong type) is refused with an
`error` that starts `request: `. Only a batch takes a payload; on any other
kind it is refused.

| Request | Reply |
|---|---|
| `{"init":{}}` | `{"success":true,"protocol_version":1,"abi_version":N,"gpl_boundary_version":"…","tools":[{"name":…,"schema_version":…},…]}`: every family's tools, sorted by name |
| `{"describe":{"tool":"<name>"}}` | `{"success":true,"description":{…}}`, the tool's `--describe` in this build |
| `{"batch":{"tool":"<name>","config":{…},"batch_id":N,"session":S}}`, with the input as the payload | the batch's reply (below) |
| `{"close":{}}` | `{"success":true}`, once every request posted before it is answered |

An unknown tool is refused, as natively: `{"success":false,"error":"Unknown
tool: <name>"}`.

### batch

`config` is the tool's config (missing: `null`); `batch_id`, if given, an
unsigned integer, which every reply to the batch echoes; `session`, if
given, an unsigned integer (0 if not: see "Routing"). The payload is an
Arrow IPC stream ended by its end-of-stream marker, or none for no input.

The reply is the module's (`wasm/ABI.md`, "batch"):
`{"success":true,"schema_version":K,"batch_id":N,"result":{…},"outputs":[{"label":"…","size":…},…]}`,
with the outputs in the order the tool's description lists them, as the
mailbox's output table has them. A batch the module refuses gets
`{"success":false,"error":"…","batch_id":N}` and no outputs, and so does a
batch whose instance did not start (its error names the family), or whose
input the instance's memory has no room for. A trap or an
exception in the instance (`wasm/ABI.md`, "Failures"), or a reply saying
the instance is dead, is answered
`{"success":false,"error":"…","batch_id":N,"dead":true}`: the instance
Worker is ended, and the key's next batch runs on a new one.

### close

The coordinator answers every request posted before `close`, ends its
instance Workers, sets the header's `state` CLOSED and exchanges `head` with
1 before it sets the close's mailbox DONE. A mailbox posted after `close`
(after it, on the list) is set FAILED with `failure` 3, and every later push
is refused.

## Routing

A batch's **key** is its `session` and its fingerprint: the module's
fingerprint of its tool and config (`wasm/ABI.md`, "fingerprint"), so two
batches of one session share an instance exactly when the native daemon
would run them in the same worker. Each key has an instance Worker of its
own, started for its first batch, holding an instance of the tool's family:
a tool's streaming context (a loaded index or model) is kept there for the
key's later batches. A key's batches run one at a time, in the order they
were posted; distinct keys' run at once, each on its Worker. Sessions let
callers on different threads (one per DuckDB thread) run the same
fingerprint at once, each on its own instance, as the native daemon's
sessions do.

## Copies

The instance Worker copies a batch's payload from the region into its
instance, and each output from its instance into the buffer the producer
gave: one copy each way between the region and an instance. A producer
whose own memory is the region (a C or C++ client) makes no other; one
whose memory is not (a JavaScript bridge in DuckDB's Worker) copies its
input into the region and its outputs out of it. The coordinator copies the
request and the reply, which are JSON.
