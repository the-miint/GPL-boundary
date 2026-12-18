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

`HOST_VERSION` is 1. The header carries it as `version`, and `init` reports
it as `host_version` (the inline host's name for its own), beside the module
ABI's `abi_version`. Once a release that ships the WebAssembly artifacts
has shipped a version (none has yet), it is bumped on any change to the
header, a mailbox, a state or its transitions, a failure code, a request or
a field of its reply, an option of `startWorkerHost`, or a rule below. The
fields a tool fills (a description, a batch's `result` and outputs) are the
tool's, versioned by its `describe_version` and `schema_version`.

## Starting

`host.js` is a plain script, and needs `../instance.js` (what both hosts
share): under CommonJS it requires it, and is the module's exports;
otherwise `../instance.js` is loaded first (it sets
`globalThis.GplBoundaryInstance`), then `host.js`, which sets
`globalThis.GplBoundaryWorkerHost`. Either way the host holds
`HOST_VERSION`, `startWorkerHost`, and `LAYOUT`, this document's tables as
constants (the coordinator reads them there).

```js
const { memory, base, worker } = startWorkerHost({
  families: {
    fasttree: { loader: 'https://…/fasttree/gpl-boundary.js', wasm: 'https://…/fasttree/gpl_boundary.wasm' },
    prodigal: { loader: 'https://…/prodigal/gpl-boundary.js', wasm: prodigalBytes },
  },
  coordinator: 'https://…/wasm/host/worker/coordinator.js',
  region: { memory, base },   // optional
  maxInstances: 4,            // default 4
  idleMs: 300000,             // default 300000; Infinity keeps instance Workers
});
```

- `families`: each family module the host serves, by a name of the
  caller's: `loader` is the URL of its `gpl-boundary.js` (a path under node),
  and `wasm` the URL of its `gpl_boundary.wasm`, or its bytes (an
  `ArrayBuffer` or a view, copied to the coordinator). A relative URL or
  path is resolved against the caller's location (its working directory
  under node).
- `coordinator`: the URL of `coordinator.js`, beside `host.js`, `pool.js`
  and `instance-worker.js` (the coordinator loads the first two, and starts
  its instance Workers from the third), with `../instance.js` (which it and
  the instance Workers load): a page serves all five. Under node it
  defaults to the `coordinator.js` beside `host.js`.
- `region`: where the mailboxes and every buffer they name are: `memory`, a
  shared `WebAssembly.Memory`, and `base`, the offset of the header in it, a
  multiple of 64 with the header's 64 bytes inside the memory (a C or C++
  producer passes its own memory and a block it allocated). Without it the
  host creates a shared memory of one 64 KiB page that can grow to 65536
  pages (4 GiB), with the header at offset 0; the rest of it is the
  producer's.
- `maxInstances`: the most instance Workers alive at once, an integer of at
  least 1 (see "The pool").
- `idleMs`: how long an instance Worker may go unused before it is ended, in
  milliseconds, at least 0: the native daemon's `worker_idle_ms`. `Infinity`
  turns the limit off.

`startWorkerHost` is synchronous. It checks the options, and throws a
`TypeError` for an option of the wrong type or with an unknown key, no
families, a `wasm` that is neither a URL nor bytes, a `memory` that is not
shared, a `base` that is not a multiple of 64 or whose header is past the
memory's end, a `maxInstances` that is not an integer of at least 1, and an
`idleMs` that is not a number of at least 0. Then it writes the header, with the state STARTING,
starts the coordinator, and returns the memory, the header's offset in it
and the coordinator's `Worker`. (A coordinator that cannot be started sets
the header FAILED with `failure` 4, and the call throws.) Terminating that
`Worker` ends the host at once, its instance Workers with it (under node the
header is then set FAILED with `failure` 4; in a browser it is left as it
was): it is for a caller done with the host, which posts nothing more and
treats every mailbox it posted as its own once the Worker has stopped;
`close` is the way to end the host otherwise.

The coordinator compiles and starts an instance of each family, sends it
`init` and a `describe` of each tool, keeps those instances (with no pool of
threads) to answer `init`, `describe` and fingerprints, and sets the state
READY. A family that does not load, a module that does not compile, does
not start or speaks another ABI, an `init` or `describe` that fails,
families of different gpl-boundary versions and a tool in two families set
it FAILED instead, with `failure` 1 (the reason goes to `console.error`).

A producer reads the header before its first post: `magic` and `version`
equal to the ones it implements (it refuses any other), and a `state` of
READY. It waits for READY with a timeout of its own: the start compiles
every family's module, so allow it tens of seconds. **A Worker starts only
once the thread that created it returns to its event loop** (in Chrome; node
starts it at once). The coordinator is the thread's that called
`startWorkerHost`: until that thread's loop has turned, the state stays
STARTING. A producer on another thread can block for READY; one on the
thread that started the host waits for it asynchronously
(`Atomics.waitAsync`), or, when it must block, fails at once if its thread
has not returned to its loop since the call (blocking would wait out its
timeout: the host cannot start while it blocks). The coordinator lives as
long as that thread: a C or C++ producer starts the host from its main
runtime thread.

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
Reserved bytes are 0.

### The header

64 bytes at `base`, written by `startWorkerHost` before it returns.

| Offset | Field | |
|---|---|---|
| 0 | `magic` | `0x48574247`: the bytes `GBWH` |
| 4 | `version` | `HOST_VERSION` |
| 8 | `state` | futex word: 0 STARTING, 1 READY, 2 FAILED, 3 CLOSED |
| 12 | `heartbeat` | counted up by the coordinator (see "Liveness") |
| 16 | `head` | futex word: the mailbox posted last, 0 for none, 1 once the host has failed or closed |
| 20 | `failure` | when FAILED: why (see "Failures"), written before `state` |
| 24 | reserved | 40 bytes |

### A mailbox

128 bytes at a multiple of 64, inside the region, allocated by the producer
and reused as it likes once it is the producer's again (see "States").

| Offset | Field | Written by |
|---|---|---|
| 0 | `state` | futex word (see "States") |
| 4 | `next` | the producer, as it pushes it (see "Posting") |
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
room for them; the host writes them. Both sides can leave POSTED and SIZED,
so a transition out of them is a compare-exchange from that state; one that
finds the state changed has lost to the other side, and goes on from the
state it found. The producer stores POSTED (the mailbox is its own) and
compare-exchanges to BUFFERED and CANCELLED; the host compare-exchanges the
rest. After each transition the host notifies the mailbox's `state`. The
producer waits on it, looping on the state it reads, with a timeout: between
waits it reads the header's `state` too (see "Failures"), since a host that
fails or ends may leave a mailbox unanswered and its `state` unnotified.

- **Posting.** The producer writes the request (and the payload), sets
  `request`, `request_length`, `payload`, `payload_length`, stores POSTED in
  `state`, then pushes the mailbox (see "Posting").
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
  the list), and the host sees the cancel when it next looks at the mailbox.
  The host frees what it holds for the request, writes nothing more to its
  buffers, and sets FAILED with `failure` 4 (6 if the instance or its Worker
  had failed holding the outputs before the host took the cancel: see
  "Failures"). A request still queued (behind its key's running one, or its
  key waiting for an instance Worker) is not run. A request already running
  in an instance runs on, and the host sets FAILED when it ends: a cancel
  releases a mailbox, it does not stop a run.

### Posting

Producers post on a list: `head` holds the mailbox pushed last, and each
mailbox's `next` the one pushed before it (0 at the end). To push a mailbox,
a producer loads `head`; if it is 1, the host has failed or closed (the
header's `state` says which) and the push is refused; otherwise it stores
that value in the mailbox's `next`, compare-exchanges `head` from it to the
mailbox's offset (and loads again if `head` changed meanwhile), then
notifies `head`. A producer pushes a mailbox when it posts it and when it
moves it out of SIZED; at both times the mailbox is not on the list. A
refused push when it posts leaves the mailbox the producer's (the host never
saw it); a refused push out of SIZED leaves it the host's, which sets it
FAILED (see "Failures").

The coordinator takes the whole list at once (it exchanges `head` with 0),
follows it, and handles the mailboxes in the order they were pushed. It
waits on `head` while it is 0. A `head` or `next` that is not a multiple of
64 with a mailbox's 128 bytes inside the region, or a list that comes back
to a mailbox, fails the host (`failure` 3).

## Liveness

While it is READY the coordinator counts `heartbeat` up each time it looks
for mailboxes: as each is pushed, and every 100 ms when none is. A producer
waiting on a mailbox may give up once `heartbeat` has not changed for 10
seconds (it allows for a machine busy enough to hold the coordinator up): it
cancels the mailbox. If the host never answers the cancel, the mailbox and
its buffers stay the host's: the producer never reuses them.

## Failures

A mailbox the host cannot answer with a reply is set FAILED, with a code in
`failure`; it and every buffer it names are the producer's again. The
buffers hold no reply to read: under `failure` 2 or 6 the host may have
written part of one.

| `failure` | Cause |
|---|---|
| 1 | a buffer the mailbox names (the request, the payload, the reply or an output) is outside the region: set from POSTED or BUFFERED |
| 2 | the host failed (the header's `state` is FAILED) |
| 3 | the host closed, or was closing when the mailbox was taken (see `close`) |
| 4 | the producer cancelled it |
| 5 | the reply has more outputs than a mailbox holds |
| 6 | the instance or its Worker failed while it held the outputs (before or as it gave them up): it is discarded |

The header's `failure` says why the host failed:

| `failure` | Cause | Mailboxes |
|---|---|---|
| 1 | the host did not start (see "Starting") | none was posted |
| 2 | an exception in the coordinator | below |
| 3 | a mailbox list the coordinator could not follow | below |
| 4 | the coordinator ended: under node its Worker exited, in a browser its script did not load (before it was READY), or it could not be started | nothing of the host runs: every mailbox posted is the producer's again |

When the coordinator fails while it runs (2, 3) it sets the header's
`failure` and `state` FAILED, exchanges `head` with 1, and sets FAILED with
`failure` 2 every mailbox it holds and every one on the list it was
handling; one an instance Worker is reading or writing then is set FAILED
once that Worker answers. Every later push is refused. A mailbox the
coordinator could not reach (past a broken link) is never answered: a
producer whose mailbox is still POSTED once the header is FAILED gives up
on it as on a silent host (see "Liveness").

A request the host can answer is answered with a reply, even when it fails:
`{"success":false,"error":"…"}` (see "Requests").

## Requests

A request is a JSON object with one key, its kind, mirroring the inline
host's calls (`wasm/host/inline/API.md`). Every reply has `success`; a
failure's has `error`, a message for people. A request the host cannot read
(not UTF-8, not JSON, not an object with one key, an unknown kind, an
unknown or missing field, a field of the wrong type) is refused with an
`error` that starts `request: `, and nothing else (as the module refuses
one, it carries no `batch_id`). Only `batch` and `put_file` take a payload;
on any other kind it is refused.

| Request | Reply |
|---|---|
| `{"init":{}}` | `{"success":true,"host_version":1,"abi_version":N,"gpl_boundary_version":"…","tools":[{"name":…,"schema_version":…},…]}`: every family's tools, sorted by name |
| `{"describe":{"tool":"<name>"}}` | `{"success":true,"description":{…}}`, the tool's `--describe` in this build |
| `{"batch":{"tool":"<name>","config":{…},"batch_id":N,"session":S}}`, with the input as the payload | the batch's reply (below) |
| `{"put_file":{"path":"…"}}`, with the file as the payload | `{"success":true}` (see "Files") |
| `{"remove_file":{"path":"…"}}` | `{"success":true}` (see "Files") |
| `{"take_file":{"tool":"<name>","config":{…},"session":S,"path":"…"}}` | `{"success":true,"size":N}`, the file as output 0 (see "Files") |
| `{"stats":{}}` | `{"success":true,"instances":[…],"waiting":[…],"copies":{"in":…,"bytesIn":…,"out":…,"bytesOut":…}}` (below) |
| `{"close":{}}` | `{"success":true}`, once every request posted before it is answered |

An unknown tool is refused, as natively: `{"success":false,"error":"Unknown
tool: <name>"}`.

### batch

`config` is the tool's config (missing: `null`); `batch_id`, if given, an
integer from 0 to 2^53 − 1, which every reply to a batch the host read
echoes; `session`, if given, an integer in the same range (0 if not: see
"Routing"). The payload is an Arrow IPC stream ended by its end-of-stream
marker, or none for no input.

The reply is the module's (`wasm/ABI.md`, "batch"):
`{"success":true,"schema_version":K,"batch_id":N,"result":{…},"outputs":[{"label":"…","size":…},…]}`,
with the outputs in the order the tool's description lists them, as the
mailbox's output table has them. A batch the module refuses gets
`{"success":false,"error":"…","batch_id":N}` and no outputs, and so does a
batch whose instance did not start (its error names the family), or whose
input the instance's memory has no room for (the instance serves on). A
trap or an exception in the instance (`wasm/ABI.md`, "Failures"; one on a
thread of the module built with threads too), a reply saying the instance
is dead or is not JSON, and a fault of its Worker while it runs the
batch (an exception nothing in the Worker caught, its exit) are answered
`{"success":false,"error":"…","batch_id":N,"dead":true}`: the instance
Worker is ended, and the key's next batch runs on a new one. A batch whose
outputs the instance held when its Worker faulted, or that failed as it gave
them up, is set FAILED with `failure` 6. A Worker that faults while it runs
nothing is ended, and its key's next batch runs on a new one. Each is
answered once.

The fingerprint is asked of the family's instance in the coordinator. One
that fails as it is asked is discarded and a new one asked, whose answer is
the batch's whatever it is, as the inline host's: if it fails too, the batch
is answered dead.

### stats

A snapshot of the pool, answered as the coordinator takes the request (it
waits behind no batch):

- `instances`: the live instance Workers, in the order they started, each
  `{"family":…,"session":S,"fingerprint":"…","threads":T,"running":B,"queued":N,"unusedMs":M}`:
  its family and its key; the Workers its module has for threads (see "The
  pool"); whether a request of its key is running in it
  (from its call until the host is done with it, DONE or FAILED); how many
  of its key's requests wait behind that one (or for its module to load);
  and the milliseconds since its last use (see "The pool").
- `waiting`: the keys waiting for an instance Worker, in the order they
  came, each `{"family":…,"session":S,"fingerprint":"…","queued":N}`.
- `copies`: the copies "Copies" counts since the host started (the
  instance Workers', ended ones included, and the coordinator's of put
  files): `in` and `out`, and their bytes.

### close

The coordinator answers every request posted before `close` (a sized one
once its producer buffers or cancels it: a producer that closes answers its
own sized mailboxes first), ends its instance Workers, sets the header's
`state` CLOSED and exchanges `head` with 1, then sets the close's mailbox
DONE. A mailbox posted after `close` (after it, on the list, or while it
waits) is set FAILED with `failure` 3, and every later push is refused. A
close cancelled, or whose reply buffer is outside the region, still closes
the host: its mailbox is set FAILED (`failure` 4 or 1).

## Routing

A batch's **key** is its `session` and its fingerprint: the module's
fingerprint of its tool and config (`wasm/ABI.md`, "fingerprint"), so two
batches of one session share an instance exactly when the native daemon
would run them in the same worker. Each key has an instance Worker of its
own, started for its first batch (see "The pool"), holding an instance of
the tool's family: a tool's streaming context (a loaded index or model) is
kept there for the key's later batches, until the Worker is ended. A key's batches run one at a time, in the order they
were posted; distinct keys' run at once, each on its Worker. A session is
the caller's to choose: a caller that runs one fingerprint on several
threads at once gives each thread its own session, so each runs on an
instance of its own, as miint's sharded aligner opens a native session per
thread.

## The pool

At most `maxInstances` instance Workers are alive at once (the
coordinator's own instances, which answer `init`, `describe` and
fingerprints, are not among them). An instance Worker is used when it has
loaded its module and when a request of its key ends, however it ended. It
is idle when it has loaded and runs nothing.

A key's first request starts an instance Worker when there is room: fewer
than `maxInstances` Workers, or an idle one to end, the one used least
recently. When there is none, the key waits, with its requests, behind the
keys already waiting; a Worker that goes idle while keys wait is ended, and
the first waiting key starts one in its place. A key whose Worker always
has another request keeps it. A Worker idle for `idleMs` since its last use
is ended. A Worker that is loading or running a request is never ended for
room or for idleness. Ending a Worker ends its instance, and a loaded index
or model with it; the key's next request starts a new one.

An instance Worker of the module built with threads starts a Worker for
each thread its key's batches start (the fingerprint's `threads`,
`wasm/ABI.md`), as it loads; they are not counted in `maxInstances`. In a
browser a thread past them would fail to start, so a key's batches get the
threads they ask for, and an `nthreads` above the logical cores the browser
reports (`navigator.hardwareConcurrency`) is refused by the module, naming
the knob. Were the pool short (a thread past it is EAGAIN, `wasm/ABI.md`),
the batch would be answered with the tool's error naming the thread, and
the instance kept.

## Files

Paths in a config (`index_path`, `training_path`) name files in the
instance's own file system, in memory. A path the host puts or takes is
absolute, with no empty, `.` or `..` segment, and not under `/dev` or
`/proc`. As with the inline host (`wasm/host/inline/API.md`, "Files"):

- `put_file` copies the payload once, into the host, and puts the file in
  every instance Worker alive and every one started later, read-only,
  without copying it again. A file put before at the path is replaced.
  Refused: a path under a file the host put, a path holding files the host
  put, and a directory every instance has (`/tmp`). It is answered once the
  file is posted to the Workers, not once each holds it: a Worker runs what
  it is posted in order, so a batch posted after the put sees the file (one
  posted before it, and not yet run, may too). Unlike the inline host's, a
  put is not refused for what a Worker holds at the path: a Worker that
  cannot hold the file (a tool wrote a file where its directory would go)
  runs nothing more. The request it is asked to run next goes on, with
  those queued behind it, in order, on a new Worker holding the host's
  files; but a take it is asked to run next is refused as unserved (those
  behind it go on).
  That Worker's own files are gone with it. So are those of a Worker ended
  for a batch's failure: a take queued behind that batch runs on the key's
  new Worker, and is refused for a path with no file.
- `remove_file` removes a file the host put, from the host and every
  instance Worker (a tool's file renamed over it too). A path the host did
  not put is refused.
- `take_file` takes a file a tool wrote out of the instance Worker of the
  key (`session`, 0 if not given, and the fingerprint of `tool` with
  `config`): the reply is `{"success":true,"size":N}`, and the file is
  output 0, `size` bytes, written into the buffer the producer gives at
  BUFFERED; then it is removed from the instance (a take cancelled before
  that leaves it there). A take is queued behind the key's batches, so it
  sees the files the batches posted before it wrote. It starts no Worker of
  its own; one queued behind a batch whose Worker is ended goes on, with the
  requests queued with it, on the key's new Worker (see `put_file` above).
  Refused: a key with no Worker and none to come (no batch of it has run or
  is queued, or its Worker was ended), a path with no file in the Worker,
  and a path the host put. A take
  is never answered `dead`: a Worker that fails during one refuses it, or,
  once the take is sized (its Worker holding the file as output 0), fails
  it 6.

A tool writes its files in a directory that exists in its instance: `/` and
`/tmp` in every instance, or one a put file is in. They stay in that
instance Worker only: one that is ended (idle, for room, or after a
failure) takes them with it. To hand a file one tool wrote to another, take
it and put it: bowtie2-build's index, then bowtie2-align; prodigal-train's
model, then prodigal.

## Copies

The instance Worker copies a batch's payload from the region into its
instance, and each output from its instance into the buffer the producer
gave: one copy each way between the region and an instance. A producer
whose own memory is the region (a C or C++ client) makes no other; one
whose memory is not (a JavaScript bridge in DuckDB's Worker) copies its
input into the region and its outputs out of it. The coordinator copies the
request and the reply, which are JSON. A put file is copied once, from the
region into the host; a taken file once, from its instance into the
region. `stats` counts these copies: `in` the inputs and the put files,
`out` the outputs and the taken files.
