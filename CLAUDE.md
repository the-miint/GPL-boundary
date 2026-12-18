# GPL-boundary

## Project overview

GPL-boundary provides a legally appropriate process-isolation boundary between
GPL-licensed bioinformatics tools and the BSD-licensed miint DuckDB extension.
GPL code runs in a separate Rust binary; miint (C++, at `../duckdb-miint`)
spawns it as a long-lived daemon (one per DuckDB instance).

## Architecture

- **Control plane**: JSON over stdin/stdout
- **Data exchange**: Apache Arrow IPC over POSIX shared memory (zero-copy)
- **GPL-boundary owns data transformation**: receives Arrow columnar data from
  miint, reshapes into tool-specific format, runs the tool, reshapes results
  back into Arrow columnar format
- **GPL-boundary creates output shm**: the caller only provides `shm_input`;
  gpl-boundary creates its own output shm and returns the name + size in the
  JSON response
- **Platform-abstracted shared memory**: uses `shm_open()` on both Linux and
  macOS (not `/dev/shm` file paths, which are Linux-only)
- **WebAssembly**: the tools build for `wasm32-unknown-emscripten`, without
  the daemon (it needs POSIX shared memory and worker processes), and their
  unit tests run under node (see "WebAssembly" under "Build"). There the
  binary is a module, which a JavaScript host loads and calls through its
  exports (`src/module/`). The inline host (`wasm/host/inline/host.js`) is
  that host for a caller in the same thread, synchronously: it is for
  miint's bridge, in the Worker that runs DuckDB. Its `API.md` specifies it
  (routing by fingerprint, the pool, files, copies, failures). The Worker
  host (`wasm/host/worker/host.js`) is for cross-origin-isolated pages: a
  coordinator Worker and an instance Worker per (session, fingerprint), at
  most `maxInstances` of them (as the inline host's pool), to which
  producers on any thread that can block post requests through mailboxes in
  shared memory. Its `PROTOCOL.md` specifies the layout, the states, the
  requests, the pool and the files, for miint to implement its producers
  from.

**Transport-free tools**: a tool (`GplTool`) takes its input as Arrow record
batches and returns its outputs as labelled record batches (`ToolOutput`)
and the result JSON. It never sees shared memory: the native front end
(`src/frontend.rs`) maps and decodes the input segment, runs the tool, and
writes its outputs to new segments, all or none.

**Batched streaming**: Tools with expensive context creation (bowtie2: index
loading, prodigal: metagenomic bins or a single-genome model) support batched
streaming. The `StreamingContext`
trait provides `run_batch()` for per-batch work against a pre-loaded
context. Single-genome prodigal needs a model route (`training_path` or
`train_on_batch`: `docs/TOOLS.md`, "Prodigal config knobs").

**Per-fingerprint dispatch**: every batch carries its own `(tool, config)`
pair. The coordinator computes a canonical-config fingerprint and routes to
a per-fingerprint worker. Distinct fingerprints execute concurrently;
same-fingerprint batches serialize through one worker (preserving
per-fingerprint order).

- `bowtie2-align` → **subprocess workers** (`gpl-boundary --worker
  bowtie2-align`). Each fingerprint is its own child process, sidestepping
  bowtie2's process-wide alignment mutex.
- everything else → **in-process workers** with a dedicated worker thread
  per fingerprint.

**Eviction (sweeper thread, default 100ms tick)**, by the init message's knobs
(`docs/DAEMON.md`, "Init message"):
- Idle deadline: workers past `worker_idle_ms` AND with `in_flight == 0` are
  evicted. Required for bowtie2 since loaded indexes are hundreds of MB.
- Budget pressure: a new subprocess fingerprint over `max_workers` evicts
  the LRU idle subprocess; if all workers are in-flight, the new submit is
  queued and dispatched when a slot frees up (a subprocess worker wakes the
  sweeper as one of its batches ends). A batch whose fingerprint has a
  batch queued queues behind it.
- In-flight batches are protected from eviction.

**Crash handling**: if a subprocess child exits unexpectedly (segfault,
OOM kill), the parent's reader thread surfaces an error response for the
in-flight batch, marks the fingerprint dead so subsequent same-fingerprint
batches fail fast, and best-effort sweeps the child's
`/dev/shm/gb-{child_pid}-*` segments that no forwarded response named
(Linux; the outputs of a batch the child answered are the caller's).
Distinct fingerprints are unaffected. The dead worker's fail-fast answers
don't count as use, so it is evicted once it has sat idle past
`worker_idle_ms`, and the fingerprint's next batch spawns a new child. A
child whose context does not open (a bad `index_path`) is not a crash:
it answers every batch with the error, under that batch's `batch_id`;
those answers do count as use, so a caller that keeps sending gets the
same answer until it pauses past `worker_idle_ms` and the next batch's
new child tries again. Nor is a refused batch (a quality string longer or
shorter than its read): the child answers it with an error and aligns the
next batch. A child's response line the parent cannot parse
is still answered under the in-flight batch's `batch_id`, and a batch
still queued when a worker is closed is answered with an error.
In an in-process worker, a batch whose handling panics (decode, tool call
or output write) is answered with an error; a streaming context is dropped,
so later same-fingerprint batches fail fast until the worker sits idle past
`worker_idle_ms` and is evicted, or the daemon restarts. A tool without one
runs on.

## Shared memory lifecycle (critical)

This is the most important part of the architecture to understand.

### Normal flow

1. **miint** creates input shm, writes Arrow IPC data
2. **miint** spawns `gpl-boundary`, writes JSON request to stdin (includes
   `shm_input` name)
3. **gpl-boundary** reads input from shm, runs tool, creates output shm(s) with
   PID-based names (`/gb-{pid}-{n}-{label}`), writes Arrow IPC results
4. **gpl-boundary** responds via stdout with `shm_outputs` array (name, label,
   size for each output)
5. **miint** reads response, opens each output shm, reads `size` bytes of
   Arrow IPC
6. **miint** unlinks both input and all output shm (it owns cleanup of all)

### Signal handling

gpl-boundary installs signal handlers for SIGINT and SIGTERM that unlink any
output shm it holds: the ones it created, and in the daemon a subprocess
worker's outputs it has read from the child but not yet written to miint.
This prevents leaks on graceful termination.

**SIGKILL cannot be trapped.** The PID-based naming convention
(`/gb-{pid}-{n}-{label}`) would let miint detect and clean up stale
segments by checking if the PID is still alive, but miint does not sweep
`gb-` names yet: a SIGKILL'd daemon's segments stay until reboot, and so
do segments in any window the cleanup registry does not cover.

### Cleanup registry

- `shm::register_for_cleanup(name)` -- called when output shm is created
  (inside `arrow_ipc::ShmWriter::new_with_capacity`, before `shm_open`),
  and in the daemon by a subprocess worker's reader thread for each output
  a child's response names, as it forwards the response. The child
  deregisters it after writing its line (in `run_worker`), and `daemon.rs`
  deregisters it after writing the response to miint, as for its own
  outputs. Between the child's deregister and the reader's register
  neither process holds it: a SIGTERM to the daemon then leaves it
  behind (see "Signal handling").
- `shm::deregister_cleanup(name)` -- called in `daemon.rs` **after** the JSON
  response naming the segment has been written to stdout (never by a tool
  or the front end). A segment a failed batch wrote leaves the registry when
  `ShmOutputs` unlinks it.
- Signal handler and `cleanup_all()` iterate the registry and unlink everything

**Important**: deregister must happen after stdout write, not before. If a
signal arrives between deregister and stdout write, the shm leaks.

### ShmWriter::finish()

When an output segment is ready for the caller to read, `ShmWriter::finish`
munmaps and closes it without unlinking, and returns its `ShmOutput`. A
writer dropped without `finish` (a failed write) unlinks its segment. This
is the proper API -- never use `mem::forget`.

## Submodules

GPL-licensed tools live as git submodules under `ext/`. Currently:

- `ext/fasttree` -- FastTree phylogenetic tree inference (GPL-2.0+, C11,
  branch `v2.3.0-miint`; the pin stays at or after `2a6c14b`: `docs/TOOLS.md`,
  "FastTree threads")
- `ext/prodigal` -- Prodigal prokaryotic gene prediction (GPL-3.0, C99,
  branch `v2.6.4-miint`)
- `ext/bowtie2` -- Bowtie2 short read aligner (GPL-3.0, C++11, branch
  `v2.5.5-miint`). Requires zlib. Uses global mutable state behind a mutex
  (only one alignment per process at a time; acceptable for single-invocation
  model). Build compiles ~54 .cpp files via `cc::Build` with `cpp(true)`.
  The combined library includes both aligner and builder APIs; the builder
  is used in tests to create index fixtures programmatically. Requires
  pre-built `.bt2` index files on disk (path passed via `index_path` config).

**We control the submodule APIs** (the-miint org maintains forks). If an API
does not fit our needs, we can modify it. However, changes require
documentation for the separate submodule development teams.

### Adding a new submodule

Each tool gets:
1. A git submodule under `ext/<toolname>`
2. A `build_<toolname>()` function in `build.rs` (separate `cc::Build` per tool
   to prevent symbol collisions), behind a cargo feature for the tool's family
   (`Cargo.toml` `[features]`, in `default`; the module is
   `#[cfg(feature = ...)]` in `src/tools/mod.rs`), calling `emscripten_flags`
   and branching for emscripten where the library needs it
3. An adapter in `src/tools/<toolname>.rs` implementing `GplTool`
4. Auto-registration via `inventory::submit!` in the tool module (no manual
   dispatch code needed)
5. `pub mod <toolname>;` in `src/tools/mod.rs`
6. Tool-specific API documentation (input/output schemas, config params) via
   the `describe()` method on `GplTool`, and the tool's entry in
   `docs/TOOLS.md`, "Arrow schemas"
7. An ABI size-check test for each `#[repr(C)]` config struct
8. Smoke tests that call `execute` (and `run_batch`) with record batches and
   read the `ToolOutput` (`test_util` helpers; `assert_outputs_described`
   checks the outputs against `describe()`)
9. **(Optional) Streaming support** via `create_streaming_context()` on
   `GplTool`. Required if the tool has expensive context creation and processes
   independent records per batch. See `GUIDANCE_INTEGRATE.md` Step 6.

A tool module never names the transport: no shared memory, no `arrow_ipc`
(`frontend::tests::test_tool_modules_are_transport_free` scans for it). It
returns each output as a record batch that owns its memory (copy out of C
memory before the C library frees it), under the label of its
`OutputDescription`, and does not keep its input batches past the call. The
front end writes the outputs through `arrow_ipc::ShmOutputs`, which unlinks
what it wrote unless the response takes the segments (`finish`), so a
failed batch leaves none behind.

We do not exhaustively test submodules; that is their own CI's job.

## Build

```bash
cargo build          # builds fasttree C lib via cc crate + links it
cargo test           # unit + integration tests (uses real POSIX shared memory)
make check           # fmt + clippy + test + test-scripts
make check-features  # each tool family built alone (its cargo feature): clippy + its tool and module tests
make check-wasm      # each variant's unit tests for wasm32-unknown-emscripten, then its module, the inline host and the parity replays, under node (the Worker host's also in Chrome); then the hosts on every family
make test-scripts    # shell tests for the review tooling, the build lanes and the docs' citations (no Rust toolchain needed)
```

The `build.rs` compiles C/C++ sources from submodules using the `cc` crate;
no CMake is involved, and CI fails the build if `Cargo.lock` has the cmake
crate or anything runs `cmake`. The system dependencies are zlib
(`sudo apt-get install libz-dev` on Debian/Ubuntu; on macOS it ships in the
SDK) and, on macOS, Homebrew's libomp for FastTree's OpenMP
(`brew install libomp`; `docs/TOOLS.md`, "FastTree threads").

Each tool family is a cargo feature (`prodigal`, `fasttree`, `bowtie2`; all
in `default`): a build with one compiles and registers only that family.

### WebAssembly

`scripts/check-wasm.sh <variant>` builds a variant's unit tests for
`wasm32-unknown-emscripten` and runs them under node, then builds its module
(`scripts/build-wasm.sh <variant>`, into `target/wasm-dist/<variant>/`) and
runs the JavaScript tests in `wasm/test/` and `wasm/host/inline/` on it, under
node, and the Worker host's replay of the parity cases under node and in
Chrome; `make check-wasm` runs every variant, then
`scripts/check-wasm-hosts.sh`: the inline host serving every family's module
at once, and the Worker host driven by its two test producers
(`wasm/host/worker/host.test.mjs`: a JavaScript one, and a C one on pthreads,
`test/producer.c`, which `check-wasm.sh` builds beside the module with
threads), its pool policy (`wasm/host/worker/pool.test.mjs`, in one thread
with a test clock), its instance Worker (`wasm/host/worker/instance.test.mjs`,
with the module built with threads) and the probes of what a Worker host rests
on (`wasm/host/worker/probes.test.mjs`), in node's Workers and in Chrome's (a
test says where it runs in one only), on a page served cross-origin isolated
(`wasm/host/worker/browser/`: a COOP/COEP server and a DevTools-protocol
driver over a pipe). The hosts script needs node, `timeout` and Chrome
(`$CHROME` or on PATH: `find_chrome` in `wasm-env.sh`), no build toolchain;
`check-wasm.sh` needs Chrome too. CI's `wasm` job runs each variant and
uploads its module and the C producer; its `wasm-hosts` job runs the hosts
script on them.
`wasm/ABI.md` specifies the module's ABI, and `wasm/host/inline/API.md` the
inline host's. The parity cases (`src/module/parity.rs`) are each tool
through the module, checked against the oracles its own tests use (the
CLI's output, native Linux's): the unit tests run them in-process and write
them out, `wasm/test/replay.test.mjs` replays each twice through the module
and `wasm/host/inline/replay.test.mjs` twice through the inline host (not
in the threads variant), `wasm/host/worker/replay.test.mjs` twice through
the Worker host under node and twice in Chrome (the page driven over the
DevTools protocol, `test/remote.mjs`), and the script then runs the unit
test that checks the replays, on each. There is a
variant per tool family, and `bowtie2-threads` (bowtie2 with WebAssembly
threads: the `atomics` and `bulk-memory` target features). The toolchain is
miint's: `scripts/wasm-env.sh`, which the WebAssembly scripts source, pins emsdk
(`source <emsdk>/emsdk_env.sh` first), Rust (with `rust-src` and the target;
std is rebuilt with `-Zbuild-std` under `RUSTC_BOOTSTRAP=1`, with
WebAssembly exceptions) and node, and checks each; it refuses a `RUSTFLAGS`
or `CARGO_ENCODED_RUSTFLAGS` in the environment, which would replace the
target's flags (`. scripts/wasm-env.sh --node` checks node alone, for the
hosts script). `tests/shell/check_build_lanes.sh` holds `make
check-features`, `make check-wasm` and CI's matrix and pins to the families
and `wasm-env.sh`; the exports `build-wasm.sh` links, `wasm/test/module.mjs`
checks and the hosts call (`wasm/host/instance.js`) to those `src/module/exports.rs`
defines; the hosts run to `make check-wasm` and CI's `wasm-hosts` job; and
every JavaScript test under `wasm/` to `check-wasm.sh` or the hosts script.

- Flags every emscripten link of this crate needs live in `build.rs`
  (`emscripten_flags` on every C/C++ object: `-fwasm-exceptions`, and
  `-pthread` when the target has `atomics`; `link_emscripten`: an 8 MiB stack
  below static data, where an overflow traps, a heap that grows to 2 GiB,
  `-pthread` with `atomics`). The module's own link flags (a factory, its exports, no
  `main`, `wasmMemory` and `FS` for the host, and a start within the factory
  call, `WASM_ASYNC_COMPILATION=0`, for a host that cannot wait; with
  threads, a pool of Workers for pthreads that the host sizes,
  `gbPoolSize`, loaded after the start, and a thread past it refused:
  `wasm/ABI.md`, "Loading") are in `build-wasm.sh`;
  test-only flags (NODERAWFS, EXIT_RUNTIME, the `timeout` runner) in
  `check-wasm.sh`.
- The native front end (`daemon.rs`, `frontend.rs`, `registry.rs`,
  `rusage.rs`, `shm.rs`, `workers.rs`, `arrow_ipc`'s shared-memory half,
  `test_util::shm`) is `#[cfg(not(target_os = "emscripten"))]`. There the
  module (`src/module/`, built natively too, for its tests) answers the
  host's calls, and `main` is not run.
- A knob the build cannot honour is refused, naming it: FastTree `threads`
  above 1 (no OpenMP), bowtie2 `nthreads` above 1 without `atomics` and,
  with them, above the logical cores the host reports (one if it reports
  none), bowtie2 `memory_mapped: true` (no `BOWTIE_MM`; it defaults to false
  there and `--describe` says so). The describe surface is otherwise the
  same.
- A test that cannot run on a target is gated with its reason. Under node the
  test binaries see the host's file system (NODERAWFS), cannot start
  processes (the FastTree fixture is extracted by the script) and have no
  FIFOs; emscripten ignores the thread-pool limits there, so they are not
  tested.

## Code organization

```
src/
  main.rs            # Entry point: the module list; runs the daemon (not run on WebAssembly)
  module/            # WebAssembly module (emscripten and tests only): mod.rs answers requests,
                     # memory.rs holds blocks and outputs, exports.rs is the C ABI a host calls;
                     # parity.rs the parity cases (tests)
  daemon.rs          # Native daemon: CLI flags, stdin JSON dispatch, --worker mode, shm deregister
  frontend.rs        # Native front end: input segment → tool → output segments (respond)
  batch.rs           # One batch's run (decode, call, write outputs all or none) and the panic guard,
                     # shared by the native front end and the WebAssembly module
  fingerprint.rs     # A batch's (tool, canonical config) fingerprint, and its string form
  arrow_ipc.rs       # Arrow IPC: decode_stream + encode_stream; over shm: map_shm, ShmWriter/ShmOutputs
  protocol.rs        # Request/Response/ShmOutput JSON types (serde)
  registry.rs        # Per-fingerprint worker registry: routing, eviction, budget
  workers.rs         # Worker implementations: in-process slots and subprocess workers
  rusage.rs          # Per-batch worker telemetry (the opt-in metrics object)
  shm.rs             # POSIX shared memory, cleanup registry, signal handlers
  test_util/         # Shared test helpers (cfg(test) only): output checks, rows as TSV, a
                     # generator for simulated data; bowtie2.rs, prodigal.rs and fasttree.rs
                     # fixtures and oracles (per family); shm.rs for shm tests (native only)
  tools/
    mod.rs           # GplTool/StreamingContext traits, ToolOutput, Runner + open, inventory registry
    fasttree.rs      # FastTree FFI bindings + GplTool impl + tests
    prodigal.rs      # Prodigal FFI bindings + GplTool impl + tests
    prodigal_train.rs # prodigal-train: writes a single-genome model (uses prodigal.rs's FFI)
    bowtie2_ffi.rs   # FFI declarations both bowtie2 tools share
    bowtie2_align.rs # Bowtie2 aligner FFI bindings + GplTool impl + tests
    bowtie2_build.rs # Bowtie2 index builder FFI bindings + GplTool impl + tests
    testdata/        # Expected outputs the tool tests compare with
ext/
  fasttree/          # git submodule (GPL-2.0+, C11)
  prodigal/          # git submodule (GPL-3.0, C99)
  bowtie2/           # git submodule (GPL-3.0, C++11)
tests/
  build_sanity.rs    # Integration tests: binary links and runs correctly
  bowtie2_build.rs   # Integration tests: bowtie2 index builder + round-trip with align
  streaming.rs       # Integration tests: NDJSON streaming protocol
  subprocess.rs      # Integration tests: subprocess-worker dispatch (bowtie2-align)
  metrics.rs         # Integration tests: the opt-in metrics object
  shell/             # Shell tests for the review tooling, the build lanes and the docs' citations
                     # (make test-scripts)
scripts/             # Developer and CI scripts (WebAssembly: wasm-env.sh, check-wasm.sh, build-wasm.sh,
                     # check-wasm-hosts.sh)
docs/DAEMON.md       # The daemon's protocol: the NDJSON session, introspection and versions, Arrow IPC
                     # in shared memory
docs/TOOLS.md        # Each tool's Arrow schemas, config knobs and result JSON; FastTree's threads
wasm/ABI.md          # The WebAssembly module's ABI: exports, ownership, requests, failures
wasm/test/           # JavaScript tests of the WebAssembly module, run under node (make check-wasm)
wasm/host/instance.js # What both hosts share (its header lists it): an instance of a module, the calls into it
wasm/host/inline/    # The inline host (host.js), its spec (API.md) and its tests, run under node
wasm/host/worker/    # The Worker host: host.js starts it, coordinator.js routes, pool.js its routing and pool
                     # policy, instance-worker.js runs an instance; its spec (PROTOCOL.md); tests in node and
                     # Chrome (test/: the producers, probes, instance Workers; browser/: server, driver)
.claude/
  skills/gpl-boundary-review/      # The review loop (see "Reviewing a branch")
  agents/gpl-boundary-reviewer.md  # The reviewer's rules
build.rs             # Per-tool C compilation functions via cc crate
```

## CLI introspection

`--version`, `--list-tools` and `--describe <tool>` (no stdin), and the three
version fields (`schema_version`, `describe_version`, `protocol_version`) with
when each is bumped: `docs/DAEMON.md`, "CLI introspection". A change to a
tool's `--describe` surface bumps that tool's `describe_version` and its value
in `src/tools/mod.rs::tests::test_describe_version_landmarks`, in the same
commit.

## Key conventions

- **Rust edition 2021**, standard cargo project
- **Tests use real data, no mocking**: tool tests call `execute`/`run_batch`
  with record batches and read the `ToolOutput`. Code that reads or writes
  segments is tested on real POSIX shm segments (`test_util::shm`), and
  fasttree once through the front end; the integration tests in `tests/`
  drive the daemon over real shm.
- **FFI**: manual `#[repr(C)]` bindings in each tool module (not bindgen).
  Structs must match C headers exactly. Each config struct must have an ABI
  size-check test. Size checks catch added/removed fields but not reordering;
  manual review against the C header is still required when fields change.
  Prodigal's mirrors go further: `test_abi_layout_matches_c` compares every
  field's offset and size with the library's `prodigal_abi_layout()`, which
  catches reordering too, but not a wrong type of the same size: review the
  types against the header.
- **Error handling**: tools return `Err(msg)`; the front end turns it into
  the error response. Never panic across FFI.
- **Input errors name the row where there is one**: an input row is
  1-based, counted across the request's record batches (`input row 3: null
  name`). The input helpers in `src/tools/mod.rs` (`utf8_column`,
  `non_null`, `c_strings`) give the messages.
- **Config knobs are parsed strictly**, before the input is read: a knob
  the tool's `--describe` does not list, a value of the wrong JSON type and
  an integer out of range are errors naming the knob; a missing or null
  knob takes its default (`config_knobs_known` and the `config_*` readers
  in `src/tools/mod.rs`).
- **The JSON adapter is literal**: it does not replicate a CLI's
  auto-derivations, and a conflict between knobs is an error naming them, not
  a silent downgrade (`docs/TOOLS.md`, "FastTree config knobs").
- **Thread knobs default to 1**, whatever the C library's default, so output
  is reproducible; a tool whose output at more threads is not bit-equal says so
  in its doc
  (`docs/TOOLS.md`, "FastTree threads").
- **Tool registration**: tools self-register via `inventory::submit!`. No
  manual dispatch match arms. Duplicate names are caught at startup.
- **CI**: GitHub Actions on Linux + macOS. Runs `cargo test`,
  `cargo clippy --all-targets`, `make check-features`, `cargo fmt --check`,
  `make test-scripts` and, on Linux, the `wasm` job (one per
  `scripts/check-wasm.sh` variant) and `wasm-hosts` (the hosts on every
  family's module, the Worker host in node and Chrome); `review-loop-check` reads the PR
  description (see "Reviewing a branch").
- **No Newick output**: fasttree returns SOA tree structure as Arrow columnar
  data, not Newick strings.
- **Arrow IPC stream format** (not file format) for shared memory exchange.
- **No bulk data in JSON**: sequences, trees, etc. always go through Arrow IPC
  in shared memory. JSON carries only tool name, parameters, shm paths, and
  lightweight result metadata.
- **Streaming tests**: streaming-capable tools must have multi-batch smoke tests
  verifying the context survives across `run_batch()` calls
- **StreamingContext Drop**: must call the C library's `destroy()` function

## Reviewing a branch

Every PR runs the review loop on its own changes before it is opened, and so does
every PR to a tool fork (rule R9 in `.claude/agents/gpl-boundary-reviewer.md`
defines them; `../bowtie2` is one), whose loop is driven from this repository in
fork mode. The `gpl-boundary-review` skill
(`.claude/skills/gpl-boundary-review/SKILL.md`) owns the loop: one `/code-review`
pass, then fresh `gpl-boundary-reviewer` rounds until a stop rule holds; the rules
live in `.claude/agents/gpl-boundary-reviewer.md`. The loop ends by printing a
`## Reviewer loop` block for the PR description, and the `review-loop-check` workflow
(`scripts/check-review-loop.sh`) fails a PR whose block is missing or unfilled, or
names a commit that is not one of the PR's own. A PR that cannot run the loop
carries the `no-agent-review` label and says why under that heading. The check shows
that the block is present, not that the loop ran, and nothing checks a fork's PR.

When a human review turns up a pattern the reviewer missed, add it to the agent file
in the PR that fixes the instance: a bullet under the rule that owns it and a
Trigger-map row so it can fire, with no names, quotes or PR numbers. A PR that
introduces a new contract (a transport, an ABI, a build target) adds the rules for it
in the same PR. `tests/shell/check_reviewer_files.sh` checks that every rule has a
family (or is the coordinator's) and a Trigger-map row.

## Protocol

The daemon's NDJSON session (the init message and reply, batch requests and
responses, the opt-in `metrics`, shutdown): `docs/DAEMON.md`, "Protocol".

## Arrow schemas

Each tool's input and output Arrow schemas, config knobs and `result` JSON, and
FastTree's threads: `docs/TOOLS.md`, "Arrow schemas" and "FastTree threads".

## Arrow IPC write strategy

How an output is written into shared memory (one `ftruncate` a segment: macOS
refuses a second) and an input read in place, and why a response's `size`, not
`fstat`, sizes a mapping: `docs/DAEMON.md`, "Arrow IPC write strategy".

## C API contract for submodules

C libraries integrated as submodules must expose:

```c
void tool_config_init(tool_config_t *config);    // struct_size as first field
tool_ctx_t *tool_create(const tool_config_t *config);
void tool_destroy(tool_ctx_t *ctx);
int tool_run(tool_ctx_t *ctx, ...);              // returns error code
void tool_output_free(tool_output_t *output);
const char *tool_strerror(int code);
const char *tool_last_error(tool_ctx_t *ctx);
```

Requirements: no global state, no `main()` (use `TOOL_NO_MAIN` define guard),
no stdout/stderr (use log callback), no `exit()`/`abort()`, deterministic with
seed, SOA outputs preferred (maps cleanly to Arrow columns), ABI versioning
via `struct_size` as first field in config.

Tools intended for batched streaming should follow the create/run*/destroy
pattern where the context survives errors from `run()`. See
GUIDANCE_API_LIBRARY.md for details.

## Related projects

- **miint**: `../duckdb-miint` -- C++ DuckDB extension that spawns this binary
- **The tools**: the submodules under `ext/` (see "Submodules")
