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
`train_on_batch`: see "Prodigal config knobs").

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

**Eviction (sweeper thread, default 100ms tick)**:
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
  branch `v2.3.0-miint`)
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
   the `describe()` method on `GplTool`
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
make test-scripts    # shell tests for the review tooling and the build lanes (no Rust toolchain needed)
```

The `build.rs` compiles C/C++ sources from submodules using the `cc` crate;
no CMake is involved, and CI fails the build if `Cargo.lock` has the cmake
crate or anything runs `cmake`. The system dependencies are zlib
(`sudo apt-get install libz-dev` on Debian/Ubuntu; on macOS it ships in the
SDK) and, on macOS, Homebrew's libomp for FastTree's OpenMP
(`brew install libomp`; see "FastTree threads").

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
  shell/             # Shell tests for the review tooling and the build lanes (make test-scripts)
scripts/             # Developer and CI scripts (WebAssembly: wasm-env.sh, check-wasm.sh, build-wasm.sh,
                     # check-wasm-hosts.sh)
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

The binary supports introspection flags (no stdin required):

- `gpl-boundary --version` -- JSON with gpl-boundary version + all tool versions
- `gpl-boundary --list-tools` -- JSON array of available tool names
- `gpl-boundary --describe fasttree` -- JSON with config params, the input
  Arrow schema, each output's label and Arrow schema (`outputs`), response
  metadata fields

These let miint programmatically discover capabilities without hardcoding.

### Tool config introspection — three independent versions

`--describe <tool>` returns three integer version fields. They have
distinct bump policies and are NOT substitutes for each other:

- `schema_version` — output Arrow schema only. Bumped when a column
  is added/renamed/removed, a column type changes, or null-translation
  semantics shift. A caller decoding a batch response checks this to
  fail fast on a schema mismatch.
- `describe_version` — `--describe` introspection surface. Bumped on
  any change to `config_params` (add/rename/remove, type/default/
  allowed-values edit) or `response_metadata` (documentation-only,
  does not affect Arrow). `input_schema` / `outputs` edits also
  bump this, but those always co-bump `schema_version`. A caller
  doing capability detection ("does this tool advertise knob X?")
  checks this.
- `protocol_version` — wire envelope (init/batch/shutdown shape).
  Lives on the init reply, not in `--describe`. Bumped on any
  breaking change to the JSON envelope. A caller speaking the wire
  protocol checks this.

Current landmark values (see `src/tools/mod.rs::tests::test_describe_version_landmarks`):
fasttree=4, bowtie2-align=6, prodigal=5, bowtie2-build/prodigal-train=2.
fasttree's history is documented in a CHANGELOG block above its
`describe()` method. When you intentionally edit a `--describe`
surface, bump the version in that tool's `describe()` AND update
the landmark assertion in the same commit.

### FastTree threads

`build.rs` defines `-DOPENMP -fopenmp` for fasttree's `cc::Build` and
links the appropriate OpenMP runtime at link time (not on emscripten, which
has no OpenMP: there FastTree runs on one thread and `threads` above 1 is
refused):
- Linux: probes `-fopenmp` via `cc::Build::is_flag_supported` (panics
  with a remediation message if absent), then picks `gomp` (gcc) or
  `omp` (clang) based on `cc::Compiler::is_like_clang()`.
- macOS: locates Homebrew libomp via `brew --prefix libomp` with
  `/opt/homebrew/opt/libomp` and `/usr/local/opt/libomp` fallbacks;
  requires both `<omp.h>` and the actual `libomp.dylib`/`.a`.
  Fails fast (`brew install libomp`) if missing.

The `threads` JSON knob defaults to `1` regardless of the C library's
default (which would be `0`, meaning "consult `OMP_NUM_THREADS`").
Reproducibility-by-default; users explicitly opt in to parallelism.
At `threads=1`, OpenMP and non-OpenMP builds produce bit-equal trees
(the submodule team's fix at `2a6c14b` added a runtime
`omp_get_max_threads() == 1` gate on the `MLQuartetNNI` star-topology
override). At `threads > 1`, FastTree's parallel sections produce
floating-point non-determinism — same seed, same inputs, different
trees across thread counts. **Submodule pin must stay ≥ `2a6c14b`**
or the OpenMP build will diverge from the non-OpenMP build at one
thread.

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

Daemon-only NDJSON over stdin/stdout. Every invocation is a session.
There is no single-shot mode.

```
1. {"init": {...}}                         ← required first line
   ←  {"success": true, "protocol_version": 3,
        "tools": [{"name": "bowtie2-align", "schema_version": 2}, ...]}
2. {"tool":"...","config":{...},"shm_input":"...","shm_input_size":S,"batch_id":N}   (≥0 times)
   ←  {"success": true, "schema_version": K, "batch_id": N,
        "shm_outputs": [...], "result": {...}}
3. {"shutdown": true}  OR  EOF  OR  idle_timeout_ms expires       ← exit 0
```

**Init message** (first line, required):
```json
{"init": {
  "idle_timeout_ms": 60000,
  "max_workers": 4,
  "workers_per_fingerprint": 1,
  "max_idle_workers": 4,
  "worker_idle_ms": 300000
}}
```
- `idle_timeout_ms` — auto-exit after this much stdin silence. Default
  60_000. Set to `0` to disable.
- `max_workers` — soft cap on resident subprocess workers (only
  bowtie2-align uses subprocesses today). Default 4.
- `workers_per_fingerprint` — per-fingerprint subprocess cap. Default
  1; bowtie2's process-wide global mutex makes >1 useless.
- `max_idle_workers` — idle subprocess workers retained after a burst.
  Default 4.
- `worker_idle_ms` — per-worker idle deadline. The sweeper evicts a
  worker when its `last_used + worker_idle_ms < now` AND it has no
  in-flight batch. Default 300_000.

**Init reply** carries the wire-protocol version and a tool-registry
advertisement:
```json
{"success": true,
 "protocol_version": 3,
 "tools": [
   {"name": "bowtie2-align",  "schema_version": 2},
   {"name": "bowtie2-build",  "schema_version": 1},
   {"name": "fasttree",       "schema_version": 2},
   {"name": "prodigal",       "schema_version": 2},
   {"name": "prodigal-train", "schema_version": 1}
 ]}
```
- `protocol_version` is incremented on any breaking change to the wire
  envelope (init/batch/shutdown shape, response field set). Separate from
  per-tool `schema_version`. Current: 3.
- `tools` (added in protocol v3) is the daemon's tool registry. Lets
  miint do capability detection ("is bowtie2-align available?") and
  per-tool schema-version drift checks at handshake time without a
  trial batch submission. Entries are sorted by name for deterministic
  output. Older clients ignore the unknown field; the addition is
  strictly additive.

**Batch request** (one per line, any number):
```json
{"tool": "fasttree",
 "config": {"seq_type": "nucleotide", "seed": 12345},
 "shm_input": "/miint-input-uuid",
 "shm_input_size": 8192,
 "batch_id": 42}
```
- `shm_input_size` is REQUIRED. Exact byte count of the Arrow IPC stream
  in `shm_input`. The reader maps exactly this many bytes; `fstat` does not
  size the mapping (Darwin POSIX shm has unreliable `fstat` semantics) and
  only refuses a size past the segment's end. miint, which created the
  input segment, already knows this value. A size of 0 (an empty segment)
  is an input with no batches; any other stream must end with its
  end-of-stream marker, and one without it is refused.
- `batch_id` is optional but recommended. Echoed verbatim on the matching
  response so out-of-order completions across distinct fingerprints can be
  correlated.
- **Multi-fingerprint dispatch:** every batch carries its own
  `(tool, config)` and is routed independently. Distinct fingerprints
  may complete out of order; correlate responses via `batch_id`.
- `metrics` (optional bool, default `false`) — opt-in per-batch worker
  telemetry. When `true` on a `bowtie2-align` batch, the response carries a
  `metrics` object (see below). Non-opted batches pay nothing. Ignored by
  in-process tools.

**Batch response**:
```json
{"success": true,
 "schema_version": 2,
 "batch_id": 42,
 "shm_outputs": [{"name": "/gb-1234-0-tree", "label": "tree", "size": 8192}],
 "result": {"n_nodes": 7, "n_leaves": 4, "root": 6}}
```
- `schema_version` — per-tool (FastTree=2, Prodigal=2, Bowtie2=2,
  Bowtie2-build=1, Prodigal-train=1 as of writing); bumped on breaking
  output-schema changes.
- `shm_outputs` — omitted when empty. Labels match `[a-z0-9-]+`.
- `result` — lightweight metadata; bulk data always travels in
  `shm_outputs`.
- `metrics` — present only when the request set `metrics: true` AND the
  batch ran in a subprocess worker (bowtie2-align). Omitted otherwise. See
  below.

**Per-batch worker telemetry (`metrics`)** — opt-in, diagnostic-only,
purely additive (no `protocol_version` bump; older clients ignore it).
Populated **only for subprocess workers** (bowtie2-align): `getrusage`
aggregates a whole process, which is exactly one batch's work in a
single-purpose worker but would mix concurrent batches in the shared daemon,
so in-process tools never emit it. Counter fields are per-batch deltas
(after − before, bracketing the tool call); `worker_rss_kb` is an absolute
peak. Example:
```json
{"success": true, "schema_version": 2, "batch_id": 42,
 "shm_outputs": [...], "result": {...},
 "metrics": {
   "worker_wall_ms": 55230, "worker_user_ms": 4100, "worker_sys_ms": 900,
   "worker_majflt": 51234, "worker_minflt": 120000,
   "worker_inblock": 812000, "worker_oublock": 0,
   "worker_nvcsw": 4096, "worker_nivcsw": 12,
   "worker_rss_kb": 410000, "worker_rss_current_kb": 398000,
   "worker_read_bytes": 415662080, "worker_write_bytes": 0,
   "worker_reused": false, "t_dispatch_ms": 3, "t_worker_ms": 55180}}
```
- `worker_majflt` (`ru_majflt` delta) is the headline metric: major page
  faults that hit disk = the scattered cold random-index reads. Decides
  compute-vs-cold-I/O without inference.
- `worker_user_ms`/`worker_sys_ms` (`ru_utime`/`ru_stime` deltas): CPU time.
  `wall ≫ user+sys` ⇒ I/O-stalled; `wall ≈ user+sys` ⇒ CPU-bound.
- `worker_minflt`, `worker_inblock`/`worker_oublock` (512B blocks),
  `worker_nvcsw` (voluntary ctx switches — a blocking-I/O signal),
  `worker_nivcsw` (involuntary — CPU contention).
- `worker_rss_kb` peak RSS (`ru_maxrss`, absolute); `worker_rss_current_kb`
  current RSS.
- `worker_reused` — `false` on the first batch after a worker spawns (cold
  index), `true` once warm. An evict+respawn resets it to cold.
- `t_dispatch_ms` daemon queue/dispatch latency (receive → worker stdin);
  `t_worker_ms` daemon-observed worker portion (stdin write → response read,
  brackets `worker_wall_ms` plus IPC/marshaling).
- **Platform**: `worker_inblock`/`worker_oublock` are 0 on macOS (Darwin
  does not track them); `worker_rss_current_kb`/`worker_read_bytes`/
  `worker_write_bytes` are `/proc`-derived and omitted (Linux only). The
  production target is Linux/Lustre.

**Shutdown** (graceful):
```json
{"shutdown": true}
```
Or close stdin (EOF), or wait `idle_timeout_ms`. All three result in a
clean exit code 0; in-flight batches complete before exit.

## Arrow schemas

**FastTree input** (written by miint to shm_input):
- `name: Utf8` -- sequence identifier
- `sequence: Utf8` -- aligned sequence (all must be equal length)

A null name or sequence, or a NUL byte in either, is refused, naming the
input row.

**FastTree output** (written by gpl-boundary to shm_outputs, label "tree"; schema_version=2):
- `node_index: Int64` -- node index [0, n_nodes)
- `parent_index: Int64` (nullable) -- parent node's `node_index`; NULL for the root
- `edge_id: Int64` (nullable) -- inbound-edge join key (= `node_index` for non-root); NULL for the root. miint joins downstream tree-edge tables on this column.
- `branch_length: Float64` (nullable) -- NULL when the C library emits NaN
- `support: Float64` (nullable) -- SH-like local support [0, 1]; NULL when not computed (replaces the prior -1 sentinel)
- `n_children: Int32` -- 0 for tips
- `is_tip: Boolean` -- whether node is a tip (renamed from `is_leaf`)
- `name: Utf8` (nullable) -- tip name, NULL for internal nodes

**FastTree config knobs** (`describe_version=4`; full surface in
`gpl-boundary --describe fasttree`):

| Knob | Type | Default | Notes |
|---|---|---|---|
| `seq_type` | string | `"auto"` | `auto` / `nucleotide` / `protein` |
| `seed` | i64 | `314159` | RNG seed |
| `verbose` | bool | `false` | Routes the C log callback to stderr |
| `bootstrap` | i64 ≥ 0 | `1000` | SH-like local-support resamples; 0 disables |
| `nosupport` | bool | `false` | Synthesizes `bootstrap=0`; conflicts with `bootstrap > 0` |
| `pseudo` | bool | `false` | Gates `pseudo_weight` |
| `pseudo_weight` | f64 ≥ 0 | `1.0` (when `pseudo=true`) | Requires `pseudo=true` |
| `nni` | i64 ≥ 0 / null | auto (`4*log2(N)`) | ME-NNI rounds; null = library default |
| `spr` | i64 ≥ 0 | `2` | SPR rounds. `nni=0` does NOT auto-imply `spr=0` (literal-not-CLI) |
| `mlnni` | i64 ≥ 0 / null | auto (`2*log2(N)`) | ML-NNI rounds; 0 disables ML NNI |
| `mlacc` | i64 ≥ 1 | `1` | ML branch-length optimization rounds |
| `cat` | i64 ≥ 1 | `20` | CAT rate categories |
| `noml` | bool | `false` | Synthesizes `mlnni=0`; conflicts with `mlnni > 0` |
| `threads` | i64 ≥ 1 | `1` | OpenMP threads. See `FastTree threads` below |
| `model` | string | `"auto"` | `auto`/`jtt`/`lg`/`wag`/`jc`/`gtr`. Cross-type rejection vs `seq_type` |
| `gtrrates` | [f64;6] ≥ 0 | (estimated) | `[ac, ag, at, cg, ct, gt]`; only with `model="gtr"` |
| `gtrfreq` | [f64;4] ≥ 0 | (estimated) | `[A, C, G, T]`; only with `model="gtr"`. FastTree normalizes |
| `slow` | bool | `false` | Exhaustive NJ. Synthesizes `use_top_hits=0` to dodge the C library's `slow + tophits` assert. Mutually exclusive with `top=true` and explicit `topm` (the JSON adapter rejects, doesn't silently override). |
| `bionj` | bool | `false` | Weighted joins; conflicts with `nj=true` |
| `nj` | bool | `false` | Synthesizes `use_bionj=0`; conflicts with `bionj=true` |
| `top` | bool | `true` | Top-hits heuristic; conflicts with `notop=true` and `slow=true` |
| `notop` | bool | `false` | Synthesizes `use_top_hits=0`; conflicts with explicit `topm` |
| `topm` | f64 > 0 | `1.0` | sqrt(N) top-hits multiplier; conflicts with `slow=true`/`notop=true` |
| `quote` | bool | `false` | Sets `quote_names`. Not observable via the SOA→Arrow path; for future Newick-emitting clients |
| `fastest` | bool | `false` | **Rejected when `true`** (returns a JSON error response, not a tree). Library API exposes only a subset of CLI's `-fastest` (missing `tophitsRefresh`/`useTopHits2nd`); revisit when upstream catches up. |
| `gamma` | bool | `false` | Reports `gamma_log_lk` AND rescales every branch length by the fitted gamma factor. Topology (clade structure) unchanged; downstream consumers mixing gamma and non-gamma output will see different branch length numerics on the same tree. FastTree fits the gamma model after ML NNI over the rate categories, so `gamma=true` with `noml=true`, `mlnni=0` or `cat=1` is refused. |

The JSON adapter is **literal**: it does not replicate CLI auto-derivations (e.g. CLI's `-nni 0` setting `spr=0`, or `-fastest` clamping `nni` to 2). Cross-knob conflicts are surfaced as JSON errors, not silently downgraded. `fasttree_config_init` is called immediately before `apply_json_to_config`, so any knob the user omits sits at its C-library default.

**Not exposed** (require upstream `ext/fasttree` API additions; out
of scope for this engagement). Listed with the load-bearing
omission first:

- **`intree`** — the most consequential cut. miint's
  `phylogeny_fasttree` integration cannot ship a "refine an
  existing tree" workflow without it. The C API has no in-memory
  tree input; a Rust-side SOA→Newick translation was rejected as
  the wrong layer.
- The rest, alphabetically: `close`, `constraints`, `intree1`,
  `matrix`, `mllen`, `nocat`, `nomatrix`, `nome`, `rawdist`,
  `refresh`, `slownni`, `sprlength`, `trans`. None of these blocks
  miint's MVP scope on its own; revisit when upstream API support
  lands.

**Prodigal input** (written by miint to shm_input):
- `name: Utf8` -- contig identifier
- `sequence: Utf8` -- nucleotide sequence (different lengths allowed)

**Prodigal output** (schema_version=2): two shm outputs, `genes` then
`contigs`, written all or none (`arrow_ipc::ShmOutputs`). Values are the
CLI's (the GFF attributes and `-a` proteins).

Label "genes", one row per gene:
- `seq_index: Int32` -- the gene's contig, as `contigs.seq_index` (join key)
- `seq_name: Utf8` -- the gene's contig name
- `gene_index: Int32` -- 1-based within its contig (the CLI's ID is `<seqnum>_<gene_index>`)
- `begin: Int32` -- left coordinate (1-based, inclusive)
- `end: Int32` -- right coordinate (1-based, inclusive)
- `strand: Int32` -- +1 forward, -1 reverse
- `partial_left: Boolean` -- gene is partial at left edge
- `partial_right: Boolean` -- gene is partial at right edge
- `start_type: Int32` -- 0=ATG, 1=GTG, 2=TTG, 3=Edge
- `score: Float64` -- cscore + sscore (the CLI's `score=`)
- `cscore: Float64` -- coding score
- `sscore: Float64` -- start score
- `rscore: Float64` -- RBS score
- `uscore: Float64` -- upstream score
- `tscore: Float64` -- type score
- `confidence: Float64` -- gene confidence [50, 100]
- `gc_cont: Float64` -- per-gene GC content
- `rbs_motif: Utf8` (nullable) -- RBS motif; NULL where the CLI prints "None"
- `rbs_spacer: Utf8` (nullable) -- RBS spacer; NULL where the CLI prints "None"
- `protein: Utf8` -- the CLI's `-a` protein, unwrapped (`*` at a stop, no `M`/`*` at a partial end)

Label "contigs", one row per input contig, including contigs with no genes:
- `seq_index: Int32` -- 1-based position in the batch
- `seq_name: Utf8` -- contig name
- `length: Int32` -- contig length (input refused if Prodigal would drop a character, so it is the input's)
- `gc_content: Float64` -- the contig's GC fraction
- `model_gc_content: Float64` -- GC fraction of the model that called the genes, the bin's or the single-genome model's (the CLI's Model Data `gc_cont` is 100 times it; the GC in `model_desc` is rounded otherwise in bins 17, 38, 47 and 49)
- `translation_table: Int32` -- table the genes were called with (model's or bin's)
- `uses_sd: Boolean` -- that model or bin scores Shine-Dalgarno motifs
- `meta_bin: Int32` (nullable) -- metagenomic bin, 0..49; NULL in single-genome mode
- `model_desc: Utf8` (nullable) -- the bin's description (CLI `model=`); NULL in single-genome mode
- `n_genes: Int32` -- genes on the contig

The `result` JSON carries `n_genes`, `n_sequences` and, in single-genome
mode, `model` (`translation_table`, `uses_sd`, `gc_content`,
`start_weight`), as `prodigal-train` reports it.

**Prodigal config knobs** (`describe_version=5`):

| Knob | Type | Default | Notes |
|---|---|---|---|
| `meta_mode` | bool | `true` | Metagenomic bins; `false` = single-genome mode, which needs a model route below |
| `training_path` | string | – | Single-genome: a model file `prodigal-train` wrote, loaded once per worker; needs `training_sha256`; refuses `trans_table`/`start_weight`/`force_nonsd` (the model has them) |
| `training_sha256` | string | – | The model's SHA-256, as `prodigal-train` reports it (64 lowercase hex digits; uppercase is refused rather than given its own fingerprint); checked on load, part of the fingerprint |
| `train_on_batch` | bool | `false` | Single-genome without a model: train on each batch, which must hold a whole genome |
| `trans_table` | int | `11` | 4, 5, 9, 11, 13, 15, 21, 25, 26, 32 (NCBI codes Prodigal uses as NCBI defines them); metagenomic mode takes 11 only |
| `closed_ends` | bool | `false` | No genes off the edges; not stored in a model (nor by the CLI's `-t`): pass the value it was trained with to predict as the CLI does with `-c` |
| `mask_regions` | bool | `false` | Don't build genes across runs of N; not stored in a model either |
| `force_nonsd` | bool | `false` | Single-genome only |
| `start_weight` | float | `4.35` | Single-genome only (metagenomic mode takes the default) |
| `verbose` | bool | `false` | Library log to stderr |

The input is refused for an empty batch, a null name (naming the input
row), and, naming the contig, a null or empty sequence or a character
outside `A`..`z` (Prodigal would drop it, shifting every coordinate after
it).

**prodigal-train** (input as Prodigal's; no Arrow output): trains a
single-genome model on the batch's contigs (one whole genome) and writes it
to `training_path` in the CLI's `-t` format (byte-equal to the CLI's on
Linux; on macOS arm64 the bytes differ, the settings and predictions
don't). The write is atomic (temp file + rename in the same directory) and
follows a symlink to an existing file (a symlink to nothing is refused);
the file gets a new file's mode (0666 less the umask), also when it
replaces one; the directory must exist.
Knobs: `training_path` (required), `trans_table`, `closed_ends`,
`mask_regions`, `force_nonsd`, `start_weight`, `verbose` (as Prodigal's).
The `result` JSON: `training_path` (canonical), `training_sha256` (pass it
to `prodigal`), `model` (as Prodigal's result), `closed_ends` and
`mask_regions` as trained (pass `prodigal` the same), `n_sequences`,
`n_bases`, `elapsed_ms`.

**Bowtie2-align input** (written by miint to shm_input):
- `read_id: Utf8` -- read identifier
- `sequence1: Utf8` -- mate 1 (or unpaired) DNA sequence
- `sequence2: Utf8` (nullable) -- mate 2 sequence; absence or all-null = single-end
- `qual1: Utf8` (nullable) -- Phred+33 quality string; null = FASTA (default quality)
- `qual2: Utf8` (nullable) -- mate 2 quality string; null = FASTA

A null `read_id` or `sequence1`, or a NUL byte in any of the strings, is
refused, naming the input row. A batch without `qual2` counts as null
`qual2`; each quality column must be all null or all set across the input.
A `.` in a sequence is read as `N`, as bowtie2's FASTA and FASTQ parsers
read it. Refused, naming the input row, are the reads bowtie2's in-memory
parser would shorten, skip or fail the batch on without a reason: an empty
sequence, a sequence character other than a letter or `.`, a quality string
whose length differs from its read's, a quality character outside the
range bowtie2 reads (Phred+33's `!` to `~`, and DEL), and a tab in
`read_id`.

**Bowtie2-align output** (written by gpl-boundary to shm_outputs, label "alignments"; schema_version=2):
- `read_id: Utf8` -- read name (QNAME)
- `flags: UInt16` -- SAM flags
- `reference: Utf8` -- reference name (RNAME); * if unmapped
- `position: Int64` -- 1-based leftmost position; 0 if unmapped
- `stop_position: Int64` -- 1-based inclusive end on reference, derived from `position + reference-length(cigar) - 1`; 0 if unmapped. Computed in Rust (`cigar_reference_length`), not in the bowtie2 C API.
- `mapq: UInt8` -- mapping quality
- `cigar: Utf8` -- CIGAR string; * if unmapped
- `mate_reference: Utf8` -- mate reference name; * if unavailable
- `mate_position: Int64` -- mate position; 0 if unavailable
- `template_length: Int64` -- template length; 0 if unavailable
- `tag_as: Int32` (nullable) -- AS:i alignment score
- `tag_xs: Int32` (nullable) -- XS:i second-best score; NULL when bowtie2 emits the `INT32_MIN` "absent" sentinel
- `tag_ys: Int32` (nullable) -- YS:i mate alignment score; NULL on single-end or when mate is unaligned (bowtie2 sentinel `INT32_MIN`)
- `tag_xn: Int32` (nullable) -- XN:i ambiguous bases in covered reference; NULL when read is unmapped (SAM flag 0x4)
- `tag_xm: Int32` (nullable) -- XM:i mismatches; NULL when read is unmapped
- `tag_xo: Int32` (nullable) -- XO:i gap opens; NULL when read is unmapped
- `tag_xg: Int32` (nullable) -- XG:i gap extensions (incl. opens); NULL when read is unmapped
- `tag_nm: Int32` (nullable) -- NM:i edit distance
- `tag_yt: Utf8` (nullable) -- YT:Z pairing type (UU/CP/DP/UP)
- `tag_md: Utf8` (nullable) -- MD:Z mismatch string
- `tag_sa: Utf8` (nullable) -- SA:Z chimeric alignment; always NULL — bowtie2 does not emit SA. Carried for parity with HTSlib-based schemas.

Schema v2 (2026-05) added 7 columns to match the prior HTSlib-derived 21-column schema in `duckdb-miint`: `stop_position` (Rust-side CIGAR derive), `tag_sa` (always-null stub), and the five SAM tags `YS`/`XN`/`XM`/`XO`/`XG` that bowtie2 ships through `bt2_align_output_t` as of `ext/bowtie2` commit `7e3f900` (BT2 API v0.3).

Bowtie2-align requires `index_path` (path to pre-built `.bt2` index files) in
the config JSON. The output does not include `seq` or `qual` columns (caller
already has the reads). Paired-end mode is inferred from the `sequence2`
column. The tool has ~30 config parameters covering scoring, seeding,
paired-end behavior, effort, and SAM output options — see `--describe
bowtie2-align` for the full list. The mismatch penalty is a two-value
`--mp MAX,MIN` pair: `mismatch_penalty` sets MAX, `mismatch_penalty_min`
sets MIN. An unset side defaults to bowtie2's compiled-in value (MAX=6,
MIN=2); set both equal for a symmetric penalty (e.g. woltka's `1,1`). The
adapter rejects MIN > MAX before the C library sees it.

**Index memory-mapping (`--mm`) defaults on; caller-controllable since
`describe_version=5`.** `build_config` sets the C API's `memory_mapped = 1`
unless the request supplies `"memory_mapped": false`, and the knob is in the
`--describe` surface. The bowtie2 C API (v0.5) reconstructs
the FM-index per `bt2_align_run` rather than holding it resident — the
persistent-`Ebwt` fix was declined upstream as too complex — so `--mm` is the
mitigation: the per-batch reload becomes a page-cache mmap (minor faults)
instead of a whole-index read-copy. It defaults to on for that reason;
turning it off is a diagnostic lever (contrast the page-fault/RSS profile, e.g.
alongside the opt-in `metrics` object below). Requires the `.bt2` files to stay
on disk unmodified for the worker's lifetime (caller-owned, already true).
On WebAssembly, see "WebAssembly" under "Build".

Commit `d35e377` (bt2 C API v0.4) also added four seeding knobs, now exposed
as config params (`describe_version=4`, later bumped to 5 — see below):
`lowseeds` (string, `-l/--lowseeds`),
`no_exact_upfront`, `no_1mm_upfront`, and `deterministic_seeds`
(`-d/--deterministic-seeds`). `deterministic_seeds` is the reproducible-seed
path: bowtie2 couples it with `report_all` + both upfront-disable flags and
rejects it alongside `k`. The adapter enforces that coupling at config-build
time with a knob-named error (like the `--mp` MIN>MAX check), before the C
library sees it.

**Bowtie2-build input** (written by miint to shm_input):
- `name: Utf8` -- sequence identifier
- `sequence: Utf8` -- DNA sequence (different lengths allowed)

Refused, naming the input row: a null name or sequence; an empty name; a
name holding whitespace or `>` (bowtie2 would cut the reference name at
it); a sequence holding a newline or `>`; a NUL byte in either.

**Bowtie2-build output**: no Arrow output. The `result` JSON carries:
- `elapsed_ms: integer` -- wall-clock build time
- `n_sequences: integer` -- sequences in input
- `n_bases: integer` -- total bases in input
- `index_files: array<string>` -- absolute paths of `.bt2` (or `.bt2l`) files written

Bowtie2-build requires `index_path` (output basename for `.bt2` files) in the
config JSON. The tool materializes the input Arrow batches to a tempfile FASTA
and then invokes bowtie2's C builder API on disk paths — the in-memory build
path is not yet exposed by the bowtie2 C API. Caller must ensure the parent
directory of `index_path` exists. Config knobs: `nthreads`, `seed`, `offrate`,
`packed`, `verbose` — see `--describe bowtie2-build`.

## Arrow IPC write strategy

**Output (`write_batch_to_output_shm`)**: written in place through `arrow_ipc::ShmWriter`,
which `shm_open`s a fresh segment, sparsely reserves `GPL_BOUNDARY_MAX_SHM_BYTES`
virtual bytes (default 1 GiB) via a single `ftruncate`, and `mmap`s once. The
Arrow `StreamWriter` writes directly into the mapping. On `finish()` the
writer `munmap`s and closes. There is no copy of the whole stream (Arrow's
encoder builds each message in a buffer of its own, then writes it into the
mapping) and no remap during writing. POSIX shm objects are sparse on Linux and macOS, so the 1 GiB
reservation is virtually free for normal-sized outputs. If a tool produces an
output larger than the cap, `Write::write` returns `WriteZero` and the
writer's `Drop` unlinks the partial segment.

**The segment's reported file size stays at the reservation, not at the data
length.** The exact byte count travels in `ShmOutput::size` (i.e. in the JSON
response). The reader **must** use that value to size its mapping — `fstat`
returns the reservation, not the data. This is required because Darwin's
POSIX shm only allows `ftruncate` to set the size **once**; a second call
(to shrink at finish) returns EINVAL on macOS. The protocol's `size` field
is therefore the canonical, cross-platform source of truth — not a
side-channel through `fstat`.

**Reading (`map_shm(name, size)`, then `decode_stream(buffer)`)** — the
front end's read of an input segment; tests read output segments the same
way (`test_util::shm::read_batches_from_shm`). Caller supplies the data length
out-of-band: `BatchRequest::shm_input_size` for input segments,
`ShmOutput::size` for output segments. `fstat` does not size the mapping —
Darwin POSIX shm has unreliable `fstat` semantics, and gpl-boundary's own
outputs are over-allocated to a sparse-mmap reservation, so neither input
nor output segments can rely on `fstat` for cross-platform correctness. The
protocol's explicit byte counts are the canonical source of truth. `fstat`
is only a sanity gate: a `size` past the segment's end (which would map,
then SIGBUS on access) or a `size` of 0 against a non-empty segment is
refused.

Zero-copy via Arrow's `Buffer::from_custom_allocation`: `map_shm` wraps the
`ReadOnlyShm` mmap as a `Buffer` whose Arc-counted `Allocation` owner is the
mapping itself. `decode_stream` (shm-free, for any `Buffer`) uses Arrow's
`StreamDecoder::with_require_alignment(true)`, which slices that buffer for
each batch body without copying and refuses a misaligned body rather than
copying it; it also refuses a stream without its EOS marker. The tool gets
`RecordBatch`es that reference the mmap directly; the mapping survives until
the last batch (and any column derived from it) is dropped, even after
`shm_unlink`. Verified by `arrow_ipc::tests::test_input_mmap_outlives_unlink`,
`test_input_values_buffer_points_into_mmap` and
`frontend::tests::test_the_tool_reads_the_input_segment_in_place`.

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
