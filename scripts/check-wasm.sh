#!/usr/bin/env bash
# Check a variant's WebAssembly build: its unit tests, built for
# wasm32-unknown-emscripten and run under node; then its module
# (scripts/build-wasm.sh), loaded and called by the JavaScript tests in
# wasm/test/ and served by the inline host's tests in wasm/host/inline/,
# under node, both of which replay the parity cases the unit tests write
# (src/module/parity.rs), and the Worker host's replay of them, under node
# and in Chrome (wasm/host/worker/replay.test.mjs; the Worker host's other
# tests run in scripts/check-wasm-hosts.sh); then the unit tests' check of
# the replays.
# For the variant with threads it first builds the Worker host's C test
# producer, which the Worker host's replay and scripts/check-wasm-hosts.sh
# run.
#
# Usage: scripts/check-wasm.sh <variant>
#   variant: one of the VARIANTS in scripts/wasm-env.sh: a tool family (the
#            cargo feature of that name), or bowtie2-threads (bowtie2 built
#            with threads: the atomics and bulk-memory target features).
#            scripts/wasm-env.sh also checks the toolchain against its pins.
# Needs Chrome (or Chromium) for the Worker host's replay: wasm-env.sh's
# find_chrome says where it looks.
#
# The flags that every link of this crate for emscripten needs are in
# build.rs, and the module's own in scripts/build-wasm.sh. The ones here are
# for the test binaries only: NODERAWFS gives them the host's file system, so
# they read fixtures from the checkout, and EXIT_RUNTIME makes the test
# harness's exit status node's. In the threads variant, each test binary and
# the JavaScript tests run under `timeout`, so a hang fails the run. The test
# binaries have no thread pool: under node emscripten starts a worker for
# each new thread and ignores the pool settings (PTHREAD_POOL_SIZE_STRICT),
# so a pool's limits are not testable here.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
. "$root/scripts/wasm-env.sh" "${1:-}"
find_chrome

target_dir=target/wasm$suffix
runner=node
if [ -n "$threads" ]; then
    check_timeout
    runner="timeout $TIMEOUT_SECONDS node"
fi
export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUNNER="$runner"
export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUSTFLAGS="$wasm_rustflags -Clink-arg=-sNODERAWFS=1 -Clink-arg=-sEXIT_RUNTIME=1"

cd "$root"

# The fasttree tests read an alignment from the fork's test data, which a
# test binary cannot extract under node (it cannot start tar).
if [ "$variant" = fasttree ]; then
    testdata=target/fasttree-testdata
    mkdir -p "$testdata"
    if [ ! -f "$testdata/16S.1.p" ]; then
        tar -xzf ext/fasttree/16S_500.tar.gz -C "$testdata" \
            --strip-components=1 16S500/16S.1.p
    fi
fi

unit_tests=(cargo +"$RUST_TOOLCHAIN" test -Zbuild-std=std,panic_unwind
    --target "$TARGET" --target-dir "$target_dir"
    --bin gpl-boundary --no-default-features --features "$features")

# The tests also write the JavaScript tests' payloads and the parity cases
# (NODERAWFS shows them the host's environment).
dist=$root/target/wasm-dist/$variant
payloads=$dist/payloads cases=$dist/cases replay=$dist/replay replay_host=$dist/replay-host
replay_worker=$dist/replay-worker
rm -rf -- "$payloads" "$cases" "$replay" "$replay_host" "$replay_worker"
GB_ABI_PAYLOADS=$payloads GB_ABI_CASES=$cases "${unit_tests[@]}"

# The module (built, as the tests are, with warnings as errors), through its
# exports, the inline host and the Worker host; the JavaScript tests replay
# the parity cases into $replay (the module), $replay_host (the inline host)
# and $replay_worker (the Worker host: node/ and chrome/ under it).
module=$(scripts/build-wasm.sh "$variant" | tail -n 1)
# Beside the module with threads, the Worker host's C test producer
# (wasm/host/worker/test/producer.c), which scripts/check-wasm-hosts.sh runs:
#   -pthread, PTHREAD_POOL_SIZE=8
#                            its pthreads, on a pool of Workers loaded as it
#                            starts (a test starts at most four at once)
#   MODULARIZE, EXPORT_NAME  a factory, createProducer
#   EXPORTED_FUNCTIONS       what wasm/host/worker/test/producer-worker.js
#                            calls
#   EXPORTED_RUNTIME_METHODS wasmMemory: its memory is the host's region
#   INCOMING_MODULE_JS_API=wasmBinary
#                            its bytes come from the caller (a loader run in
#                            a Worker looks for them beside the Worker's
#                            script)
#   ALLOW_MEMORY_GROWTH, MAXIMUM_MEMORY
#                            the region grows while the host runs (a test
#                            grows it); emscripten warns that JavaScript
#                            reads a growing shared memory more slowly
#                            (pthreads-mem-growth), silenced here
if [ -n "$threads" ]; then
    mkdir -p "$dist/producer"
    emcc -O2 -Wall -Wextra -Werror -pthread -sPTHREAD_POOL_SIZE=8 \
        -sMODULARIZE=1 -sEXPORT_NAME=createProducer \
        -sEXPORTED_FUNCTIONS=_malloc,_free,_gbp_header,_gbp_run,_gbp_grow,_gbp_memory_size \
        -sEXPORTED_RUNTIME_METHODS=wasmMemory -sINCOMING_MODULE_JS_API=wasmBinary \
        -sALLOW_MEMORY_GROWTH=1 -sMAXIMUM_MEMORY=1GB -Wno-pthreads-mem-growth \
        -o "$dist/producer/producer.js" wasm/host/worker/test/producer.c
fi
GB_MODULE=$module GB_ABI_PAYLOADS=$payloads GB_ABI_CASES=$cases GB_ABI_REPLAY=$replay \
    GB_ABI_REPLAY_HOST=$replay_host GB_ABI_REPLAY_WORKER=$replay_worker \
    GB_VARIANT=$variant GB_THREADS=$threads $runner --test wasm/test/*.test.mjs wasm/host/inline/*.test.mjs \
    wasm/host/worker/replay.test.mjs

# Each replay, checked as the unit tests check each case in-process: the
# module's, the Worker host's in node and in Chrome, and the inline host's
# but in the variant with threads, which the inline host refuses. A failing
# check ends the script (pipefail); a filter that matches no test passes, so
# the run must also report the check.
checker=module::parity::tests::test_replayed_outputs_pass_their_checks
replays=("$replay" "$replay_worker/node" "$replay_worker/chrome")
if [ -z "$threads" ]; then
    replays+=("$replay_host")
fi
for replayed in "${replays[@]}"; do
    GB_ABI_REPLAY=$replayed "${unit_tests[@]}" -- --ignored --exact --color never "$checker" |
        tee "$dist/checker.log"
    grep -qx "test $checker \.\.\. ok" "$dist/checker.log" ||
        die "the replay check $checker did not run on $replayed (the filter matched no test)"
done
