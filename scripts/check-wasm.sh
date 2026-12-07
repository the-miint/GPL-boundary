#!/usr/bin/env bash
# Check a variant's WebAssembly build: its unit tests, built for
# wasm32-unknown-emscripten and run under node; then its module
# (scripts/build-wasm.sh), loaded and called by the JavaScript tests in
# wasm/test/ and served by the inline host's tests in wasm/host/inline/,
# under node, both of which replay the parity cases the unit tests write
# (src/module/parity.rs); then the unit tests' check of the replays.
#
# Usage: scripts/check-wasm.sh <variant>
#   variant: one of the VARIANTS in scripts/wasm-env.sh: a tool family (the
#            cargo feature of that name), or bowtie2-threads (bowtie2 built
#            with threads: the atomics and bulk-memory target features).
#            scripts/wasm-env.sh also checks the toolchain against its pins.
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

TIMEOUT_SECONDS=600

root=$(cd "$(dirname "$0")/.." && pwd)
. "$root/scripts/wasm-env.sh" "${1:-}"

target_dir=target/wasm$suffix
runner=node
if [ -n "$threads" ]; then
    command -v timeout >/dev/null || die "timeout not on PATH (GNU coreutils)"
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
rm -rf -- "$payloads" "$cases" "$replay" "$replay_host"
GB_ABI_PAYLOADS=$payloads GB_ABI_CASES=$cases "${unit_tests[@]}"

# The module (built, as the tests are, with warnings as errors), through its
# exports and through the inline host; the JavaScript tests replay the
# parity cases into $replay (the module) and $replay_host (the host).
module=$(scripts/build-wasm.sh "$variant" | tail -n 1)
GB_MODULE=$module GB_ABI_PAYLOADS=$payloads GB_ABI_CASES=$cases GB_ABI_REPLAY=$replay \
    GB_ABI_REPLAY_HOST=$replay_host \
    GB_VARIANT=$variant $runner --test wasm/test/*.test.mjs wasm/host/inline/*.test.mjs

# Each replay, checked as the unit tests check each case in-process: the
# module's, and the host's but in the variant with threads, which the
# inline host refuses. A failing check ends the script (pipefail); a filter
# that matches no test passes, so the run must also report the check.
checker=module::parity::tests::test_replayed_outputs_pass_their_checks
replays=("$replay")
if [ -z "$threads" ]; then
    replays+=("$replay_host")
fi
for replayed in "${replays[@]}"; do
    GB_ABI_REPLAY=$replayed "${unit_tests[@]}" -- --ignored --exact --color never "$checker" |
        tee "$dist/checker.log"
    grep -qx "test $checker \.\.\. ok" "$dist/checker.log" ||
        die "the replay check $checker did not run on $replayed (the filter matched no test)"
done
