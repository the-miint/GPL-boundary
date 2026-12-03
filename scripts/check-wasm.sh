#!/usr/bin/env bash
# Check a variant's WebAssembly build: its unit tests, built for
# wasm32-unknown-emscripten and run under node; then its module
# (scripts/build-wasm.sh), loaded and called by the JavaScript tests in
# wasm/test/ under node.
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

# The tests also write the JavaScript tests' payloads (NODERAWFS shows
# them the host's environment).
payloads=$root/target/wasm-dist/$variant/payloads
rm -rf -- "$payloads"
GB_ABI_PAYLOADS=$payloads cargo +"$RUST_TOOLCHAIN" test -Zbuild-std=std,panic_unwind \
    --target "$TARGET" --target-dir "$target_dir" \
    --bin gpl-boundary --no-default-features --features "$features"

# The module (built, as the tests are, with warnings as errors), through its
# exports.
module=$(scripts/build-wasm.sh "$variant" | tail -n 1)
GB_MODULE=$module GB_ABI_PAYLOADS=$payloads GB_VARIANT=$variant \
    $runner --test wasm/test/*.test.mjs
