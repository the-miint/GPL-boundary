#!/usr/bin/env bash
# Build one tool family's unit tests for wasm32-unknown-emscripten and run
# them under node.
#
# Usage: scripts/check-wasm.sh <variant>
#   variant: prodigal | fasttree | bowtie2   (the cargo feature of that name)
#            bowtie2-threads   (bowtie2 built with threads: the atomics and
#                               bulk-memory target features)
#
# Needs on PATH, at the versions pinned below: emcc from emsdk (source
# <emsdk>/emsdk_env.sh first), node, and rustup with the Rust toolchain, its
# rust-src component and the wasm32-unknown-emscripten target. These are the
# pins of miint's own WebAssembly build; when miint moves one, it moves here
# (and in CI's wasm job: tests/shell/check_build_lanes.sh).
#
# The flags that every link of this crate for emscripten needs are in
# build.rs. The ones here are for the test binaries only: NODERAWFS gives
# them the host's file system, so they read fixtures from the checkout, and
# EXIT_RUNTIME makes the test harness's exit status node's. The threads
# variant's test binaries each run under `timeout`, so a hang fails the run.
# They have no thread pool: under node emscripten starts a worker for each
# new thread and ignores the pool settings (PTHREAD_POOL_SIZE_STRICT), so a
# pool's limits are not testable here.
set -euo pipefail

EMSDK_VERSION=6.0.9
RUST_TOOLCHAIN=1.96.0
NODE_MIN_MAJOR=22
NODE_MIN_MINOR=12
TARGET=wasm32-unknown-emscripten
VARIANTS="prodigal fasttree bowtie2 bowtie2-threads"
TIMEOUT_SECONDS=600

die() {
    echo "check-wasm: $*" >&2
    exit 1
}

variant=${1:-}
case " $VARIANTS " in
    *" $variant "*) ;;
    *) die "usage: $0 <$(echo "$VARIANTS" | tr ' ' '|')>" ;;
esac
features=$variant
target_dir=target/wasm
threads=
if [ "$variant" = bowtie2-threads ]; then
    features=bowtie2
    target_dir=target/wasm-threads
    threads=yes
fi

root=$(cd "$(dirname "$0")/.." && pwd)

# The toolchain, as pinned
command -v emcc >/dev/null || die "emcc not on PATH: source <emsdk>/emsdk_env.sh (emsdk $EMSDK_VERSION)"
emcc_version=$(emcc --version | head -n 1)
case "$emcc_version" in
    *" $EMSDK_VERSION "*) ;;
    *) die "emcc is not emsdk $EMSDK_VERSION: $emcc_version" ;;
esac
command -v rustup >/dev/null || die "rustup not on PATH"
rustup run "$RUST_TOOLCHAIN" rustc --version >/dev/null 2>&1 ||
    die "Rust $RUST_TOOLCHAIN not installed: rustup toolchain install $RUST_TOOLCHAIN"
# Captured first: `grep -q` stops reading at its match, and rustup writing on
# into the closed pipe would then fail the pipeline (pipefail).
components=$(rustup +"$RUST_TOOLCHAIN" component list --installed)
printf '%s\n' "$components" | grep -qx 'rust-src' ||
    die "rust-src missing: rustup +$RUST_TOOLCHAIN component add rust-src"
targets=$(rustup +"$RUST_TOOLCHAIN" target list --installed)
printf '%s\n' "$targets" | grep -qx "$TARGET" ||
    die "$TARGET missing: rustup +$RUST_TOOLCHAIN target add $TARGET"
command -v node >/dev/null || die "node not on PATH (need $NODE_MIN_MAJOR.$NODE_MIN_MINOR or later)"
node_version=$(node -p 'process.versions.node')
node_major=${node_version%%.*}
node_minor=${node_version#*.}
node_minor=${node_minor%%.*}
if [ "$node_major" -lt "$NODE_MIN_MAJOR" ] ||
    { [ "$node_major" -eq "$NODE_MIN_MAJOR" ] && [ "$node_minor" -lt "$NODE_MIN_MINOR" ]; }; then
    die "node $node_version is older than $NODE_MIN_MAJOR.$NODE_MIN_MINOR"
fi

# std is rebuilt with WebAssembly exceptions (-Zbuild-std), which a stable
# toolchain allows only with RUSTC_BOOTSTRAP. The test binaries run under node.
export RUSTC_BOOTSTRAP=1
export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUNNER=node
rustflags="-Zemscripten-wasm-eh -Dwarnings"
rustflags="$rustflags -Clink-arg=-sNODERAWFS=1 -Clink-arg=-sEXIT_RUNTIME=1"
if [ -n "$threads" ]; then
    command -v timeout >/dev/null || die "timeout not on PATH (GNU coreutils)"
    export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUNNER="timeout $TIMEOUT_SECONDS node"
    rustflags="$rustflags -Ctarget-feature=+atomics,+bulk-memory"
fi
export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUSTFLAGS="$rustflags"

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

# The binary itself (a stub there) builds without warnings, then the tests run.
for command in build test; do
    cargo +"$RUST_TOOLCHAIN" "$command" -Zbuild-std=std,panic_unwind \
        --target "$TARGET" --target-dir "$target_dir" \
        --bin gpl-boundary --no-default-features --features "$features"
done
