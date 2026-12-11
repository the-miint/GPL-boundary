#!/usr/bin/env bash
# Build a variant's WebAssembly module: the release build of gpl-boundary for
# wasm32-unknown-emscripten, which a JavaScript host loads and calls through
# its exports (src/module/exports.rs).
#
# Usage: scripts/build-wasm.sh <variant>
#   variant: one of the VARIANTS in scripts/wasm-env.sh, which also checks the
#            toolchain
#
# Writes the module, gpl-boundary.js (its loader: a CommonJS factory,
# createGplBoundary) and gpl_boundary.wasm, to target/wasm-dist/<variant>/,
# and prints the loader's path.
#
# The flags that every link of this crate for emscripten needs are in
# build.rs. The ones here are the module's own, given to the final link only
# (cargo rustc), so changing them relinks the binary without rebuilding std,
# the dependencies or the C libraries:
#   MODULARIZE, EXPORT_NAME  a factory, called once per instance
#   EXPORTED_FUNCTIONS       the exports, and no main: the module is a
#                            reactor, whose host calls it
#   INVOKE_RUN=0             main is not run
#   WASM_ASYNC_COMPILATION=0 the instance compiles and starts within the
#                            factory call, for a host that cannot wait
#                            (wasm/ABI.md, "Loading")
#   EXPORTED_RUNTIME_METHODS wasmMemory, to read module memory through, and
#                            FS: the host writes a tool's input files into the
#                            instance's file system (MEMFS) and reads its
#                            output files from there
# and, for the variant with threads, its pool of Workers for pthreads:
#   PTHREAD_POOL_SIZE=Module.gbPoolSize
#                            as many as the host passes the factory, as
#                            gbPoolSize (a JavaScript expression, read once
#                            as the module starts; none if unset): a pthread
#                            Worker starts only when the starting thread's
#                            event loop turns, and the instance's thread
#                            blocks while a call runs
#   PTHREAD_POOL_DELAY_LOAD  the module still starts within the factory call;
#                            the pool loads after, and Module.pthreadPoolReady
#                            settles when it has
#   PTHREAD_POOL_SIZE_STRICT=2
#                            a thread past the pool fails to start (EAGAIN)
#                            rather than waiting for a Worker that cannot
#                            start; node ignores it and starts one
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
. "$root/scripts/wasm-env.sh" "${1:-}"

EXPORTS="_gb_abi_version _gb_alloc _gb_dealloc _gb_call _gb_reply_json _gb_reply_json_len _gb_reply_free"

target_dir=target/wasm-module$suffix
out_dir=target/wasm-dist/$variant
export CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUSTFLAGS="$wasm_rustflags"

pool=()
if [ -n "$threads" ]; then
    pool=(-Clink-arg=-sPTHREAD_POOL_SIZE=Module.gbPoolSize
        -Clink-arg=-sPTHREAD_POOL_DELAY_LOAD
        -Clink-arg=-sPTHREAD_POOL_SIZE_STRICT=2)
fi

cd "$root"
cargo +"$RUST_TOOLCHAIN" rustc -Zbuild-std=std,panic_unwind --release \
    --target "$TARGET" --target-dir "$target_dir" \
    --bin gpl-boundary --no-default-features --features "$features" -- \
    -Clink-arg=-sMODULARIZE=1 \
    -Clink-arg=-sEXPORT_NAME=createGplBoundary \
    "-Clink-arg=-sEXPORTED_FUNCTIONS=$(echo "$EXPORTS" | tr ' ' ',')" \
    -Clink-arg=-sINVOKE_RUN=0 \
    -Clink-arg=-sWASM_ASYNC_COMPILATION=0 \
    -Clink-arg=-sEXPORTED_RUNTIME_METHODS=wasmMemory,FS \
    ${pool[@]+"${pool[@]}"}

built=$target_dir/$TARGET/release
mkdir -p "$out_dir"
cp "$built/gpl-boundary.js" "$built/gpl_boundary.wasm" "$out_dir/"
echo "$root/$out_dir/gpl-boundary.js"
