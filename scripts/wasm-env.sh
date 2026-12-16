# The WebAssembly build's toolchain and variants, sourced by
# scripts/check-wasm.sh (the tests) and scripts/build-wasm.sh (the module):
#
#   . scripts/wasm-env.sh <variant>
#   . scripts/wasm-env.sh --node    (node alone: scripts/check-wasm-hosts.sh)
#
# check_timeout, for a script that runs a test under `timeout`
# $TIMEOUT_SECONDS, checks that it is on PATH. find_chrome, for a script
# whose tests run in Chrome (or Chromium), sets and exports CHROME: $CHROME,
# or the first of google-chrome, google-chrome-stable, chromium,
# chromium-browser on PATH, or Google Chrome's macOS application.
#
# It checks the toolchain against the pins below, refuses an unknown variant,
# and sets, for the variant:
#   features      the cargo feature (the tool family) the variant builds
#   threads       "yes" for a variant with WebAssembly threads, else empty
#   suffix        "-threads" for such a variant, else empty: a variant with
#                 threads builds std with other target features, so it has
#                 target directories of its own
#   wasm_rustflags
#                 the rustc flags every build of the variant needs, for
#                 CARGO_TARGET_WASM32_UNKNOWN_EMSCRIPTEN_RUSTFLAGS
# and exports RUSTC_BOOTSTRAP=1: std is rebuilt with WebAssembly exceptions
# (-Zbuild-std), which a stable toolchain allows only with it.
#
# Needs on PATH, at the versions pinned below: emcc from emsdk (source
# <emsdk>/emsdk_env.sh first), node, and rustup with the Rust toolchain, its
# rust-src component and the wasm32-unknown-emscripten target. These are the
# pins of miint's own WebAssembly build; when miint moves one, it moves here
# (and in CI's wasm and wasm-hosts jobs: tests/shell/check_build_lanes.sh).

EMSDK_VERSION=6.0.9
RUST_TOOLCHAIN=1.96.0
NODE_MIN_MAJOR=22
NODE_MIN_MINOR=12
TARGET=wasm32-unknown-emscripten
VARIANTS="prodigal fasttree bowtie2 bowtie2-threads"
# How long a test run under `timeout` may take (a hang fails it).
TIMEOUT_SECONDS=600
# The variant with threads; every other variant is a tool family.
THREADS_VARIANT=bowtie2-threads

die() {
    echo "${0##*/}: $*" >&2
    exit 1
}

check_node() {
    command -v node >/dev/null || die "node not on PATH (need $NODE_MIN_MAJOR.$NODE_MIN_MINOR or later)"
    node_version=$(node -p 'process.versions.node')
    node_major=${node_version%%.*}
    node_minor=${node_version#*.}
    node_minor=${node_minor%%.*}
    if [ "$node_major" -lt "$NODE_MIN_MAJOR" ] ||
        { [ "$node_major" -eq "$NODE_MIN_MAJOR" ] && [ "$node_minor" -lt "$NODE_MIN_MINOR" ]; }; then
        die "node $node_version is older than $NODE_MIN_MAJOR.$NODE_MIN_MINOR"
    fi
}

check_timeout() {
    command -v timeout >/dev/null || die "timeout not on PATH (GNU coreutils)"
}

find_chrome() {
    if [ -z "${CHROME:-}" ]; then
        for name in google-chrome google-chrome-stable chromium chromium-browser; do
            if command -v "$name" >/dev/null; then
                CHROME=$(command -v "$name")
                break
            fi
        done
    fi
    mac_chrome="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if [ -z "${CHROME:-}" ] && [ -x "$mac_chrome" ]; then
        CHROME=$mac_chrome
    fi
    [ -n "${CHROME:-}" ] || die "no Chrome: set CHROME, or put google-chrome or chromium on PATH"
    [ -x "$CHROME" ] || die "CHROME=$CHROME is not an executable"
    export CHROME
}

if [ "${1:-}" = --node ]; then
    check_node
    return 0
fi

variant=${1:-}
case " $VARIANTS " in
    *" $variant "*) ;;
    *) die "usage: $0 <$(echo "$VARIANTS" | tr ' ' '|')>" ;;
esac
features=$variant
threads=
suffix=
if [ "$variant" = "$THREADS_VARIANT" ]; then
    features=bowtie2
    threads=yes
    suffix=-threads
fi

# Either of these, even empty, replaces the target's flags below.
if [ -n "${RUSTFLAGS+set}" ] || [ -n "${CARGO_ENCODED_RUSTFLAGS+set}" ]; then
    die "unset RUSTFLAGS and CARGO_ENCODED_RUSTFLAGS: cargo would use them instead of the target's flags"
fi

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
check_node

export RUSTC_BOOTSTRAP=1
wasm_rustflags="-Zemscripten-wasm-eh -Dwarnings"
if [ -n "$threads" ]; then
    wasm_rustflags="$wasm_rustflags -Ctarget-feature=+atomics,+bulk-memory"
fi
