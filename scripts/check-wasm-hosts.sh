#!/usr/bin/env bash
# Check the hosts on every family's module at once:
#   - the inline host serving every family (wasm/host/inline/families.test.mjs,
#     under node and `timeout`: it starts the module with threads, to see it
#     refused), as miint's bridge will;
#   - the Worker host (wasm/host/worker/host.test.mjs), driven by its two test
#     producers, its pool policy (wasm/host/worker/pool.test.mjs, in one
#     thread), its instance Worker (wasm/host/worker/instance.test.mjs),
#     with the module built with threads, and what the Worker host rests on
#     (wasm/host/worker/probes.test.mjs), each in node's Workers and in
#     Chrome's, on a page served cross-origin isolated and driven over the
#     DevTools protocol.
# The modules are the ones scripts/build-wasm.sh writes to
# target/wasm-dist/<variant>/, each beside the payloads scripts/check-wasm.sh
# has the unit tests write, and, beside the module with threads, the C test
# producer it builds: run scripts/check-wasm.sh on every variant first
# (make check-wasm does, then this). Needs node, which scripts/wasm-env.sh
# checks against its pin, timeout, and Chrome (or Chromium): $CHROME, or the
# first of google-chrome, google-chrome-stable, chromium, chromium-browser on
# PATH, or Google Chrome's macOS application. No build toolchain: CI runs
# this on the modules its wasm job's legs built and uploaded.
#
# Usage: scripts/check-wasm-hosts.sh [dist]
#   dist: the directory holding each variant's module (default
#         target/wasm-dist)
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
. "$root/scripts/wasm-env.sh" --node
check_timeout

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

dist=$(cd "${1:-$root/target/wasm-dist}" && pwd)
for variant in $VARIANTS; do
    for file in gpl-boundary.js gpl_boundary.wasm payloads; do
        [ -e "$dist/$variant/$file" ] ||
            die "no $variant/$file in $dist: run scripts/check-wasm.sh $variant first"
    done
done
for file in producer.js producer.wasm; do
    [ -e "$dist/$THREADS_VARIANT/producer/$file" ] ||
        die "no $THREADS_VARIANT/producer/$file in $dist: run scripts/check-wasm.sh $THREADS_VARIANT first"
done

families=
for variant in $VARIANTS; do
    [ "$variant" = "$THREADS_VARIANT" ] || families="$families $variant"
done

cd "$root"
export GB_DIST=$dist GB_FAMILIES="${families# }" GB_THREADS_VARIANT=$THREADS_VARIANT CHROME
timeout "$TIMEOUT_SECONDS" node --test wasm/host/inline/families.test.mjs wasm/host/worker/instance.test.mjs \
    wasm/host/worker/pool.test.mjs wasm/host/worker/host.test.mjs
# Apart from the other tests: the probes time how fast Workers wake.
timeout "$TIMEOUT_SECONDS" node --test wasm/host/worker/probes.test.mjs
