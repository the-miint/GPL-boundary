#!/usr/bin/env bash
# Check the inline host serving every family's module at once
# (wasm/host/inline/families.test.mjs, under node and `timeout`: it starts
# the module with threads, to see it refused), as miint's bridge will.
# The modules are the ones scripts/build-wasm.sh writes to
# target/wasm-dist/<variant>/, each beside the payloads scripts/check-wasm.sh
# has the unit tests write: run scripts/check-wasm.sh on every variant first
# (make check-wasm does, then this). Needs only node, which
# scripts/wasm-env.sh checks against its pin: CI runs this on the modules
# its wasm job's legs built and uploaded.
#
# Usage: scripts/check-wasm-hosts.sh [dist]
#   dist: the directory holding each variant's module (default
#         target/wasm-dist)
set -euo pipefail

TIMEOUT_SECONDS=600

root=$(cd "$(dirname "$0")/.." && pwd)
. "$root/scripts/wasm-env.sh" --node
command -v timeout >/dev/null || die "timeout not on PATH (GNU coreutils)"

dist=$(cd "${1:-$root/target/wasm-dist}" && pwd)
for variant in $VARIANTS; do
    for file in gpl-boundary.js gpl_boundary.wasm payloads; do
        [ -e "$dist/$variant/$file" ] ||
            die "no $variant/$file in $dist: run scripts/check-wasm.sh $variant first"
    done
done

families=
for variant in $VARIANTS; do
    [ "$variant" = "$THREADS_VARIANT" ] || families="$families $variant"
done

cd "$root"
GB_DIST=$dist GB_FAMILIES="${families# }" GB_THREADS_VARIANT=$THREADS_VARIANT \
    timeout "$TIMEOUT_SECONDS" node --test wasm/host/inline/families.test.mjs
