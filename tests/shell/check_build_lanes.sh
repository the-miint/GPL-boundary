#!/bin/bash
# The tool families and the lanes that build them are listed in several
# places that must agree: Cargo.toml's default features (the families), the
# Makefile's FAMILIES (make check-features), scripts/check-wasm.sh (its
# variants and toolchain pins), the Makefile's WASM_VARIANTS (make check-wasm)
# and CI's wasm job. These checks catch a family or variant one of them
# lacks, or CI building with a toolchain other than the script's pins.
#
# Usage: bash tests/shell/check_build_lanes.sh

set -u

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SCRIPT="$ROOT/scripts/check-wasm.sh"
MAKEFILE="$ROOT/Makefile"
CARGO="$ROOT/Cargo.toml"
CI="$ROOT/.github/workflows/ci.yml"
FAILED=0

report() {
    local name="$1" why="$2" ok="$3" detail="${4:-}"
    echo "Running: $name"
    if [ "$ok" = 1 ]; then
        echo "  PASS"
    else
        echo "  FAIL"
        echo "  Why it matters: $why"
        [ -n "$detail" ] && printf '  %s\n' "$detail"
        FAILED=1
    fi
}

# Words on stdin, one per line, sorted, then joined by spaces.
word_set() { tr -s ' ,' '\n\n' | sed '/^$/d' | sort | tr '\n' ' ' | sed 's/ $//'; }

# A shell variable's value as the script assigns it (NAME=value or NAME="value").
script_value() { sed -n "s/^$1=\"\{0,1\}\([^\"]*\)\"\{0,1\}\$/\1/p" "$SCRIPT" | head -n 1; }

# CI's wasm job: the lines from "  wasm:" to the next job.
WASM_JOB="$(awk '
    on && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { exit }
    on { print }
    /^  wasm:[[:space:]]*$/ { on = 1 }
' "$CI" 2> /dev/null)"

families="$(sed -n 's/^default *= *\[\(.*\)\][[:space:]]*$/\1/p' "$CARGO" | tr -d '"' | word_set)"
make_families="$(sed -n 's/^FAMILIES :*= *//p' "$MAKEFILE" | word_set)"
ok=0
[ -n "$families" ] && [ "$make_families" = "$families" ] && ok=1
report "make check-features builds every family" \
    "a family missing from FAMILIES is never built or tested alone" "$ok" \
    "Cargo.toml default features: [$families]  Makefile FAMILIES: [$make_families]"

script_variants="$(script_value VARIANTS | word_set)"
missing=""
for family in $families; do
    case " $script_variants " in
        *" $family "*) ;;
        *) missing="$missing $family" ;;
    esac
done
ok=0
[ -n "$families" ] && [ -z "$missing" ] && ok=1
report "every family has a WebAssembly variant" \
    "a family without one is never built for WebAssembly" "$ok" \
    "no variant in scripts/check-wasm.sh for:${missing:- (no families found)}"
make_variants="$(sed -n 's/^WASM_VARIANTS :*= *//p' "$MAKEFILE" | word_set)"
ci_variants="$(printf '%s\n' "$WASM_JOB" |
    sed -n 's/^[[:space:]]*variant:[[:space:]]*\[\(.*\)\][[:space:]]*$/\1/p' | word_set)"

ok=0
[ -n "$script_variants" ] && [ "$make_variants" = "$script_variants" ] &&
    [ "$ci_variants" = "$script_variants" ] && ok=1
report "the script, make check-wasm and CI's wasm job have the same variants" \
    "a variant missing from CI or make is never built or tested" "$ok" \
    "script: [$script_variants]  Makefile: [$make_variants]  ci.yml wasm matrix: [$ci_variants]"

ok=0
printf '%s\n' "$WASM_JOB" | grep -q 'scripts/check-wasm\.sh \${{ matrix\.variant }}' && ok=1
report "CI's wasm job runs the script on each variant" \
    "the script checks the toolchain and sets the flags; a job that runs cargo itself tests something else" \
    "$ok" "ci.yml's wasm job has no 'scripts/check-wasm.sh \${{ matrix.variant }}' step"

emsdk="$(script_value EMSDK_VERSION)"
rust="$(script_value RUST_TOOLCHAIN)"
node="$(script_value NODE_MIN_MAJOR)"
ci_emsdk="$(printf '%s\n' "$WASM_JOB" | sed -n 's/^[[:space:]]*version:[[:space:]]*\([0-9.]*\)[[:space:]]*$/\1/p' | head -n 1)"
ci_rust="$(printf '%s\n' "$WASM_JOB" | sed -n 's/.*uses: dtolnay\/rust-toolchain@\([0-9.]*\)[[:space:]]*$/\1/p' | head -n 1)"
ci_node="$(printf '%s\n' "$WASM_JOB" | sed -n 's/^[[:space:]]*node-version:[[:space:]]*\([0-9]*\)[[:space:]]*$/\1/p' | head -n 1)"
ok=0
[ -n "$emsdk" ] && [ "$ci_emsdk" = "$emsdk" ] && [ -n "$rust" ] && [ "$ci_rust" = "$rust" ] &&
    [ -n "$node" ] && [ "$ci_node" = "$node" ] && ok=1
report "CI's wasm job uses the script's toolchain pins" \
    "the pins are miint's; CI on other versions would pass on a build miint does not make" "$ok" \
    "emsdk: script $emsdk, CI ${ci_emsdk:-none}; Rust: script $rust, CI ${ci_rust:-none}; node: script $node, CI ${ci_node:-none}"

echo ""
if [ $FAILED -eq 0 ]; then
    echo "All tests passed!"
    exit 0
else
    echo "Some tests failed!"
    exit 1
fi
