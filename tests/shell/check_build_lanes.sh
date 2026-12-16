#!/bin/bash
# The tool families and the lanes that build them are listed in several
# places that must agree: Cargo.toml's default features (the families), the
# Makefile's FAMILIES (make check-features), scripts/wasm-env.sh (the
# WebAssembly variants and toolchain pins), the Makefile's WASM_VARIANTS
# (make check-wasm) and CI's wasm job. These checks catch a family or variant
# one of them lacks, or CI building with a toolchain other than the pins. So
# are the module's exports: src/module/exports.rs defines them,
# scripts/build-wasm.sh exports them, wasm/test/module.mjs checks them, and
# the hosts call them (wasm/host/instance.js, which both hosts use). And the
# hosts' checks on every family at once (scripts/check-wasm-hosts.sh) run in
# make check-wasm and in CI's wasm-hosts job, on the modules and the C test
# producer the wasm job uploads; every JavaScript test under wasm/ runs in
# scripts/check-wasm.sh or scripts/check-wasm-hosts.sh.
#
# Usage: bash tests/shell/check_build_lanes.sh

set -u

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
WASM_ENV="$ROOT/scripts/wasm-env.sh"
BUILD="$ROOT/scripts/build-wasm.sh"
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

# A shell variable's value as a script assigns it (NAME=value or NAME="value"),
# from scripts/wasm-env.sh or the file given second.
script_value() {
    sed -n "s/^$1=\"\{0,1\}\([^\"]*\)\"\{0,1\}\$/\1/p" "${2:-$WASM_ENV}" | head -n 1
}

# A CI job: the lines from "  <name>:" to the next job.
ci_job() {
    awk -v job="^  $1:[[:space:]]*\$" '
        on && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { exit }
        on { print }
        $0 ~ job { on = 1 }
    ' "$CI" 2> /dev/null
}
WASM_JOB="$(ci_job wasm)"
HOSTS_JOB="$(ci_job wasm-hosts)"

# A Makefile target's recipe: the tab-indented lines after "<name>:".
make_recipe() {
    awk -v target="^$1:" '
        on && !/^	/ { exit }
        on { print }
        $0 ~ target { on = 1 }
    ' "$MAKEFILE" 2> /dev/null
}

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
    "no variant in scripts/wasm-env.sh for:${missing:- (no families found)}"
make_variants="$(sed -n 's/^WASM_VARIANTS :*= *//p' "$MAKEFILE" | word_set)"
ci_variants="$(printf '%s\n' "$WASM_JOB" |
    sed -n 's/^[[:space:]]*variant:[[:space:]]*\[\(.*\)\][[:space:]]*$/\1/p' | word_set)"

ok=0
[ -n "$script_variants" ] && [ "$make_variants" = "$script_variants" ] &&
    [ "$ci_variants" = "$script_variants" ] && ok=1
report "wasm-env.sh, make check-wasm and CI's wasm job have the same variants" \
    "a variant missing from CI or make is never built or tested" "$ok" \
    "wasm-env.sh: [$script_variants]  Makefile: [$make_variants]  ci.yml wasm matrix: [$ci_variants]"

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
report "CI's wasm job uses wasm-env.sh's toolchain pins" \
    "the pins are miint's; CI on other versions would pass on a build miint does not make" "$ok" \
    "emsdk: wasm-env.sh $emsdk, CI ${ci_emsdk:-none}; Rust: wasm-env.sh $rust, CI ${ci_rust:-none}; node: wasm-env.sh $node, CI ${ci_node:-none}"

defined="$(sed -n 's/^pub \(unsafe \)\{0,1\}extern "C" fn \(gb_[a-z_]*\).*/_\2/p' \
    "$ROOT/src/module/exports.rs" 2> /dev/null | word_set)"
exported="$(script_value EXPORTS "$BUILD" | word_set)"
checked="$(sed -n "s/^  '\(_gb_[a-z_]*\)',\$/\1/p" "$ROOT/wasm/test/module.mjs" 2> /dev/null | word_set)"
called="$(sed -n "s/^    '\(_gb_[a-z_]*\)',\$/\1/p" "$ROOT/wasm/host/instance.js" 2> /dev/null | word_set)"
ok=0
[ -n "$defined" ] && [ "$exported" = "$defined" ] && [ "$checked" = "$defined" ] &&
    [ "$called" = "$defined" ] && ok=1
report "the module exports every function exports.rs defines, the tests check each, the hosts call each" \
    "a function the link does not export is missing from the module, and the tests do not see it; a module lacking an export the host calls is refused at run time, in the wasm job only" \
    "$ok" "exports.rs: [$defined]  build-wasm.sh: [$exported]  module.mjs: [$checked]  instance.js: [$called]"

ok=0
make_recipe check-wasm | grep -q '^	scripts/check-wasm-hosts\.sh$' && ok=1
report "make check-wasm checks the hosts on every family" \
    "the per-variant runs serve one family each; only this run serves them together" "$ok" \
    "the Makefile's check-wasm has no 'scripts/check-wasm-hosts.sh' line"

hosts_node="$(printf '%s\n' "$HOSTS_JOB" | sed -n 's/^[[:space:]]*node-version:[[:space:]]*\([0-9]*\)[[:space:]]*$/\1/p' | head -n 1)"
ok=0
printf '%s\n' "$WASM_JOB" | grep -q 'name: wasm-dist-\${{ matrix\.variant }}' &&
    printf '%s\n' "$WASM_JOB" | grep -q '^ *target/wasm-dist/\${{ matrix\.variant }}/producer$' &&
    printf '%s\n' "$HOSTS_JOB" | grep -q '^    needs: wasm$' &&
    printf '%s\n' "$HOSTS_JOB" | grep -q 'pattern: wasm-dist-\*' &&
    printf '%s\n' "$HOSTS_JOB" | grep -q 'run: scripts/check-wasm-hosts\.sh$' &&
    [ -n "$node" ] && [ "$hosts_node" = "$node" ] && ok=1
report "CI's wasm-hosts job checks the hosts on the modules and the C test producer the wasm job uploads" \
    "without it CI never serves several families from one host, as miint does, nor runs the Worker host" "$ok" \
    "the wasm job must upload wasm-dist-\${{ matrix.variant }} with its producer/; wasm-hosts must need wasm, download wasm-dist-*, use node $node (has ${hosts_node:-none}) and run scripts/check-wasm-hosts.sh"

# The JavaScript tests the two scripts run: the paths and globs on their
# lines that are not comments.
set -f
lane_tests="$(cat "$ROOT/scripts/check-wasm.sh" "$ROOT/scripts/check-wasm-hosts.sh" 2> /dev/null |
    grep -v '^[[:space:]]*#' | grep -o 'wasm/[A-Za-z0-9_/*.-]*\.test\.mjs' | sort -u)"
unrun=
for file in $(cd "$ROOT" && find wasm -name '*.test.mjs' | sort); do
    matched=0
    for pattern in $lane_tests; do
        case "$file" in $pattern) matched=1 ;; esac
    done
    [ "$matched" = 1 ] || unrun="$unrun $file"
done
set +f
ok=0
[ -n "$lane_tests" ] && [ -z "$unrun" ] && ok=1
report "every JavaScript test under wasm/ runs in scripts/check-wasm.sh or scripts/check-wasm-hosts.sh" \
    "a test file no lane names never runs, locally or in CI, and nothing says so" "$ok" \
    "not run:$unrun"

echo ""
if [ $FAILED -eq 0 ]; then
    echo "All tests passed!"
    exit 0
else
    echo "Some tests failed!"
    exit 1
fi
