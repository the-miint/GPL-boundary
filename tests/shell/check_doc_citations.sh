#!/bin/bash
# Every citation of a section of a Markdown file names a section that file has.
# A citation is a path ending in .md, a comma or none, spaces, then a quoted
# name: `CLAUDE.md`, "Key conventions" or `docs/TOOLS.md` "Arrow schemas",
# with more names chained by a comma, "and", "or" or "under" ("WebAssembly"
# under "Build"). The name must begin a heading of the file ("## Name ...") or
# a bold label at a line's start ("**Name** ..."), outside a fenced code block,
# and end there or before a space and a mark ("Name — ...", "Name (...)"), not
# before more of a word or another word. The file is one of the repository's
# own (tracked, or untracked and not ignored: a draft is checked before it is
# added), by its path from the root, else from the citing file's directory; a
# file under ext/ is a submodule's, absent from CI's checkout. A citation may
# wrap across lines, in Markdown or in comments (//, ///, #, *).
#
# It scans the repository's own text files that mention ".md", this one aside
# (its citations are fixtures). The first checks run the parser on fixtures, one
# per form, so a parser that stops reading a form fails here rather than
# scanning fewer citations.
#
# Usage: bash tests/shell/check_doc_citations.sh

set -u

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
FAILED=0
ALL_PASSED=0

SCRATCH="${CARGO_TARGET_DIR:-$ROOT/target}/scratch"
mkdir -p "$SCRATCH"
TMP_ROOT="$(mktemp -d "$SCRATCH/check_doc_citations.XXXXXX")"
trap 'if [ "$ALL_PASSED" = 1 ]; then rm -rf "$TMP_ROOT"; fi' EXIT

report() {
    local name="$1" why="$2" ok="$3" detail="${4:-}"
    echo "Running: $name"
    if [ "$ok" = 1 ]; then
        echo "  PASS"
    else
        echo "  FAIL"
        echo "  Why it matters: $why"
        [ -n "$detail" ] && sed "s/^/  /" <<< "$detail"
        FAILED=1
    fi
}

# citations FILE: one "FILE<TAB>PATH<TAB>NAME" line per name FILE cites. Lines
# are joined, each without its indent and comment marker, so a citation that
# wraps is read whole.
citations() {
    awk '
        {
            l = $0
            sub(/^[ \t]*(\/\/[\/!]?|#+|\*|>)?[ \t]*/, "", l)
            text = text " " l
        }
        function name_of(m) { sub(/^[^"]*"/, "", m); sub(/"$/, "", m); return m }
        END {
            rest = text
            while (match(rest, /[A-Za-z0-9_.\/-]+\.md`?,? +"[^"]+"/)) {
                m = substr(rest, RSTART, RLENGTH)
                rest = substr(rest, RSTART + RLENGTH)
                path = m
                sub(/`?,? +".*/, "", path)
                print FILENAME "\t" path "\t" name_of(m)
                while (match(rest, /^(,| +and| +or| +under) +"[^"]+"/)) {
                    m = substr(rest, 1, RLENGTH)
                    rest = substr(rest, RLENGTH + 1)
                    print FILENAME "\t" path "\t" name_of(m)
                }
            }
        }
    ' "$1"
}

# has_section FILE NAME: outside fenced code, FILE has a heading or a
# line-start bold label that begins with NAME, followed by its end, a mark, or a
# space and a mark.
has_section() {
    awk -v n="$2" '
        function begins(s,   after) {
            if (index(s, n) != 1) return 0
            after = substr(s, length(n) + 1)
            return after !~ /^[A-Za-z0-9]/ && after !~ /^ +[A-Za-z0-9]/
        }
        /^[ \t]*```/ { fenced = !fenced; next }
        fenced { next }
        /^#+ / { l = $0; sub(/^#+ +/, "", l); if (begins(l)) found = 1 }
        /^\*\*/ { if (begins(substr($0, 3))) found = 1 }
        END { exit !found }
    ' "$1"
}

# --- the parser, on fixtures ---

F="$TMP_ROOT/fixture"
mkdir -p "$F"
printf '%s\n' '# Doc' '' '## Alpha section' '' '### Beta — subtitle' '' \
    '**Gamma label** (bold) text' '' '## Protocol reference' '' '```bash' \
    '# Fenced heading' '```' > "$F/doc.md"
# Each form: a wrap in //, ///, # and * comments, with trailing spaces, inside a
# name in Markdown, and the chains.
printf '%s\n' \
    '// See `doc.md`,' \
    '// "Alpha section".' \
    '/// (`doc.md`, "Beta" and' \
    '///   "Gamma label")' \
    '# `doc.md` "Alpha section" or "Beta"' \
    ' * doc.md, "Beta" under "Alpha section"' \
    'x `doc.md`,   ' \
    '  "Gamma label"' > "$F/cite.rs"
printf '%s\n' \
    '- An item citing `doc.md`, "Alpha' \
    '  section", wrapped inside the name.' \
    '> Quoted: doc.md, "Beta", "Gamma label"' > "$F/cite.md"
want="$(printf 'doc.md\t%s\n' 'Alpha section' 'Beta' 'Gamma label' 'Alpha section' \
    'Beta' 'Beta' 'Alpha section' 'Gamma label' 'Alpha section' 'Beta' 'Gamma label')"
got="$({ citations "$F/cite.rs"; citations "$F/cite.md"; } | cut -f2-)"
ok=0
[ "$got" = "$want" ] && ok=1
report "the parser reads every citation form (wrapped in comments and Markdown, chained)" \
    "a form the parser stops reading drops its citations from the scan, which then passes without checking them" \
    "$ok" "$(diff <(echo "$want") <(echo "$got"))"

wrong=""
for name in 'Alpha section' 'Beta' 'Gamma label'; do
    has_section "$F/doc.md" "$name" || wrong="$wrong$name: not found"$'\n'
done
for name in 'Protocol' 'Alph' 'Fenced heading' 'Missing'; do
    has_section "$F/doc.md" "$name" && wrong="$wrong$name: found"$'\n'
done
ok=0
[ -z "$wrong" ] && ok=1
report "a name resolves to a heading or bold label it begins, not to a longer one or a fenced line" \
    "a lenient match passes a citation whose section is gone (\"Protocol\" against \"Protocol reference\"); a strict one fails a good one" \
    "$ok" "$(sed '/^$/d' <<< "$wrong")"

# --- the repository ---

cd "$ROOT" || exit 1
own="$(git ls-files --cached --others --exclude-standard)"

found=""
while IFS= read -r f; do
    [ -f "$f" ] && found="$found$(citations "$f")"$'\n'
done < <(git grep --untracked -I -l -F '.md' -- . ':!tests/shell/check_doc_citations.sh')
found="$(sed '/^$/d' <<< "$found")"

n="$(grep -c . <<< "$found")"
ok=0
[ "$n" -gt 0 ] && ok=1
report "the scan finds section citations ($n)" \
    "a scan that finds none would pass the check below without reading a citation" "$ok"

bad=""
while IFS=$'\t' read -r citing path name; do
    [ -n "$citing" ] || continue
    target=""
    if grep -qxF -- "$path" <<< "$own"; then
        target="$path"
    elif grep -qxF -- "$(dirname "$citing")/$path" <<< "$own"; then
        target="$(dirname "$citing")/$path"
    fi
    if [ -z "$target" ]; then
        bad="$bad$citing cites $path, \"$name\": not a file of this repository"$'\n'
    elif ! has_section "$target" "$name"; then
        bad="$bad$citing cites $target, \"$name\": no heading or bold label by that name"$'\n'
    fi
done <<< "$found"

ok=0
[ -z "$bad" ] && ok=1
report "every cited section is in the file the citation names" \
    "a citation whose section moved or was renamed sends the reader (a session, the reviewer, miint) to nothing" \
    "$ok" "$(sed '/^$/d' <<< "$bad")"

echo ""
if [ $FAILED -eq 0 ]; then
    ALL_PASSED=1
    echo "All tests passed!"
    exit 0
else
    echo "Some tests failed!"
    exit 1
fi
