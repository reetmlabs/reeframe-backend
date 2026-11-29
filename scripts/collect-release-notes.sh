#!/usr/bin/env bash
# Join the notes in release-notes/unreleased/ into release-notes/v<version>.md,
# grouped by section, and delete the joined notes.
#
# Usage: scripts/collect-release-notes.sh [--dry-run] <version>
#
# If release-notes/v<version>.md already exists, its sections come first and the
# unreleased notes are added under the matching headings. With --dry-run the
# result is printed and nothing is written or deleted.
set -euo pipefail

usage() {
    echo "usage: $0 [--dry-run] <version>" >&2
    exit 2
}

dry_run=false
if [ "${1:-}" = "--dry-run" ]; then
    dry_run=true
    shift
fi
[ $# -eq 1 ] || usage
version="${1#v}"
[ -n "$version" ] || usage

root="$(cd "$(dirname "$0")/.." && pwd)"
notes_dir="$root/release-notes"
unreleased_dir="$notes_dir/unreleased"
out="$notes_dir/v$version.md"

shopt -s nullglob
fragments=()
for f in "$unreleased_dir"/*.md; do
    [ "$(basename "$f")" = "README.md" ] || fragments+=("$f")
done
shopt -u nullglob

if [ ${#fragments[@]} -eq 0 ]; then
    echo "no notes in ${unreleased_dir#"$root"/}" >&2
    exit 1
fi

existing=()
[ -f "$out" ] && existing=("$out")

result="$(
    awk -v title="## Reeframe backend v$version" '
    function flush_chunk(   n, i, start, end, text) {
        if (cur == "") return
        n = split(chunk, lines, "\n")
        start = 1; end = n
        while (start <= n && lines[start] ~ /^[ \t]*$/) start++
        while (end >= start && lines[end] ~ /^[ \t]*$/) end--
        text = ""
        for (i = start; i <= end; i++) text = text lines[i] (i < end ? "\n" : "")
        if (text != "") body[cur] = (cur in body) ? body[cur] "\n" text : text
        chunk = ""
    }
    FNR == 1 {
        flush_chunk()
        cur = ""; chunk = ""
        is_existing = (FILENAME == existing_file)
    }
    /^## / {
        if (is_existing && cur == "") { title = $0; next }
        printf "%s: only ### section headings are allowed\n", FILENAME > "/dev/stderr"
        failed = 1; next
    }
    /^### / {
        flush_chunk()
        cur = substr($0, 5)
        if (!(cur in seen)) { seen[cur] = 1; order[++count] = cur }
        next
    }
    {
        if (cur == "") {
            if ($0 ~ /^[ \t]*$/) next
            if (is_existing) { preamble = preamble $0 "\n"; next }
            printf "%s: text before the first ### heading\n", FILENAME > "/dev/stderr"
            failed = 1; next
        }
        chunk = chunk $0 "\n"
    }
    function emit(name) {
        if (!(name in body) || (name in done)) return
        printf "\n### %s\n\n%s\n", name, body[name]
        done[name] = 1
    }
    END {
        flush_chunk()
        if (failed) exit 1
        print title
        if (preamble != "") printf "\n%s", preamble
        for (i = 1; i <= count; i++) if (order[i] ~ /^Breaking/) emit(order[i])
        emit("What'\''s new")
        emit("Changed")
        emit("Fixed")
        for (i = 1; i <= count; i++) emit(order[i])
    }
    ' existing_file="${existing[0]:-}" "${existing[@]}" "${fragments[@]}"
)"

if $dry_run; then
    printf '%s\n' "$result"
    exit 0
fi

printf '%s\n' "$result" >"$out"
rm -- "${fragments[@]}"
echo "wrote ${out#"$root"/} from ${#fragments[@]} notes"
