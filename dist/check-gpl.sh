#!/bin/bash
# Fails if a file the daemon can load links a GPL library, directly or through
# another library, or an FFmpeg built with GPL or nonfree parts.
#
#   check-gpl.sh package   on a system with reeframe-backend installed: checks
#                          the package's files, and lists the GPL libraries
#                          that other installed packages bring along.
#   check-gpl.sh image     inside the Docker image: checks every file, and
#                          fails if any GPL library is present at all.
set -uo pipefail

MODE=${1:?usage: check-gpl.sh package|image}
PRIVATE=/usr/lib/reeframe
LIST="$(dirname "$(readlink -f "$0")")/gpl-libraries"
GPL=$(grep -Ev '^\s*(#|$)' "$LIST" | paste -sd'|' -)
GPL_RE="^lib($GPL)(-[0-9.]+)?\.so(\.|$)"
FFMPEG_RE='^lib(avcodec|avdevice|avfilter|avformat|avutil|postproc|swresample|swscale)\.so(\.|$)'
failed=0

fail() { echo "FAIL: $*"; failed=1; }

is_elf() {
    local magic
    IFS= read -r -n 4 magic <"$1" 2>/dev/null
    [ "$magic" = $'\x7fELF' ]
}

# An FFmpeg library is allowed only from the reeflow SDK's build, built LGPL.
check_ffmpeg() { # PATH
    local real
    real=$(readlink -f "$1")
    case "$real" in
        "$PRIVATE"/reeflow/*) ;;
        *) fail "$real is an FFmpeg library outside $PRIVATE/reeflow"; return ;;
    esac
    if grep -aq -e '--enable-gpl' -e '--enable-nonfree' "$real"; then
        fail "$real was built with --enable-gpl or --enable-nonfree"
    fi
    if [[ $(basename "$real") == libavutil.so.* ]] && ! grep -aq 'LGPL version 2.1 or later' "$real"; then
        fail "$real does not report LGPL version 2.1 or later"
    fi
}

# Checks one ELF file and everything it links.
check_elf() { # PATH
    local file=$1 deps soname path
    deps=$(ldd "$file" 2>/dev/null) || return 0   # static or not loadable as is
    while read -r soname _ path _; do
        [[ $soname =~ $GPL_RE ]] && fail "$file links $soname ($path)"
        [[ $soname =~ $FFMPEG_RE ]] && [ -n "$path" ] && [ "$path" != "not" ] && check_ffmpeg "$path"
    done < <(grep '=>' <<<"$deps")
    [[ $(basename "$file") =~ $FFMPEG_RE ]] && check_ffmpeg "$file"
}

case "$MODE" in
package)
    echo "== files of reeframe-backend"
    while read -r f; do
        [ -f "$f" ] && [ ! -L "$f" ] && is_elf "$f" && { echo "  $f"; check_elf "$f"; }
    done < <(dpkg -L reeframe-backend)

    echo "== GPL libraries other installed packages bring along (not loaded by the service)"
    for lib in /usr/lib/*-linux-gnu/lib*.so.*; do
        name=$(basename "$lib")
        [ -L "$lib" ] && continue
        if [[ $name =~ $GPL_RE ]] || { [[ $name =~ $FFMPEG_RE ]] && grep -aq -e '--enable-gpl' "$lib"; }; then
            pkg=$(dpkg -S "$lib" 2>/dev/null | cut -d: -f1 | head -1)
            echo "  $name (${pkg:-unowned}), needed by: $(apt-cache rdepends --installed "${pkg:-none}" 2>/dev/null | tail -n +3 | tr -d ' ' | sort -u | paste -sd' ' -)"
        fi
    done
    ;;
image)
    echo "== every file in the image"
    count=0
    while IFS= read -r -d '' f; do
        name=$(basename "$f")
        [[ $name =~ $GPL_RE ]] && fail "GPL library present: $f"
        is_elf "$f" || continue
        check_elf "$f"
        count=$((count + 1))
    done < <(find / -xdev \( -path /proc -o -path /sys -o -path /dev \) -prune -o -type f -print0)
    echo "  $count ELF files checked"
    ;;
*) echo "usage: check-gpl.sh package|image" >&2; exit 2 ;;
esac

if [ "$failed" -ne 0 ]; then
    echo "GPL check failed"
    exit 1
fi
echo "GPL check passed"
