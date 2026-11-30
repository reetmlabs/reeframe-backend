#!/bin/bash
# Removes GPL libraries from a Debian system that only runs the daemon, as in
# the Docker image: every package that installs a library from gpl-libraries
# or a system FFmpeg library, the packages whose libraries can no longer load
# without them, and the system GStreamer plugins that can no longer load.
# Packages that depend on the
# removed ones stay installed with their dependencies unmet.
set -euo pipefail

LIST="$(dirname "$(readlink -f "$0")")/gpl-libraries"
GPL=$(grep -Ev '^\s*(#|$)' "$LIST" | paste -sd'|' -)
GPL_RE="^lib($GPL)(-[0-9.]+)?\.so(\.|$)"
FFMPEG_RE='^lib(avcodec|avdevice|avfilter|avformat|avutil|postproc|swresample|swscale)\.so(\.|$)'

# The package that installs a library, looked up by its real file under both
# /usr/lib and /lib, since dpkg records the path the package ships.
owner() { # PATH
    local real
    real=$(readlink -f "$1")
    dpkg -S "$real" 2>/dev/null || dpkg -S "${real#/usr}" 2>/dev/null || true
}

purge() { # PACKAGE...
    mapfile -t list < <(printf '%s\n' "$@" | sort -u)
    echo "removing: ${list[*]}"
    dpkg --purge --force-depends "${list[@]}"
}

pkgs=()
for lib in /usr/lib/*-linux-gnu/lib*.so*; do
    name=$(basename "$lib")
    [[ $name =~ $GPL_RE || $name =~ $FFMPEG_RE ]] || continue
    pkg=$(owner "$lib" | cut -d: -f1 | head -1)
    [ -n "$pkg" ] || { echo "no package installs $lib" >&2; exit 1; }
    pkgs+=("$pkg")
done
[ ${#pkgs[@]} -eq 0 ] || purge "${pkgs[@]}"

# Libraries left without one of the removed ones go too, until none is left.
while :; do
    pkgs=()
    for lib in /usr/lib/*-linux-gnu/lib*.so.*; do
        [ -L "$lib" ] && continue
        ldd "$lib" 2>/dev/null | grep -q 'not found' || continue
        pkg=$(owner "$lib" | cut -d: -f1 | head -1)
        [ -n "$pkg" ] || { echo "no package installs $lib" >&2; exit 1; }
        pkgs+=("$pkg")
    done
    [ ${#pkgs[@]} -eq 0 ] && break
    purge "${pkgs[@]}"
done

for plugin in /usr/lib/*-linux-gnu/gstreamer-1.0/libgst*.so; do
    if ldd "$plugin" 2>/dev/null | grep -q 'not found'; then
        echo "removing $(basename "$plugin")"
        rm -f "$plugin"
    fi
done
