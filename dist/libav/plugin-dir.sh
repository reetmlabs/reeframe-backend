#!/bin/bash
# Fills PRIVATE_DIR/plugins with the GStreamer plugins the daemon may load: the
# gst-libav plugin in PRIVATE_DIR/gstreamer-1.0, and a symlink to every system
# plugin except the system gst-libav and plugins that link a GPL library or
# any other FFmpeg build. The daemon uses it as GST_PLUGIN_SYSTEM_PATH_1_0.
# It sits next to gstreamer-1.0 so the plugin's $ORIGIN/../ffmpeg RUNPATH
# resolves through the symlink.
set -euo pipefail

usage="usage: plugin-dir.sh PRIVATE_DIR [SYSTEM_PLUGIN_DIR]"
PRIVATE=$(realpath -e "${1:?$usage}")
SYSTEM=${2:-}
[ -f "$PRIVATE/gstreamer-1.0/libgstlibav.so" ] || { echo "plugin-dir.sh: no $PRIVATE/gstreamer-1.0/libgstlibav.so" >&2; exit 1; }
if [ -z "$SYSTEM" ]; then
    # The multiarch folder, since the ldconfig cache can be stale during an install.
    core=$(ls /usr/lib/*-linux-gnu/libgstreamer-1.0.so.0 2>/dev/null | head -1)
    [ -n "$core" ] || { echo "plugin-dir.sh: libgstreamer-1.0.so.0 not found" >&2; exit 1; }
    SYSTEM="$(dirname "$(readlink -f "$core")")/gstreamer-1.0"
fi
GPL=$(grep -Ev '^\s*(#|$)' "$(dirname "$(readlink -f "$0")")/gpl-libraries" | paste -sd'|' -)
GPL_RE="^lib($GPL)(-[0-9.]+)?\.so(\.|$)"
FFMPEG_RE='^lib(avcodec|avdevice|avfilter|avformat|avutil|postproc|swresample|swscale)\.so(\.|$)'

OUT="$PRIVATE/plugins"
NEW="$OUT.new"
rm -rf "$NEW"
mkdir -p "$NEW"
ln -s ../gstreamer-1.0/libgstlibav.so "$NEW/libgstlibav.so"
for plugin in "$SYSTEM"/libgst*.so; do
    name=$(basename "$plugin")
    [ "$name" = libgstlibav.so ] && { echo "skipped $name: the system gst-libav"; continue; }
    deps=$(ldd "$plugin" 2>/dev/null) || { echo "skipped $name: ldd failed"; continue; }
    if grep -q 'not found' <<<"$deps"; then
        echo "skipped $name: missing $(awk '/not found/ { print $1 }' <<<"$deps" | paste -sd' ' -)"
        continue
    fi
    bad=$(awk '{ print $1 }' <<<"$deps" | grep -E "$GPL_RE|$FFMPEG_RE" | paste -sd' ' - || true)
    [ -n "$bad" ] && { echo "skipped $name: links $bad"; continue; }
    ln -s "$plugin" "$NEW/$name"
done
rm -rf "$OUT"
mv "$NEW" "$OUT"
