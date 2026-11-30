#!/bin/bash
# Builds an LGPL FFmpeg with only the decoders the daemon needs, and gst-libav
# against it, for one distro. Run as root on a clean Debian 12 or Ubuntu 24.04
# matching DISTRO. OUTPUT_DIR gets:
#   root/     files for /usr/lib/reeframe and the license and build notes
#   sources/  the exact source tarballs the build used
set -euo pipefail

usage="usage: build.sh debian12|ubuntu24.04 OUTPUT_DIR"
DISTRO=${1:?$usage}
OUT=$(realpath -m "${2:?$usage}")

FFMPEG_VERSION=6.1.6
FFMPEG_SHA256=d4fcb164028dd3beee5d92c0ac72e46aac6973c75ea12dc14de07bf8f407370a
case "$DISTRO" in
    debian12)
        OS_ID=debian OS_VERSION=12
        GST_LIBAV_VERSION=1.22.12
        GST_LIBAV_SHA256=3b60d4cac2fbcd085a93e9389ca23e0443bee1ca75574d31d4f12bb1bbecab48
        ;;
    ubuntu24.04)
        OS_ID=ubuntu OS_VERSION=24.04
        GST_LIBAV_VERSION=1.24.2
        GST_LIBAV_SHA256=962838648e14ce8a78322ab16f84c7d84d86a6d7bebb6574ac05dea84a7c7c9b
        ;;
    *) echo "$usage" >&2; exit 1 ;;
esac

. /etc/os-release
if [ "$ID" != "$OS_ID" ] || [ "$VERSION_ID" != "$OS_VERSION" ]; then
    echo "build.sh $DISTRO must run on $OS_ID $OS_VERSION, not $ID $VERSION_ID" >&2
    exit 1
fi

# The installed layout: FFmpeg in ffmpeg/, the plugin in gstreamer-1.0/, and
# each finds its libraries through a RUNPATH relative to itself.
PREFIX=/usr/lib/reeframe
DOC=/usr/share/doc/reeframe-backend/ffmpeg

# LGPL 2.1 or later: no --enable-gpl, --enable-nonfree or --enable-version3,
# no external libraries, and only the H.264, H.265, MJPEG, AAC and G.711
# decoders with their parsers.
FFMPEG_OPTIONS=(
    --prefix="$PREFIX/ffmpeg"
    --libdir="$PREFIX/ffmpeg"
    --shlibdir="$PREFIX/ffmpeg"
    --incdir="$PREFIX/ffmpeg/include"
    --enable-shared
    --disable-static
    --disable-autodetect
    --disable-everything
    --disable-programs
    --disable-doc
    --disable-avdevice
    --disable-swscale
    --disable-swresample
    --disable-postproc
    --disable-network
    --enable-decoder=h264,hevc,mjpeg,aac,pcm_alaw,pcm_mulaw
    --enable-parser=h264,hevc,mjpeg,aac
)
GST_LIBAV_OPTIONS=(--buildtype=release -Ddoc=disabled -Dtests=disabled)

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends ca-certificates curl xz-utils \
    build-essential nasm meson ninja-build pkg-config patchelf \
    libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev >/dev/null

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
STAGE="$WORK/stage"
rm -rf "$OUT/root" "$OUT/sources"
mkdir -p "$OUT/root" "$OUT/sources"

fetch() { # URL FILE SHA256
    curl -sSfLo "$OUT/sources/$2" "$1"
    echo "$3  $OUT/sources/$2" | sha256sum -c --quiet
}
fetch "https://ffmpeg.org/releases/ffmpeg-${FFMPEG_VERSION}.tar.xz" \
    "ffmpeg-${FFMPEG_VERSION}.tar.xz" "$FFMPEG_SHA256"
fetch "https://gstreamer.freedesktop.org/src/gst-libav/gst-libav-${GST_LIBAV_VERSION}.tar.xz" \
    "gst-libav-${GST_LIBAV_VERSION}.tar.xz" "$GST_LIBAV_SHA256"

cd "$WORK"
tar xJf "$OUT/sources/ffmpeg-${FFMPEG_VERSION}.tar.xz"
(
    cd "ffmpeg-${FFMPEG_VERSION}"
    ./configure "${FFMPEG_OPTIONS[@]}" >/dev/null
    make -j"$(nproc)" >/dev/null
    make install DESTDIR="$STAGE" >/dev/null
)
# gst-libav finds the staged FFmpeg through its pkg-config files.
sed -i "s|$PREFIX/ffmpeg|$STAGE$PREFIX/ffmpeg|g" "$STAGE$PREFIX/ffmpeg/pkgconfig"/*.pc

tar xJf "$OUT/sources/gst-libav-${GST_LIBAV_VERSION}.tar.xz"
(
    cd "gst-libav-${GST_LIBAV_VERSION}"
    PKG_CONFIG_PATH="$STAGE$PREFIX/ffmpeg/pkgconfig" \
        meson setup build "${GST_LIBAV_OPTIONS[@]}" >/dev/null
    ninja -C build >/dev/null
)

LIBS="$OUT/root$PREFIX/ffmpeg"
install -d "$LIBS" "$OUT/root$PREFIX/gstreamer-1.0" "$OUT/root$DOC"
cp -a "$STAGE$PREFIX/ffmpeg"/lib*.so.* "$LIBS/"
install -m 0644 "gst-libav-${GST_LIBAV_VERSION}/build/ext/libav/libgstlibav.so" "$OUT/root$PREFIX/gstreamer-1.0/"
for lib in "$LIBS"/lib*.so.*.*.* "$OUT/root$PREFIX/gstreamer-1.0/libgstlibav.so"; do
    strip --strip-unneeded "$lib"
done
for lib in "$LIBS"/lib*.so.*.*.*; do
    patchelf --set-rpath '$ORIGIN' "$lib"
done
patchelf --set-rpath '$ORIGIN/../ffmpeg' "$OUT/root$PREFIX/gstreamer-1.0/libgstlibav.so"

install -m 0644 "ffmpeg-${FFMPEG_VERSION}/COPYING.LGPLv2.1" "$OUT/root$DOC/COPYING.LGPLv2.1"
install -m 0644 "gst-libav-${GST_LIBAV_VERSION}/COPYING" "$OUT/root$DOC/COPYING.gst-libav"
cat > "$OUT/root$DOC/BUILD-OPTIONS" <<NOTES
FFmpeg ${FFMPEG_VERSION} and gst-libav ${GST_LIBAV_VERSION}, built on ${PRETTY_NAME}
for $(dpkg --print-architecture) against GStreamer $(pkg-config --modversion gstreamer-1.0).

Sources (attached to the release):
  https://ffmpeg.org/releases/ffmpeg-${FFMPEG_VERSION}.tar.xz
    sha256 ${FFMPEG_SHA256}
  https://gstreamer.freedesktop.org/src/gst-libav/gst-libav-${GST_LIBAV_VERSION}.tar.xz
    sha256 ${GST_LIBAV_SHA256}

FFmpeg configure options:
$(printf '  %s\n' "${FFMPEG_OPTIONS[@]}")

gst-libav meson options:
$(printf '  %s\n' "${GST_LIBAV_OPTIONS[@]}")

Neither is modified. The libraries are stripped and their RUNPATH is set to
\$ORIGIN (FFmpeg) and \$ORIGIN/../ffmpeg (gst-libav) with patchelf.
To rebuild: dist/libav/build.sh ${DISTRO} OUTPUT_DIR from the reeframe-backend
source of this release.
NOTES

echo "built FFmpeg ${FFMPEG_VERSION} and gst-libav ${GST_LIBAV_VERSION} in $OUT"
