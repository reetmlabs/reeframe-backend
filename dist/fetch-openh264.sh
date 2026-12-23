#!/bin/sh
# Downloads Cisco's OpenH264 binary to this machine, which turns on H.264
# encoding in Reeframe. Cisco's patent license covers the binary only when it
# comes from Cisco, so Reeframe never ships it. The file is checked against
# Cisco's published SHA-256 before it is put in place.
#
# usage: fetch-openh264 [DEST]   (default /var/lib/reeframe/openh264/libopenh264.so)
set -eu

DEST=${1:-/var/lib/reeframe/openh264/libopenh264.so}
VERSION=2.6.0
case "$(uname -m)" in
    x86_64)
        FILE=libopenh264-$VERSION-linux64.8.so
        SHA256=2f0cde7c6a6abcf5cae76942894ea42897fa677bce4ed6c91a24dd1b041d5f04 ;;
    aarch64)
        FILE=libopenh264-$VERSION-linux-arm64.8.so
        SHA256=12e7b33623667cdab0e575170c147b1b36eadb77d0d2aa7ceb5afd3e58902140 ;;
    *)
        echo "fetch-openh264: no Cisco OpenH264 binary for $(uname -m)" >&2
        exit 1 ;;
esac
# Cisco serves the binaries over plain HTTP; the checksum guards the download.
URL=http://ciscobinary.openh264.org/$FILE.bz2

if [ -f "$DEST" ] && echo "$SHA256  $DEST" | sha256sum -c --status; then
    echo "fetch-openh264: Cisco's OpenH264 $VERSION is already at $DEST"
    exit 0
fi

echo "fetch-openh264: OpenH264 Video Codec provided by Cisco Systems, Inc."
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
curl -fsSL --retry 3 "$URL" | bzip2 -dc > "$tmp"
if ! echo "$SHA256  $tmp" | sha256sum -c --status; then
    echo "fetch-openh264: $URL does not match Cisco's published SHA-256, not installed" >&2
    exit 1
fi
mkdir -p "$(dirname "$DEST")"
install -m 0644 "$tmp" "$DEST.new"
mv -f "$DEST.new" "$DEST"
echo "fetch-openh264: installed $DEST; new encoding jobs use H.264"
