#!/usr/bin/env bash
# Downloads the reeflow SDK release the build links, with SHA256SUMS and its
# minisign signature, into DIR (default .reeflow-sdk). The archive must match
# the hash pinned here; reeflow-sys checks the signature and SHA256SUMS again
# when it builds (REEFLOW_SDK_ARCHIVE, set in .cargo/config.toml). With
# --sources it also fetches the sources of the SDK's LGPL libraries, for the
# release assets.
#
#   fetch-sdk.sh [DIR] [--sources]
set -euo pipefail

VERSION=0.8.1
TARGET=x86_64-unknown-linux-gnu
ARCHIVE="reeflow-sdk-$VERSION-$TARGET.tar.xz"
SHA256=46087e4e68f7a1c675977e8013db00ed0f3a206d36c44c5d2995e52f0c2a49d0
SOURCES="ffmpeg-sources-$VERSION.tar.xz"
SOURCES_SHA256=75912ec4698865de9a1e2fa9bb56c63e8c3b6b5c9c2c0b5d9dbcbf95cc34f944
RELEASE="https://github.com/reetmlabs/reeframe-reeflow-sdk/releases/download/v$VERSION"

dir="$(cd "$(dirname "$0")/../.." && pwd)/.reeflow-sdk"
sources=0
for arg in "$@"; do
    case "$arg" in
        --sources) sources=1 ;;
        *) dir="$arg" ;;
    esac
done
mkdir -p "$dir"
cd "$dir"

# Downloads FILE unless it is there with HASH, then checks it.
fetch() { # FILE HASH
    if ! echo "$2  $1" | sha256sum -c --status 2>/dev/null; then
        curl -fsSL --retry 3 -o "$1.part" "$RELEASE/$1"
        mv "$1.part" "$1"
    fi
    echo "$2  $1" | sha256sum -c --quiet
}

fetch "$ARCHIVE" "$SHA256"
# Sums kept from another SDK version are fetched again.
grep -qs "^$SHA256  $ARCHIVE\$" SHA256SUMS || rm -f SHA256SUMS SHA256SUMS.minisig
for f in SHA256SUMS SHA256SUMS.minisig; do
    [ -f "$f" ] || { curl -fsSL --retry 3 -o "$f.part" "$RELEASE/$f" && mv "$f.part" "$f"; }
done
grep -q "^$SHA256  $ARCHIVE\$" SHA256SUMS || { echo "SHA256SUMS does not list $ARCHIVE with the pinned hash" >&2; exit 1; }
if [ "$sources" = 1 ]; then
    fetch "$SOURCES" "$SOURCES_SHA256"
fi
echo "$dir/$ARCHIVE"
