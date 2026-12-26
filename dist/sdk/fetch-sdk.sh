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

VERSION=0.5.2
TARGET=x86_64-unknown-linux-gnu
ARCHIVE="reeflow-sdk-$VERSION-$TARGET.tar.xz"
SHA256=562a26425352b366c8667f5fed5ad993b6e3b001639d4bc23c5d4e02d9eedea5
SOURCES="ffmpeg-sources-$VERSION.tar.xz"
SOURCES_SHA256=150bfab576de5580f2eb8583dba232d159d67460e5c94c0786158005f5bfffb8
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
for f in SHA256SUMS SHA256SUMS.minisig; do
    [ -f "$f" ] || { curl -fsSL --retry 3 -o "$f.part" "$RELEASE/$f" && mv "$f.part" "$f"; }
done
grep -q "^$SHA256  $ARCHIVE\$" SHA256SUMS || { echo "SHA256SUMS does not list $ARCHIVE with the pinned hash" >&2; exit 1; }
if [ "$sources" = 1 ]; then
    fetch "$SOURCES" "$SOURCES_SHA256"
fi
echo "$dir/$ARCHIVE"
