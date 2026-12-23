#!/bin/bash
# Collects the reeflow SDK's libraries for packaging, from the release ARCHIVE
# that fetch-sdk.sh downloaded: libreeflow and the libraries beside it (LGPL
# FFmpeg, libopus, SVT-AV1, libva) under OUT/root/usr/lib/reeframe/reeflow,
# and the SDK license, notices and third-party licenses under
# OUT/root/usr/share/doc/reeframe-backend/reeflow.
set -euo pipefail
umask 022

ARCHIVE=${1:?usage: package.sh SDK_ARCHIVE OUT}
OUT=${2:?usage: package.sh SDK_ARCHIVE OUT}
LIB="$OUT/root/usr/lib/reeframe/reeflow"
DOC="$OUT/root/usr/share/doc/reeframe-backend/reeflow"
rm -rf "$OUT"
mkdir -p "$OUT/sdk" "$LIB" "$DOC"
tar -xJf "$ARCHIVE" -C "$OUT/sdk"
SDK=$(echo "$OUT"/sdk/reeflow-sdk-*)
[ -f "$SDK/lib/libreeflow.so" ] || { echo "no libreeflow in $ARCHIVE" >&2; exit 1; }

# The versioned files and their soname links; the unversioned .so links are
# only for building.
cp -a "$SDK"/lib/*.so.* "$LIB/"
chmod 0644 "$LIB"/*.so.*[0-9]
install -m 0644 "$SDK/LICENSE" "$SDK/NOTICE" "$SDK/THIRD_PARTY.md" "$DOC/"
cp -a "$SDK/LICENSES" "$DOC/LICENSES"
chmod -R u=rwX,go=rX "$DOC"
rm -rf "$OUT/sdk"
echo "$OUT"
