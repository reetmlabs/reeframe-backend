#!/bin/bash
# Builds reeframe-backend_VERSION_DISTRO_ARCH.deb in the current directory.
# DISTRO is ubuntu24.04 (or debian12, not released for now) and picks the
# Depends list. REEFLOW_ROOT is the root/ folder that dist/sdk/package.sh
# wrote; the binary must be built with REEFRAME_REEFLOW_RPATH=/usr/lib/reeframe/reeflow.
set -euo pipefail
umask 022

usage="usage: build-deb.sh DISTRO ARCH VERSION VMS_DAEMON REEFLOW_ROOT"
DISTRO=${1:?$usage}
ARCH=${2:?$usage}
VERSION=${3:?$usage}
BINARY=${4:?$usage}
REEFLOW=${5:?$usage}
DIST=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "$DIST/.." && pwd)
DEPENDS_FILE="$DIST/debian/depends-$DISTRO"

[ -f "$DEPENDS_FILE" ] || { echo "unknown distro: $DISTRO" >&2; exit 1; }
# The reeflow SDK is built for x86_64 only so far.
case "$ARCH" in
    amd64) ;;
    *) echo "unknown arch: $ARCH" >&2; exit 1 ;;
esac
ls "$REEFLOW"/usr/lib/reeframe/reeflow/libreeflow.so.* >/dev/null 2>&1 || { echo "no libreeflow in $REEFLOW" >&2; exit 1; }
readelf -d "$BINARY" | grep -Eq 'R(UN)?PATH.*\[/usr/lib/reeframe/reeflow\]' \
    || { echo "$BINARY has no rpath to /usr/lib/reeframe/reeflow" >&2; exit 1; }

NAME="reeframe-backend_${VERSION}_${DISTRO}_${ARCH}"
PKG=$(mktemp -d)
trap 'rm -rf "$PKG"' EXIT
chmod 0755 "$PKG"

install -d "$PKG/DEBIAN"
install -m 0755 "$DIST/debian/postinst" "$DIST/debian/prerm" "$DIST/debian/postrm" "$PKG/DEBIAN/"
# Depends is one comma-separated line built from the per-distro list.
depends=$(grep -Ev '^\s*(#|$)' "$DEPENDS_FILE" | paste -sd, - | sed 's/,/, /g')
sed -e "s/^Version:.*/Version: ${VERSION}/" \
    -e "s/^Architecture:.*/Architecture: ${ARCH}/" \
    "$DIST/debian/control" > "$PKG/DEBIAN/control"
echo "Depends: $depends" >> "$PKG/DEBIAN/control"

install -D -m 0755 "$BINARY" "$PKG/usr/bin/vms-daemon"
install -D -m 0644 "$DIST/reeframe.service" "$PKG/usr/lib/systemd/system/reeframe.service"
install -D -m 0755 "$DIST/fetch-openh264.sh" "$PKG/usr/lib/reeframe/fetch-openh264"
install -D -m 0644 "$ROOT/LICENSE" "$PKG/usr/share/doc/reeframe-backend/LICENSE"
install -D -m 0644 "$ROOT/NOTICE" "$PKG/usr/share/doc/reeframe-backend/NOTICE"
cp -a "$REEFLOW/." "$PKG/"

dpkg-deb --build --root-owner-group "$PKG" "$NAME.deb" >/dev/null
echo "$NAME.deb"
