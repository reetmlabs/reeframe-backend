#!/bin/bash
# Builds reeframe-backend_VERSION_DISTRO_ARCH.deb in the current directory.
# DISTRO is debian12 or ubuntu24.04 and picks the Depends list. LIBAV_ROOT is
# the root/ folder that dist/libav/build.sh wrote for the same DISTRO and ARCH.
set -euo pipefail

usage="usage: build-deb.sh DISTRO ARCH VERSION VMS_DAEMON LIBAV_ROOT"
DISTRO=${1:?$usage}
ARCH=${2:?$usage}
VERSION=${3:?$usage}
BINARY=${4:?$usage}
LIBAV=${5:?$usage}
DIST=$(cd "$(dirname "$0")/.." && pwd)
ROOT=$(cd "$DIST/.." && pwd)
DEPENDS_FILE="$DIST/debian/depends-$DISTRO"

[ -f "$DEPENDS_FILE" ] || { echo "unknown distro: $DISTRO" >&2; exit 1; }
case "$ARCH" in
    amd64) TRIPLET=x86_64-linux-gnu ;;
    arm64) TRIPLET=aarch64-linux-gnu ;;
    *) echo "unknown arch: $ARCH" >&2; exit 1 ;;
esac
[ -f "$LIBAV/usr/lib/reeframe/gstreamer-1.0/libgstlibav.so" ] || { echo "no gst-libav in $LIBAV" >&2; exit 1; }

NAME="reeframe-backend_${VERSION}_${DISTRO}_${ARCH}"
PKG=$(mktemp -d)
trap 'rm -rf "$PKG"' EXIT
chmod 0755 "$PKG"

install -d "$PKG/DEBIAN"
install -m 0755 "$DIST/debian/postinst" "$DIST/debian/prerm" "$DIST/debian/postrm" "$PKG/DEBIAN/"
# Installing, upgrading or removing a system plugin rebuilds the service's plugin folder.
echo "interest-noawait /usr/lib/$TRIPLET/gstreamer-1.0" > "$PKG/DEBIAN/triggers"
chmod 0644 "$PKG/DEBIAN/triggers"
# Depends is one comma-separated line built from the per-distro list.
depends=$(grep -Ev '^\s*(#|$)' "$DEPENDS_FILE" | paste -sd, - | sed 's/,/, /g')
sed -e "s/^Version:.*/Version: ${VERSION}/" \
    -e "s/^Architecture:.*/Architecture: ${ARCH}/" \
    "$DIST/debian/control" > "$PKG/DEBIAN/control"
echo "Depends: $depends" >> "$PKG/DEBIAN/control"

install -D -m 0755 "$BINARY" "$PKG/usr/bin/vms-daemon"
install -D -m 0644 "$DIST/reeframe.service" "$PKG/usr/lib/systemd/system/reeframe.service"
install -D -m 0644 "$ROOT/LICENSE" "$PKG/usr/share/doc/reeframe-backend/LICENSE"
install -D -m 0644 "$ROOT/NOTICE" "$PKG/usr/share/doc/reeframe-backend/NOTICE"
cp -a "$LIBAV/." "$PKG/"
install -m 0755 "$DIST/libav/plugin-dir.sh" "$PKG/usr/lib/reeframe/plugin-dir.sh"
install -m 0644 "$DIST/libav/gpl-libraries" "$PKG/usr/lib/reeframe/gpl-libraries"

dpkg-deb --build --root-owner-group "$PKG" "$NAME.deb" >/dev/null
echo "$NAME.deb"
