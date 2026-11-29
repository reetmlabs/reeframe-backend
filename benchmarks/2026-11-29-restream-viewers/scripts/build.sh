#!/usr/bin/env bash
# Build the daemons and fetch go2rtc into bin/:
#   bin/vms-daemon-main  from MAIN_REV (default origin/main)
#   bin/vms-daemon-pr    from MAIN_REV with PR_REV merged in
#   bin/go2rtc           go2rtc v1.9.15, checked against its release digest
# Run from inside a checkout of this repository.
set -eu
B=$(cd "$(dirname "$0")/.." && pwd)
MAIN_REV=${MAIN_REV:-origin/main}
PR_REV=${PR_REV:?commit or branch to compare against MAIN_REV}
mkdir -p "$B/bin" "$B/src"
build() {  # build NAME TREE
  rm -rf "$B/src/$1"; mkdir -p "$B/src/$1"
  git archive "$2" | tar -x -C "$B/src/$1"
  # A separate target directory per tree, so cargo never reuses the other build.
  (cd "$B/src/$1" && CARGO_TARGET_DIR="$B/src/target-$1" cargo build --release -p vms-daemon)
  cp "$B/src/target-$1/release/vms-daemon" "$B/bin/vms-daemon-$1"
}
build main "$MAIN_REV"
build pr "$(git merge-tree --write-tree "$MAIN_REV" "$PR_REV")"

GO2RTC_SHA256=20b46c6910734cb05ecefb234066f36868ff19b42ba1418a7a32e13a3e035712
curl -fsSL -o "$B/bin/go2rtc" https://github.com/AlexxIT/go2rtc/releases/download/v1.9.15/go2rtc_linux_amd64
echo "$GO2RTC_SHA256  $B/bin/go2rtc" | sha256sum -c -
chmod +x "$B/bin/go2rtc"
