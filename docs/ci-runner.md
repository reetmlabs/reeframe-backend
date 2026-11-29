# CI runner requirements

The `lint` and `test` jobs of `.github/workflows/ci.yml` run on GitHub-hosted
`ubuntu-24.04` runners by default. When the organization variable
`CI_SELF_HOSTED` is `true`, pushes to main and pull requests from branches in
this repo run them on a self-hosted runner with the labels `self-hosted`,
`linux`, `x64` and `wsl` instead. Pull requests from forks always run on
GitHub-hosted runners.

## Turning the self-hosted runner on and off

In the organization settings, open Secrets and variables > Actions > Variables
and set `CI_SELF_HOSTED`:

- `true`: use the self-hosted runner. Register it and bring it online first,
  or lint and test stay queued.
- `false` (or delete the variable): use GitHub-hosted runners.

The change applies to workflow runs started after it.

The runner user has no sudo, so CI skips every setup step that needs root on
the self-hosted runner. The runner image must already contain everything below.
When the workflow changes one of these, update this file in the same pull
request.

## Operating system

Ubuntu 24.04 (x86_64).

## Apt packages

```sh
apt-get update
apt-get install -y --no-install-recommends \
  git curl ca-certificates xz-utils build-essential \
  pkg-config \
  libgstreamer1.0-dev \
  libgstreamer-plugins-base1.0-dev \
  libgstreamer-plugins-bad1.0-dev \
  libgstrtspserver-1.0-dev \
  gstreamer1.0-plugins-good \
  gstreamer1.0-x \
  gstreamer1.0-plugins-bad \
  gstreamer1.0-libav \
  gstreamer1.0-nice \
  gstreamer1.0-tools
```

The first line (git, curl, a C toolchain) is what a GitHub-hosted image has by
default; the rest matches the workflow.

## LGPL FFmpeg and gst-libav 1.24.2

The tests decode with the same LGPL FFmpeg and gst-libav 1.24.2 the Ubuntu
package ships, and GStreamer loads only those and the system plugins that link
no GPL library, as the service does. Ubuntu's own gst-libav is 1.24.1, which
leaks memory per decoded frame, and links the distro FFmpeg with x264 and x265.
Build it with the script the packages and the GitHub-hosted jobs use, which
checks the tarballs' SHA-256 and installs its own build dependencies, as root
from a checkout:

```sh
dist/libav/build.sh ubuntu24.04 /opt/reeframe-libav
```

Rebuild it whenever `dist/libav/build.sh` changes. The test job copies it,
builds the plugin folder next to it with `dist/libav/plugin-dir.sh` and points
`GST_PLUGIN_SYSTEM_PATH_1_0` there, so the system gst-libav can stay installed
as it is. The job fails with an error pointing here unless `gst-inspect-1.0
libav` then reports version 1.24.2 from that folder. To check by hand as the
runner user:

```sh
cp -a /opt/reeframe-libav/root/usr/lib/reeframe /tmp/reeframe
dist/libav/plugin-dir.sh /tmp/reeframe
GST_PLUGIN_SYSTEM_PATH_1_0=/tmp/reeframe/plugins GST_REGISTRY_1_0=/tmp/registry.bin \
  gst-inspect-1.0 libav | grep -E 'Filename|Version'
```

## Rust

Install rustup for the runner user (no root needed). CI calls
`dtolnay/rust-toolchain@stable` on every run, which updates to the latest
stable toolchain through rustup, with these components:

- rustfmt
- clippy

## cargo-deny

cargo-deny 0.22.2, on the runner user's `PATH`. The version is pinned as
`CARGO_DENY_VERSION` at the top of `ci.yml`; keep the two the same.
CI runs `Swatinem/rust-cache` with `cache-bin: "false"`, so it leaves
`~/.cargo/bin` alone and does not remove binaries installed there.

```sh
cargo install --locked cargo-deny --version 0.22.2
```

## Other

- Network access to github.com, crates.io, static.rust-lang.org and the GitHub
  Actions cache service (used by `Swatinem/rust-cache`).
- Docker is not needed.
