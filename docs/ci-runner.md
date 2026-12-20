# CI runner requirements

The jobs of `.github/workflows/ci.yml` run on GitHub-hosted
`ubuntu-24.04` runners by default. When the organization variable
`CI_SELF_HOSTED` is `true`, pushes to main and pull requests from branches in
this repo run them on a self-hosted runner with the labels `self-hosted`,
`linux`, `x64` and `vps` instead. Pull requests from forks always run on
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
  pkg-config libssl-dev libdrm2
```

The first line (git, curl, xz to unpack the SDK, a C toolchain) is what a
GitHub-hosted image has by default. pkg-config and libssl-dev are for the
SFTP and HTTPS transports, and libdrm2 is what the reeflow SDK loads
(below). Neither the daemon nor the tests use GStreamer: the tests loop MP4
fixtures over RTSP with the SDK's test camera.

## The reeflow SDK

vms-media links the public reeflow SDK release (libreeflow and the LGPL
FFmpeg libraries beside it), through the `reeflow` and `reeflow-sys` crates
from reetmlabs/reeframe-reeflow-sdk, pinned to a commit in `Cargo.toml`. Both
jobs run `dist/sdk/fetch-sdk.sh`, which downloads the release archive with
its `SHA256SUMS` and minisign signature into `.reeflow-sdk` (cached by the
script's hash) and checks the archive against the hash the script pins.
`.cargo/config.toml` points `REEFLOW_SDK_ARCHIVE` at it, and reeflow-sys
checks the signature with the release key and the archive against
`SHA256SUMS` before it links it. No credentials are needed.

The SDK needs `libdrm.so.2` (the `libdrm2` package) at run time. Binaries
and tests carry an rpath to the SDK's `lib/`, so they need no
`LD_LIBRARY_PATH`. Locally:

```sh
dist/sdk/fetch-sdk.sh
cargo test --workspace --all-targets
```

H.264 encoding tests run only with Cisco's OpenH264 at `REEFLOW_OPENH264`
(`dist/fetch-openh264.sh <path>` downloads it); without it they are skipped.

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
