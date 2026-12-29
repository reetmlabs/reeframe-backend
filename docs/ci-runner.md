# CI

The jobs of `.github/workflows/ci.yml` (fmt, clippy and the license check,
and the tests) and of `.github/workflows/release.yml` run on GitHub-hosted
runners only: `ubuntu-24.04`, and Debian 12 containers on it for the release
build and the package tests.

## The reeflow SDK

vms-media links the public reeflow SDK release (libreeflow and the LGPL
FFmpeg libraries beside it), through the `reeflow` and `reeflow-sys` crates
from reetmlabs/reeframe-reeflow-sdk, pinned to a commit in `Cargo.toml`. The
jobs run `dist/sdk/fetch-sdk.sh`, which downloads the release archive with
its `SHA256SUMS` and minisign signature into `.reeflow-sdk` (cached by the
script's hash) and checks the archive against the hash the script pins.
`.cargo/config.toml` points `REEFLOW_SDK_ARCHIVE` at it, and reeflow-sys
checks the signature with the release key and the archive against
`SHA256SUMS` before it links it. No credentials are needed.

The SDK needs `libdrm.so.2` (the `libdrm2` package) at run time, and `xz`
to unpack it. Binaries and tests carry an rpath to the SDK's `lib/`, so they
need no `LD_LIBRARY_PATH`. Locally:

```sh
dist/sdk/fetch-sdk.sh
cargo test --workspace --all-targets
```

H.264 encoding tests run only with an H.264 encoder: a GPU one (VA-API or
NVENC), or Cisco's OpenH264 at `REEFLOW_OPENH264` (`dist/fetch-openh264.sh
<path>` downloads it). Without one they are skipped. GitHub's runners have
no GPU.

## Tools

- Rust through `dtolnay/rust-toolchain`, with rustfmt and clippy; the
  version comes from `rust-toolchain.toml`.
- cargo-deny, at the version `CARGO_DENY_VERSION` in `ci.yml` and
  `advisories.yml` pins. The daily advisories workflow needs network access
  to the RustSec advisory database on github.com.
- Neither the daemon nor the tests use GStreamer: the tests loop MP4
  fixtures over RTSP with the SDK's test camera.
