# syntax=docker/dockerfile:1
#
# Multi-stage build for vms-daemon and the reeflow SDK libraries it links.
#
# cargo-chef is used for workspace-aware dependency caching: the compiled
# dependency layer is only invalidated when Cargo.lock or a Cargo.toml
# changes, not on every source edit.

# ── Stage 1: the reeflow SDK ─────────────────────────────────────────────────
# The release archive, checked against the hash fetch-sdk.sh pins, and its
# libraries with their licenses collected by dist/sdk/package.sh.
FROM debian:bookworm AS sdk

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl xz-utils \
    && rm -rf /var/lib/apt/lists/*

COPY dist/sdk/ /sdk-scripts/
RUN /sdk-scripts/fetch-sdk.sh /sdk \
    && /sdk-scripts/package.sh /sdk/reeflow-sdk-*-x86_64-unknown-linux-gnu.tar.xz /out

# ── Stage 2: chef base ────────────────────────────────────────────────────────
# Rust toolchain + cargo-chef, shared by the planner and builder stages so apt
# installs are cached once.
FROM rust:1-bookworm AS chef

RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config \
        libssl-dev \
    && rm -rf /var/lib/apt/lists/*

RUN cargo install cargo-chef --locked

WORKDIR /build

# ── Stage 3: planner ──────────────────────────────────────────────────────────
# Computes the dependency recipe for the workspace.
# Runs fast; nothing is compiled here.
FROM chef AS planner

COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ── Stage 4: builder ──────────────────────────────────────────────────────────
FROM chef AS builder

# reeflow-sys checks the archive's signature and SHA256SUMS before it links
# it, and the binary finds the libraries at run time in
# /usr/lib/reeframe/reeflow. The version is the one fetch-sdk.sh pins.
ARG REEFLOW_SDK_VERSION=0.7.4
COPY --from=sdk /sdk /sdk
ENV REEFLOW_SDK_ARCHIVE=/sdk/reeflow-sdk-${REEFLOW_SDK_VERSION}-x86_64-unknown-linux-gnu.tar.xz \
    REEFRAME_REEFLOW_RPATH=/usr/lib/reeframe/reeflow

# Cook workspace dependencies first.
# This layer is only re-run when recipe.json changes (i.e. Cargo.lock /
# Cargo.toml changed). Source-only edits skip straight to the next RUN.
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --bin vms-daemon --recipe-path recipe.json

# Build the real binary.
COPY . .
RUN cargo build --release --locked --bin vms-daemon

# ── Stage 5: runtime ──────────────────────────────────────────────────────────
# Ubuntu 24.04, since the reeflow SDK 0.7.4 libraries need glibc 2.38 and
# Debian 12 has 2.36. The binary is built on Debian 12 and runs on either.
FROM ubuntu:24.04 AS runtime

RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        # TLS + CA trust store (RTSPS, outbound HTTPS transports)
        libssl3t64 \
        ca-certificates \
        zlib1g \
        # The reeflow SDK, and libva beside it, need libdrm
        libdrm2 \
        # SQLite shared library (sqlx-sqlite may bundle its own; kept as fallback)
        libsqlite3-0 \
        # The HEALTHCHECK below, and fetch-openh264
        curl \
        bzip2 \
        # Time zone data (public domain), so TZ or a mounted /etc/localtime sets the zone
        tzdata \
    && rm -rf /var/lib/apt/lists/*

# The reeflow SDK libraries (with its LGPL FFmpeg) and their licenses. The
# image contains no GPL library and no OpenH264: run
#   docker exec <container> /usr/lib/reeframe/fetch-openh264
# to download Cisco's OpenH264 into the data volume and turn on H.264 encoding.
COPY --from=sdk /out/root/ /
COPY dist/fetch-openh264.sh /usr/lib/reeframe/fetch-openh264

# Non-root service account
RUN groupadd --system reeframe \
    && useradd --system --gid reeframe --no-create-home --shell /usr/sbin/nologin reeframe

# Persistent data directory (recordings, SQLite DB, OpenH264)
RUN mkdir -p /var/lib/reeframe/recordings /var/lib/reeframe/openh264 \
    && chown -R reeframe:reeframe /var/lib/reeframe

COPY --from=builder /build/target/release/vms-daemon /usr/local/bin/vms-daemon
COPY LICENSE NOTICE /usr/share/doc/reeframe-backend/

USER reeframe
# Relative paths (the generated API certificate, the site identity) live in the data volume.
WORKDIR /var/lib/reeframe

# Default runtime configuration. All values can be overridden through environment
# variables or a mounted config file at /etc/reeframe/config.toml.
ENV VMS_DATABASE__URL="sqlite:///var/lib/reeframe/reeframe.db?mode=rwc" \
    VMS_MEDIA__RECORDING_DIR="/var/lib/reeframe/recordings" \
    VMS_API__BIND="0.0.0.0:8080" \
    VMS_DATA_DIR="/var/lib/reeframe" \
    VMS_RTSP__BIND="0.0.0.0:8554"

# /var/lib/reeframe holds the SQLite database, the recordings and OpenH264.
# Mount a named volume here so data survives container restarts.
VOLUME ["/var/lib/reeframe"]

# 8080: REST API (HTTPS). 8554: RTSP restream for live view. 8556/udp: WebRTC media.
EXPOSE 8080 8554 8556/udp

ENTRYPOINT ["/usr/local/bin/vms-daemon"]

# Docker / container orchestrators poll this to determine whether the daemon
# is alive and serving traffic.  start_period gives the process time to run
# migrations and bind the socket before the first check fires.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsk https://localhost:8080/health || curl -fs http://localhost:8080/health || exit 1
