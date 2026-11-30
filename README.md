# Reeframe Backend

A lightweight, self-hosted video management system (VMS) backend in Rust. It records and restreams IP cameras, and runs your own automation on what they see, without per-camera licensing.

[![CI](https://github.com/reetmlabs/reeframe-backend/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/reetmlabs/reeframe-backend/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-linux%20%7C%20amd64%20%C2%B7%20arm64-lightgrey.svg)](#platforms)
[![Rust](https://img.shields.io/badge/rust-stable-orange.svg)](https://www.rust-lang.org)
[![Status](https://img.shields.io/badge/status-pre--1.0-yellow.svg)](#status)

This is the backend of Reeframe. The web UI and the optional multi-site Coordinator are separate projects.

## Why Reeframe

- It's one Rust daemon with no Python, Node or GPU dependencies, built for amd64 and arm64.
- Recording and live view copy the camera's stream without decoding it. The sub stream, motion detection, thumbnails and pre-event buffers only start when a camera setting or an automation pipeline asks for them.
- Each camera is opened once. Recording, the RTSP restream, pre-event clips, snapshots and analytics all share its main and sub streams.
- Automation is built in. A pipeline like "on motion, cut a clip starting 10 s before the event and send it to Telegram" needs no glue code.
- Events come in from Home Assistant, MQTT and webhooks, among others, and results go out to S3, SFTP, email, Slack, Telegram or a webhook.
- Recording survives trouble: cameras that drop or stop sending data reconnect with backoff and a circuit breaker, unfinished chunks are repaired after a crash, and recordings resume after a restart.
- It's Apache-2.0, with no per-camera or per-channel fees.

### Resource usage

Measured on an Intel i7-10750H with cameras streaming 1080p H.264 at 4 Mbps plus a 360p sub stream. Live view is one viewer per camera on the sub restream. CPU is the share of one core; memory is the daemon's resident size.

| Mode | 1 camera | Each extra camera |
|---|---|---|
| Idle, no cameras | 35 MB, 0% | |
| Recording | 44 MB, 1.9% | +3.4 MB, +1.9% |
| Live view | 34 MB, 1.0% | +3.7 MB, +1.1% |
| Live view and recording | 42 MB, 2.1% | +5.8 MB, +2.8% |
| + thumbnails | 112 MB, 2.1% | +12.5 MB, +2.7% |
| + motion detection | 146 MB, 3.2% | +17 MB, +5.4% |

Enabling thumbnails or motion detection loads the video decoders once, which is most of the jump for the first camera. The test streams are video noise, the hardest content to decode, so motion detection usually costs less on real footage. [docs/benchmark.md](docs/benchmark.md) describes the setup and has the scripts to reproduce it.

The release binary is 32 MB and links GStreamer from the system.

## Pipelines

A pipeline is a small graph. A trigger starts it, actions do the work, conditions and forks branch it, and transports deliver the result.

```mermaid
flowchart LR
    T["Trigger<br/>motion on Front door"] --> C{"Condition<br/>night only"}
    C -->|true| A["extract_clip<br/>10 s before, 20 s after"]
    A --> W["watermark"]
    W --> F(("fork"))
    F --> S3["S3"]
    F --> TG["Telegram"]
```

Triggers can be a schedule (cron or interval), an event from a camera or an external source, a system signal such as a camera disconnecting or a recording starting, a manual run, or a CPU, RAM or disk threshold.

The actions are `extract_clip`, `snapshot`, `start_recording`, `stop_recording`, `transcode`, `watermark`, `merge_clips`, `compress`, `encrypt`, `render_notification` and `delay`. `transcode`, `watermark` and `merge_clips` encode H.264 with OpenH264, and VP9 or AV1 on request; see [docs/video-encoding.md](docs/video-encoding.md). Results can go to local disk, S3, SFTP, an SMB share mounted on the host, email, Slack, Telegram or a webhook.

Pipelines reload without a restart, and each camera only runs what its enabled pipelines need.

## Integrations

- Home Assistant events trigger Reeframe pipelines over the HA WebSocket API, and Reeframe calls back into HA automations through webhooks.
- n8n and similar workflow tools work in both directions. They start pipelines through inbound webhooks (`POST /webhooks/{id}`) or the REST API, and receive results through the webhook transport.
- MQTT, API polling and file watchers can also feed events in.
- An MCP server, so AI assistants can query cameras, recordings and events, is planned ([#14](https://github.com/reetmlabs/reeframe-backend/issues/14)).

## Features

- RTSP cameras with main and sub streams, ONVIF discovery, and credentials encrypted at rest (AES-256-GCM)
- Chunked MP4 recording with retention by age and by disk usage, and daily coverage summaries per camera time zone
- Built-in RTSP restream for live view, serving the sub stream by default
- In-memory pre-event buffer for clips that start before the event
- Optional motion, scene-change and tamper detection on keyframes, or on every frame for faster reaction ([docs/configuration.md](docs/configuration.md#motion-detection-mode)), and optional scrub-preview thumbnails
- Playback and export over HTTP
- Local users with JWT and API keys, or tokens issued by the Reeframe Coordinator
- SQLite by default, MySQL and PostgreSQL supported, with migrations applied on startup
- Prometheus metrics and OpenTelemetry (OTLP) tracing, plus `/health` and `/health/ready` probes

## Quick start

With Docker Compose, building the image from source:

```bash
git clone https://github.com/reetmlabs/reeframe-backend.git
cd reeframe-backend
export VMS_ENCRYPTION_KEY=$(openssl rand -base64 32)
export VMS_AUTH__JWT_SECRET=$(openssl rand -base64 32)
docker compose up -d --build
```

Keep both keys. The encryption key protects stored camera credentials, and changing it makes them unreadable.

The API listens on `:8080` and the RTSP restream on `:8554`. Create the first admin, then log in:

```bash
curl -X POST localhost:8080/auth/setup -H 'content-type: application/json' \
  -d '{"username":"admin","password":"change-me-please"}'
TOKEN=$(curl -s -X POST localhost:8080/auth/login -H 'content-type: application/json' \
  -d '{"username":"admin","password":"change-me-please"}' | jq -r .access_token)
```

Add a camera, record it, and get a live view URL:

```bash
CAM=$(curl -s -X POST localhost:8080/cameras -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"name":"Front door","rtsp_url":"rtsp://192.168.1.10/stream1","sub_rtsp_url":"rtsp://192.168.1.10/stream2","username":"admin","password":"camera-password"}' \
  | jq -r .id)
curl -X POST localhost:8080/cameras/$CAM/recording/start -H "authorization: Bearer $TOKEN"
curl -X POST localhost:8080/cameras/$CAM/restream/start -H "authorization: Bearer $TOKEN"
# {"quality":"sub","restream_url":"rtsp://<host>:8554/<camera>/sub"}
```

In Docker, set `VMS_RTSP__PUBLIC_HOST` to the Docker host's address so `restream_url` is playable from another machine. Otherwise it contains the container's address.

For scripts and other services, mint a long-lived API key with `vms-daemon token generate`.

To connect the backend to a Reeframe Coordinator, create an enrollment code for its site there, then run `sudo -u reeframe vms-daemon enroll --coordinator https://coordinator.example.com --code <code>` on the host (in Docker: `docker exec <container> vms-daemon enroll ...`). It writes the site identity to `site_identity.json` in the working directory and prints the settings that are still needed.

## Installing a package

Each release has a `.deb` for Debian 12 and one for Ubuntu 24.04 (amd64), a `.deb` for Debian 12 on arm64, `.tar.gz` archives, and `SHA256SUMS` covering all of them. The service reads its secrets from `/etc/reeframe/env`, so write that file first:

```bash
sudo install -d -m 0755 /etc/reeframe
sudo sh -c 'umask 077; { echo VMS_ENCRYPTION_KEY=$(openssl rand -base64 32); echo VMS_AUTH__JWT_SECRET=$(openssl rand -base64 32); } > /etc/reeframe/env'
sudo apt install ./reeframe-backend_0.3.0_ubuntu24.04_amd64.deb   # or _debian12_amd64.deb
```

The package installs `/usr/bin/vms-daemon` and `/usr/lib/systemd/system/reeframe.service`, creates the `reeframe` user and `/var/lib/reeframe`, starts the service, and keeps an existing `/etc/reeframe/env` as it is. If the secrets are missing it installs anyway, skips the start and says what to set. Then create the first admin with `POST /auth/setup` as shown above.

The `.tar.gz` archives are for manual installs. Their `README.txt` puts the binary in `/usr/local/bin` and the unit in `/etc/systemd/system`, and the unit in the archive runs the binary from there.

Both packages decode video with their own FFmpeg 6.1, built under the LGPL 2.1 or later without GPL or nonfree parts and with only the H.264, H.265, MJPEG, AAC and G.711 decoders, in `/usr/lib/reeframe/ffmpeg`, and gst-libav built against it in `/usr/lib/reeframe/gstreamer-1.0` (1.22.12 on Debian 12, 1.24.2 on Ubuntu 24.04). The license, the build options and how to rebuild it are in `/usr/share/doc/reeframe-backend/ffmpeg`, and each release has the exact source tarballs.

The service loads GStreamer plugins only from `/usr/lib/reeframe/plugins`, which the package rebuilds whenever system plugins are installed or removed. It has the bundled gst-libav and every system plugin except the system gst-libav and the plugins that link a GPL library or another FFmpeg. gstreamer1.0-plugins-bad, which the package needs for parsing, OpenH264 and WebRTC, still installs GPL libraries on the system for some of its plugins (x265, dtsdec, faad, fluidsynthmidi, ladspa, mpeg2enc, mplex, resindvd, and chromaprint on Debian 12, which brings in the distro FFmpeg with x264 and x265). The service does not load those plugins or libraries, and the distro gstreamer1.0-libav can stay installed. To run `vms-daemon` or `gst-inspect-1.0` by hand with the same plugins, set the variable the unit sets:

```bash
GST_PLUGIN_SYSTEM_PATH_1_0=/usr/lib/reeframe/plugins gst-inspect-1.0 libav | grep -E 'Filename|Version'
```

A Docker image on GHCR is published from 0.4.0 on, once it is built against an FFmpeg without GPL libraries. Until then, run the backend in Docker by building it from source with `docker compose up -d --build` as in [Quick start](#quick-start).

## Building from source

Requires stable Rust and GStreamer 1.20 or newer, with gst-libav 1.24.2 or newer if your GStreamer is 1.24 (see below). On Debian or Ubuntu:

```bash
sudo apt install pkg-config libssl-dev \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  libgstreamer-plugins-bad1.0-dev libgstrtspserver-1.0-dev \
  gstreamer1.0-plugins-good gstreamer1.0-plugins-bad \
  gstreamer1.0-libav gstreamer1.0-nice

cargo build --release
VMS_ENCRYPTION_KEY=... VMS_AUTH__JWT_SECRET=... ./target/release/vms-daemon
```

### gst-libav 1.24.2 or newer

gst-libav 1.24.0 and 1.24.1 leak memory on every decoded video frame, so the daemon refuses to start with them. Debian bookworm (1.22) is fine. Ubuntu 24.04 ships 1.24.1 with GStreamer core 1.24.2. To decode with the same LGPL FFmpeg and gst-libav as the packages, build them with the script the packages use, which checks the source checksums and installs its own build dependencies, and point GStreamer at a plugin folder next to them:

```bash
sudo dist/libav/build.sh ubuntu24.04 /opt/reeframe-libav   # or debian12
sudo dist/libav/plugin-dir.sh /opt/reeframe-libav/root/usr/lib/reeframe
export GST_PLUGIN_SYSTEM_PATH_1_0=/opt/reeframe-libav/root/usr/lib/reeframe/plugins
gst-inspect-1.0 libav | grep -E 'Filename|Version'   # 1.24.2 from that folder
```

Run `plugin-dir.sh` again after installing or removing GStreamer plugins.

## Configuration

Settings come from `/etc/reeframe/config.toml`, then `./reeframe.toml`, then environment variables prefixed `VMS_` (`__` separates sections), with later sources winning. Two keys are required:

| Variable | |
|---|---|
| `VMS_ENCRYPTION_KEY` | Base64, 32 bytes. Encrypts camera credentials at rest. |
| `VMS_AUTH__JWT_SECRET` | Base64, 32 bytes. Signs login tokens. |

Everything else has a default: the database (SQLite unless you point it at MySQL or PostgreSQL), recording directory, retention, ports and per-camera options. [docs/configuration.md](docs/configuration.md) lists every setting.

## Security

The defaults assume a trusted local network. The API is plain HTTP, and the RTSP restream on port 8554 has no authentication, so anyone who can reach it and knows a camera's ID can watch that camera. To use Reeframe from outside your network, put the API behind a TLS reverse proxy or a VPN, and keep port 8554 local. [SECURITY.md](SECURITY.md) has the full list and explains how to report a vulnerability.

## Architecture

| Crate | Role |
|---|---|
| `vms-daemon` | The binary: configuration, startup, token CLI |
| `vms-api` | REST API (Salvo) and authentication |
| `vms-engine` | Pipeline executor, trigger evaluation, resource manager, monitoring |
| `vms-media` | GStreamer pipelines: ingest, recording, restream, pre-event buffer, analytics, export |
| `vms-actions` | Pipeline action handlers |
| `vms-transports` | Delivery adapters |
| `vms-sources` | External event sources |
| `vms-db` | Database entities, migrations and repositories (SeaORM) |
| `vms-core` | Shared types |

## Platforms

Linux on amd64 and arm64, as a `.deb` package or a plain binary, or in Docker built from source (a published image follows in 0.4.0). Windows support is in progress.

## Status

Reeframe is pre-1.0, so the API and configuration can still change between releases.

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE). If you redistribute Reeframe or build on it, keep the [NOTICE](NOTICE) file with it, as the license requires.
