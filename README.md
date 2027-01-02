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

The release binary links the reeflow SDK library, with its LGPL FFmpeg, which the packages install in `/usr/lib/reeframe/reeflow`.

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

The actions are `extract_clip`, `snapshot`, `start_recording`, `stop_recording`, `transcode`, `watermark`, `merge_clips`, `compress`, `encrypt`, `render_notification` and `delay`. `transcode`, `watermark` and `merge_clips` encode H.264 on a GPU (VA-API or NVENC) or with OpenH264, or AV1 on request, to MP4; see [docs/video-encoding.md](docs/video-encoding.md). Results can go to local disk, S3, SFTP, an SMB share mounted on the host, email, Slack, Telegram or a webhook.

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
- WebRTC live view, playback and talk-back on the LAN: apps open sessions with `POST /live/sessions` and pick cameras over a DataChannel ([docs/openapi.yaml](docs/openapi.yaml) has the protocol)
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
docker compose exec vms /usr/lib/reeframe/fetch-openh264   # optional, for H.264 encoding
```

Keep both keys. The encryption key protects stored camera credentials, and changing it makes them unreadable.

The API serves HTTPS on `:8080` and the RTSP restream listens on `:8554`. Unless you configure a certificate, the backend makes a self-signed one on its first start and logs its SHA-256 fingerprint; `docker compose exec vms vms-daemon fingerprint` prints it again. Compare it with what your client shows before trusting the connection. The examples below use `curl -k`, which skips that check, so only run them on the backend's own machine.

On a fresh install the backend also makes a one-time setup token, which creating the first admin needs. It is in the `setup-token` file in the data directory until the admin exists, and the backend prints where that file is. Create the first admin, then log in:

```bash
SETUP_TOKEN=$(docker compose exec vms cat setup-token)
curl -k -X POST https://localhost:8080/auth/setup -H 'content-type: application/json' \
  -d '{"username":"admin","password":"change-me-please","setup_token":"'"$SETUP_TOKEN"'"}'
TOKEN=$(curl -ks -X POST https://localhost:8080/auth/login -H 'content-type: application/json' \
  -d '{"username":"admin","password":"change-me-please"}' | jq -r .access_token)
```

Add a camera, record it, and get a live view URL:

```bash
CAM=$(curl -ks -X POST https://localhost:8080/cameras -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"name":"Front door","rtsp_url":"rtsp://192.168.1.10/stream1","sub_rtsp_url":"rtsp://192.168.1.10/stream2","username":"admin","password":"camera-password"}' \
  | jq -r .id)
curl -k -X POST https://localhost:8080/cameras/$CAM/recording/start -H "authorization: Bearer $TOKEN"
curl -k -X POST https://localhost:8080/cameras/$CAM/restream/start -H "authorization: Bearer $TOKEN"
# {"quality":"sub","restream_url":"rtsp://<host>:8554/<camera>/sub"}
```

The restream takes viewers from the local network only and asks for the site's restream credentials. The URL never carries them; fetch them with `curl -k https://localhost:8080/restream/credentials -H "authorization: Bearer $TOKEN"` (`{"username":"restream","password":"..."}`) and play `rtsp://restream:<password>@<host>:8554/<camera>/sub`.

The restream takes Digest logins with `qop=auth`, which FFmpeg, VLC and the Reeframe desktop app send. GStreamer's `rtspsrc`, and apps that play RTSP through it, send Digest without `qop` (RFC 2069) and get 401. To let them in, set `rtsp.allow_digest_rfc2069 = true` ([docs/configuration.md](docs/configuration.md)). It's off by default because such a login can be replayed while its nonce is valid. With `rtsp.tls` on, an eavesdropper can't see the login to replay it.

For a quick live start, set the camera's sub stream to a keyframe every 1 s ([docs/configuration.md](docs/configuration.md#camera-settings-for-live-view)).

In Docker, set `VMS_RTSP__PUBLIC_HOST` to the Docker host's address so `restream_url` is playable from another machine. Otherwise it contains the container's address.

The container runs in UTC unless you set its time zone, either with `TZ` (`-e TZ=Europe/Berlin`, or `TZ: Europe/Berlin` under `environment` in `docker-compose.yml`) or by mounting the host's zone read-only (`-v /etc/localtime:/etc/localtime:ro`). `GET /system/health` reports it as `timezone`. Cameras without their own time zone count their recording days in it unless `recordings.timezone` is set.

For scripts and other services, mint a long-lived API key with `vms-daemon token generate`.

To connect the backend to a Reeframe Coordinator, create an enrollment code for its site there, then run `sudo -u reeframe vms-daemon enroll --coordinator https://coordinator.example.com --code <code>` on the host (in Docker: `docker exec <container> vms-daemon enroll ...`). It writes the site identity to `site_identity.json` in the working directory and prints the settings that are still needed.

## Installing a package

Supported systems: Ubuntu 24.04 natively, and Debian 12 through the Docker image (`install.sh --docker` from the Reeframe installer, from 0.4.0). Each release has a `.deb` for Ubuntu 24.04 (amd64), a `.tar.gz` archive, and `SHA256SUMS` covering them. Both need glibc 2.38 or newer, which the reeflow SDK libraries require; Debian 12 has glibc 2.36, so it runs the backend in the Docker image, which is based on Ubuntu 24.04. The service reads its secrets from `/etc/reeframe/env`, so write that file first:

```bash
sudo install -d -m 0755 /etc/reeframe
sudo sh -c 'umask 077; { echo VMS_ENCRYPTION_KEY=$(openssl rand -base64 32); echo VMS_AUTH__JWT_SECRET=$(openssl rand -base64 32); } > /etc/reeframe/env'
sudo apt install ./reeframe-backend_0.4.6_ubuntu24.04_amd64.deb
```

The package installs `/usr/bin/vms-daemon` and `/usr/lib/systemd/system/reeframe.service`, creates the `reeframe` user and `/var/lib/reeframe`, starts the service, and keeps an existing `/etc/reeframe/env` as it is. If the secrets are missing it installs anyway, skips the start and says what to set. Then create the first admin with `POST /auth/setup` as shown above.

The `.tar.gz` archives are for manual installs. Their `README.txt` puts the binary in `/usr/local/bin` and the unit in `/etc/systemd/system`, and the unit in the archive runs the binary from there.

Both packages run cameras on the reeflow SDK, which decodes and encodes video with its own FFmpeg, built under the LGPL 2.1 or later without GPL or nonfree parts, with Opus, SVT-AV1 (AV1 encoding) and libva (H.264 encoding on Intel and AMD GPUs), in `/usr/lib/reeframe/reeflow`. The licenses and notices are in `/usr/share/doc/reeframe-backend/reeflow`, and each release has the sources of the LGPL libraries as built. The packages need no GStreamer, and are built for amd64 only, like the SDK. The Docker image is based on Ubuntu 24.04 for the same glibc reason.

H.264 encoding (`transcode`, and `watermark` and `merge_clips` when available) runs on the GPU when one has an H.264 encoder: VA-API through the host's libva driver (such as `intel-media-va-driver` or `mesa-va-drivers`), then NVENC with NVIDIA's driver 530.41 or newer. Otherwise it uses Cisco's OpenH264, which Reeframe never ships: the `.deb` downloads it from Cisco while installing, with `/usr/lib/reeframe/fetch-openh264`, which checks Cisco's published SHA-256. Run that script again any time; without a GPU encoder or OpenH264, `watermark` and `merge_clips` write AV1. OpenH264 Video Codec provided by Cisco Systems, Inc.

From 0.4.1 on, each release publishes a Docker image on GHCR for amd64: `docker pull ghcr.io/reetmlabs/reeframe-backend:0.4.6` (or `:latest`). It is the image `docker compose up -d --build` builds in [Quick start](#quick-start), with the same environment, volumes and ports.

## Building from source

Requires stable Rust on Linux x86_64 with glibc 2.38 or newer to run (such as Ubuntu 24.04), and the reeflow SDK release, which `dist/sdk/fetch-sdk.sh` downloads into `.reeflow-sdk` and checks against the hash it pins. The build checks the SDK's minisign signature and checksum again before it links it. On Debian or Ubuntu:

```bash
sudo apt install pkg-config libssl-dev xz-utils libdrm2
dist/sdk/fetch-sdk.sh
cargo build --release
VMS_ENCRYPTION_KEY=... VMS_AUTH__JWT_SECRET=... ./target/release/vms-daemon
```

The binary finds libreeflow, and the FFmpeg beside it, through an rpath to the SDK's `lib/`. Package builds set `REEFRAME_REEFLOW_RPATH=/usr/lib/reeframe/reeflow` instead.

## Configuration

Settings come from `/etc/reeframe/config.toml`, then `./reeframe.toml`, then environment variables prefixed `VMS_` (`__` separates sections), with later sources winning. One key is required:

| Variable | |
|---|---|
| `VMS_ENCRYPTION_KEY` | Base64, 32 bytes. Encrypts camera credentials at rest. |

`VMS_AUTH__JWT_SECRET` (at least 32 bytes) signs login tokens. It is optional: without it the backend generates one into `jwt-secret` in its data directory.

Everything else has a default: the database (SQLite unless you point it at MySQL or PostgreSQL), recording directory, retention, ports and per-camera options. [docs/configuration.md](docs/configuration.md) lists every setting.

## Users and roles

`POST /auth/setup` creates the first Admin. Admins add users with `POST /users`, each with one of four fixed roles:

| Role | May |
|---|---|
| Admin | everything, including users and system settings |
| Auditor | read everything, including the activity log and system health; change nothing |
| Operator | live view, playback, export, acknowledge events, move PTZ cameras, run pipelines and read system health; no user or system administration |
| Viewer | live view and playback only |

Every endpoint checks the role and answers `403` when it isn't allowed. The activity log records who did what, when and from where (sign-ins, user, camera, recording, pipeline and settings changes, exports and more) for 90 days; Admins and Auditors read it with `GET /audit/events`. `GET /auth/me` lists the caller's permissions.

[docs/openapi.yaml](docs/openapi.yaml) describes the whole API: every endpoint with the permission it needs, its parameters, bodies and responses, the roles table, and the error shapes, including the `pro_required` error a Pro feature answers with on Community. It is generated from the code, and a test fails when it is out of date; after changing an endpoint, refresh it with `UPDATE_OPENAPI=1 cargo test -p vms-api --lib openapi`.

## Security

The API is served over HTTPS. Without a configured certificate, the daemon makes a self-signed one on first start and prints its SHA-256 fingerprint for clients to pin. Plain HTTP is only allowed on a loopback address, for a reverse proxy on the same machine. The RTSP restream on port 8554 needs the site's restream credentials and serves RTSPS with the API certificate on new installs. It only takes viewers from `rtsp.allowed_networks`: by default private, loopback, link-local and Tailscale (100.64.0.0/10) addresses. To use Reeframe from outside your network, use a VPN such as Tailscale, or put the API behind a TLS reverse proxy and keep port 8554 local. [SECURITY.md](SECURITY.md) has the full list and explains how to report a vulnerability.

## Architecture

| Crate | Role |
|---|---|
| `vms-daemon` | The binary: configuration, startup, token CLI |
| `vms-api` | REST API (Salvo) and authentication |
| `vms-engine` | Pipeline executor, trigger evaluation, resource manager, monitoring |
| `vms-media` | Cameras on the reeflow media engine: ingest, recording, restream, WebRTC, pre-event buffer, analytics, encoding, export |
| `vms-actions` | Pipeline action handlers |
| `vms-transports` | Delivery adapters |
| `vms-sources` | External event sources |
| `vms-db` | Database entities, migrations and repositories (SeaORM) |
| `vms-core` | Shared types |

## Platforms

Linux on amd64, as a `.deb` package, a plain binary or the published Docker image. arm64 follows once the reeflow SDK has an arm64 build. Windows support is in progress.

## Status

Reeframe is pre-1.0, so the API and configuration can still change between releases.

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE). If you redistribute Reeframe or build on it, keep the [NOTICE](NOTICE) file with it, as the license requires.
