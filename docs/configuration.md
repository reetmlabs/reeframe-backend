# Configuration

## Where settings come from

The daemon merges these sources in order. Later ones win.

1. Built-in defaults
2. `/etc/reeframe/config.toml`
3. `./reeframe.toml`, relative to the working directory
4. Environment variables starting with `VMS_`

A missing file is skipped. In environment variables, `__` separates a section from its key, so `[media] chunk_duration_secs` becomes `VMS_MEDIA__CHUNK_DURATION_SECS`.

```toml
# reeframe.toml
encryption_key = "…"

[auth]
jwt_secret = "…"

[media]
recording_dir = "/srv/reeframe/recordings"

[recordings]
retention_days = 14
timezone = "Europe/Berlin"
```

## Required

| Key | Environment variable | |
|---|---|---|
| `encryption_key` | `VMS_ENCRYPTION_KEY` | Base64, 32 bytes. Encrypts camera, source and destination credentials at rest (AES-256-GCM, a separate HKDF subkey per purpose) and is the `default` key of the `encrypt` action. To change it, see `encryption_key_previous`. |
| `encryption_key_previous` | `VMS_ENCRYPTION_KEY_PREVIOUS` | Keys used before, as a list of base64 strings (`'["<old key>"]'`). They still decrypt stored values. To rotate: set the new key, put the old one here, run `vms-daemon reencrypt`, then remove the old key. |

Generate it with `openssl rand -base64 32`.

`auth.jwt_secret` (`VMS_AUTH__JWT_SECRET`) signs access and refresh tokens and must be at least 32 bytes; a shorter one stops startup. When it is unset, the backend generates one into `jwt-secret` in `data_dir` (mode 600) and keeps it. A secret stored in the database by an older version moves to that file on the first start, and the database copy is deleted. `PATCH /system/settings` can set a new one (at least 32 bytes) for the next start; it goes to the same file and is refused while the config file or environment sets it. Changing it logs everyone out.

## All settings

| Key | Default | |
|---|---|---|
| `database.url` | `sqlite://./reeframe.db?mode=rwc` | SQLite, MySQL (`mysql://user:pass@host/db`) or PostgreSQL (`postgres://user:pass@host/db`). For SQLite, keep `?mode=rwc` so the file is created on first start. |
| `media.recording_dir` | `/var/lib/reeframe/recordings` | Where MP4 chunks and thumbnails are written. Chunks go in a `cam_<id>` folder per camera, exports in `exports`. |
| `media.chunk_duration_secs` | `300` | Length of each recording chunk |
| `media.thumbnail_interval_secs` | `30` | Spacing between thumbnails, for cameras that have them turned on |
| `media.openh264_path` | `/var/lib/reeframe/openh264/libopenh264.so` | Cisco's OpenH264 library, which turns on H.264 encoding. `/usr/lib/reeframe/fetch-openh264` downloads it there. `REEFLOW_OPENH264` wins when set. See [video-encoding.md](video-encoding.md). |
| `media.reeflow_worker_threads` | `1` | Threads of the reeflow media engine, which runs every camera, the restream and WebRTC, 1 to 64. Any other value stops startup. |
| `recordings.retention_days` | `30` | Delete recordings older than this. `0` keeps them. |
| `audit.retention_days` | `90` | Days the activity log keeps an entry, 1 to 90. Longer needs Reeframe Pro: the API answers `pro_required`, and a longer value in the config file is capped at 90 with a warning. Takes effect without a restart. |
| `events.camera_offline_after_secs` | `30` | Seconds a camera's stream stays down before the `camera_offline` event, so a short drop raises nothing. `camera_online` follows when it is back. |
| `events.disk_low_percent` | `5` | The `disk_low` event when the recording disk has less free space than this percentage, once per crossing; `disk_recovered` when it is 1 point over it again. The health endpoint reports `degraded` under it too. |
| `events.license_warning_days` | `14` | The `license_expiring` event this many days before a Pro license ends. Never on Community. |
| `recordings.retention_disk_threshold_percent` | `90` | Above this disk usage, delete the oldest recordings first. `0` turns it off. |
| `recordings.timezone` | empty | IANA time zone for daily coverage summaries, for cameras without their own. Empty means the server's time zone (`TZ`, else `/etc/localtime`, else `/etc/timezone`, else `UTC`), as `GET /system/health` reports it |
| `api.bind` | `0.0.0.0:8080` | REST API address |
| `api.tls` | `true` | Serve the API over HTTPS. `false` serves plain HTTP, which is allowed only on a loopback `api.bind` (for a reverse proxy on the same machine) unless `api.allow_insecure_http` is set; anything else stops startup. |
| `api.tls_cert_file`, `api.tls_key_file` | empty | PEM certificate chain and private key to serve. Set both or neither. When both are empty, the backend generates a self-signed certificate on its first start and keeps it in `tls/api.crt` and `tls/api.key` (mode 600) in `data_dir`. The daemon logs the leaf certificate's SHA-256 fingerprint at startup, and `vms-daemon fingerprint` prints it. Clients pin it. |
| `api.allow_insecure_http` | `false` | Allow `api.tls = false` on an address other than loopback. Logins and camera passwords then cross the network unencrypted. |
| `api.trusted_proxies` | empty | Reverse proxies in front of the API, as addresses or CIDR networks, for example `["127.0.0.1", "10.0.0.0/24"]` (`VMS_API__TRUSTED_PROXIES='["127.0.0.1"]'`). Only for requests from these, the client address in the activity log comes from `Forwarded` or `X-Forwarded-For`; anyone else's headers are ignored. RTSP has no such header, so the restream refuses viewers that connect through one of these addresses, since they may be relaying viewers from outside the LAN. That includes RTSP players running on the proxy's own machine: listing `127.0.0.1` refuses players on the backend's host. A bad entry stops startup. |
| `rtsp.bind` | `0.0.0.0:8554` | RTSP restream address |
| `rtsp.public_host` | unset | Host put in `restream_url`. Unset, a `0.0.0.0` bind advertises the machine's outbound IP, which in Docker is the container's address. Set it to the host's LAN address or name. |
| `rtsp.public_port` | unset | Port put in `restream_url`, when the published port differs from the bind port |
| `rtsp.tls` | unset | Serve the restream as RTSPS with the API certificate; `POST /cameras/{id}/restream/start` then returns `scheme: "rtsps"` and the certificate's `tls_fingerprint_sha256`, which viewers pin. Unset uses the install's default: RTSPS for an install first started on a version whose restream serves RTSPS, plain RTSP for an install from before (0.4.0 and older), which logs a warning at every start until this is set. `false` serves plain RTSP. |
| `rtsp.allowed_networks` | local networks | Addresses and CIDR networks that may connect to the restream port, for example `["192.168.1.0/24", "100.64.0.0/10"]` (`VMS_RTSP__ALLOWED_NETWORKS='["192.168.1.0/24"]'`). The default is `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `127.0.0.0/8`, `169.254.0.0/16`, `100.64.0.0/10` (Tailscale and carrier-grade NAT), `::1/128`, `fc00::/7` and `fe80::/10`. Viewers from anywhere else are refused and logged. An invalid entry stops startup. |
| `rtsp.allow_outside` | `false` | Let RTSPS viewers connect from any address, not only from `rtsp.allowed_networks`. Plain RTSP stays limited to those networks whatever this says. |
| `rtsp.allow_digest_rfc2069` | `false` | Also take restream viewers whose Digest login sends no `qop` (RFC 2069). GStreamer's `rtspsrc`, and apps that play RTSP through it, need it; without it they get 401. FFmpeg, VLC and the Reeframe desktop app send `qop=auth` and don't. Such requests can be replayed while the nonce is valid, which is lower security, so leave it off unless such a player must connect. With `rtsp.tls` on, the login can't be read off the network to replay it. The daemon logs a warning at every start while it is on. `VMS_RTSP__ALLOW_DIGEST_RFC2069=true` |
| `auth.mode` | `local` | `local` issues and checks its own tokens. `oidc` also accepts tokens issued by a Reeframe Coordinator. When the Coordinator ends a user's access (sign-out, disabled, deleted or a new role), it sends `access_revoked` over the control channel. For the next 10 minutes the backend answers that user's Coordinator tokens issued up to that second with 401, on the API and for WebRTC sessions the Coordinator opens. The user's live sessions opened with such tokens close with the reason `access revoked`. The list is kept in memory only. After a restart the Coordinator sends entries younger than 10 minutes again once the control channel reconnects, and its site tokens last 2 minutes. |
| `auth.access_token_ttl_secs` | `900` | 15 minutes |
| `auth.refresh_token_ttl_secs` | `2592000` | 30 days |
| `auth.jwks_url` | unset | The Coordinator's `/.well-known/jwks.json`. Required for `oidc`. |
| `auth.jwks_refresh_interval_secs` | `300` | How long fetched Coordinator keys are trusted |
| `coordinator.be_id` | unset | This backend's site ID from the Coordinator, for setups without `vms-daemon enroll`. An enrolled site identity takes precedence, and a different value here stops startup. `auth.mode = "oidc"` needs one of the two. |
| `coordinator.control_addr` | empty | `host:port` of the Coordinator's control channel (QUIC, UDP). Empty uses the host of the enrolled Coordinator URL on port 443. Only used once the backend is enrolled. The WebSocket fallback always goes to the Coordinator URL. |
| `coordinator.ca_file` | empty | PEM file with extra CA certificates to trust for the Coordinator, for a Coordinator whose certificate comes from a private or company CA. They are added to the public roots, so public certificates keep working. Every connection to the Coordinator uses the same roots: enrollment, the control channel and fetching its token signing keys (`auth.jwks_url`). A file that cannot be read or holds no certificate stops startup. |
| `identity.path` | `site_identity.json` | Site identity written by `vms-daemon enroll`: key, site ID and Coordinator URL, readable only by its owner. Relative to the working directory. The Coordinator URL must start with `https://`; `vms-daemon enroll` refuses anything else, and the daemon does not start with an identity that holds another scheme. |
| `network.outbound_proxy_url` | empty | HTTP proxy in the site own network that outgoing connections must go through (HTTP CONNECT). Leave empty for direct access. This is not the reverse proxy in front of the Coordinator. Format `http://[user:pass@]host:port`, only `http://` is accepted. Used for the control channel WebSocket fallback; QUIC (UDP) does not go through it. |
| `network.outbound_allowlist` | empty | Internal addresses or CIDR networks that webhooks, polled APIs, SFTP, SMTP, S3, MQTT and Home Assistant may still reach, such as `["127.0.0.1"]` for a broker on the same machine. Without an entry, loopback, link-local (including the cloud metadata address `169.254.169.254`), unspecified and multicast addresses are refused, for literal addresses and for host names that resolve to them. LAN addresses are always allowed. |
| `files.allowed_roots` | `["/var/lib/reeframe"]` | Folders local destinations may write to and file watchers may watch. Paths must be absolute, and symbolic links that lead outside are refused. Add a folder here before pointing a destination at it, for example a mounted NAS share. |
| `webrtc.max_sessions` | `32` | Most WebRTC sessions at once on reeflow's WebRTC server, which always runs (`VMS_WEBRTC__MAX_SESSIONS`). Apps open sessions with `POST /live/sessions` on the API (see the API reference), and an enrolled backend's Coordinator opens them too, with site tokens checked against `auth.jwks_url`, or the enrolled Coordinator URL plus `/.well-known/jwks.json` when it is unset. Both kinds count toward this limit. One session can show up to 16 cameras. Video is passed through, not transcoded, so a session costs little CPU or memory; what 32 sessions need is upload bandwidth, the sum of the streams they watch. |
| `webrtc.udp_bind` | `0.0.0.0:8556` | UDP address for the media of every WebRTC session. Sessions pick cameras over their `ctl` DataChannel; open this port to clients. |
| `webrtc.announce_ip` | unset | Addresses offered to clients for `webrtc.udp_bind`, comma-separated, such as `192.168.1.5,100.64.0.7` for a LAN and a VPN address. Each is offered as a host candidate with the bind port. When unset and the bind address is unspecified, the primary LAN address is used and followed: it is looked up every 5 seconds and before each new session, so after a new DHCP lease new sessions get the new address without a restart. Running sessions keep the old one until the client restarts ICE (`PATCH /live/sessions/{id}`). A set value is never changed. In Docker, set it to the Docker host's address, or clients get the container's. |
| `data_dir` | `.` | Directory for files the backend makes itself: the generated API certificate and key (`tls/`) and the first-run `setup-token`. Relative to the working directory, which is `/var/lib/reeframe` for the Debian package and the Docker image. Set it (`VMS_DATA_DIR`) to run the backend as a normal user from elsewhere. |
| `log_level` | `info` | Stderr log filter. Takes a level or any `RUST_LOG`-style directive, for example `info,vms_media=debug`. A non-empty `RUST_LOG` overrides it. Noisy dependencies stay at `warn` whatever the level, unless the filter names them: `sqlx` (SQL statements; `info,sqlx=debug` shows them), `hyper`, `h2`, `rustls`, `reqwest`, `tower`, `webrtc`, `str0m`, `turn_client_proto`, `stun_proto` and others, and `reeflow::deps` for the media engine's own dependencies, such as its TURN client. With `error` or `off` they follow that level. |

The backend writes no log file: it logs JSON lines to stderr, and keeps only the last 2,000 lines in memory for the API. Whatever stores stderr must cap it. The systemd unit sends it to journald, which caps its journal size and rate by default. Under Docker, use the `local` log driver, which rotates by default, or give `json-file` a cap, for example `--log-opt max-size=50m --log-opt max-file=3`. If you redirect stderr to a file yourself, rotate it, for example with logrotate.

Setting `OTEL_EXPORTER_OTLP_ENDPOINT` (or the traces or logs variant) turns on OpenTelemetry export. Prometheus metrics are at `/metrics`, open to the same machine and behind an API key or bearer token for everyone else.

## Changing settings at runtime

`GET /system/settings` lists the settings that can be changed through the API. `PATCH /system/settings` takes a `{"key": value}` map:

```bash
curl -k -X PATCH https://localhost:8080/system/settings -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"recordings.retention_days": 14}'
```

The two retention settings take effect immediately. Every other setting is stored and applied on the next start, and the response marks it `pending_restart`. `auth.jwt_secret` can be written but is never returned or stored in the database. `database.url`, `encryption_key`, `auth.mode`, `api.bind`, `rtsp.bind` and `log_level` can only be set in a file or the environment, since they decide how the backend starts. Versions before 0.4.0 stored the last four in the database, where they beat the file; on upgrade the backend logs a warning for each stored value that differs from the file or environment, then deletes it.

`POST /system/config-file` takes a TOML file in the shape of `reeframe.toml` that holds only the dynamic settings above, and stores them like `PATCH /system/settings`. Settings the file leaves out keep their value. It is rejected unchanged if it doesn't parse or has any other key, such as `encryption_key`, `database` or `network`; those can only be changed on the machine itself. The file on disk is never written.

## Per-camera settings

These are fields on the camera itself, set with `POST /cameras` or `PATCH /cameras/{id}`.

| Field | Default | |
|---|---|---|
| `motion_detection_enabled` | `false` | Run motion, scene-change and tamper detection whenever the camera is live. A pipeline with an event trigger on the camera turns it on regardless. |
| `motion_detection_mode` | `keyframes` | `keyframes` decodes only the stream's keyframes, `full` decodes every frame and analyzes up to 2 per second. See below. |
| `thumbnails_enabled` | `false` | Capture scrub-preview thumbnails while the camera records |
| `live_view_stream` | `sub` | `sub` restreams the sub stream, falling back to main when there is none. `main` always restreams the main stream. |
| `sub_rtsp_url` | unset | Low-resolution stream used for live view and analytics. Recording always uses `rtsp_url`. |

Changes apply right away to a running camera. Changing `rtsp_url`, `sub_rtsp_url` or the credentials reconnects it.

### rtsps:// cameras

An `rtsps://` camera's certificate is pinned on first use, like an SSH host key. When the camera is saved (or probed), the daemon connects, reads the SHA-256 fingerprint of the certificate the camera presents and adds it to the URL as `#fingerprint=<hex>`. A camera that doesn't answer then is pinned on its first successful connect; the daemon retries every minute. From then on, the camera is only read with that certificate: if it presents another one, the connection is refused and the daemon logs a warning with both fingerprints.

- To trust a camera's new certificate, for example after a reset or firmware update, remove `#fingerprint=...` from its URL. The next save pins the new one.
- To pin a known certificate yourself, put `#fingerprint=<hex>` in the URL; colons and case don't matter.
- `#verify=0` takes any certificate without pinning: encrypted, but not authenticated.
- Without `rtsps://`, the stream isn't encrypted.

### Motion detection mode

`keyframes` decodes one frame per keyframe interval instead of every frame, so it needs far less CPU. It reacts within one or two keyframe intervals and can miss motion shorter than one interval. For faster detection, use `full`, ideally with the camera's sub stream set to 2 to 5 fps so decoding every frame stays cheap.

While a camera's keyframes are more than 4 s apart, `keyframes` decodes every frame instead and logs a warning. The read-only `effective_motion_mode` field on the camera shows the mode in use, or `null` while motion detection is not running. Changing the mode rebuilds only the motion detection branch; the camera's streams keep running.

Retention and time zone can be overridden per camera with `PATCH /cameras/{id}/retention-policy` and `PATCH /cameras/{id}/timezone`.

### Camera settings for live view

Set the keyframe interval (GOP) of each camera's sub stream to 1 s, in the camera's own web page or app. A new viewer starts at the stream's latest keyframe, so a short interval makes a cold live start quicker: it takes the camera's connect time plus the wait for its first keyframe. The backend never changes camera settings itself.
