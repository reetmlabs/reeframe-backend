# Security

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub: open the repository's **Security** tab and choose **Report a vulnerability**. Don't open a public issue for a security problem.

Include what you found, how to reproduce it, and the version or commit you tested. Reports are reviewed and fixed on the latest release.

## Supported versions

Reeframe is pre-1.0. Security fixes go into the latest release only.

## Deploying safely

Some defaults assume a trusted local network. Before exposing a Reeframe backend beyond it:

- **The API serves HTTPS with a self-signed certificate by default.** The backend makes it on its first start and logs its SHA-256 fingerprint; `vms-daemon fingerprint` prints it. Check the fingerprint your client shows against it before you trust a connection, or configure a certificate of your own (`api.tls_cert_file`, `api.tls_key_file`). Plain HTTP is only possible on a loopback address unless you set `api.allow_insecure_http`. The API uses the same post-quantum key exchange as outgoing TLS.
- **The RTSP restream is for the local network.** Port 8554 accepts viewers only from private, loopback, link-local and IPv6 unique local addresses, and refuses connections through a trusted proxy. It serves only cameras that are being restreamed, and asks for the site's restream credentials with RTSP Digest. The backend makes these credentials on its first start and stores them encrypted; users with live view permission get them from `GET /restream/credentials`. The video itself isn't encrypted, so keep 8554 on your local network or behind a firewall or VPN. RTSPS with the API certificate (`rtsp.tls`) is prepared and turns on once the media SDK serves it.
- **Outgoing TLS prefers post-quantum key exchange.** Connections the backend makes (the Coordinator's control channel and enrollment, token keys, webhooks and other HTTP calls, S3, SMTP, MySQL and PostgreSQL) use rustls with aws-lc-rs. They offer the hybrid group X25519MLKEM768 first and fall back to X25519 or P-256 for servers without it. SFTP uses russh on aws-lc-rs and prefers the hybrid key exchange mlkem768x25519-sha256.
- **SFTP destinations pin the server's host key.** `host_key_sha256` in the destination config (`SHA256:...`, as `ssh-keygen -l` prints it) is checked before any credential is sent, and a server with another key is refused. Without it, the first successful upload pins the key it saw. To pin from the start, set it from `ssh-keyscan <host> | ssh-keygen -lf -`.
- **`/health` and `/health/ready` need no login; `/metrics` needs one unless the request comes from the same machine.** A Prometheus scraper elsewhere sends an API key (`X-API-Key`) or a bearer token.
- **Inbound webhooks (`POST /webhooks/{id}`) need a secret.** Creating a webhook source without `shared_secret` generates one and shows it once in the response. Callers send it in the `X-Webhook-Secret` header. A secret you set must be at least 16 characters, and a source without one accepts nothing.
- **Outgoing webhook URLs stay out of logs and run results**, since they often carry a token. Email destinations refuse `tls = "none"` with a user name or password.
- **Protect the two secrets.** `VMS_ENCRYPTION_KEY` decrypts stored camera passwords and the JWT secret signs login tokens. The JWT secret is `VMS_AUTH__JWT_SECRET` when set, at least 32 bytes, or else generated into `jwt-secret` in the data directory, readable only by the service user. It is never stored in the database. Keep them in a file only root can read (the Debian package uses `/etc/reeframe/env` with mode 600), and never commit them.
- **Stored credentials are bound to where they belong.** Each encrypted value carries the id of its key and is encrypted with an HKDF subkey of `encryption_key`, with its table, row and field as associated data, so a value copied to another row or field doesn't decrypt. `vms-daemon reencrypt` rewrites values from older versions and values under a rotated key. Files from the `encrypt` action bind each chunk's index and a final flag, so reordered, dropped or cut-off chunks are refused; `vms-daemon decrypt-file` reads them.
- **MQTT and Home Assistant sources can use TLS.** MQTT uses TLS on port 8883 or with `"tls": true`; Home Assistant uses it for `wss://` URLs. The handshake uses aws-lc-rs and the system's trusted roots, plus a private CA from `ca_cert`, and MQTT can present `client_cert` and `client_key`. Credentials sent over plain MQTT or `ws://` are logged as a warning when the source starts.
- **A camera password follows its host.** Pointing a camera's stream URL at a new host needs its password again, so the stored one isn't handed to another server.
- **The API can't change the startup configuration.** `POST /system/config-file` accepts only the dynamic settings and never writes `reeframe.toml`, so keys, database, TLS, network and file rules stay with whoever runs the machine.
- **Outbound connections avoid the backend's own machine.** Destinations and sources configured by an admin can't reach loopback or link-local addresses (including the cloud metadata address) unless they are listed in `network.outbound_allowlist`; LAN addresses are allowed. Local destinations and file watchers stay under `files.allowed_roots`. `auth.jwks_url` must be https.
- **Sign-in is rate limited.** Five failed sign-ins for one user name within 15 minutes lock that name for 15 minutes, and 20 failures from one address lock the address. A locked sign-in answers `429` with `Retry-After`. The lock is kept in memory, so a restart clears it. An unknown user name costs the same password check as a known one.
- **Signing out ends every session of the user.** So do a password change, a role change and disabling the account: refresh tokens issued before stop working, and access tokens run out within their 15 minutes. Local tokens carry the audience `reeframe-backend`. Passwords are 8 characters to 72 bytes; bcrypt ignores anything longer.
- **Creating the first admin needs the setup token.** On a fresh install the backend makes a one-time token, prints it to the console (the journal under systemd) and keeps it in the `setup-token` file in its data directory (`data_dir`), readable only by the service user. `POST /auth/setup` refuses to run without it and stops working once the first account exists; the file is deleted then.
